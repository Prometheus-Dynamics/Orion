//! Cross-platform heap-backed Orion topic broker service for [`crate::LocalServer`].
//!
//! Uses `shm_ring::Heap` (`Arc<Heap>`) so the exact same wire protocol (`TOPIC_DECLARE`,
//! `TOPIC_OPEN`, `TOPIC_SUBSCRIBE`, `TOPIC_UNSUBSCRIBE`, `TOPIC_WITHDRAW`, `TOPIC_WATCH`,
//! `TOPIC_SAMPLE`, `TOPIC_SAMPLE_BATCH`), `OnSubscribe::Latest`, and `orion-backfill` history
//! work identically on Linux, Windows, and macOS without shared-memory file descriptors.

use std::cell::RefCell;
use std::rc::Rc;

use orion_backfill::{Ask as History, Mark, plan_in};
use orion_msg_topics::{
    Declare, Demand, OnSubscribe, Open, Opened, Sample, SampleBatch, SampleFlags, Subscribe,
    TopicAnnounce, TopicState, TopicStatus, TopicWatch, TopicWithdraw, Unsubscribe,
};
use orion_server::{
    Admits, Checked, Cx, Delivery, Error, Incoming, Policy, Service, SessionId, Sessions, What,
};
use orion_wire::{Bytes, Decode, FrameView, body, kind};
use shm_ring::{FieldId, Flags, Next, SampleTime, Spec};

pub(crate) use crate::heap_topics::{HeapTopic, HeapTopics, Subscription, TopicId};
use crate::heap_topics::{OUTBOUND_MAX_BYTES, fan_out_sample, send_opened};
pub use crate::heap_topics::{OrionFieldInfo, OrionTopicInfo};

/// Reserved Orion hello-fact topic names that external publishers may not claim.
const NODE_FACTS: [&str; 6] = [
    "hello.state",
    "hello.recovery_why",
    "hello.security",
    "hello.security_generation",
    "hello.clock",
    "hello.settings_unread",
];

/// Sends initial history (`Back`) or `OnSubscribe::Latest` samples to a newly subscribed session.
fn send_initial_samples(topic: &HeapTopic, boot: u64, sub: &Subscription, sessions: &mut Sessions) {
    let Some(ring) = &topic.ring else {
        return;
    };
    let Ok(mut reader) = ring.reader() else {
        return;
    };
    if sub.history.asked() {
        let room = OUTBOUND_MAX_BYTES.saturating_sub(sessions.pending(sub.session));
        let Some(mut backfill) = plan_in(&mut reader, &sub.history, boot, SampleTime::now(), room)
        else {
            return;
        };
        while let Next::Sample(sample) = reader.next() {
            let marks = match backfill.mark(sample.seq) {
                Mark::Pass => continue,
                Mark::History(h) => h,
                Mark::Live => break,
            };
            let frame = Sample {
                handle: topic.id.0,
                field: sample.field.0,
                time: sample.time,
                flags: SampleFlags(sample.flags.0 | marks),
                payload: Bytes(sample.payload),
            };
            let _ = sessions.send(sub.session, &frame, Delivery::MayDrop);
        }
    } else if let Ok(declare) = Declare::decode(&topic.declare)
        && declare.on_subscribe == OnSubscribe::Latest
    {
        let now = SampleTime::now();
        let expiry_ns = u64::from(declare.expiry_ms) * 1_000_000;
        for idx in 0..declare.fields.len() {
            let Ok(field) = u16::try_from(idx) else {
                break;
            };
            let Some(sample) = reader.latest(FieldId(field)) else {
                continue;
            };
            if expiry_ns != 0 && now.saturating_since(sample.time) > expiry_ns {
                continue;
            }
            let frame = Sample {
                handle: topic.id.0,
                field,
                time: sample.time,
                flags: SampleFlags(sample.flags.0),
                payload: Bytes(sample.payload),
            };
            let _ = sessions.send(sub.session, &frame, Delivery::MayDrop);
        }
    }
}

/// Combined topic broker + message-sample relay service for [`crate::LocalServer`].
pub(crate) struct HeapBroker {
    topics: Rc<RefCell<HeapTopics>>,
    declare_policy: Policy,
    subscribe_policy: Policy,
}

impl HeapBroker {
    pub(crate) fn new(topics: Rc<RefCell<HeapTopics>>) -> Self {
        Self {
            topics,
            declare_policy: Policy::new(
                Admits::LOCAL
                    .and(Admits::PEER)
                    .and(Admits::DEVICE)
                    .and(Admits::OPERATOR),
            ),
            subscribe_policy: Policy::new(
                Admits::LOCAL
                    .and(Admits::PEER)
                    .and(Admits::DEVICE)
                    .and(Admits::OPERATOR),
            ),
        }
    }
}

fn asked_name<'a>(frame: &FrameView<'a>) -> Result<&'a str, Error> {
    let payload = frame.payload();
    match frame.kind() {
        kind::TOPIC_DECLARE | kind::TOPIC_WATCH => Ok(body::take::<&str>(payload)?.0),
        kind::TOPIC_OPEN | kind::TOPIC_SUBSCRIBE => {
            let (_node, rest) = body::take::<Option<&str>>(payload)?;
            Ok(body::take::<&str>(rest)?.0)
        }
        _ => Ok(""),
    }
}

impl Service for HeapBroker {
    fn kinds(&self) -> &'static [u8] {
        &[
            kind::TOPIC_DECLARE,
            kind::TOPIC_OPEN,
            kind::TOPIC_SUBSCRIBE,
            kind::TOPIC_UNSUBSCRIBE,
            kind::TOPIC_WITHDRAW,
            kind::TOPIC_WATCH,
            kind::TOPIC_SAMPLE,
            kind::TOPIC_SAMPLE_BATCH,
        ]
    }

    fn asks<'a>(&self, frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        let name = asked_name(frame)?;
        Ok(match frame.kind() {
            kind::TOPIC_DECLARE => (What::Write(name), self.declare_policy),
            kind::TOPIC_WITHDRAW => (What::Write(name), self.declare_policy.without_grant()),
            kind::TOPIC_SAMPLE | kind::TOPIC_SAMPLE_BATCH => {
                (What::Write("topic"), self.declare_policy)
            }
            _ => (What::Open(name), self.subscribe_policy),
        })
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let incoming = request.into_inner();
        let topics = &mut *self.topics.borrow_mut();
        match incoming.kind() {
            kind::TOPIC_DECLARE => {
                let declare: Declare<'_> = incoming.body()?;
                let raw = incoming.frame().payload();
                handle_declare(topics, cx, &declare, raw)
            }
            kind::TOPIC_SUBSCRIBE => {
                let subscribe: Subscribe<'_> = incoming.body()?;
                handle_subscribe(topics, cx, &subscribe)
            }
            kind::TOPIC_WATCH => {
                let watch: TopicWatch<'_> = incoming.body()?;
                handle_watch(topics, cx, &watch)
            }
            kind::TOPIC_WITHDRAW => {
                let withdraw: TopicWithdraw = incoming.body()?;
                handle_withdraw(topics, cx, TopicId(withdraw.handle))
            }
            kind::TOPIC_UNSUBSCRIBE => {
                let unsub: Unsubscribe = incoming.body()?;
                let from = cx.from();
                leave(topics, cx.sessions(), TopicId(unsub.handle), from)
            }
            kind::TOPIC_OPEN => {
                let open: Open = incoming.body()?;
                handle_open(topics, cx, &open)
            }
            kind::TOPIC_SAMPLE => {
                let sample: Sample<'_> = incoming.body()?;
                handle_sample(topics, cx, &sample)
            }
            _ => {
                let batch: SampleBatch<'_> = incoming.body()?;
                handle_sample_batch(topics, cx, &batch)
            }
        }
    }

    fn closed(&mut self, session: SessionId, sessions: &mut Sessions) {
        let topics = &mut *self.topics.borrow_mut();
        let ids: Vec<TopicId> = topics
            .iter()
            .filter(|topic| {
                topic.publisher == Some(session)
                    || topic.subscribers.iter().any(|sub| sub.session == session)
            })
            .map(|topic| topic.id)
            .collect();
        for id in ids {
            let mut went = false;
            if let Some(topic) = topics.get_mut(id)
                && topic.publisher == Some(session)
            {
                publisher_gone(topic, sessions);
                went = true;
            }
            if went {
                topics.announce(sessions, id, false);
            }
            if leave(topics, sessions, id, session).is_err() {
                topics.remove_if_unused(id);
            }
        }
        topics.prefixes.retain(|(watcher, _)| *watcher != session);
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}

fn publisher_gone(topic: &mut HeapTopic, sessions: &mut Sessions) {
    topic.publisher = None;
    topic.epoch += 1;
    for sub in &topic.subscribers {
        let _ = sessions.send(
            sub.session,
            &TopicState {
                request_seq: 0,
                handle: topic.id.0,
                status: TopicStatus::PublisherGone,
            },
            Delivery::Must,
        );
    }
}

fn handle_declare(
    topics: &mut HeapTopics,
    cx: &mut Cx<'_>,
    declare: &Declare<'_>,
    raw: &[u8],
) -> Result<(), Error> {
    if NODE_FACTS.contains(&declare.topic.as_str()) {
        return cx.refuse(
            Error::Denied,
            &format!(
                "{} is the node's own hello fact: a program cannot publish it",
                declare.topic
            ),
        );
    }
    let spec = Spec {
        fields: declare.fields.len() as u32,
        history: declare.history,
        max_payload: declare.max_payload,
        expiry_ms: declare.expiry_ms,
    };
    let from = cx.from();
    let id = topics.find_or_add(&declare.topic)?;
    let topic = topics.get(id).ok_or(Error::NotFound)?;
    if topic.internal || topic.publisher.is_some_and(|publisher| publisher != from) {
        return Err(Error::AlreadyExists);
    }
    let resumed = topic.ring.is_some() && topic.declare == raw;
    if !resumed && let Err(err) = topics.set_ring(id, &spec) {
        topics.remove_if_unused(id);
        return Err(err);
    }
    let boot = topics.boot_id;
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    let is_new = topic.publisher.is_none();
    topic.declare.clear();
    topic.declare.extend_from_slice(raw);
    topic.publisher = Some(from);
    topic.epoch += 1;
    let ring_bytes = topic.bytes();
    let count = topic.subscribers.len() as u32;
    cx.reply(&Opened {
        request_seq: cx.request_seq(),
        handle: id.0,
        shared_memory: false,
        ring_bytes: ring_bytes as u64,
        boot,
    })?;
    let sessions = cx.sessions();
    let topic = topics.get(id).ok_or(Error::NotFound)?;
    for sub in &topic.subscribers {
        if resumed {
            let _ = sessions.send(
                sub.session,
                &TopicState {
                    request_seq: 0,
                    handle: id.0,
                    status: TopicStatus::Live,
                },
                Delivery::Must,
            );
        } else {
            let _ = send_opened(sessions, id, &topic.declare, ring_bytes, boot, sub);
        }
        let _ = sessions.send(
            from,
            &Demand {
                handle: id.0,
                subscribers: count,
                request: Bytes(&sub.request),
            },
            Delivery::Must,
        );
    }
    if is_new {
        topics.announce(sessions, id, true);
    }
    Ok(())
}

fn handle_subscribe(
    topics: &mut HeapTopics,
    cx: &mut Cx<'_>,
    subscribe: &Subscribe<'_>,
) -> Result<(), Error> {
    if subscribe
        .topic
        .node
        .as_ref()
        .is_some_and(|node| *node != topics.node)
    {
        return Err(Error::Unsupported);
    }
    let from = cx.from();
    let id = topics.find_or_add(&subscribe.topic.topic)?;
    let boot = topics.boot_id;
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    topic.subscribers.retain(|sub| sub.session != from);
    topic.subscribers.push(Subscription {
        session: from,
        request_seq: cx.request_seq(),
        request: subscribe.request.to_vec(),
        history: History {
            back_ms: subscribe.back_ms,
            count: subscribe.count,
            after: subscribe.after,
            after_n: subscribe.after_n,
            boot: subscribe.boot,
        },
        keyed: 0,
        skipping: 0,
    });
    topic.epoch += 1;
    let count = topic.subscribers.len() as u32;
    let sub = topic.subscribers.last().ok_or(Error::Internal)?;
    let sessions = cx.sessions();
    if topic.ring.is_none() {
        sessions.send(
            from,
            &TopicState {
                request_seq: sub.request_seq,
                handle: id.0,
                status: TopicStatus::Waiting,
            },
            Delivery::Must,
        )?;
        return Ok(());
    }
    send_opened(sessions, id, &topic.declare, topic.bytes(), boot, sub)?;
    match topic.publisher {
        Some(publisher) => {
            let _ = sessions.send(
                publisher,
                &Demand {
                    handle: id.0,
                    subscribers: count,
                    request: Bytes(&sub.request),
                },
                Delivery::Must,
            );
        }
        None if topic.internal => {}
        None => {
            sessions.send(
                from,
                &TopicState {
                    request_seq: 0,
                    handle: id.0,
                    status: TopicStatus::PublisherGone,
                },
                Delivery::Must,
            )?;
        }
    }
    send_initial_samples(topic, boot, sub, sessions);
    Ok(())
}

fn handle_watch(
    topics: &mut HeapTopics,
    cx: &mut Cx<'_>,
    watch: &TopicWatch<'_>,
) -> Result<(), Error> {
    let from = cx.from();
    let existing = topics
        .prefixes
        .iter()
        .position(|(session, prefix)| *session == from && prefix == watch.prefix);
    match (watch.end, existing) {
        (true, Some(at)) => {
            topics.prefixes.swap_remove(at);
        }
        (true, None) => return Err(Error::NotFound),
        (false, Some(_)) => {}
        (false, None) => topics.prefixes.push((from, watch.prefix.to_owned())),
    }
    if !watch.end {
        let sessions = cx.sessions();
        for topic in topics.iter().filter(|topic| topic.named()) {
            if topic.name.as_str().starts_with(watch.prefix) {
                sessions.send(
                    from,
                    &TopicAnnounce {
                        name: topic.name.as_str(),
                        present: true,
                    },
                    Delivery::Must,
                )?;
            }
        }
    }
    cx.reply(&TopicState {
        request_seq: cx.request_seq(),
        handle: 0,
        status: TopicStatus::Live,
    })
}

fn handle_withdraw(topics: &mut HeapTopics, cx: &mut Cx<'_>, id: TopicId) -> Result<(), Error> {
    let from = cx.from();
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    if topic.publisher != Some(from) {
        return Err(Error::NotFound);
    }
    publisher_gone(topic, cx.sessions());
    topics.announce(cx.sessions(), id, false);
    cx.reply(&TopicState {
        request_seq: cx.request_seq(),
        handle: id.0,
        status: TopicStatus::PublisherGone,
    })?;
    topics.remove_if_unused(id);
    Ok(())
}

fn handle_open(topics: &mut HeapTopics, cx: &mut Cx<'_>, open: &Open) -> Result<(), Error> {
    if open
        .topic
        .node
        .as_ref()
        .is_some_and(|node| *node != topics.node)
    {
        return Err(Error::Unsupported);
    }
    let id = topics.find(&open.topic.topic).ok_or(Error::NotFound)?;
    let boot = topics.boot_id;
    let topic = topics.get(id).ok_or(Error::NotFound)?;
    if topic.ring.is_none() {
        return Err(Error::NotFound);
    }
    let opened = Opened {
        request_seq: cx.request_seq(),
        handle: id.0,
        shared_memory: false,
        ring_bytes: topic.bytes() as u64,
        boot,
    };
    if open.write {
        if topic.publisher != Some(cx.from()) {
            return Err(Error::Denied);
        }
        return cx.reply(&opened);
    }
    let from = cx.from();
    let sessions = cx.sessions();
    sessions.send_frame(
        from,
        kind::TOPIC_DECLARE,
        &topic.declare,
        [],
        Delivery::Must,
    )?;
    sessions.send(from, &opened, Delivery::Must)
}

fn handle_sample(
    topics: &mut HeapTopics,
    cx: &mut Cx<'_>,
    sample: &Sample<'_>,
) -> Result<(), Error> {
    let from = cx.from();
    let topic = topics
        .get_mut(TopicId(sample.handle))
        .ok_or(Error::NotFound)?;
    if topic.publisher != Some(from) {
        return Err(Error::Denied);
    }
    let ring = topic.ring.as_mut().ok_or(Error::NotFound)?;
    let flags = Flags(sample.flags.0);
    ring.writer
        .publish(FieldId(sample.field), sample.time, flags, sample.payload.0)
        .map_err(|_| Error::Malformed)?;
    topic.samples += 1;
    fan_out_sample(
        topic,
        sample.field,
        sample.time,
        flags,
        sample.payload.0,
        cx.sessions(),
    );
    Ok(())
}

fn handle_sample_batch(
    topics: &mut HeapTopics,
    cx: &mut Cx<'_>,
    batch: &SampleBatch<'_>,
) -> Result<(), Error> {
    let from = cx.from();
    let topic = topics
        .get_mut(TopicId(batch.handle))
        .ok_or(Error::NotFound)?;
    if topic.publisher != Some(from) {
        return Err(Error::Denied);
    }
    let mut bad = false;
    let sessions = cx.sessions();
    for item in batch.samples.iter() {
        let Ok(item) = item else {
            bad = true;
            continue;
        };
        let flags = Flags(item.flags.0);
        let published = topic
            .ring
            .as_mut()
            .ok_or(Error::NotFound)?
            .writer
            .publish(FieldId(item.field), item.time, flags, item.payload.0)
            .is_ok();
        if published {
            topic.samples += 1;
            fan_out_sample(
                topic,
                item.field,
                item.time,
                flags,
                item.payload.0,
                sessions,
            );
        } else {
            bad = true;
        }
    }
    if bad {
        return Err(Error::Malformed);
    }
    Ok(())
}

fn leave(
    topics: &mut HeapTopics,
    sessions: &mut Sessions,
    id: TopicId,
    session: SessionId,
) -> Result<(), Error> {
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    let before = topic.subscribers.len();
    topic.subscribers.retain(|sub| sub.session != session);
    if topic.subscribers.len() == before {
        return Err(Error::NotFound);
    }
    topic.epoch += 1;
    let count = topic.subscribers.len() as u32;
    if let Some(publisher) = topic.publisher {
        let _ = sessions.send(
            publisher,
            &Demand {
                handle: id.0,
                subscribers: count,
                request: Bytes(&[]),
            },
            Delivery::Must,
        );
    }
    topics.remove_if_unused(id);
    Ok(())
}
