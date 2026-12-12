//! The broker as a service: declare, open, subscribe, unsubscribe.

use std::cell::RefCell;
use std::os::fd::OwnedFd;
use std::rc::Rc;

use orion_msg_topics::{
    Bell, Declare, Demand, Open, Opened, Subscribe, TopicState, TopicStatus, TopicWatch,
    TopicWithdraw, Unsubscribe,
};
use orion_server::{
    Checked, Cx, Delivery, Error, Incoming, Policy, Principal, Service, SessionId, Sessions, What,
};
use orion_types::NodeName;
use orion_wire::{Bytes, FrameView, body, kind};
use shm_ring::{Ring, Spec};

use crate::topics::{BrokerConfig, History, Subscription, Topic, TopicId, Topics, adopt};

/// The broker. Add it to the server; share [`Broker::topics`] with what builds on it.
#[derive(Debug)]
pub struct Broker {
    topics: Rc<RefCell<Topics>>,
}

impl Broker {
    /// A broker for the board `node`.
    #[must_use]
    pub fn new(node: NodeName, config: BrokerConfig) -> Self {
        Self {
            topics: Rc::new(RefCell::new(Topics::new(node, config))),
        }
    }

    /// The table of topics.
    #[must_use]
    pub fn topics(&self) -> Rc<RefCell<Topics>> {
        self.topics.clone()
    }
}

/// The name a topic request is about, read from the front of its payload without decoding the
/// rest.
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

impl Service for Broker {
    fn kinds(&self) -> &'static [u8] {
        &[
            kind::TOPIC_DECLARE,
            kind::TOPIC_OPEN,
            kind::TOPIC_SUBSCRIBE,
            kind::TOPIC_UNSUBSCRIBE,
            kind::TOPIC_WITHDRAW,
            kind::TOPIC_WATCH,
        ]
    }

    fn asks<'a>(&self, frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        let name = asked_name(frame)?;
        let config = self.topics.borrow().config;
        Ok(match frame.kind() {
            kind::TOPIC_DECLARE => (What::Write(name), config.declare),
            // Only the topic's publisher may, which the handler checks: it declared the topic
            // under this same check.
            kind::TOPIC_WITHDRAW => (What::Write(name), config.declare.without_grant()),
            _ => (What::Open(name), config.subscribe),
        })
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let mut incoming = request.into_inner();
        let topics = &mut *self.topics.borrow_mut();
        match incoming.kind() {
            kind::TOPIC_DECLARE => {
                let declare: Declare<'_> = incoming.body()?;
                let offered = incoming.take_fd(0);
                let raw = incoming.frame().payload();
                self::declare(topics, cx, &declare, raw, offered)
            }
            kind::TOPIC_SUBSCRIBE => {
                let subscribe: Subscribe<'_> = incoming.body()?;
                let bell = match (incoming.take_fd(0), incoming.take_fd(1)) {
                    (Some(eventfd), Some(page)) => Some((eventfd, page)),
                    _ => None,
                };
                let marks = incoming.take_fd(2);
                self::subscribe(topics, cx, &subscribe, bell, marks)
            }
            kind::TOPIC_WATCH => {
                let watch: TopicWatch<'_> = incoming.body()?;
                crate::names::watch(topics, cx, &watch)
            }
            kind::TOPIC_WITHDRAW => {
                let withdraw: TopicWithdraw = incoming.body()?;
                let id = TopicId(withdraw.handle);
                let done = self::withdraw(topics, cx, id);
                stale(topics, cx, id, done)
            }
            kind::TOPIC_UNSUBSCRIBE => {
                let unsubscribe: Unsubscribe = incoming.body()?;
                let id = TopicId(unsubscribe.handle);
                let from = cx.from();
                let done = leave(topics, cx.sessions(), id, from);
                stale(topics, cx, id, done)
            }
            _ => {
                let open: Open = incoming.body()?;
                self::open(topics, cx, &open)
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
            let Some(topic) = topics.get_mut(id) else {
                continue;
            };
            if topic.publisher == Some(session) {
                publisher_gone(topic, sessions);
                crate::names::announce(topics, sessions, id, false);
            }
            if leave(topics, sessions, id, session).is_err() {
                topics.remove_if_unused(id);
            }
        }
        crate::names::closed(topics, session);
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}

/// How long after the comm core starts a topic number it never gave out is taken for one from
/// before the start: what a program that kept its numbers across the restart would send.
pub const RESTORE_MS: u64 = 2_000;

/// The topics that carry the node's own hello facts (`hello.state`, `hello.recovery_why`). The
/// hello document makes them itself, and a program that declares one is refused.
pub const NODE_FACTS: [&str; 6] = [
    "hello.state",
    "hello.recovery_why",
    "hello.security",
    "hello.security_generation",
    "hello.clock",
    "hello.settings_unread",
];

/// The words a program that declares one of [`NODE_FACTS`] is refused with.
fn node_fact(topic: &str) -> String {
    format!("{topic} is the node's own hello fact: a program cannot publish it")
}

/// What a program is told of a topic number from before the comm core started.
pub const STALE_ID: &str = "topic ids do not survive a restart: this one is from before it. \
    A client that reconnects declares and subscribes again, under new ids";

/// A request on topic `id` that found nothing, told as one on a number from before the start
/// when it is that: [`Error::Restoring`], with words of its own.
fn stale(
    topics: &Topics,
    cx: &mut Cx<'_>,
    id: TopicId,
    done: Result<(), Error>,
) -> Result<(), Error> {
    match done {
        Err(Error::NotFound) if cx.now_ms() < RESTORE_MS && !topics.issued(id) => {
            cx.refuse(Error::Restoring, STALE_ID)
        }
        done => done,
    }
}

/// Whether `offered` is the memory `ring` is mapped from.
fn same_memory(offered: &OwnedFd, ring: &Ring) -> bool {
    use std::os::unix::fs::MetadataExt;
    let identity = |fd: OwnedFd| {
        let meta = std::fs::File::from(fd).metadata().ok()?;
        Some((meta.dev(), meta.ino()))
    };
    let (Ok(offered), Ok(ours)) = (offered.try_clone(), ring.write_fd()) else {
        return false;
    };
    identity(offered).is_some_and(|offered| Some(offered) == identity(ours))
}

fn io<T>(result: Result<T, shm_ring::RingError>) -> Result<T, Error> {
    result.map_err(|error| {
        tracing::warn!(%error, "a ring's descriptor could not be handed out");
        Error::Internal
    })
}

fn clone_bell(bell: &(OwnedFd, OwnedFd)) -> Result<[OwnedFd; 2], Error> {
    let clone = |fd: &OwnedFd| fd.try_clone().map_err(|_| Error::Internal);
    Ok([clone(&bell.0)?, clone(&bell.1)?])
}

/// Whether the caller of `cx` is on this board, with descriptors: the only kind of program a
/// ring can be handed to.
fn shares(cx: &Cx<'_>) -> bool {
    cx.caller().passes_descriptors
}

/// Sends a subscriber the topic's declaration and its end of the ring.
fn hand_ring(
    sessions: &mut Sessions,
    id: TopicId,
    declare: &[u8],
    ring: &Ring,
    subscription: &Subscription,
) -> Result<(), Error> {
    let to = subscription.session;
    sessions.send_frame(to, kind::TOPIC_DECLARE, declare, [], Delivery::Must)?;
    let opened = Opened {
        request_seq: subscription.request_seq,
        handle: id.0,
        shared_memory: subscription.shared,
        ring_bytes: ring.mapped_bytes() as u64,
        boot: crate::boot_id(),
    };
    if subscription.shared {
        sessions.send_with_fds(to, &opened, [io(ring.read_fd())?], Delivery::Must)
    } else {
        sessions.send(to, &opened, Delivery::Must)
    }
}

/// Synthetic subscriber id used for the shared off-board outbound doorbell on a local SHM
/// publisher, so N off-board subscribers attach one `Bell` (one `eventfd` write per wake) instead
/// of N duplicates. `SessionId::slot()` is bounded below `u16::MAX`, so `u32::MAX` never collides.
const OFFBOARD_BELL_ID: u32 = u32::MAX;

/// Tells a topic's publisher about one subscriber: its doorbell (unless already shared via
/// [`OFFBOARD_BELL_ID`]), and what it asked for.
fn tell_publisher(
    sessions: &mut Sessions,
    publisher: SessionId,
    shared: bool,
    id: TopicId,
    count: u32,
    subscription: &Subscription,
    send_bell: bool,
) {
    if shared
        && send_bell
        && let Some(Ok(fds)) = subscription.bell.as_ref().map(clone_bell)
    {
        let bell = Bell {
            handle: id.0,
            subscriber: if subscription.shared {
                subscription.session.0
            } else {
                OFFBOARD_BELL_ID
            },
            present: true,
        };
        let _ = sessions.send_with_fds(publisher, &bell, fds, Delivery::Must);
    }
    let demand = Demand {
        handle: id.0,
        subscribers: count,
        request: Bytes(&subscription.request),
    };
    let _ = sessions.send(publisher, &demand, Delivery::Must);
}

/// Tells a topic's publisher how many subscribers it has, and nothing of what they asked for.
pub(crate) fn tell_count(sessions: &mut Sessions, publisher: SessionId, id: TopicId, count: u32) {
    let demand = Demand {
        handle: id.0,
        subscribers: count,
        request: Bytes(&[]),
    };
    let _ = sessions.send(publisher, &demand, Delivery::Must);
}

/// Tells a topic's publisher, which has the ring, to ring the waker `key` after each write
/// (`present`), or no longer to. Nothing about subscribers: a waker is not one.
pub(crate) fn tell_waker(
    sessions: &mut Sessions,
    publisher: SessionId,
    topic: &Topic,
    key: u32,
    present: bool,
) {
    let bell = Bell {
        handle: topic.id.0,
        subscriber: key,
        present,
    };
    if !present {
        let _ = sessions.send(publisher, &bell, Delivery::Must);
        return;
    }
    let Some((_, eventfd, page)) = topic.wakers.iter().find(|(k, _, _)| *k == key) else {
        return;
    };
    if let (Ok(eventfd), Ok(page)) = (eventfd.try_clone(), page.try_clone()) {
        let _ = sessions.send_with_fds(publisher, &bell, [eventfd, page], Delivery::Must);
    }
}

/// Hands the ring of another node's topic to everyone here who subscribes to it, or, if it
/// is the ring they already have, tells them it is live again.
pub(crate) fn mirror_declared(topic: &Topic, resumed: bool, sessions: &mut Sessions) {
    let Some(ring) = &topic.ring else {
        return;
    };
    ring.set_subscribers(topic.subscriber_count());
    for subscription in &topic.subscribers {
        if resumed {
            let state = TopicState {
                request_seq: 0,
                handle: topic.id.0,
                status: TopicStatus::Live,
            };
            let _ = sessions.send(subscription.session, &state, Delivery::Must);
        } else {
            let _ = hand_ring(sessions, topic.id, &topic.declare, ring, subscription);
        }
    }
}

/// Takes a topic from its publisher and tells its subscribers. They keep the ring and what
/// was published, and carry on if a publisher declares the topic again.
fn publisher_gone(topic: &mut Topic, sessions: &mut Sessions) {
    topic.publisher = None;
    topic.epoch += 1;
    for subscription in &topic.subscribers {
        let state = TopicState {
            request_seq: 0,
            handle: topic.id.0,
            status: TopicStatus::PublisherGone,
        };
        let _ = sessions.send(subscription.session, &state, Delivery::Must);
    }
}

/// Ends the caller's topic `id` while its session goes on, as if the session had ended for
/// that one topic.
fn withdraw(topics: &mut Topics, cx: &mut Cx<'_>, id: TopicId) -> Result<(), Error> {
    let from = cx.from();
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    if topic.publisher != Some(from) {
        return Err(Error::NotFound);
    }
    publisher_gone(topic, cx.sessions());
    crate::names::announce(topics, cx.sessions(), id, false);
    cx.reply(&TopicState {
        request_seq: cx.request_seq(),
        handle: id.0,
        status: TopicStatus::PublisherGone,
    })?;
    topics.remove_if_unused(id);
    Ok(())
}

/// Tells everyone who subscribes to another node's topic that its publisher is gone.
pub(crate) fn mirror_lost(topic: &Topic, sessions: &mut Sessions) {
    for subscription in &topic.subscribers {
        let state = TopicState {
            request_seq: 0,
            handle: topic.id.0,
            status: TopicStatus::PublisherGone,
        };
        let _ = sessions.send(subscription.session, &state, Delivery::Must);
    }
}

fn declare(
    topics: &mut Topics,
    cx: &mut Cx<'_>,
    declare: &Declare<'_>,
    raw: &[u8],
    offered: Option<OwnedFd>,
) -> Result<(), Error> {
    let spec = Spec {
        fields: declare.fields.len() as u32,
        history: declare.history,
        max_payload: declare.max_payload,
        expiry_ms: declare.expiry_ms,
    };
    if NODE_FACTS.contains(&declare.topic.as_str()) {
        return cx.refuse(Error::Denied, &node_fact(declare.topic.as_str()));
    }
    let from = cx.from();
    let shared = shares(cx);
    let id = topics.find_or_add(&declare.topic)?;
    let topic = topics.get(id).ok_or(Error::NotFound)?;
    if topic.internal || topic.publisher.is_some_and(|publisher| publisher != from) {
        return Err(Error::AlreadyExists);
    }
    // The ring's write end is never shared between an app and another program: an app is not
    // given another program's ring, and another program is not left with an app's.
    let app = match cx.caller().principal {
        Principal::App { uid, .. } => Some(uid),
        _ => None,
    };
    let another = topic.ring.is_some() && topic.app != app;
    if another && topic.app.is_none() {
        let words = format!(
            "{} is another program's, and this one is an app",
            declare.topic
        );
        return cx.refuse(Error::Denied, &words);
    }
    // The same declaration again carries on in the ring that is there. That is a publisher
    // coming back, or one saying it twice. One that brings a ring carries on only if it is the
    // same memory: another ring is checked against the declaration like any, and refused,
    // `malformed`, if it is of another shape.
    let resumed = topic.ring.is_some()
        && !another
        && topic.declare == raw
        && offered.as_ref().is_none_or(|offered| {
            topic
                .ring
                .as_ref()
                .is_some_and(|ring| same_memory(offered, ring))
        });
    if !resumed {
        let offered = match offered.map(|fd| adopt(fd, &spec)).transpose() {
            Ok(ring) => ring,
            Err((error, words)) => {
                topics.remove_if_unused(id);
                return match words {
                    Some(words) => cx.refuse(error, &words),
                    None => Err(error),
                };
            }
        };
        if let Err(error) = topics.set_ring(id, &spec, offered) {
            topics.remove_if_unused(id);
            return Err(error);
        }
    }
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    // Named to watches only when it was not published a moment ago: one declared twice by its
    // publisher is not named twice.
    let new = topic.publisher.is_none();
    topic.declare.clear();
    topic.declare.extend_from_slice(raw);
    topic.publisher = Some(from);
    topic.app = app;
    topic.publisher_shared = shared;
    topic.epoch += 1;
    let ring = topic.ring.as_ref().ok_or(Error::Internal)?;
    let count = topic.subscriber_count();
    ring.set_subscribers(count);

    let opened = Opened {
        request_seq: cx.request_seq(),
        handle: id.0,
        shared_memory: shared,
        ring_bytes: ring.mapped_bytes() as u64,
        boot: crate::boot_id(),
    };
    if shared {
        cx.reply_with_fds(&opened, [io(ring.write_fd())?])?;
    } else {
        cx.reply(&opened)?;
    }
    // Subscribers that were here first: waiting for the topic, or left by a publisher that
    // went away.
    let sessions = cx.sessions();
    let mut sent_offboard_bell = false;
    for subscription in &topic.subscribers {
        if resumed {
            let state = TopicState {
                request_seq: 0,
                handle: id.0,
                status: TopicStatus::Live,
            };
            let _ = sessions.send(subscription.session, &state, Delivery::Must);
        } else {
            let _ = hand_ring(sessions, id, &topic.declare, ring, subscription);
        }
        let send_bell = if subscription.shared {
            true
        } else if !sent_offboard_bell && subscription.bell.is_some() {
            sent_offboard_bell = true;
            true
        } else {
            false
        };
        tell_publisher(sessions, from, shared, id, count, subscription, send_bell);
    }
    // Held, with nobody subscribed: what it is told of is its count.
    if topic.subscribers.is_empty() && topic.held > 0 {
        tell_count(sessions, from, id, count);
    }
    if shared {
        for (key, _, _) in &topic.wakers {
            tell_waker(sessions, from, topic, *key, true);
        }
    }
    topics.tell(id, |watcher, topic| watcher.declared(topic, sessions));
    if new {
        crate::names::announce(topics, sessions, id, true);
    }
    Ok(())
}

fn subscribe(
    topics: &mut Topics,
    cx: &mut Cx<'_>,
    subscribe: &Subscribe<'_>,
    bell: Option<(OwnedFd, OwnedFd)>,
    marks: Option<OwnedFd>,
) -> Result<(), Error> {
    // Another board's topic is subscribed to like any other, if something here carries
    // those across. It then waits, as a topic nobody has declared yet does.
    let remote = subscribe
        .topic
        .node
        .as_ref()
        .filter(|node| **node != topics.node);
    if remote.is_some() && !topics.carries_remote() {
        return Err(Error::Unsupported);
    }
    let from = cx.from();
    // A subscriber that cannot be handed the ring cannot be rung either. What carries its
    // samples to it is rung in its place.
    let bell = if shares(cx) {
        bell
    } else {
        topics.offboard_bell()
    };
    let id = topics.find_or_add_on(remote, &subscribe.topic.topic)?;
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    let had_offboard_bell = topic
        .subscribers
        .iter()
        .any(|subscription| !subscription.shared && subscription.bell.is_some());
    // Subscribing again replaces the subscription: a client that reconnected its doorbell.
    topic
        .subscribers
        .retain(|subscription| subscription.session != from);
    let sub_shared = shares(cx);
    topic.subscribers.push(Subscription {
        session: from,
        request_seq: cx.request_seq(),
        bell,
        marks,
        request: subscribe.request.to_vec(),
        max_held: subscribe.max_held,
        max_hold_ms: subscribe.max_hold_ms,
        shared: sub_shared,
        history: History {
            back_ms: subscribe.back_ms,
            count: subscribe.count,
            after: subscribe.after,
            after_n: subscribe.after_n,
            boot: subscribe.boot,
        },
    });
    topic.epoch += 1;
    let count = topic.subscriber_count();
    let subscription = topic.subscribers.last().ok_or(Error::Internal)?;
    let sessions = cx.sessions();
    let Some(ring) = &topic.ring else {
        sessions.send(
            from,
            &TopicState {
                request_seq: subscription.request_seq,
                handle: id.0,
                status: TopicStatus::Waiting,
            },
            Delivery::Must,
        )?;
        topics.tell(id, |watcher, topic| watcher.waiting(topic, from, sessions));
        return Ok(());
    };
    ring.set_subscribers(count);
    hand_ring(sessions, id, &topic.declare, ring, subscription)?;
    match topic.publisher {
        Some(publisher) => {
            let shared = topic.publisher_shared;
            let send_bell = sub_shared || !had_offboard_bell;
            tell_publisher(
                sessions,
                publisher,
                shared,
                id,
                count,
                subscription,
                send_bell,
            );
        }
        // The comm core publishes this one itself: there is no session, and nobody is gone.
        None if topic.internal => {}
        // Another node's topic, which what carries it across has now.
        None if topic.mirror_live => {}
        None => sessions.send(
            from,
            &TopicState {
                request_seq: 0,
                handle: id.0,
                status: TopicStatus::PublisherGone,
            },
            Delivery::Must,
        )?,
    }
    topics.tell(id, |watcher, topic| {
        watcher.subscribed(topic, from, sessions)
    });
    Ok(())
}

/// Ends `session`'s subscription to `id`.
fn leave(
    topics: &mut Topics,
    sessions: &mut Sessions,
    id: TopicId,
    session: SessionId,
) -> Result<(), Error> {
    let topic = topics.get_mut(id).ok_or(Error::NotFound)?;
    let removed = topic
        .subscribers
        .iter()
        .find(|subscription| subscription.session == session)
        .map(|subscription| (subscription.shared, subscription.bell.is_some()));
    let Some((was_shared, had_bell)) = removed else {
        return Err(Error::NotFound);
    };
    topic
        .subscribers
        .retain(|subscription| subscription.session != session);
    topic.epoch += 1;
    let count = topic.subscriber_count();
    if let Some(ring) = &topic.ring {
        ring.set_subscribers(count);
    }
    if let Some(publisher) = topic.publisher {
        if topic.publisher_shared {
            let drop_bell = if was_shared {
                Some(session.0)
            } else if had_bell
                && !topic
                    .subscribers
                    .iter()
                    .any(|subscription| !subscription.shared && subscription.bell.is_some())
            {
                Some(OFFBOARD_BELL_ID)
            } else {
                None
            };
            if let Some(subscriber) = drop_bell {
                let bell = Bell {
                    handle: id.0,
                    subscriber,
                    present: false,
                };
                let _ = sessions.send(publisher, &bell, Delivery::Must);
            }
        }
        let demand = Demand {
            handle: id.0,
            subscribers: count,
            request: Bytes(&[]),
        };
        let _ = sessions.send(publisher, &demand, Delivery::Must);
    }
    topics.tell(id, |watcher, topic| watcher.left(topic, session, sessions));
    topics.remove_if_unused(id);
    Ok(())
}

fn open(topics: &mut Topics, cx: &mut Cx<'_>, open: &Open) -> Result<(), Error> {
    if open
        .topic
        .node
        .as_ref()
        .is_some_and(|node| *node != topics.node)
    {
        return Err(Error::Unsupported);
    }
    let id = topics.find(&open.topic.topic).ok_or(Error::NotFound)?;
    let topic = topics.get(id).ok_or(Error::NotFound)?;
    let ring = topic.ring.as_ref().ok_or(Error::NotFound)?;
    let shared = shares(cx);
    let opened = Opened {
        request_seq: cx.request_seq(),
        handle: id.0,
        shared_memory: shared,
        ring_bytes: ring.mapped_bytes() as u64,
        boot: crate::boot_id(),
    };
    if open.write {
        // Only the topic's publisher has the write end, and only it can ask for it again.
        if topic.publisher != Some(cx.from()) {
            return Err(Error::Denied);
        }
        return if shared {
            cx.reply_with_fds(&opened, [io(ring.write_fd())?])
        } else {
            cx.reply(&opened)
        };
    }
    // A look without subscribing: the declaration and a read end, and no count, no doorbell.
    let from = cx.from();
    let sessions = cx.sessions();
    sessions.send_frame(
        from,
        kind::TOPIC_DECLARE,
        &topic.declare,
        [],
        Delivery::Must,
    )?;
    if shared {
        sessions.send_with_fds(from, &opened, [io(ring.read_fd())?], Delivery::Must)
    } else {
        sessions.send(from, &opened, Delivery::Must)
    }
}
