//! What the comm core has told this program about its topics.

use std::cell::Cell;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::rc::Rc;

use orion_connect::{ClientError, Cx, Handler, Incoming, OwnedFd};
use orion_msg_topics::{
    Bell as BellMessage, Declare, Demand, Opened, Sample, SampleBatch, TopicState, TopicStatus,
};
use orion_wire::{Decode, kind};
use shm_ring::{FieldId, Flags, SampleTime, Spec, Writer};
#[cfg(target_os = "linux")]
use shm_ring_doorbell::{Bell, Doorbell};

use crate::copy;
use crate::shared::from_ring;
use crate::{Back, Cursor};

use crate::mirror::{Mirror, RingReader};

/// A subscriber's doorbell, as its publisher holds it.
#[cfg(not(target_os = "linux"))]
pub(crate) enum Bell {}

#[cfg(not(target_os = "linux"))]
impl Bell {
    pub(crate) const fn ring(&mut self) {
        match *self {}
    }
}

pub(crate) struct PublisherState {
    /// The `seq` of the declaration, which its answer names.
    seq: u16,
    pub(crate) handle: u32,
    pub(crate) open: bool,
    /// The declaration as it was sent, to say it again after a reconnect.
    pub(crate) declaration: Vec<u8>,
    /// The ring's write end, kept so a comm core that restarts can be handed the ring back.
    pub(crate) ring: Option<OwnedFd>,
    /// The ring, when this program is on the board.
    pub(crate) writer: Option<Writer>,
    /// The writer was taken out, for a publisher that writes the ring some other way.
    pub(crate) taken: bool,
    /// The doorbells of the subscribers that have one, by subscriber.
    pub(crate) bells: Vec<(u32, Bell)>,
    /// How many subscribers the comm core last said there are.
    pub(crate) subscribers: u32,
    /// What the newest subscriber asked for.
    pub(crate) request: Vec<u8>,
    /// The topic's name, from the declaration.
    pub(crate) name: String,
    /// Withdrawn: not published to, and not declared again after a reconnect.
    pub(crate) withdrawn: bool,
    /// The `seq` of the withdrawal, until the comm core answers it.
    pub(crate) withdrawing: Option<u16>,
    /// The program still has its [`crate::Publisher`], which names its place here.
    pub(crate) held: bool,
}

impl PublisherState {
    /// Publishes no more, and lets go of everything that was open for it: the ring and the
    /// copy of it kept for a comm core that restarts, and the subscribers' doorbells.
    pub(crate) fn end(&mut self) {
        self.withdrawn = true;
        self.open = false;
        self.writer = None;
        self.ring = None;
        self.bells = Vec::new();
        self.subscribers = 0;
    }
}

/// Puts `value` in the first empty place, so that a program whose topics come and go for as
/// long as it runs needs no more places than it had at once. Where it is.
fn put<T>(places: &mut Vec<Option<T>>, value: T) -> usize {
    let at = places
        .iter()
        .position(Option::is_none)
        .unwrap_or(places.len());
    if at == places.len() {
        places.push(None);
    }
    places[at] = Some(value);
    at
}

/// What a subscription was made with, to make it again after a reconnect.
pub(crate) struct Asked {
    pub(crate) topic: String,
    pub(crate) request: Vec<u8>,
    pub(crate) max_held: u32,
    pub(crate) max_hold_ms: u32,
    pub(crate) marks: Option<OwnedFd>,
    pub(crate) back: Back,
}

pub(crate) struct SubscriberState {
    seq: u16,
    handle: Option<u32>,
    pub(crate) asked: Asked,
    pub(crate) status: TopicStatus,
    pub(crate) declaration: Vec<u8>,
    /// Which ring this subscriber reads, so one handed over again is known for the same.
    #[cfg(target_os = "linux")]
    ring: Option<(u64, u64)>,
    /// A ring that has arrived and the subscriber has not taken yet.
    pub(crate) arrived: Option<RingReader>,
    /// Off the board: this program's own ring, and the writer that arriving samples go to.
    mirror: Option<Mirror>,
    /// On the board, with a ring that was just moved back: what of its history to hand over.
    pub(crate) backfill: Option<orion_backfill::Backfill>,
    /// Where the subscriber is in the topic, and the boot of the board it is reading: kept by
    /// the subscriber as it reads.
    pub(crate) place: Place,
}

impl SubscriberState {
    pub(crate) const fn handle(&self) -> Option<u32> {
        self.handle
    }

    /// What to ask of history now: what was asked, carrying on from what was read since.
    pub(crate) fn back_now(&self) -> Back {
        let mut back = self.asked.back;
        let cursor = self.place.cursor;
        if back.asked() && cursor.is_some() {
            back.after = cursor;
        }
        back
    }
}

/// Where a subscriber is in a topic, and the boot of the board it reads.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Place {
    pub(crate) boot: u64,
    pub(crate) cursor: Option<Cursor>,
}

impl Place {
    /// The subscriber read a sample of `time`.
    pub(crate) fn saw(&mut self, time: SampleTime) {
        match &mut self.cursor {
            Some(cursor) if cursor.boot == self.boot && cursor.time == time => {
                cursor.n = cursor.n.saturating_add(1);
            }
            Some(cursor) if cursor.boot == self.boot && cursor.time > time => {}
            cursor => {
                *cursor = Some(Cursor {
                    time,
                    n: 1,
                    boot: self.boot,
                });
            }
        }
    }
}

/// What tells one shared memory file from another.
#[cfg(target_os = "linux")]
fn identity(fd: &OwnedFd) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::File::from(fd.try_clone().ok()?).metadata().ok()?;
    Some((meta.dev(), meta.ino()))
}

pub(crate) type RestoreWatches =
    Box<dyn Fn(&crate::Topics) -> Result<(), orion_connect::ClientError>>;

#[derive(Default)]
pub(crate) struct State {
    publishers: Vec<Option<PublisherState>>,
    subscribers: Vec<Option<SubscriberState>>,
    /// O(1) mapping from broker topic handle to subscriber slot indices with active mirrors.
    mirror_by_handle: HashMap<u32, Vec<usize>, BuildHasherDefault<HandleHash>>,
    /// The `seq` of the last request answered with a `TopicState`: a watch's answer.
    pub(crate) answered: u16,
    /// The session's watches, once it has one: kept as `Any`, so that a program that never
    /// watches links none of their code.
    pub(crate) watches: Option<std::rc::Rc<dyn std::any::Any>>,
    /// Restores active prefix watches on `Topics::restore`, installed on the first watch.
    pub(crate) restore_watches: Option<RestoreWatches>,
    /// The declaration that came just before the ring it describes.
    declaration: Vec<u8>,
    /// What this program sleeps on: one doorbell for every topic it subscribes to.
    #[cfg(target_os = "linux")]
    pub(crate) doorbell: Option<Doorbell>,
    /// Monotonic counter bumped whenever any subscriber receives a new `arrived` ring reader,
    /// allowing `Subscriber::refresh()` to skip `RefCell::borrow_mut` on the hot `next()`/`pending()` path.
    pub(crate) arrived_gen: Rc<Cell<u64>>,
}

impl State {
    pub(crate) fn add_publisher(&mut self, seq: u16, name: String, declaration: Vec<u8>) -> usize {
        let publisher = PublisherState {
            name,
            withdrawn: false,
            withdrawing: None,
            held: true,
            seq,
            handle: 0,
            open: false,
            declaration,
            ring: None,
            taken: false,
            writer: None,
            bells: Vec::new(),
            subscribers: 0,
            request: Vec::new(),
        };
        put(&mut self.publishers, publisher)
    }

    /// The program dropped the publisher at `index`. Its topic stays as it is; one that is
    /// withdrawn has no more use for its place.
    pub(crate) fn let_go(&mut self, index: usize) {
        if let Some(publisher) = self.publishers[index].as_mut() {
            publisher.held = false;
        }
        self.forget_ended(index);
    }

    /// Empties the place of a publisher that is withdrawn, if nothing names it any more.
    pub(crate) fn forget_ended(&mut self, index: usize) {
        if self.publishers[index]
            .as_ref()
            .is_some_and(|publisher| publisher.withdrawn && !publisher.held)
        {
            self.publishers[index] = None;
        }
    }

    pub(crate) fn drop_publisher(&mut self, index: usize) {
        self.publishers[index] = None;
    }

    pub(crate) fn publisher_open(&self, index: usize) -> bool {
        self.publishers[index]
            .as_ref()
            .is_some_and(|publisher| publisher.open)
    }

    pub(crate) fn publisher(&self, index: usize) -> &PublisherState {
        self.publishers[index]
            .as_ref()
            .unwrap_or_else(|| unreachable!("a publisher outlives its handle"))
    }

    pub(crate) fn publisher_mut(&mut self, index: usize) -> &mut PublisherState {
        self.publishers[index]
            .as_mut()
            .unwrap_or_else(|| unreachable!("a publisher outlives its handle"))
    }

    pub(crate) fn add_subscriber(&mut self, seq: u16, asked: Asked) -> usize {
        let subscriber = SubscriberState {
            seq,
            handle: None,
            asked,
            status: TopicStatus::Waiting,
            declaration: Vec::new(),
            #[cfg(target_os = "linux")]
            ring: None,
            arrived: None,
            mirror: None,
            backfill: None,
            place: Place::default(),
        };
        put(&mut self.subscribers, subscriber)
    }

    /// The publisher of `name` that has not been withdrawn, by index.
    pub(crate) fn publisher_named(&self, name: &str) -> Option<usize> {
        self.publishers.iter().position(|publisher| {
            publisher
                .as_ref()
                .is_some_and(|publisher| !publisher.withdrawn && publisher.name == name)
        })
    }

    /// Every publisher there is, but those withdrawn: its index, its declaration and its
    /// ring's write end.
    pub(crate) fn publishers_to_restore(&self) -> Vec<(usize, Vec<u8>, Option<OwnedFd>)> {
        self.publishers
            .iter()
            .enumerate()
            .filter_map(|(index, publisher)| {
                let publisher = publisher
                    .as_ref()
                    .filter(|publisher| !publisher.withdrawn)?;
                let ring = publisher.ring.as_ref().and_then(copy);
                Some((index, publisher.declaration.clone(), ring))
            })
            .collect()
    }

    /// Marks a publisher as declared again under `seq`, waiting for its answer.
    pub(crate) fn redeclared(&mut self, index: usize, seq: u16) {
        if let Some(publisher) = self.publishers[index].as_mut() {
            publisher.seq = seq;
            publisher.open = false;
            publisher.bells.clear();
            publisher.subscribers = 0;
        }
    }

    /// Every subscriber there is, by index.
    pub(crate) fn subscribers_to_restore(&self) -> Vec<usize> {
        self.subscribers
            .iter()
            .enumerate()
            .filter_map(|(index, subscriber)| subscriber.as_ref().map(|_| index))
            .collect()
    }

    /// Clears all per-session handles and transient state before `Topics::restore` begins,
    /// so a partial restore failure cannot leave stale pre-reconnect handles active.
    pub(crate) fn reset_for_restore(&mut self) {
        self.declaration.clear();
        self.answered = 0;
        for publisher in self.publishers.iter_mut().flatten() {
            if !publisher.withdrawn {
                publisher.open = false;
                publisher.bells.clear();
                publisher.subscribers = 0;
            }
        }
        for subscriber in self.subscribers.iter_mut().flatten() {
            subscriber.handle = None;
            subscriber.status = TopicStatus::Waiting;
        }
        self.mirror_by_handle.clear();
    }

    fn rebuild_mirror_index(&mut self) {
        self.mirror_by_handle.clear();
        for (idx, subscriber) in self.subscribers.iter().enumerate() {
            if let Some(sub) = subscriber
                && sub.mirror.is_some()
                && let Some(handle) = sub.handle
            {
                self.mirror_by_handle.entry(handle).or_default().push(idx);
            }
        }
    }

    /// Marks a subscriber as subscribed again under `seq`, waiting for its answer.
    pub(crate) fn resubscribed(&mut self, index: usize, seq: u16) {
        if let Some(subscriber) = self.subscribers[index].as_mut() {
            subscriber.seq = seq;
            subscriber.handle = None;
        }
        self.rebuild_mirror_index();
    }

    /// Forgets a subscriber, and says which topic to unsubscribe from: its handle, if no other
    /// subscriber of this session has it. The comm core keeps one subscription a session.
    pub(crate) fn drop_subscriber(&mut self, index: usize) -> Option<u32> {
        let handle = self.subscribers[index].take()?.handle?;
        self.rebuild_mirror_index();
        let held = self
            .subscribers
            .iter()
            .flatten()
            .any(|other| other.handle == Some(handle));
        (!held).then_some(handle)
    }

    pub(crate) fn subscriber_answered(&self, index: usize) -> bool {
        self.subscribers[index]
            .as_ref()
            .is_some_and(|subscriber| subscriber.handle.is_some())
    }

    pub(crate) fn subscriber(&self, index: usize) -> &SubscriberState {
        self.subscribers[index]
            .as_ref()
            .unwrap_or_else(|| unreachable!("a subscriber outlives its handle"))
    }

    pub(crate) fn subscriber_mut(&mut self, index: usize) -> &mut SubscriberState {
        self.subscribers[index]
            .as_mut()
            .unwrap_or_else(|| unreachable!("a subscriber outlives its handle"))
    }

    fn publisher_of(&mut self, handle: u32) -> Option<&mut PublisherState> {
        self.publishers
            .iter_mut()
            .flatten()
            .find(|publisher| publisher.open && publisher.handle == handle)
    }

    /// A topic this session already publishes, declared again: the comm core takes it as the
    /// same publisher, and from now on tells the one at `at` alone what it tells a publisher
    /// (its subscribers' and wakers' doorbells, their count). An earlier publisher still open
    /// on the topic is done, as if withdrawn: kept, it would hold the doorbells, and the new
    /// one would publish waking nobody.
    fn replace_earlier(&mut self, at: usize, handle: u32) {
        for index in 0..self.publishers.len() {
            if let Some(publisher) = &mut self.publishers[index]
                && index != at
                && publisher.open
                && !publisher.withdrawn
                && publisher.handle == handle
            {
                publisher.end();
                self.forget_ended(index);
            }
        }
    }

    fn opened(&mut self, opened: &Opened, cx: &mut Cx<'_>) -> Result<(), ClientError> {
        let level = cx.level();
        // A ring comes with the answer only on the board's own socket.
        let fd = cx.take_fd(0).filter(|_| opened.shared_memory);
        let answered = self.publishers.iter().position(|publisher| {
            publisher.as_ref().is_some_and(|publisher| {
                !publisher.withdrawn && publisher.seq == opened.request_seq
            })
        });
        if let Some(at) = answered {
            self.replace_earlier(at, opened.handle);
        }
        if let Some(publisher) = self
            .publishers
            .iter_mut()
            .flatten()
            // A withdrawn publisher's `seq` may be a new request's after a reconnect.
            .find(|publisher| !publisher.withdrawn && publisher.seq == opened.request_seq)
        {
            publisher.handle = opened.handle;
            publisher.open = true;
            publisher.bells.clear();
            publisher.writer = None;
            #[cfg(target_os = "linux")]
            if let Some(fd) = fd {
                publisher.ring = copy(&fd);
                // A publisher that writes the ring itself already has its writer, on this
                // same memory if the comm core took the ring back.
                if !publisher.taken {
                    publisher.writer = Some(
                        Writer::attach(fd)
                            .map_err(|error| from_ring("a publisher's ring", level, error))?,
                    );
                }
            }
            #[cfg(not(target_os = "linux"))]
            let _ = fd;
            return Ok(());
        }
        let declaration = self.declaration.clone();
        // The broker keeps one subscription per session per topic (replacing `request_seq` if
        // the session subscribed more than once), so match every subscriber handle for that
        // topic and give each its own reader/mirror.
        let matched_topic = self
            .subscribers
            .iter()
            .flatten()
            .find(|subscriber| {
                subscriber.seq == opened.request_seq || subscriber.handle == Some(opened.handle)
            })
            .map(|subscriber| subscriber.asked.topic.clone());
        let Some(matched_topic) = matched_topic else {
            return Ok(());
        };
        #[cfg(target_os = "linux")]
        if let Some(fd) = fd {
            let which = identity(&fd);
            for subscriber in self.subscribers.iter_mut().flatten() {
                let same = subscriber.seq == opened.request_seq
                    || subscriber.handle == Some(opened.handle)
                    || subscriber.asked.topic == matched_topic;
                if !same {
                    continue;
                }
                // Answered before, without this ring: it asked before the topic was declared,
                // or before this publisher came. The comm core counted it to the publisher as it
                // sent the ring, so all the ring holds was published for it, whenever this
                // session takes the ring in.
                let asked_first = subscriber.handle.is_some();
                subscriber.handle = Some(opened.handle);
                subscriber.status = TopicStatus::Live;
                subscriber.declaration.clone_from(&declaration);
                subscriber.place.boot = opened.boot;
                subscriber.mirror = None;
                // The same ring again, after the comm core came back: the reader the subscriber
                // has is still on it, where it was. A new one would start at the newest sample
                // and pass over what was published meanwhile.
                if which.is_none() || which != subscriber.ring {
                    let Some(ring_fd) = copy(&fd) else {
                        continue;
                    };
                    subscriber.ring = which;
                    let attached = if asked_first {
                        shm_ring::Reader::attach_from_start(ring_fd)
                    } else {
                        shm_ring::Reader::attach(ring_fd)
                    };
                    let mut reader =
                        attached.map_err(|error| from_ring("a subscriber's ring", level, error))?;
                    // History is the ring's own, picked and marked by the same rule the comm core
                    // uses for a subscriber across the network (`orion-backfill`). Nothing waits
                    // to be sent here, so no byte budget applies. One that asked first reads the
                    // ring from its start: nothing in it is from before.
                    let back = subscriber.back_now();
                    subscriber.backfill = None;
                    if back.asked() && !asked_first {
                        subscriber.backfill = orion_backfill::plan(
                            &mut reader,
                            &back.ask(),
                            opened.boot,
                            SampleTime::now(),
                            usize::MAX,
                        );
                    }
                    subscriber.arrived = Some(reader);
                    self.arrived_gen.set(self.arrived_gen.get().wrapping_add(1));
                }
            }
            self.rebuild_mirror_index();
            return Ok(());
        }
        #[cfg(not(target_os = "linux"))]
        let _ = fd;
        // No ring can be shared with this program: each subscriber handle keeps a mirror ring
        // of its own, shaped by the declaration, for the samples that arrive as messages.
        let declare =
            Declare::decode(&declaration).map_err(|_| ClientError::Protocol("a declaration"))?;
        let spec = Spec {
            fields: declare.fields.len() as u32,
            history: declare.history,
            max_payload: declare.max_payload,
            expiry_ms: declare.expiry_ms,
        };
        for subscriber in self.subscribers.iter_mut().flatten() {
            let same = subscriber.seq == opened.request_seq
                || subscriber.handle == Some(opened.handle)
                || subscriber.asked.topic == matched_topic;
            if !same {
                continue;
            }
            subscriber.handle = Some(opened.handle);
            subscriber.status = TopicStatus::Live;
            subscriber.declaration.clone_from(&declaration);
            subscriber.place.boot = opened.boot;
            let (mirror, reader) = Mirror::create(&spec)
                .map_err(|error| from_ring("a subscriber's ring of its own", level, error))?;
            subscriber.arrived = Some(reader);
            self.arrived_gen.set(self.arrived_gen.get().wrapping_add(1));
            subscriber.mirror = Some(mirror);
        }
        self.rebuild_mirror_index();
        Ok(())
    }

    fn sample(
        &mut self,
        handle: u32,
        field: u16,
        time: shm_ring::SampleTime,
        flags: u8,
        payload: &[u8],
    ) {
        let Some(indices) = self.mirror_by_handle.get(&handle) else {
            return;
        };
        for &idx in indices {
            if let Some(Some(subscriber)) = self.subscribers.get_mut(idx)
                && let Some(mirror) = &mut subscriber.mirror
            {
                // One that does not fit the declaration is dropped: the comm core checked it.
                let _ = mirror
                    .writer
                    .publish(FieldId(field), time, Flags(flags), payload);
            }
        }
    }
}

impl Handler for State {
    fn kinds(&self) -> &'static [u8] {
        &[
            kind::TOPIC_OPENED,
            kind::TOPIC_DECLARE,
            kind::TOPIC_STATE,
            kind::TOPIC_BELL,
            kind::TOPIC_DEMAND,
            kind::TOPIC_SAMPLE,
            kind::TOPIC_SAMPLE_BATCH,
        ]
    }

    fn handle(&mut self, frame: &Incoming<'_>, cx: &mut Cx<'_>) -> Result<(), ClientError> {
        match frame.kind() {
            kind::TOPIC_DECLARE => {
                self.declaration.clear();
                self.declaration.extend_from_slice(frame.payload());
            }
            kind::TOPIC_OPENED => self.opened(&frame.body()?, cx)?,
            kind::TOPIC_STATE => {
                let state: TopicState = frame.body()?;
                self.answered = state.request_seq;
                // The answer to a withdrawal.
                if state.request_seq != 0
                    && let Some(publisher) = self
                        .publishers
                        .iter_mut()
                        .flatten()
                        .find(|publisher| publisher.withdrawing == Some(state.request_seq))
                {
                    publisher.withdrawing = None;
                    return Ok(());
                }
                // News of the topic is for every subscriber of it this session has: the comm
                // core keeps one subscription a session, however often it subscribed.
                let mut handle_changed = false;
                for subscriber in self.subscribers.iter_mut().flatten() {
                    let this = if state.request_seq == 0 {
                        subscriber.handle == Some(state.handle)
                    } else {
                        subscriber.seq == state.request_seq
                    };
                    if this {
                        if subscriber.handle != Some(state.handle) && subscriber.mirror.is_some() {
                            handle_changed = true;
                        }
                        subscriber.handle = Some(state.handle);
                        subscriber.status = state.status;
                    }
                }
                if handle_changed {
                    self.rebuild_mirror_index();
                }
            }
            kind::TOPIC_BELL => {
                let bell: BellMessage = frame.body()?;
                let fds = (cx.take_fd(0), cx.take_fd(1));
                if let Some(publisher) = self.publisher_of(bell.handle) {
                    publisher
                        .bells
                        .retain(|(subscriber, _)| *subscriber != bell.subscriber);
                    #[cfg(target_os = "linux")]
                    if bell.present
                        && let (Some(eventfd), Some(page)) = fds
                        && let Ok(attached) = Bell::attach(eventfd, page)
                    {
                        publisher.bells.push((bell.subscriber, attached));
                    }
                }
                #[cfg(not(target_os = "linux"))]
                let _ = fds;
            }
            kind::TOPIC_DEMAND => {
                let demand: Demand<'_> = frame.body()?;
                if let Some(publisher) = self.publisher_of(demand.handle) {
                    publisher.subscribers = demand.subscribers;
                    if !demand.request.0.is_empty() || demand.subscribers == 0 {
                        publisher.request.clear();
                        publisher.request.extend_from_slice(demand.request.0);
                    }
                }
            }
            kind::TOPIC_SAMPLE => {
                let sample: Sample<'_> = frame.body()?;
                self.sample(
                    sample.handle,
                    sample.field,
                    sample.time,
                    sample.flags.0,
                    sample.payload.0,
                );
            }
            _ => {
                let batch: SampleBatch<'_> = frame.body()?;
                let Some(indices) = self.mirror_by_handle.get(&batch.handle) else {
                    return Ok(());
                };
                for &idx in indices {
                    if let Some(Some(subscriber)) = self.subscribers.get_mut(idx)
                        && let Some(mirror) = &mut subscriber.mirror
                    {
                        for sample in batch.samples.iter().flatten() {
                            let _ = mirror.writer.publish(
                                FieldId(sample.field),
                                sample.time,
                                Flags(sample.flags.0),
                                sample.payload.0,
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// The hash of a topic handle, for [`State`]'s mirror index: one multiply. Handles are the comm
/// core's, not a peer's choosing, so no seed is needed against chosen collisions, and none is
/// taken: std's seeded hasher would bring the system's random source into every program that
/// links the client, the C library among them.
#[derive(Default)]
struct HandleHash(u64);

impl Hasher for HandleHash {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }

    fn write_u32(&mut self, handle: u32) {
        // Fibonacci hashing: the high bits, which the table's control bytes use, are mixed.
        self.0 = (u64::from(handle) ^ self.0).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}
