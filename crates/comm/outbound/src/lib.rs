//! Samples for subscribers that cannot map the ring.
//!
//! On the board a subscriber reads a topic's ring. A program on another board, or a browser,
//! cannot: it subscribes like anyone else, is told `shared_memory: false`, and is sent each
//! sample as a message. This is what sends them. For every such subscription it keeps a
//! reader on the topic's ring, inside the comm core, and turns what it reads into `Sample`
//! frames for that session. So there is still one model: the publisher writes a ring and
//! knows nothing of who reads it.
//!
//! A connection is slower than memory, and a subscriber may be slower still. The rules:
//!
//! - **Each subscriber has its own byte limit.** A sample is sent only if what already waits
//!   to be sent to that session, plus the sample, is under the limit. Otherwise it is
//!   dropped for that subscriber and counted.
//! - **After a drop, skip forward to the next independent sample.** A publisher marks a
//!   sample "others depend on this one": a key frame. Once a subscriber has lost a sample of
//!   a field that uses the mark, what follows is of no use to it until the next marked
//!   sample, and is not sent. A field that never uses the mark has only independent samples,
//!   and the next one is sent.
//! - **A slow reader hurts nobody else.** Nothing here waits. The publisher is never held
//!   up, the ring is never held, and the other subscribers are sent everything they have
//!   room for. A subscriber that falls so far behind that the ring overwrites what it had
//!   not been sent has lost those samples, like any reader.
//!
//! Nothing is polled. The publisher rings one doorbell for all such subscribers, as it would
//! ring a subscriber's own, and only when this is asleep.
//!
//! A topic declared with `on_subscribe: Latest` gives a subscriber that starts being carried
//! the newest sample of each field first, unless it has expired, each with its own time. One
//! that was carried already, and is carried again because the publisher came back, is not
//! sent them again.
//!
//! **History.** A subscriber may ask for what was published before it subscribed: samples
//! no older than `back_ms`, at most `count` of each field, after a cursor (`after`, less the
//! first `after_n` at exactly that time). It is sent what the ring still keeps of that, in
//! the order it was published, each marked `HISTORY`, and then what is published from then
//! on: one reader reads both, so nothing is lost or sent twice at the seam. What it is sent
//! from history fits what may wait for it: past that, the oldest are left out. The first one
//! is marked `TRUNCATED` when something asked for may be missing: the ring no longer kept
//! it, it was left out for room, or the cursor is from another boot of the board, when it is
//! sent as if it had no cursor. A topic asked for history does not also send its newest
//! first.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]
#![cfg(target_os = "linux")]

use std::cell::RefCell;
use std::os::fd::AsFd;
use std::rc::Rc;
use std::time::Duration;

use orion_backfill::{Backfill, Mark, plan};
use orion_broker::{Broker, Topic, TopicId, TopicWatch, Topics};
use orion_config::{ConfigError, Source};
use orion_msg_topics::{Declare, OnSubscribe, Sample, SampleFlags};
use orion_server::{Comm, Delivery, Error, SessionId, Sessions};
use orion_wire::{Decode, kind};
use shm_ring::{FieldId, Flags, Next, Reader, SampleTime};
use shm_ring_doorbell::Doorbell;
use tokio::io::Interest;
use tokio::net::UnixDatagram;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::warn;

/// What a subscriber's connection is allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutboundLimits {
    /// `outbound.max_bytes`: the most bytes that may wait to be sent to one subscriber. A
    /// sample that would take it over is dropped for that subscriber.
    pub max_bytes: usize,
    /// How many samples one subscription is sent before the next one has its turn.
    pub turn: usize,
}

impl Default for OutboundLimits {
    fn default() -> Self {
        Self {
            max_bytes: 128 * 1024,
            turn: 256,
        }
    }
}

impl OutboundLimits {
    /// Takes the limits out of `source`.
    ///
    /// # Errors
    ///
    /// A value that doesn't parse.
    pub fn from_source(source: &mut Source) -> Result<Self, ConfigError> {
        let default = Self::default();
        Ok(Self {
            max_bytes: source.get("outbound.max_bytes", default.max_bytes)?,
            ..default
        })
    }
}

/// What has been counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Samples sent.
    pub sent: u64,
    /// Samples not sent because the subscriber had no room, or because they depended on one
    /// that was not sent.
    pub dropped: u64,
    /// Samples the ring overwrote before they could be looked at.
    pub overrun: u64,
}

/// One live subscriber attached to a topic's shared [`TopicFeed`].
struct LiveSub {
    session: SessionId,
    /// Which fields use the "others depend on this one" mark, and which of those are being
    /// skipped until their next marked sample. One bit a field, for the first 64.
    keyed: u64,
    skipping: u64,
    /// Outbox byte count when this subscriber last rejected a sample for lack of room.
    /// While `sessions.pending(session) >= at`, the socket has not drained yet, so we skip
    /// framing/copying for this subscriber in O(1) without touching its outbox.
    blocked_at: Option<usize>,
    /// Scratch per-turn state (avoids allocating a temporary vec on every `turn`).
    start_pending: usize,
    queued_this_turn: usize,
}

/// Shared live SHM reader for all non-backfilling subscribers of one topic, so fanout to N
/// off-board subscribers copies each sample out of shared memory and encodes its header once.
struct TopicFeed {
    topic: TopicId,
    reader: Reader,
    subscribers: Vec<LiveSub>,
}

/// One history-backfilling subscription with its own rewound ring reader so the history-to-live
/// seam never loses or duplicates samples.
struct Carried {
    topic: TopicId,
    session: SessionId,
    reader: Reader,
    keyed: u64,
    skipping: u64,
    blocked_at: Option<usize>,
    backfill: Option<Backfill>,
}

struct State {
    limits: OutboundLimits,
    feeds: Vec<TopicFeed>,
    backfill: Vec<Carried>,
    counters: Counters,
}

/// The outbound part of a comm core. Dropping it stops it.
pub struct Outbound {
    state: Rc<RefCell<State>>,
    task: JoinHandle<()>,
}

impl std::fmt::Debug for Outbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Outbound({} subscriptions)", self.subscriptions())
    }
}

impl Drop for Outbound {
    fn drop(&mut self) {
        self.task.abort();
    }
}

const fn bit(field: u16) -> u64 {
    if field < 64 { 1 << field } else { 0 }
}

/// Told by the broker the moment a subscription is made or a topic changes hands. A reader
/// sees what is published after it is made, so it has to be made then and not later.
struct Watching {
    state: Rc<RefCell<State>>,
    wake: Rc<Notify>,
}

impl TopicWatch for Watching {
    fn declared(&mut self, topic: &Topic, sessions: &mut Sessions) {
        // A new ring, or a publisher that is back: every subscriber without a ring reads
        // the ring there is now.
        let mut state = self.state.borrow_mut();
        let mut before: Vec<SessionId> = state
            .backfill
            .iter()
            .filter(|carried| carried.topic == topic.id)
            .map(|carried| carried.session)
            .collect();
        if let Some(feed) = state.feeds.iter().find(|feed| feed.topic == topic.id) {
            before.extend(feed.subscribers.iter().map(|sub| sub.session));
        }
        state.feeds.retain(|feed| feed.topic != topic.id);
        state.backfill.retain(|carried| carried.topic != topic.id);
        let mut added = false;
        for subscription in topic.subscribers.iter().filter(|sub| !sub.shared) {
            let first = !before.contains(&subscription.session);
            state.carry(topic, subscription.session, first, sessions);
            added = true;
        }
        if added {
            self.wake.notify_one();
        }
    }

    fn subscribed(&mut self, topic: &Topic, session: SessionId, sessions: &mut Sessions) {
        let mut state = self.state.borrow_mut();
        state.remove_subscription(topic.id, session);
        let without_ring = topic
            .subscribers
            .iter()
            .any(|subscription| subscription.session == session && !subscription.shared);
        if without_ring {
            state.carry(topic, session, true, sessions);
            self.wake.notify_one();
        }
    }

    fn left(&mut self, topic: &Topic, session: SessionId, _sessions: &mut Sessions) {
        self.state
            .borrow_mut()
            .remove_subscription(topic.id, session);
    }
}

impl State {
    fn is_empty(&self) -> bool {
        self.feeds.is_empty() && self.backfill.is_empty()
    }

    fn subscriptions(&self) -> usize {
        self.feeds
            .iter()
            .map(|feed| feed.subscribers.len())
            .sum::<usize>()
            + self.backfill.len()
    }

    fn remove_subscription(&mut self, topic: TopicId, session: SessionId) {
        self.backfill
            .retain(|carried| !(carried.topic == topic && carried.session == session));
        if let Some(pos) = self.feeds.iter().position(|feed| feed.topic == topic) {
            self.feeds[pos]
                .subscribers
                .retain(|sub| sub.session != session);
            if self.feeds[pos].subscribers.is_empty() {
                self.feeds.swap_remove(pos);
            }
        }
    }

    fn send_latest(
        &mut self,
        topic: &Topic,
        session: SessionId,
        reader: &mut Reader,
        sessions: &mut Sessions,
    ) {
        let Ok(declare) = Declare::decode(&topic.declare) else {
            return;
        };
        if declare.on_subscribe != OnSubscribe::Latest {
            return;
        }
        let now = SampleTime::now();
        let expiry_ns = u64::from(declare.expiry_ms) * 1_000_000;
        for field in 0..declare.fields.len() {
            let Ok(field) = u16::try_from(field) else {
                break;
            };
            let Some(sample) = reader.latest(FieldId(field)) else {
                continue;
            };
            if expiry_ns != 0 && now.saturating_since(sample.time) > expiry_ns {
                continue;
            }
            let room =
                sessions.pending(session) + sample.payload.len() + 32 <= self.limits.max_bytes;
            if room && send(sessions, session, topic.id, &sample, 0) == Ok(()) {
                self.counters.sent += 1;
            } else {
                self.counters.dropped += 1;
            }
        }
    }

    /// Starts reading `topic`'s ring for `session`. `first` if it was not carried before:
    /// then a topic that asks for it sends the newest of each field first.
    fn carry(&mut self, topic: &Topic, session: SessionId, first: bool, sessions: &mut Sessions) {
        let history = topic
            .subscribers
            .iter()
            .find(|subscription| subscription.session == session)
            .map(|subscription| subscription.history)
            .unwrap_or_default();
        if first && history.asked() {
            let reader = topic
                .ring
                .as_ref()
                .and_then(|ring| ring.read_fd().ok())
                .and_then(|fd| Reader::attach(fd).ok());
            let Some(mut reader) = reader else {
                warn!("topic {} cannot be read for a subscriber", topic.name);
                return;
            };
            let room = self
                .limits
                .max_bytes
                .saturating_sub(sessions.pending(session));
            let backfill = plan(
                &mut reader,
                &history,
                orion_broker::boot_id(),
                SampleTime::now(),
                room,
            );
            if backfill.is_some() {
                self.backfill.push(Carried {
                    topic: topic.id,
                    session,
                    reader,
                    keyed: 0,
                    skipping: 0,
                    blocked_at: None,
                    backfill,
                });
                return;
            }
            // No history matched: join the topic's shared live feed (or seed it with `reader`).
            if let Some(pos) = self.feeds.iter().position(|feed| feed.topic == topic.id) {
                if self.feeds[pos].reader.pending() > 0 {
                    let (limits, counters) = (self.limits, &mut self.counters);
                    let _ = drain_feed(&mut self.feeds[pos], sessions, limits, counters, true);
                }
                self.feeds[pos].subscribers.push(LiveSub {
                    session,
                    keyed: 0,
                    skipping: 0,
                    blocked_at: None,
                    start_pending: 0,
                    queued_this_turn: 0,
                });
            } else {
                self.feeds.push(TopicFeed {
                    topic: topic.id,
                    reader,
                    subscribers: vec![LiveSub {
                        session,
                        keyed: 0,
                        skipping: 0,
                        blocked_at: None,
                        start_pending: 0,
                        queued_this_turn: 0,
                    }],
                });
            }
            return;
        }

        // Normal live subscription: share one `Reader` per topic across all live subscribers.
        if let Some(pos) = self.feeds.iter().position(|feed| feed.topic == topic.id) {
            if self.feeds[pos].reader.pending() > 0 {
                let (limits, counters) = (self.limits, &mut self.counters);
                let _ = drain_feed(&mut self.feeds[pos], sessions, limits, counters, true);
            }
            if first {
                // Temporarily swap out the reader to satisfy `send_latest` borrowing `self`.
                let mut feed = self.feeds.swap_remove(pos);
                self.send_latest(topic, session, &mut feed.reader, sessions);
                feed.subscribers.push(LiveSub {
                    session,
                    keyed: 0,
                    skipping: 0,
                    blocked_at: None,
                    start_pending: 0,
                    queued_this_turn: 0,
                });
                self.feeds.push(feed);
            } else {
                self.feeds[pos].subscribers.push(LiveSub {
                    session,
                    keyed: 0,
                    skipping: 0,
                    blocked_at: None,
                    start_pending: 0,
                    queued_this_turn: 0,
                });
            }
            return;
        }

        let reader = topic
            .ring
            .as_ref()
            .and_then(|ring| ring.read_fd().ok())
            .and_then(|fd| Reader::attach(fd).ok());
        let Some(mut reader) = reader else {
            warn!("topic {} cannot be read for a subscriber", topic.name);
            return;
        };
        if first {
            self.send_latest(topic, session, &mut reader, sessions);
        }
        self.feeds.push(TopicFeed {
            topic: topic.id,
            reader,
            subscribers: vec![LiveSub {
                session,
                keyed: 0,
                skipping: 0,
                blocked_at: None,
                start_pending: 0,
                queued_this_turn: 0,
            }],
        });
    }

    /// Cheap check (one atomic load per topic) of whether any unblocked subscriber has unread
    /// samples waiting in its ring, used after `doorbell.arm()` before sleeping.
    fn has_work(&self, sessions: &Sessions) -> bool {
        for feed in &self.feeds {
            if feed.reader.pending() > 0
                && feed.subscribers.iter().any(|sub| {
                    sub.blocked_at
                        .is_none_or(|at| sessions.pending(sub.session) < at)
                })
            {
                return true;
            }
        }
        for carried in &self.backfill {
            if carried.reader.pending() > 0
                && carried
                    .blocked_at
                    .is_none_or(|at| sessions.pending(carried.session) < at)
            {
                return true;
            }
        }
        false
    }

    /// Sends every carried subscription what it has room for. Returns whether any unblocked
    /// subscription still has deliverable work waiting after yielding to let writers drain.
    #[inline(never)]
    fn turn(&mut self, sessions: &mut Sessions, sweep_full: bool) -> bool {
        let mut made_progress = false;
        if sweep_full {
            // A session that ended is the broker's to tell of. Sweep as a backstop.
            for feed in &mut self.feeds {
                feed.subscribers
                    .retain(|sub| sessions.get(sub.session).is_some());
            }
            self.feeds.retain(|feed| !feed.subscribers.is_empty());
            self.backfill
                .retain(|carried| sessions.get(carried.session).is_some());
        }
        let (limits, counters) = (self.limits, &mut self.counters);
        for feed in &mut self.feeds {
            if drain_feed(feed, sessions, limits, counters, sweep_full) {
                made_progress = true;
            }
        }
        let yield_mark = limits.max_bytes.saturating_sub(limits.max_bytes / 4);
        for carried in &mut self.backfill {
            if !sweep_full && carried.reader.pending() == 0 {
                continue;
            }
            let start_pending = sessions.pending(carried.session);
            if let Some(at) = carried.blocked_at {
                if start_pending < at {
                    carried.blocked_at = None;
                } else if !sweep_full {
                    continue;
                }
            }
            let mut steps = 0_usize;
            let mut queued_this_turn = 0_usize;
            while steps < limits.turn {
                if queued_this_turn > 0
                    && start_pending < yield_mark
                    && sessions.pending(carried.session) >= yield_mark
                {
                    made_progress = true;
                    break;
                }
                let sample = match carried.reader.next() {
                    Next::Empty => break,
                    Next::Skipped(lost) => {
                        counters.overrun += lost;
                        carried.skipping = carried.keyed;
                        steps += 1;
                        continue;
                    }
                    Next::Sample(sample) => sample,
                };
                steps += 1;
                let mut marks = 0;
                if let Some(backfill) = &mut carried.backfill {
                    match backfill.mark(sample.seq) {
                        Mark::Pass => continue,
                        Mark::History(history) => marks = history,
                        Mark::Live => carried.backfill = None,
                    }
                }
                let field = bit(sample.field.0);
                let key = sample.flags.has(Flags::OTHERS_DEPEND);
                if key {
                    carried.keyed |= field;
                }
                if carried.skipping & field != 0 && !key {
                    counters.dropped += 1;
                    continue;
                }
                let now_pending = sessions.pending(carried.session);
                let needed = sample.payload.len() + 32;
                let room = now_pending + needed <= limits.max_bytes;
                let sent = room
                    && send(sessions, carried.session, carried.topic, &sample, marks) == Ok(());
                if sent {
                    counters.sent += 1;
                    queued_this_turn += 1;
                    carried.skipping &= !field;
                    carried.blocked_at = None;
                } else {
                    counters.dropped += 1;
                    carried.skipping |= carried.keyed & field;
                    if now_pending > 0 {
                        carried.blocked_at = Some(now_pending);
                        sessions.watch_drain(carried.session);
                        if !sweep_full {
                            break;
                        }
                    }
                }
            }
            if steps >= limits.turn && carried.blocked_at.is_none() {
                made_progress = true;
            }
        }
        made_progress
    }
}

/// Drains up to `limits.turn` samples from `feed`'s single shared SHM reader and fans each out
/// to all live subscribers on that topic with one prefix encode and zero scratch-buffer copies.
fn drain_feed(
    feed: &mut TopicFeed,
    sessions: &mut Sessions,
    limits: OutboundLimits,
    counters: &mut Counters,
    sweep_full: bool,
) -> bool {
    if !sweep_full && feed.reader.pending() == 0 {
        return false;
    }
    let mut any_ready = false;
    for sub in &mut feed.subscribers {
        let sp = sessions.pending(sub.session);
        sub.start_pending = sp;
        sub.queued_this_turn = 0;
        if let Some(at) = sub.blocked_at {
            if sp < at {
                sub.blocked_at = None;
                any_ready = true;
            }
        } else {
            any_ready = true;
        }
    }
    if !any_ready && !sweep_full {
        return false;
    }
    let yield_mark = limits.max_bytes.saturating_sub(limits.max_bytes / 4);
    let mut steps = 0_usize;
    let mut prefix = [0_u8; 32];
    while steps < limits.turn {
        // If any healthy subscriber started below the 75% watermark and crossed it this turn,
        // yield so `Comm::write` on this `LocalSet` can flush to sockets before risking a drop.
        if feed.subscribers.iter().any(|sub| {
            sub.blocked_at.is_none()
                && sub.queued_this_turn > 0
                && sub.start_pending < yield_mark
                && sessions.pending(sub.session) >= yield_mark
        }) {
            return true;
        }
        let sample = match feed.reader.next() {
            Next::Empty => break,
            Next::Skipped(lost) => {
                // The ring went round before these were looked at. Whatever of them
                // others depended on is lost with them.
                for sub in &mut feed.subscribers {
                    counters.overrun += lost;
                    sub.skipping = sub.keyed;
                }
                steps += 1;
                continue;
            }
            Next::Sample(sample) => sample,
        };
        steps += 1;
        let field = bit(sample.field.0);
        let key = sample.flags.has(Flags::OTHERS_DEPEND);
        let needed = sample.payload.len() + 32;
        let prefix_len = Sample::encode_prefix(
            feed.topic.0,
            sample.field.0,
            sample.time,
            SampleFlags(sample.flags.0),
            sample.payload.len(),
            &mut prefix,
        )
        .ok();
        let mut still_ready = false;
        for sub in &mut feed.subscribers {
            if key {
                sub.keyed |= field;
            }
            if sub.blocked_at.is_some() {
                counters.dropped += 1;
                sub.skipping |= sub.keyed & field;
                continue;
            }
            if sub.skipping & field != 0 && !key {
                // It depends on one this subscriber never got.
                counters.dropped += 1;
                still_ready = true;
                continue;
            }
            let now_pending = sessions.pending(sub.session);
            let room = now_pending + needed <= limits.max_bytes;
            let sent = room
                && prefix_len.is_some_and(|n| {
                    sessions.send_frame_parts(
                        sub.session,
                        kind::TOPIC_SAMPLE,
                        &prefix[..n],
                        sample.payload,
                        [],
                        Delivery::MayDrop,
                    ) == Ok(())
                });
            if sent {
                counters.sent += 1;
                sub.queued_this_turn += 1;
                sub.skipping &= !field;
                sub.blocked_at = None;
                still_ready = true;
            } else {
                counters.dropped += 1;
                // What depends on it is of no use now: on to the next independent one.
                sub.skipping |= sub.keyed & field;
                if now_pending > 0 {
                    sub.blocked_at = Some(now_pending);
                    sessions.watch_drain(sub.session);
                } else {
                    still_ready = true;
                }
            }
        }
        if !still_ready && !sweep_full {
            break;
        }
    }
    steps >= limits.turn && feed.subscribers.iter().any(|sub| sub.blocked_at.is_none())
}

fn send(
    sessions: &mut Sessions,
    session: SessionId,
    topic: TopicId,
    sample: &shm_ring::Sample<'_>,
    marks: u8,
) -> Result<(), Error> {
    let mut prefix = [0_u8; 32];
    let n = Sample::encode_prefix(
        topic.0,
        sample.field.0,
        sample.time,
        SampleFlags(sample.flags.0 | marks),
        sample.payload.len(),
        &mut prefix,
    )?;
    // A sample is one of a stream: a subscriber is never closed for not taking one.
    sessions.send_frame_parts(
        session,
        kind::TOPIC_SAMPLE,
        &prefix[..n],
        sample.payload,
        [],
        Delivery::MayDrop,
    )
}

impl Outbound {
    /// Starts carrying samples for `broker`'s subscribers that were not given a ring. Call
    /// it inside the comm core's task set, before the first such subscriber.
    ///
    /// # Errors
    ///
    /// If the doorbell cannot be made.
    pub fn start(comm: &Comm, broker: &Broker, limits: OutboundLimits) -> std::io::Result<Self> {
        Self::on(comm, &broker.topics(), limits)
    }

    /// As [`Outbound::start`], for whoever has the broker's topics and not the broker.
    ///
    /// # Errors
    ///
    /// If the doorbell cannot be made.
    pub fn on(
        comm: &Comm,
        topics: &Rc<RefCell<Topics>>,
        limits: OutboundLimits,
    ) -> std::io::Result<Self> {
        let failed = |error| std::io::Error::other(format!("doorbell: {error:?}"));
        let mut doorbell = Doorbell::create().map_err(failed)?;
        let (eventfd, page) = doorbell.bell_fds().map_err(failed)?;
        topics.borrow_mut().set_offboard_bell(eventfd, page);
        // Tokio waits on a copy of the eventfd. It is only ever asked whether it is readable.
        let waiter = UnixDatagram::from_std(std::os::unix::net::UnixDatagram::from(
            doorbell.as_fd().try_clone_to_owned()?,
        ))?;
        let state = Rc::new(RefCell::new(State {
            limits,
            feeds: Vec::new(),
            backfill: Vec::new(),
            counters: Counters::default(),
        }));
        let wake = comm.outbox_drained();
        let offboard_wake = Rc::clone(&wake);
        topics
            .borrow_mut()
            .set_offboard_wake(Rc::new(move || offboard_wake.notify_one()));
        topics.borrow_mut().watch(Watching {
            state: state.clone(),
            wake: Rc::clone(&wake),
        });
        let (comm, running) = (comm.clone(), state.clone());
        let task = tokio::task::spawn_local(async move {
            enum Woke {
                Bell,
                Notify,
                Sweep,
            }
            const SWEEP_PERIOD: Duration = Duration::from_millis(20);
            let mut next_sweep = tokio::time::Instant::now() + SWEEP_PERIOD;
            let sweep_sleep = tokio::time::sleep_until(next_sweep);
            tokio::pin!(sweep_sleep);
            let mut sweep_armed = true;
            let mut sweep = false;
            loop {
                let (busy, empty) = {
                    let mut state = running.borrow_mut();
                    if state.is_empty() {
                        (false, true)
                    } else {
                        let busy = comm.with_sessions(|sessions| state.turn(sessions, sweep));
                        (busy, state.is_empty())
                    }
                };
                sweep = false;
                if empty {
                    // Nothing carried: sleep with zero timer ticks until a subscription joins.
                    wake.notified().await;
                    next_sweep = tokio::time::Instant::now() + SWEEP_PERIOD;
                    sweep_armed = false;
                    continue;
                }
                if busy {
                    // More may be waiting. Let the sessions write what was queued first.
                    tokio::task::yield_now().await;
                    continue;
                }
                // About to sleep: say so, and check atomic pending counts once more, so that a
                // sample published in between is not slept through without re-running full `turn`.
                doorbell.arm();
                let again = {
                    let state = running.borrow();
                    comm.with_sessions(|sessions| state.has_work(sessions))
                };
                if again {
                    // Clear the sleeping flag without a wasted `read(eventfd)` syscall.
                    doorbell.awake();
                    continue;
                }
                // Wake immediately on an in-process publish/outbox drain, a doorbell ring from an
                // external SHM process, or the 20 ms overrun/backstop sweep. Poll `woken` first so
                // already-notified local wakes skip touching the eventfd reactor and timer wheel.
                if !sweep_armed {
                    sweep_sleep.as_mut().reset(next_sweep);
                    sweep_armed = true;
                }
                let woken = wake.notified();
                let ready = waiter.ready(Interest::READABLE);
                tokio::pin!(woken, ready);
                let woke = std::future::poll_fn(|cx| {
                    if std::future::Future::poll(woken.as_mut(), cx).is_ready() {
                        return std::task::Poll::Ready(Woke::Notify);
                    }
                    if std::future::Future::poll(ready.as_mut(), cx).is_ready() {
                        let _ = waiter.try_io(Interest::READABLE, || {
                            Err::<(), _>(std::io::Error::from(std::io::ErrorKind::WouldBlock))
                        });
                        return std::task::Poll::Ready(Woke::Bell);
                    }
                    if std::future::Future::poll(sweep_sleep.as_mut(), cx).is_ready() {
                        return std::task::Poll::Ready(Woke::Sweep);
                    }
                    std::task::Poll::Pending
                })
                .await;
                match woke {
                    Woke::Bell => doorbell.disarm(),
                    Woke::Notify => doorbell.awake(),
                    Woke::Sweep => {
                        doorbell.awake();
                        sweep = true;
                        next_sweep = tokio::time::Instant::now() + SWEEP_PERIOD;
                        sweep_armed = false;
                    }
                }
            }
        });
        Ok(Self { state, task })
    }

    /// What has been counted.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.state.borrow().counters
    }

    /// How many subscriptions are carried.
    #[must_use]
    pub fn subscriptions(&self) -> usize {
        self.state.borrow().subscriptions()
    }
}
