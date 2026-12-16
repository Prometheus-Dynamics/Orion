//! The link to one other node: a session with its comm core, as a subscriber without a ring.

use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::rc::Rc;
use std::time::Duration;

use orion_broker::{TopicId, Writing};
use orion_msg_peers::{CLOCK_MONOTONIC, TimeReply, TimeRequest};
use orion_msg_session::{Hello, Ping, Pong, Reject, RejectReason, Roles, Welcome};
use orion_msg_topics::{
    Declare, Opened, Sample, SampleBatch, Subscribe, TopicState, TopicStatus, Unsubscribe,
};
use orion_server::{Connection, Error, FdSet, FrameRead, FrameWrite};
use orion_tcp::{TcpRead, TcpWrite};
use orion_types::{NodeName, SampleTime, TopicName, TopicRef};
use orion_wire::{
    Body, Bytes, Decode, INTERFACE_LEVEL, INTERFACE_REVISION, encode_body, frame, kind,
};
use shm_ring::{FieldId, Flags, Spec};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::clock::{self, Burst, Compared};
use crate::{Command, LinkStats, Shared};

/// How long between tries to reach a node that is asked for. Short and fixed: a subscriber
/// is waiting.
const RETRY: Duration = Duration::from_millis(200);

/// The time of day, in nanoseconds.
/// This board's monotonic clock, which sample times are on.
pub(crate) fn monotonic_ns() -> u64 {
    SampleTime::now().as_nanos()
}

/// One topic asked for over this link.
struct Mirror {
    name: TopicName,
    /// Its number here.
    id: TopicId,
    /// The `seq` of the subscribe that asked for it on this connection.
    asked_seq: u16,
    /// Its handle on the other node, once that has answered.
    handle: Option<u32>,
    writing: Option<Writing>,
}

/// Fast multiplicative hasher for dense `u32` remote topic handles.
#[derive(Default)]
struct HandleHash(u64);

impl Hasher for HandleHash {
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.wrapping_mul(0x517c_c1b7_2722_0a95) ^ u64::from(b);
        }
    }

    fn write_u32(&mut self, i: u32) {
        self.0 = u64::from(i).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// What the two halves of a link share.
struct Session {
    mirrors: Vec<Mirror>,
    /// O(1) index from remote topic handle to index in `mirrors`.
    mirror_by_handle: HashMap<u32, usize, BuildHasherDefault<HandleHash>>,
    /// The topic declaration most recently received: it comes just before the `Opened` it
    /// belongs to.
    declared: Vec<u8>,
    seq: u16,
    /// The comparison of the two clocks going on.
    burst: Burst,
    offset_ns: i64,
}

impl Session {
    fn rebuild_mirror_index(&mut self) {
        self.mirror_by_handle.clear();
        for (idx, mirror) in self.mirrors.iter().enumerate() {
            if let Some(handle) = mirror.handle {
                self.mirror_by_handle.insert(handle, idx);
            }
        }
    }

    #[inline]
    fn mirror_by_handle_mut(&mut self, handle: u32) -> Option<&mut Mirror> {
        let idx = *self.mirror_by_handle.get(&handle)?;
        self.mirrors.get_mut(idx)
    }
}

async fn send<B: Body>(
    write: &mut TcpWrite,
    session: &RefCell<Session>,
    body: &B,
) -> std::io::Result<u16> {
    let seq = {
        let mut session = session.borrow_mut();
        session.seq = session.seq.wrapping_add(1);
        session.seq
    };
    let mut out = [0_u8; 512];
    let len = encode_body(body, seq, &mut out)
        .map_err(|_| std::io::Error::other("a frame that does not fit"))?;
    write.send(&out[..len], &[]).await?;
    Ok(seq)
}

/// What is asked for of one node, and the connection to it, if there is one.
#[derive(Default)]
struct Asking {
    /// The topics asked for. This outlives any one connection.
    wanted: Vec<(TopicName, TopicId)>,
    /// The writing half of the connection there is now.
    connection: Option<mpsc::UnboundedSender<Out>>,
}

/// Runs the link to `node` for as long as something of it is asked for.
pub(crate) async fn run(
    shared: Rc<Shared>,
    node: NodeName,
    mut commands: mpsc::UnboundedReceiver<Command>,
    stats: Rc<RefCell<LinkStats>>,
) {
    let asking = Rc::new(RefCell::new(Asking::default()));
    // What the broker asks is taken as it comes, whatever the connection is doing: noted,
    // and if there is a connection, sent on it at once.
    let taking = asking.clone();
    let counting = stats.clone();
    let _taker = core::mem::DropGuard::new(
        tokio::task::spawn_local(async move {
            while let Some(command) = commands.recv().await {
                let mut asking = taking.borrow_mut();
                let out = match command {
                    Command::Subscribe(name, id) => {
                        asking.wanted.push((name.clone(), id));
                        Out::Subscribe(name, id)
                    }
                    Command::Unsubscribe(id) => {
                        asking.wanted.retain(|(_, wanted)| *wanted != id);
                        Out::Unsubscribe(id)
                    }
                };
                counting.borrow_mut().topics = asking.wanted.len();
                if let Some(connection) = &asking.connection {
                    let _ = connection.send(out);
                }
            }
        }),
        |h| h.abort(),
    );
    let mut said_unknown = false;
    loop {
        let Some(reach) = shared.resolve.reach(&node) else {
            if !std::mem::replace(&mut said_unknown, true) {
                warn!("a topic of {node} is asked for, and nobody knows where {node} is");
            }
            tokio::time::sleep(RETRY * 5).await;
            continue;
        };
        said_unknown = false;
        match orion_tcp::connect(reach.addr, &shared.options, reach.key).await {
            Ok(connection) => {
                let (read, write) = connection.split();
                if let Err(error) = serve(&shared, &node, read, write, &asking, &stats).await {
                    debug!("the link to {node} ended: {error}");
                }
                asking.borrow_mut().connection = None;
                stats.borrow_mut().connected = false;
                // The publishers there cannot be heard: the subscribers here are told, and
                // keep their rings.
                let wanted: Vec<TopicId> =
                    asking.borrow().wanted.iter().map(|(_, id)| *id).collect();
                shared.comm.with(|sessions, _| {
                    let mut topics = shared.topics.borrow_mut();
                    for id in wanted {
                        topics.mirror_lost(id, sessions);
                    }
                });
            }
            Err(error) => debug!("{node} was not reached at {}: {error}", reach.addr),
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// One connection: says hello, asks for what is wanted, and carries what arrives until the
/// connection ends.
async fn serve(
    shared: &Rc<Shared>,
    node: &NodeName,
    mut read: TcpRead,
    mut write: TcpWrite,
    asking: &Rc<RefCell<Asking>>,
    stats: &Rc<RefCell<LinkStats>>,
) -> std::io::Result<()> {
    let session = Rc::new(RefCell::new(Session {
        mirrors: Vec::new(),
        mirror_by_handle: HashMap::default(),
        declared: Vec::new(),
        seq: 0,
        burst: Burst::default(),
        offset_ns: 0,
    }));
    let name = format!("comm:{}", shared.me);
    send(
        &mut write,
        &session,
        &Hello {
            name: &name,
            roles: Roles::CLIENT,
            max_frame: shared.options.max_frame,
            revision: INTERFACE_REVISION,
            level: INTERFACE_LEVEL,
        },
    )
    .await?;
    let mut buf = vec![0_u8; shared.options.max_frame as usize + 64];
    let mut fds = FdSet::default();
    let len = read
        .recv(&mut buf, &mut fds)
        .await?
        .ok_or_else(|| std::io::Error::other("closed before it said hello"))?;
    let view = frame::decode(&buf[..len]).map_err(|_| std::io::Error::other("not a frame"))?;
    let (heartbeat, idle) = match view.kind() {
        kind::WELCOME => {
            let welcome = Welcome::decode(view.payload())
                .map_err(|_| std::io::Error::other("a welcome that does not decode"))?;
            if welcome.revision != INTERFACE_REVISION {
                warn!(
                    "{node} speaks wire revision {} and this node {INTERFACE_REVISION}",
                    welcome.revision
                );
                return Err(std::io::Error::other("another wire revision"));
            }
            if welcome.node != *node {
                warn!("the node at {node}'s address says it is {}", welcome.node);
                return Err(std::io::Error::other("another node answered"));
            }
            let heartbeat = Duration::from_millis(u64::from(welcome.heartbeat_ms.max(100)));
            let idle = match welcome.idle_ms {
                0 => heartbeat * 3,
                ms => Duration::from_millis(u64::from(ms)).max(heartbeat),
            };
            (heartbeat, idle)
        }
        kind::REJECT => {
            let why = Reject::decode(view.payload()).map(|reject| match reject.reason {
                RejectReason::RevisionMismatch => format!(
                    "it speaks wire revision {} and this node {}",
                    reject.node_revision, reject.peer_revision
                ),
                reason => format!("{reason:?}"),
            });
            warn!("{node} turned this node away: {}", why.unwrap_or_default());
            return Err(std::io::Error::other("rejected"));
        }
        _ => return Err(std::io::Error::other("not a welcome")),
    };
    info!("connected to {node} for its topics");
    stats.borrow_mut().connected = true;

    // The writing half has its own task: reading a frame cannot be put down half way, so
    // nothing else may wait in the task that reads. If writing fails, `writer_dead` wakes
    // `carry` at once so a half-open socket never hangs waiting for a read.
    let (to_write, mut writing) = mpsc::unbounded_channel::<Out>();
    let writer_dead = Rc::new(tokio::sync::Notify::new());
    {
        // Everything that is asked for is asked of this connection, and what is asked from
        // now on goes to it as it comes.
        let mut asking = asking.borrow_mut();
        for (name, id) in &asking.wanted {
            let _ = to_write.send(Out::Subscribe(name.clone(), *id));
        }
        asking.connection = Some(to_write.clone());
    }
    let _ = to_write.send(Out::Compare);
    let writer_session = session.clone();
    let writer_clock = shared.clone();
    let (writer_node, writer_stats) = (node.clone(), stats.clone());
    let notify_dead = writer_dead.clone();
    let ping_every = (heartbeat / 2).max(Duration::from_millis(50));
    let _writer = core::mem::DropGuard::new(
        tokio::task::spawn_local(async move {
            let mut beat = tokio::time::interval(ping_every);
            // The first comparison is asked for with the subscriptions, the next a second on.
            let mut compare =
                tokio::time::interval_at(tokio::time::Instant::now() + clock::EVERY, clock::EVERY);
            compare.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                let out = tokio::select! {
                    out = writing.recv() => match out {
                        Some(out) => out,
                        None => return,
                    },
                    _ = beat.tick() => Out::Ping,
                    _ = compare.tick() => Out::Compare,
                };
                let sent = match out {
                    Out::Subscribe(name, id) => {
                        let asked = send(
                            &mut write,
                            &writer_session,
                            &Subscribe {
                                topic: TopicRef::local(name.clone()),
                                request: Bytes(&[]),
                                max_held: 0,
                                max_hold_ms: 0,
                                back_ms: 0,
                                count: 0,
                                after: orion_types::SampleTime::ZERO,
                                after_n: 0,
                                boot: 0,
                            },
                        )
                        .await;
                        if let Ok(asked_seq) = asked {
                            let mut session = writer_session.borrow_mut();
                            let before = session.mirrors.len();
                            session.mirrors.retain(|mirror| mirror.id != id);
                            if session.mirrors.len() != before {
                                session.rebuild_mirror_index();
                            }
                            session.mirrors.push(Mirror {
                                name,
                                id,
                                asked_seq,
                                handle: None,
                                writing: None,
                            });
                        }
                        asked.map(|_| ())
                    }
                    Out::Unsubscribe(id) => {
                        let handle = {
                            let mut session = writer_session.borrow_mut();
                            let handle = session
                                .mirrors
                                .iter()
                                .find(|mirror| mirror.id == id)
                                .and_then(|mirror| mirror.handle);
                            let before = session.mirrors.len();
                            session.mirrors.retain(|mirror| mirror.id != id);
                            if session.mirrors.len() != before {
                                session.rebuild_mirror_index();
                            }
                            handle
                        };
                        match handle {
                            Some(handle) => {
                                send(&mut write, &writer_session, &Unsubscribe { handle })
                                    .await
                                    .map(|_| ())
                            }
                            None => Ok(()),
                        }
                    }
                    Out::Ping => send(&mut write, &writer_session, &Ping { now_ms: 0 })
                        .await
                        .map(|_| ()),
                    Out::Pong(now_ms) => send(&mut write, &writer_session, &Pong { now_ms })
                        .await
                        .map(|_| ()),
                    Out::Compare | Out::Probe => {
                        let sent_ns = (writer_clock.clock)();
                        let cut_short = {
                            let mut session = writer_session.borrow_mut();
                            if matches!(out, Out::Compare) {
                                session.burst.start(sent_ns)
                            } else {
                                session.burst.sent(sent_ns);
                                None
                            }
                        };
                        if let Some(done) = cut_short {
                            compared(
                                &writer_clock,
                                &writer_node,
                                &writer_session,
                                &writer_stats,
                                done,
                            );
                        }
                        send(
                            &mut write,
                            &writer_session,
                            &TimeRequest {
                                sent_ns,
                                clock: CLOCK_MONOTONIC,
                            },
                        )
                        .await
                        .map(|_| ())
                    }
                };
                if sent.is_err() {
                    notify_dead.notify_one();
                    return;
                }
            }
        }),
        |h| h.abort(),
    );

    carry(
        shared,
        node,
        &mut read,
        &mut buf,
        &session,
        &to_write,
        &writer_dead,
        idle,
        stats,
    )
    .await
}

/// What the writing half is asked to send.
enum Out {
    Subscribe(TopicName, TopicId),
    Unsubscribe(TopicId),
    Ping,
    Pong(u64),
    /// A new comparison of the two clocks: its first probe.
    Compare,
    /// The next probe of the comparison going on.
    Probe,
}

/// Reads the connection until it ends: each frame is a declaration, a sample, or news of a
/// topic. Any silence past `idle` (no pong, no sample, no control frame) ends the link so it
/// marks mirrors lost and reconnects.
#[allow(clippy::too_many_arguments)]
async fn carry(
    shared: &Rc<Shared>,
    node: &NodeName,
    read: &mut TcpRead,
    buf: &mut [u8],
    session: &Rc<RefCell<Session>>,
    to_write: &mpsc::UnboundedSender<Out>,
    writer_dead: &tokio::sync::Notify,
    idle: Duration,
    stats: &Rc<RefCell<LinkStats>>,
) -> std::io::Result<()> {
    let mut fds = FdSet::default();
    let idle_sleep = tokio::time::sleep(idle);
    tokio::pin!(idle_sleep);
    // Lazy deadline re-arming: advance `deadline` on each frame and only reset `idle_sleep`
    // when the armed timer actually fires while `deadline` has moved forward. Eliminates
    // per-frame Tokio timer-wheel churn on high-rate cross-node streams.
    let mut deadline = tokio::time::Instant::now() + idle;
    let mut armed_at: Option<tokio::time::Instant> = None;
    loop {
        let received = {
            let recv_fut = read.recv(buf, &mut fds);
            let dead_fut = writer_dead.notified();
            tokio::pin!(recv_fut, dead_fut);
            std::future::poll_fn(|cx| {
                if std::future::Future::poll(dead_fut.as_mut(), cx).is_ready() {
                    return std::task::Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "peer link writer ended",
                    )));
                }
                if let std::task::Poll::Ready(res) =
                    std::future::Future::poll(recv_fut.as_mut(), cx)
                {
                    return std::task::Poll::Ready(res);
                }
                if armed_at.is_none_or(|armed| armed > deadline) {
                    idle_sleep.as_mut().reset(deadline);
                    armed_at = Some(deadline);
                }
                if std::future::Future::poll(idle_sleep.as_mut(), cx).is_ready() {
                    if armed_at.is_some_and(|armed| armed < deadline) {
                        idle_sleep.as_mut().reset(deadline);
                        armed_at = Some(deadline);
                        if std::future::Future::poll(idle_sleep.as_mut(), cx).is_ready() {
                            return std::task::Poll::Ready(Err(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "peer link went silent past idle timeout",
                            )));
                        }
                    } else {
                        return std::task::Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "peer link went silent past idle timeout",
                        )));
                    }
                }
                std::task::Poll::Pending
            })
            .await?
        };
        let Some(len) = received else {
            return Ok(());
        };
        deadline = tokio::time::Instant::now() + idle;
        let view = frame::decode(&buf[..len]).map_err(|_| std::io::Error::other("not a frame"))?;
        let payload = view.payload();
        match view.kind() {
            kind::TOPIC_SAMPLE => {
                let Ok(sample) = Sample::decode(payload) else {
                    continue;
                };
                if write_sample(shared, session, &sample).is_ok() {
                    stats.borrow_mut().samples += 1;
                }
            }
            kind::TOPIC_SAMPLE_BATCH => {
                let Ok(batch) = SampleBatch::decode(payload) else {
                    continue;
                };
                if let Ok(written) = write_sample_batch(shared, session, &batch)
                    && written > 0
                {
                    stats.borrow_mut().samples += written;
                }
            }
            kind::TOPIC_DECLARE => {
                let mut session = session.borrow_mut();
                session.declared.clear();
                session.declared.extend_from_slice(payload);
            }
            kind::TOPIC_OPENED => {
                let Ok(opened) = Opened::decode(payload) else {
                    continue;
                };
                declare(shared, node, session, opened.request_seq, opened.handle);
            }
            kind::TOPIC_STATE => {
                let Ok(state) = TopicState::decode(payload) else {
                    continue;
                };
                topic_state(shared, session, &state);
            }
            kind::TIME_REPLY => {
                let arrived = (shared.clock)();
                let Ok(reply) = TimeReply::decode(payload) else {
                    continue;
                };
                let answered = session.borrow_mut().burst.answered(&reply, arrived);
                match answered {
                    Ok(Some(done)) => compared(shared, node, session, stats, done),
                    Ok(None) => {
                        let _ = to_write.send(Out::Probe);
                    }
                    Err(()) => {}
                }
            }
            kind::PING => {
                if let Ok(ping) = Ping::decode(payload) {
                    let _ = to_write.send(Out::Pong(ping.now_ms));
                }
            }
            kind::REFUSAL => {
                if let Ok(refusal) = orion_msg_session::Refusal::decode(payload) {
                    let session = session.borrow();
                    if let Some(mirror) = session
                        .mirrors
                        .iter()
                        .find(|mirror| mirror.asked_seq == refusal.request_seq)
                    {
                        warn!(
                            "{node} refused a subscription to {}: {}",
                            mirror.name, refusal.detail
                        );
                    }
                }
            }
            _ => {}
        }
    }
}

/// The other node answered a subscribe with the topic's ring-less handle: the declaration
/// that came just before it makes the local copy.
fn declare(
    shared: &Rc<Shared>,
    node: &NodeName,
    session: &Rc<RefCell<Session>>,
    asked_seq: u16,
    handle: u32,
) {
    let mut session = session.borrow_mut();
    let declared = std::mem::take(&mut session.declared);
    let Some(idx) = session
        .mirrors
        .iter()
        .position(|mirror| mirror.asked_seq == asked_seq || mirror.handle == Some(handle))
    else {
        return;
    };
    let old_handle = session.mirrors[idx].handle;
    session.mirrors[idx].handle = Some(handle);
    session.mirrors[idx].writing = None;
    if old_handle != Some(handle) {
        if let Some(old) = old_handle {
            session.mirror_by_handle.remove(&old);
        }
        session.mirror_by_handle.insert(handle, idx);
    }
    let mirror = &session.mirrors[idx];
    let Ok(declaration) = Declare::decode(&declared) else {
        warn!(
            "{node} sent a declaration of {} that cannot be read",
            mirror.name
        );
        return;
    };
    let spec = Spec {
        fields: declaration.fields.len() as u32,
        history: declaration.history,
        max_payload: declaration.max_payload,
        expiry_ms: declaration.expiry_ms,
    };
    let id = mirror.id;
    let made = shared.comm.with(|sessions, _| {
        shared
            .topics
            .borrow_mut()
            .declare_mirror(id, &declared, &spec, sessions)
    });
    if let Err(error) = made {
        warn!(
            "no local copy of {node}/{} could be made: {error}",
            mirror.name
        );
    }
}

/// News of a topic from the other node: its publisher went, or is back.
fn topic_state(shared: &Rc<Shared>, session: &Rc<RefCell<Session>>, state: &TopicState) {
    let mut session = session.borrow_mut();
    let idx = session
        .mirror_by_handle
        .get(&state.handle)
        .copied()
        .or_else(|| {
            session.mirrors.iter().position(|mirror| {
                mirror.handle == Some(state.handle) || mirror.asked_seq == state.request_seq
            })
        });
    let Some(idx) = idx else {
        return;
    };
    if session.mirrors[idx].handle.is_none() {
        session.mirrors[idx].handle = Some(state.handle);
        session.mirror_by_handle.insert(state.handle, idx);
    }
    let id = session.mirrors[idx].id;
    shared.comm.with(|sessions, _| {
        let mut topics = shared.topics.borrow_mut();
        match state.status {
            TopicStatus::PublisherGone => topics.mirror_lost(id, sessions),
            TopicStatus::Live => {
                // The same ring goes on: the declaration is the one there already.
                let again = topics.get(id).map(|topic| topic.declare.clone());
                if let Some(declared) = again
                    && let Ok(declaration) = Declare::decode(&declared)
                {
                    let spec = Spec {
                        fields: declaration.fields.len() as u32,
                        history: declaration.history,
                        max_payload: declaration.max_payload,
                        expiry_ms: declaration.expiry_ms,
                    };
                    let _ = topics.declare_mirror(id, &declared, &spec, sessions);
                }
            }
            // Nobody has declared it there yet. The declaration follows when someone does.
            _ => {}
        }
    });
}

/// Writes one sample into the local copy of its topic's ring, in this board's time.
fn write_sample(
    shared: &Rc<Shared>,
    session: &Rc<RefCell<Session>>,
    sample: &Sample<'_>,
) -> Result<(), Error> {
    let mut session = session.borrow_mut();
    let offset_ns = session.offset_ns;
    let mirror = session
        .mirror_by_handle_mut(sample.handle)
        .ok_or(Error::NotFound)?;
    let topics = shared.topics.borrow();
    let topic = topics.get(mirror.id).ok_or(Error::NotFound)?;
    if mirror
        .writing
        .as_ref()
        .is_none_or(|writing| writing.epoch != topic.epoch)
    {
        // The ring or its subscribers changed since the last sample.
        mirror.writing = Some(Writing::new(topic)?);
    }
    drop(topics);
    let writing = mirror.writing.as_mut().ok_or(Error::Internal)?;
    let time = SampleTime::from_nanos(sample.time.as_nanos().saturating_add_signed(offset_ns));
    writing.publish(
        FieldId(sample.field),
        time,
        Flags(sample.flags.0),
        sample.payload.0,
    )?;
    writing.wake();
    Ok(())
}

/// Writes an entire sample batch into the topic's ring with one lookup and one wake.
fn write_sample_batch(
    shared: &Rc<Shared>,
    session: &Rc<RefCell<Session>>,
    batch: &SampleBatch<'_>,
) -> Result<u64, Error> {
    let mut session = session.borrow_mut();
    let offset_ns = session.offset_ns;
    let mirror = session
        .mirror_by_handle_mut(batch.handle)
        .ok_or(Error::NotFound)?;
    let topics = shared.topics.borrow();
    let topic = topics.get(mirror.id).ok_or(Error::NotFound)?;
    if mirror
        .writing
        .as_ref()
        .is_none_or(|writing| writing.epoch != topic.epoch)
    {
        mirror.writing = Some(Writing::new(topic)?);
    }
    drop(topics);
    let writing = mirror.writing.as_mut().ok_or(Error::Internal)?;
    let mut written = 0_u64;
    for item in batch.samples.iter().flatten() {
        let time = SampleTime::from_nanos(item.time.as_nanos().saturating_add_signed(offset_ns));
        if writing
            .publish(
                FieldId(item.field),
                time,
                Flags(item.flags.0),
                item.payload.0,
            )
            .is_ok()
        {
            written += 1;
        }
    }
    if written > 0 {
        writing.wake();
    }
    Ok(written)
}

/// A comparison of the clocks is done: sample times from now on are moved by what it found,
/// and it is told in the link's stats and on [`crate::CLOCK_TOPIC`].
fn compared(
    shared: &Shared,
    node: &NodeName,
    session: &RefCell<Session>,
    stats: &RefCell<LinkStats>,
    done: Compared,
) {
    session.borrow_mut().offset_ns = done.offset_ns;
    {
        let mut stats = stats.borrow_mut();
        stats.offset_ns = done.offset_ns;
        stats.delay_ns = done.delay_ns;
        stats.spread_ns = done.spread_ns;
        stats.probes = done.probes;
        stats.compares += 1;
    }
    if let Some(topic) = &mut *shared.compared.borrow_mut() {
        let int = |value: u64| i64::try_from(value).unwrap_or(i64::MAX).to_le_bytes();
        let (offset, delay, spread, probes) = (
            done.offset_ns.to_le_bytes(),
            int(done.delay_ns),
            int(done.spread_ns),
            int(u64::from(done.probes)),
        );
        let at = SampleTime::from_nanos((shared.clock)());
        let fields: [(FieldId, &[u8]); 5] = [
            (FieldId(0), node.as_str().as_bytes()),
            (FieldId(1), &offset),
            (FieldId(2), &delay),
            (FieldId(3), &spread),
            (FieldId(4), &probes),
        ];
        if let Err(error) = topic.publish(at, &fields) {
            debug!("a comparison of the clocks with {node} was not published: {error}");
        }
    }
}
