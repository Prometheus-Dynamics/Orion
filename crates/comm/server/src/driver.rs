//! The tasks that move frames between connections and the core.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use orion_check::{Grants, Security};
use orion_msg_session::{Reject, RejectReason};
use orion_supervise::ACCESS_RETRY_MS;
use orion_types::NodeName;
use orion_wire::encode_body;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

use crate::fd::{FdSet, OwnedFd};

use crate::server::{DROPS_KEPT, DroppedSession, Flow, Server, Stats};
use crate::sessions::{Dropped, Popped, SessionId, Sessions};
use crate::{Carrier, Connection, FrameRead, FrameWrite, Limits, Service};

/// How many frames a session's reader handles before it lets the others run.
const TURN: u32 = 32;

/// The most frames read from a session whose program closed its end: what it sent before it
/// closed, and no more.
const LAST_WORDS: u32 = 1024;

/// The comm core's server. Cloning shares it. Everything it does happens on the thread, and
/// inside the `LocalSet`, it was made on.
#[derive(Clone)]
pub struct Comm {
    core: Rc<RefCell<Server>>,
    drained: Rc<Notify>,
    started: Instant,
}

/// A [`Comm`] that does not keep it alive.
#[derive(Clone)]
pub struct WeakComm {
    core: std::rc::Weak<RefCell<Server>>,
    drained: std::rc::Weak<Notify>,
    started: Instant,
}

impl WeakComm {
    /// The server, if it is still there.
    #[must_use]
    pub fn upgrade(&self) -> Option<Comm> {
        Some(Comm {
            core: self.core.upgrade()?,
            drained: self.drained.upgrade()?,
            started: self.started,
        })
    }
}

impl std::fmt::Debug for Comm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Comm")
    }
}

impl Comm {
    /// A server for `node`. With `security` on, `grants` says what each operator may do; `None`
    /// lets every admitted operator do everything.
    #[must_use]
    pub fn new(
        node: NodeName,
        security: Security,
        grants: Option<Rc<dyn Grants>>,
        limits: Limits,
    ) -> Self {
        Self {
            core: Rc::new(RefCell::new(Server::new(node, security, grants, limits))),
            drained: Rc::new(Notify::new()),
            started: Instant::now(),
        }
    }

    /// Adds a service.
    ///
    /// # Panics
    ///
    /// If it answers a kind another service already answers, or one of the server's own. That
    /// is a mistake in how the program is assembled, found the first time it starts.
    pub fn add_service(&self, service: impl Service + 'static) {
        assert!(
            self.core.borrow_mut().add(Box::new(service)),
            "two services answer the same kind"
        );
    }

    /// Milliseconds on the server's clock: since it was made.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.now().as_millis() as u64
    }

    /// The server's clock, finer than [`Comm::now_ms`].
    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    /// A handle that does not keep the server alive: for a service's own tasks, since the
    /// server holds the service.
    #[must_use]
    pub fn downgrade(&self) -> WeakComm {
        WeakComm {
            core: Rc::downgrade(&self.core),
            drained: Rc::downgrade(&self.drained),
            started: self.started,
        }
    }

    /// Notified whenever any session's writer pops a frame from its outbox and frees room.
    #[must_use]
    pub fn outbox_drained(&self) -> Rc<Notify> {
        Rc::clone(&self.drained)
    }

    /// Runs `f` with every session, for a service's own task to send from.
    pub fn with<R>(&self, f: impl FnOnce(&mut Sessions, u64) -> R) -> R {
        let now_ms = self.now_ms();
        f(&mut self.core.borrow_mut().sessions, now_ms)
    }

    /// Runs `f` with every session without reading the clock.
    pub fn with_sessions<R>(&self, f: impl FnOnce(&mut Sessions) -> R) -> R {
        f(&mut self.core.borrow_mut().sessions)
    }

    /// As [`Comm::with_sessions`], unless the sessions are in use, as they are while a
    /// service handles a request: `None` then.
    pub fn try_with_sessions<R>(&self, f: impl FnOnce(&mut Sessions) -> R) -> Option<R> {
        let mut core = self.core.try_borrow_mut().ok()?;
        Some(f(&mut core.sessions))
    }

    /// The last sessions the comm core ended, oldest first, with why. A session its own
    /// program closed is not one.
    #[must_use]
    pub fn drops(&self) -> Vec<DroppedSession> {
        self.core.borrow().drops.iter().cloned().collect()
    }

    /// What the server has seen so far.
    #[must_use]
    pub fn stats(&self) -> Stats {
        self.core.borrow().stats
    }

    /// Accepts connections from `carrier` for as long as the program runs. A failed accept is
    /// tried again after a short, fixed wait: a carrier is a way in, and ways in are never
    /// backed off.
    pub async fn serve(&self, mut carrier: impl Carrier) {
        loop {
            match carrier.accept().await {
                Ok(connection) => {
                    self.attach(connection);
                }
                Err(error) => {
                    tracing::warn!(%error, "accepting a connection failed");
                    sleep(Duration::from_millis(u64::from(ACCESS_RETRY_MS))).await;
                }
            }
        }
    }

    /// Serves one connection, in its own task: one the program made itself, such as a link or
    /// an outbound peer.
    pub fn attach(&self, connection: impl Connection + 'static) {
        let comm = self.clone();
        tokio::task::spawn_local(async move { comm.run(connection).await });
    }

    async fn run(self, connection: impl Connection) {
        let limits = self.core.borrow().sessions.limits;
        let max_read = connection
            .max_frame()
            .map_or(limits.max_frame, |n| n.min(limits.max_frame)) as usize;
        let opened = self.core.borrow_mut().open(&connection);
        let (mut read, mut write) = connection.split();
        let Some(session) = opened else {
            // Full. Say so, so the other side knows to try again, and let go.
            let mut frame = [0_u8; 32];
            let reject = Reject {
                reason: RejectReason::Busy,
                node_revision: 0,
                peer_revision: 0,
            };
            if let Ok(len) = encode_body(&reject, 0, &mut frame) {
                let write_ms = Duration::from_millis(u64::from(limits.write_ms));
                let _ = timeout(write_ms, write.send(&frame[..len], &[])).await;
            }
            return;
        };
        let (wake, stop, watch_drain) = {
            let core = self.core.borrow();
            let entry = core
                .sessions
                .entry(session)
                .expect("a session just opened is there");
            (
                entry.wake.clone(),
                entry.stop.clone(),
                entry.watch_drain.clone(),
            )
        };
        let mut writer =
            tokio::task::spawn_local(self.clone().write(session, wake, watch_drain, write));

        let prevalidated = read.validates_frames();
        let mut buf = vec![0_u8; max_read];
        let mut fds = FdSet::default();
        let idle_dur = Duration::from_millis(limits.idle_ms());
        let mut heard = self.now();
        // `None` while a local session is quiet past the idle time: it is waited for.
        let mut deadline =
            Some(self.started + heard + Duration::from_millis(u64::from(limits.hello_ms)));
        let idle_sleep = sleep(Duration::from_millis(u64::from(limits.hello_ms)));
        tokio::pin!(idle_sleep);
        // Lazy deadline re-arming: arm `idle_sleep` once and only advance it when the armed
        // timer actually fires while `deadline` has moved forward. Eliminates per-frame Tokio
        // timer-wheel remove+reinsert on 120 Hz+ streams.
        let mut armed_at: Option<Instant> = None;
        let mut was_quiet = false;
        let mut turn = 0;
        loop {
            let received = {
                let recv_fut = read.recv(&mut buf, &mut fds);
                let stop_fut = stop.notified();
                tokio::pin!(recv_fut, stop_fut);
                std::future::poll_fn(|cx| {
                    if stop_fut.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(Received::Stopped);
                    }
                    if let Poll::Ready(res) = recv_fut.as_mut().poll(cx) {
                        return Poll::Ready(Received::Io(res));
                    }
                    if let Some(at) = deadline {
                        if armed_at.is_none_or(|armed| armed > at) {
                            idle_sleep.as_mut().reset(at);
                            armed_at = Some(at);
                        }
                        if idle_sleep.as_mut().poll(cx).is_ready() {
                            if armed_at.is_some_and(|armed| armed < at) {
                                idle_sleep.as_mut().reset(at);
                                armed_at = Some(at);
                                if idle_sleep.as_mut().poll(cx).is_ready() {
                                    return Poll::Ready(Received::TimedOut);
                                }
                            } else {
                                return Poll::Ready(Received::TimedOut);
                            }
                        }
                    }
                    Poll::Pending
                })
                .await
            };
            let len = match received {
                Received::Stopped => {
                    if self.core.borrow().sessions.is_gone(session) {
                        self.last_words(session, &mut read, &mut buf, prevalidated)
                            .await;
                    }
                    break;
                }
                Received::Io(Ok(Some(len))) => len,
                // The other side closed: its own doing, and nothing to say.
                Received::Io(Ok(None)) => break,
                Received::Io(Err(error)) => {
                    let mut core = self.core.borrow_mut();
                    core.sessions
                        .dropped(session, Dropped::ReadFailed(error.kind()));
                    break;
                }
                Received::TimedOut => {
                    if self.quiet(session, heard) {
                        deadline = None;
                        was_quiet = true;
                        continue;
                    }
                    break;
                }
            };
            let now = self.now();
            let now_ms = now.as_millis() as u64;
            if was_quiet {
                self.heard(session, now_ms);
                was_quiet = false;
            }
            heard = now;
            let flow = self.core.borrow_mut().receive(
                session,
                &buf[..len],
                &mut fds,
                now_ms,
                prevalidated,
            );
            // Descriptors the service did not take are closed here.
            if !fds.is_empty() {
                fds = FdSet::default();
            }
            if flow == Flow::Close {
                break;
            }
            deadline = Some(self.started + now + idle_dur);
            turn += 1;
            if turn == TURN {
                turn = 0;
                tokio::task::yield_now().await;
            }
        }
        // Let what is queued (a reject, a last answer) go out, within the write deadline, unless
        // the transport is already broken or quiet (where waiting stalls freeing its topics/actions
        // for a fast-reconnecting client).
        let dead_transport = {
            let mut core = self.core.borrow_mut();
            let dead = core.sessions.entry(session).is_some_and(|entry| {
                matches!(
                    entry.why,
                    Some(
                        Dropped::ReadFailed(_)
                            | Dropped::WriteFailed { .. }
                            | Dropped::WriteStalled { .. }
                            | Dropped::Quiet { .. }
                    )
                )
            });
            core.sessions.close(session);
            dead
        };
        self.say_dropped(session);
        if dead_transport {
            writer.abort();
        } else {
            let flush = Duration::from_millis(u64::from(limits.write_ms));
            if timeout(flush, &mut writer).await.is_err() {
                writer.abort();
            }
        }
        self.core.borrow_mut().close(session);
    }

    /// The deadline passed with nothing heard from `session` since `heard`. Whether it is
    /// kept: a local session that has said hello is, and is now seen as quiet. Any other is
    /// dropped, and why is noted.
    fn quiet(&self, session: SessionId, heard: Duration) -> bool {
        let quiet_ms = quiet_for(heard, self.now());
        let heard_ms = heard.as_millis() as u64;
        let mut core = self.core.borrow_mut();
        let limits = core.sessions.limits;
        let Some(entry) = core.sessions.entry_mut(session) else {
            return false;
        };
        let why = if !entry.info.open {
            Dropped::NoHello {
                limit_ms: u64::from(limits.hello_ms),
            }
        } else if entry.info.local {
            // Its socket says when every holder has closed it, so quiet is not gone: its
            // program stopped pumping the session, or is stopped itself. Kept, and seen.
            entry.info.quiet_since = Some(heard_ms);
            tracing::warn!(
                "session {} ({}) has been quiet for {quiet_ms} ms, past the idle time of {} ms: \
                 it is kept, since its socket is open, but its program is not pumping it",
                entry.info.name,
                entry.info.principal,
                limits.idle_ms()
            );
            core.quiet(session, quiet_ms.max(1));
            return true;
        } else {
            Dropped::Quiet {
                quiet_ms,
                limit_ms: limits.idle_ms(),
            }
        };
        entry.why.get_or_insert(why);
        core.stats.dropped += 1;
        false
    }

    /// A frame came from `session` at `now_ms`: if it was quiet, it no longer is.
    fn heard(&self, session: SessionId, now_ms: u64) {
        let mut core = self.core.borrow_mut();
        let Some(entry) = core.sessions.entry_mut(session) else {
            return;
        };
        if let Some(since) = entry.info.quiet_since.take() {
            tracing::info!(
                "session {} ({}) is heard again after {} ms",
                entry.info.name,
                entry.info.principal,
                now_ms.saturating_sub(since)
            );
            core.quiet(session, 0);
        }
    }

    /// Says in the log why the comm core ended `session`, if it did, and keeps it to be asked
    /// for ([`Comm::drops`]).
    fn say_dropped(&self, session: SessionId) {
        let at_ms = self.now_ms();
        let mut core = self.core.borrow_mut();
        let Some(entry) = core.sessions.entry(session) else {
            return;
        };
        let Some(why) = entry.why.clone() else {
            return;
        };
        let dropped = DroppedSession {
            name: entry.info.name.clone(),
            principal: entry.info.principal.to_string(),
            at_ms,
            why,
        };
        let name = if entry.info.open {
            dropped.name.as_str()
        } else {
            "(no hello)"
        };
        tracing::warn!(
            "session {name} ({}) dropped: {}",
            dropped.principal,
            dropped.why
        );
        if core.drops.len() == DROPS_KEPT {
            core.drops.pop_front();
        }
        core.drops.push_back(dropped);
    }

    /// Handles what `session`'s program sent before it closed its end, as far as it is already
    /// here: a client that says why it stops and goes is heard, not taken as gone without a
    /// word. Up to [`LAST_WORDS`] frames, none waited for.
    async fn last_words(
        &self,
        session: SessionId,
        read: &mut impl FrameRead,
        buf: &mut [u8],
        prevalidated: bool,
    ) {
        for _ in 0..LAST_WORDS {
            let mut fds = FdSet::default();
            let Ok(Ok(Some(len))) = timeout(Duration::ZERO, read.recv(buf, &mut fds)).await else {
                return;
            };
            let now_ms = self.now_ms();
            let flow = self.core.borrow_mut().receive(
                session,
                &buf[..len],
                &mut fds,
                now_ms,
                prevalidated,
            );
            if flow == Flow::Close {
                return;
            }
        }
    }

    #[inline(never)]
    fn write_failed(&self, session: SessionId, why: Dropped) {
        let mut core = self.core.borrow_mut();
        core.stats.dropped += 1;
        if matches!(
            why,
            Dropped::WriteFailed {
                error: io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset,
                ..
            }
        ) {
            // Its program closed its end: what it said before it went is still read.
            core.sessions.gone(session, why);
            return;
        }
        // Stop the reader too.
        core.sessions.end(session, Some(why));
    }

    async fn write(
        self,
        session: SessionId,
        wake: Rc<Notify>,
        watch_drain: Rc<Cell<bool>>,
        mut write: impl FrameWrite,
    ) {
        let write_ms =
            Duration::from_millis(u64::from(self.core.borrow().sessions.limits.write_ms));
        let mut frame = Vec::new();
        let mut fds: Vec<OwnedFd> = Vec::new();
        let write_sleep = sleep(write_ms);
        tokio::pin!(write_sleep);
        loop {
            let popped = self
                .core
                .borrow_mut()
                .sessions
                .pop(session, &mut frame, &mut fds);
            match popped {
                Popped::Frame { more } => {
                    let sent = {
                        let send_fut = write.send_more(&frame, &fds, more);
                        tokio::pin!(send_fut);
                        let mut armed = false;
                        std::future::poll_fn(|cx| {
                            if let Poll::Ready(res) = send_fut.as_mut().poll(cx) {
                                return Poll::Ready(Ok(res));
                            }
                            if !armed {
                                write_sleep.as_mut().reset(Instant::now() + write_ms);
                                armed = true;
                            }
                            if write_sleep.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(Err(()));
                            }
                            Poll::Pending
                        })
                        .await
                    };
                    if !fds.is_empty() {
                        fds.clear();
                    }
                    let why = match sent {
                        Ok(Ok(())) => {
                            if watch_drain.replace(false) {
                                self.drained.notify_one();
                            }
                            continue;
                        }
                        // It is not taking what it is sent.
                        Err(()) => Dropped::WriteStalled {
                            kind: frame_kind(&frame),
                            waiting: self.core.borrow().sessions.pending(session),
                            limit_ms: write_ms.as_millis() as u64,
                        },
                        Ok(Err(error)) => Dropped::WriteFailed {
                            kind: frame_kind(&frame),
                            error: error.kind(),
                        },
                    };
                    self.write_failed(session, why);
                    return;
                }
                Popped::Empty => {
                    if frame.capacity() > 256 * 1024 {
                        frame.clear();
                        frame.shrink_to(128 * 1024);
                    }
                    wake.notified().await;
                }
                Popped::Closed => return,
            }
        }
    }
}

enum Received {
    Io(io::Result<Option<usize>>),
    Stopped,
    TimedOut,
}

/// How long a session heard last at `heard` has been quiet at `now`, both on the server's
/// clock, in the whole milliseconds the services are told: rounded down, so none is told it
/// was quiet longer than it was. Each rounded first, the two could make it up to 1 ms more,
/// and a lease taken from a quiet holder ([`crate::Service::quiet`]) would be taken early.
fn quiet_for(heard: Duration, now: Duration) -> u64 {
    now.saturating_sub(heard).as_millis() as u64
}

/// The kind of an encoded frame, for saying which one was not taken.
fn frame_kind(frame: &[u8]) -> u8 {
    orion_wire::frame::decode(frame).map_or(0, |view| view.kind())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::quiet_for;

    /// A service is never told a session was quiet for longer than it was, even when the
    /// times sit either side of a millisecond's edge: what a lease taken from a quiet holder
    /// counts on.
    #[test]
    fn quiet_is_never_said_longer_than_it_was() {
        let ms = |micros: u64| Duration::from_micros(micros);
        for (heard, now) in [
            (ms(10_900), ms(1_510_000)),
            (ms(999), ms(1_000)),
            (ms(10_000), ms(1_510_000)),
            (ms(10_100), ms(1_510_099)),
        ] {
            let said = quiet_for(heard, now);
            assert!(
                Duration::from_millis(said) <= now - heard,
                "{said} ms said for {:?}",
                now - heard
            );
        }
        // And no shorter than the whole milliseconds that passed.
        assert_eq!(quiet_for(ms(10_900), ms(1_510_000)), 1_499);
    }
}
