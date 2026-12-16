//! Waking when a field marked `*` gets a sample, instead of at the next period.
//!
//! The gateway has one doorbell, the same kind a subscriber has. The broker has the publishers
//! of the topics with a field marked `*` ring it after each write ([`Topics::wake_on`]); it is
//! not a subscriber, so no count, hold or topic changes for it. While the gateway waits for
//! samples the doorbell is armed, and the first sample wakes it with one eventfd write; while it
//! is awake a publish costs a fence and a memory read. A wake turns the marked fields only,
//! within their bound ([`crate::EVERY_MAX_HZ`]), and never sooner than [`WAKE_FLOOR`] after the
//! last wake: however fast publishers write, the gateway wakes at most once a millisecond.
//! The period still turns every field, and is what expiry runs on.

use std::cell::RefCell;
use std::os::fd::AsFd as _;
use std::rc::Rc;
use std::time::{Duration, Instant};

use orion_broker::Topics;
use orion_server::WeakComm;
use shm_ring_doorbell::Doorbell;
use tokio::io::Interest;
use tokio::net::UnixDatagram;
use tracing::debug;

use crate::mapped::Mapped;

/// The least time between two wakes.
pub const WAKE_FLOOR: Duration = Duration::from_millis(1);

/// How the comm core is reached to tell publishers: set once it is known.
pub type CommSlot = Rc<RefCell<Option<WeakComm>>>;

/// A gateway's doorbell and what it wakes on.
pub struct Waking {
    topics: Rc<RefCell<Topics>>,
    comm: CommSlot,
    bell: Option<Bell>,
    /// The [`Mapped::marked_generation`] the publishers were last told of.
    told: Option<u64>,
    last: Instant,
}

struct Bell {
    doorbell: Doorbell,
    /// A copy of the doorbell's eventfd, which tokio is only ever asked whether it is
    /// readable.
    waiter: UnixDatagram,
    key: u32,
}

impl std::fmt::Debug for Waking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Waking")
            .field("key", &self.bell.as_ref().map(|bell| bell.key))
            .field("told", &self.told)
            .finish()
    }
}

impl Waking {
    /// A doorbell for a gateway reading `topics`. Without one (no eventfd to be had) the
    /// gateway turns at its period only. Call it inside the comm core's task set.
    #[must_use]
    pub fn new(topics: &Rc<RefCell<Topics>>, comm: CommSlot) -> Self {
        let bell = Doorbell::create().ok().and_then(|doorbell| {
            let (eventfd, page) = doorbell.bell_fds().ok()?;
            let watched = doorbell.as_fd().try_clone_to_owned().ok()?;
            let waiter =
                UnixDatagram::from_std(std::os::unix::net::UnixDatagram::from(watched)).ok()?;
            let key = topics.borrow_mut().add_waker(eventfd, page);
            Some(Bell {
                doorbell,
                waiter,
                key,
            })
        });
        if bell.is_none() {
            debug!("nt4: no doorbell; fields marked * are sent at the period");
        }
        Self {
            topics: topics.clone(),
            comm,
            bell,
            told: None,
            last: Instant::now()
                .checked_sub(WAKE_FLOOR)
                .unwrap_or_else(Instant::now),
        }
    }

    /// Has the publishers of `mapped`'s marked topics ring the doorbell, if what they are has
    /// changed since they were last told. Reaches the sessions through the comm core, so it
    /// waits for a later call while a service has them.
    pub fn tell(&mut self, mapped: &Mapped) {
        let Some(bell) = &self.bell else {
            return;
        };
        let generation = mapped.marked_generation();
        if self.told == Some(generation) {
            return;
        }
        let Some(comm) = self.comm.borrow().as_ref().and_then(WeakComm::upgrade) else {
            return;
        };
        let Ok(mut topics) = self.topics.try_borrow_mut() else {
            return;
        };
        let names = mapped.marked_topics();
        let told = comm.try_with_sessions(|sessions| topics.wake_on(bell.key, &names, sessions));
        if told.is_some() {
            self.told = Some(generation);
        }
    }

    /// Done when a field marked `*` of `mapped` is due a turn: it has a sample, its bound
    /// allows one, and [`WAKE_FLOOR`] has passed since the last. Sleeps on the doorbell while
    /// none has a sample. Never done without a doorbell.
    pub async fn due(&mut self, mapped: &RefCell<Mapped>) {
        let Some(bell) = self.bell.as_mut() else {
            return std::future::pending().await;
        };
        loop {
            let now = Instant::now();
            // Not borrowed across the sleep: the gateway's other work borrows it meanwhile.
            let due = mapped.borrow_mut().marked_due(now);
            if let Some(at) = due {
                // Awake: a publish costs its publisher a memory read until the next sleep.
                bell.doorbell.awake();
                let at = at.max(self.last + WAKE_FLOOR);
                if at > now {
                    tokio::time::sleep_until(at.into()).await;
                }
                self.last = Instant::now();
                return;
            }
            // Asleep, then one more look: a sample written in between is seen now, or rings.
            bell.doorbell.arm();
            if mapped.borrow_mut().marked_due(Instant::now()).is_some() {
                continue;
            }
            if bell.waiter.ready(Interest::READABLE).await.is_err() {
                return std::future::pending().await;
            }
            // Rung: tokio forgets it was, and the doorbell is emptied.
            let _ = bell.waiter.try_io(Interest::READABLE, || {
                Err::<(), _>(std::io::Error::from(std::io::ErrorKind::WouldBlock))
            });
            bell.doorbell.disarm();
        }
    }
}

impl Drop for Waking {
    fn drop(&mut self) {
        let Some(bell) = &self.bell else {
            return;
        };
        let Ok(mut topics) = self.topics.try_borrow_mut() else {
            return;
        };
        let comm = self.comm.borrow().as_ref().and_then(WeakComm::upgrade);
        let told = comm.and_then(|comm| {
            comm.try_with_sessions(|sessions| topics.remove_waker(bell.key, Some(sessions)))
        });
        if told.is_none() {
            topics.remove_waker(bell.key, None);
        }
    }
}
