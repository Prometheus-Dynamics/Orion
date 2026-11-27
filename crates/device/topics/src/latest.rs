//! Bounded, zero-alloc latest-value coalescing queue for periodic device telemetry.
//!
//! When a microcontroller streams both small periodic samples (status, health, sensors) and
//! large multi-chunk bursts over a single [`Link`], calling [`Topics::publish`] directly while
//! the link is occupied returns [`SendError::Busy`]. [`LatestQueue`] decouples producing small
//! samples from draining them onto the link:
//!
//! - Pushing a newer sample for an already-queued `(topic, field)` overwrites the older value
//!   in place (**latest-wins**), keeping its FIFO place so fast producers never starve other
//!   topics and never accumulate stale backlogs.
//! - If all `SLOTS` hold distinct `(topic, field)` pairs, pushing another evicts the oldest
//!   slot (**bounded drop-oldest**).
//! - [`LatestQueue::flush_one`] and [`LatestQueue::flush_wanted`] check [`Link::is_free`] first,
//!   so draining into a busy link never triggers [`SendError::Busy`] or `busy_drops`.

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;

use crate::{PublishError, TopicState, Topics};

/// Counters kept by a [`LatestQueue`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LatestStats {
    /// Samples successfully staged onto a [`Link`].
    pub sent: u32,
    /// Pending samples overwritten in place by a newer value for the same `(topic, field)`.
    pub coalesced: u32,
    /// Oldest pending samples evicted because all slots held distinct `(topic, field)` pairs.
    pub evicted: u32,
}

impl LatestStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            sent: 0,
            coalesced: 0,
            evicted: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Slot<const MAX: usize> {
    occupied: bool,
    order: u32,
    topic: usize,
    field: u16,
    time_ns: u64,
    flags: SampleFlags,
    len: usize,
    buf: [u8; MAX],
}

impl<const MAX: usize> Slot<MAX> {
    const EMPTY: Self = Self {
        occupied: false,
        order: 0,
        topic: 0,
        field: 0,
        time_ns: 0,
        flags: SampleFlags::NONE,
        len: 0,
        buf: [0; MAX],
    };
}

/// Returns `true` when sequence `a` is strictly older than `b` (wrapping-safe within `2^31`).
#[inline]
const fn older(a: u32, b: u32) -> bool {
    (a.wrapping_sub(b) as i32) < 0
}

/// Bounded zero-alloc latest-value queue holding up to `SLOTS` pending samples of at most
/// `MAX` payload bytes each.
///
/// Designed to run ahead of large multi-chunk bursts inside a cooperative TX loop (such as
/// `pump_burst` or `pump_burst_paced`) so small periodic telemetry is never starved or lost to
/// `SendError::Busy`.
#[derive(Debug)]
pub struct LatestQueue<const SLOTS: usize, const MAX: usize> {
    slots: [Slot<MAX>; SLOTS],
    len: usize,
    next_order: u32,
    stats: LatestStats,
}

impl<const SLOTS: usize, const MAX: usize> Default for LatestQueue<SLOTS, MAX> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const SLOTS: usize, const MAX: usize> LatestQueue<SLOTS, MAX> {
    /// An empty queue with zeroed counters.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            slots: [Slot::EMPTY; SLOTS],
            len: 0,
            next_order: 0,
            stats: LatestStats::new(),
        }
    }

    /// Number of pending samples currently held.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether no samples are pending.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Maximum number of distinct `(topic, field)` samples held simultaneously.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        SLOTS
    }

    /// Maximum payload bytes per queued sample.
    #[must_use]
    pub const fn max_payload(&self) -> usize {
        MAX
    }

    /// Snapshot of cumulative send, coalesce, and eviction counters.
    #[must_use]
    pub const fn stats(&self) -> LatestStats {
        self.stats
    }

    /// Resets the counters to zero without discarding pending samples.
    pub fn reset_stats(&mut self) {
        self.stats = LatestStats::new();
    }

    /// Discards all pending samples (for example after a session reconnect).
    pub fn clear(&mut self) {
        for slot in &mut self.slots {
            slot.occupied = false;
        }
        self.len = 0;
    }

    /// Stages a latest-value sample with `SampleFlags::NONE`.
    ///
    /// Returns `Ok(true)` if an older pending sample was coalesced or evicted, or `Ok(false)`
    /// if placed into a free slot.
    ///
    /// # Errors
    ///
    /// [`SendError::TooLarge`] if `payload.len() > MAX` or `SLOTS == 0`.
    pub fn push(
        &mut self,
        topic: usize,
        field: u16,
        time_ns: u64,
        payload: &[u8],
    ) -> Result<bool, SendError> {
        self.push_flagged(topic, field, (time_ns, SampleFlags::NONE), payload)
    }

    /// Stages a latest-value sample with explicit [`SampleFlags`].
    ///
    /// # Errors
    ///
    /// [`SendError::TooLarge`] if `payload.len() > MAX` or `SLOTS == 0`.
    pub fn push_flagged(
        &mut self,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        payload: &[u8],
    ) -> Result<bool, SendError> {
        self.push_with(topic, field, (time_ns, flags), payload.len(), |dst| {
            // Same length by construction; zip avoids slice_len_mismatch panic formatting.
            for (to, from) in dst.iter_mut().zip(payload) {
                *to = *from;
            }
            Some(())
        })
    }

    /// Stages a latest-value sample of known byte length `len`, letting `write` fill the exact
    /// `len`-byte slice straight inside the slot buffer with no intermediate copy.
    ///
    /// Return `Some(())` once the payload has been written, or `None` to abort without modifying
    /// the queue.
    ///
    /// # Errors
    ///
    /// [`SendError::TooLarge`] if `len > MAX`, `SLOTS == 0`, or `write` returns `None`.
    pub fn push_with(
        &mut self,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        len: usize,
        write: impl FnOnce(&mut [u8]) -> Option<()>,
    ) -> Result<bool, SendError> {
        if SLOTS == 0 || len > MAX {
            return Err(SendError::TooLarge);
        }
        // 1. Coalesce in place if `(topic, field)` is already pending, preserving its FIFO order.
        let mut match_idx: Option<usize> = None;
        let mut free_idx: Option<usize> = None;
        let mut oldest_idx: Option<usize> = None;
        for (idx, slot) in self.slots.iter().enumerate() {
            if slot.occupied {
                if slot.topic == topic && slot.field == field {
                    match_idx = Some(idx);
                    break;
                }
                if oldest_idx.is_none_or(|best| {
                    self.slots
                        .get(best)
                        .is_some_and(|b| older(slot.order, b.order))
                }) {
                    oldest_idx = Some(idx);
                }
            } else if free_idx.is_none() {
                free_idx = Some(idx);
            }
        }

        if let Some(idx) = match_idx {
            let slot = self.slots.get_mut(idx).ok_or(SendError::TooLarge)?;
            let dst = slot.buf.get_mut(..len).ok_or(SendError::TooLarge)?;
            if write(dst).is_none() {
                slot.occupied = false;
                self.len = self.len.saturating_sub(1);
                return Err(SendError::TooLarge);
            }
            slot.time_ns = time_ns;
            slot.flags = flags;
            slot.len = len;
            self.stats.coalesced = self.stats.coalesced.wrapping_add(1);
            return Ok(true);
        }

        let (idx, evicted) = match free_idx {
            Some(idx) => (idx, false),
            None => (oldest_idx.ok_or(SendError::TooLarge)?, true),
        };
        let slot = self.slots.get_mut(idx).ok_or(SendError::TooLarge)?;
        let dst = slot.buf.get_mut(..len).ok_or(SendError::TooLarge)?;
        if write(dst).is_none() {
            if evicted {
                slot.occupied = false;
                self.len = self.len.saturating_sub(1);
            }
            return Err(SendError::TooLarge);
        }
        slot.topic = topic;
        slot.field = field;
        slot.time_ns = time_ns;
        slot.flags = flags;
        slot.len = len;
        slot.order = self.next_order;
        self.next_order = self.next_order.wrapping_add(1);
        slot.occupied = true;
        if evicted {
            self.stats.evicted = self.stats.evicted.wrapping_add(1);
            Ok(true)
        } else {
            self.len += 1;
            Ok(false)
        }
    }

    /// Fast path: publishes `payload` directly into `link` with zero extra copy when
    /// `link.is_free() && topics.is_open(topic)` (dropping any older pending sample for the same
    /// `(topic, field)`); otherwise stages `payload` into this latest-value queue without
    /// touching `link` (zero `busy_drops`).
    ///
    /// Returns `Ok(true)` if the sample was published immediately onto `link`, or `Ok(false)` if
    /// it was staged in the queue for later flushing.
    ///
    /// # Errors
    ///
    /// [`SendError::TooLarge`] if `payload.len() > MAX`, `SLOTS == 0`, or the frame exceeds
    /// `link.max_frame()`.
    pub fn publish_or_push<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        payload: &[u8],
    ) -> Result<bool, SendError> {
        if SLOTS == 0 || payload.len() > MAX {
            return Err(SendError::TooLarge);
        }
        if link.is_free() && topics.is_open(topic) {
            // Drop any stale queued sample for the same `(topic, field)`.
            for slot in &mut self.slots {
                if slot.occupied && slot.topic == topic && slot.field == field {
                    slot.occupied = false;
                    self.len = self.len.saturating_sub(1);
                    self.stats.coalesced = self.stats.coalesced.wrapping_add(1);
                    break;
                }
            }
            match topics.publish_parts_flagged(link, topic, field, time_ns, flags, &[payload]) {
                Ok(_) => {
                    self.stats.sent = self.stats.sent.wrapping_add(1);
                    return Ok(true);
                }
                Err(PublishError::Link(SendError::TooLarge)) => return Err(SendError::TooLarge),
                Err(_) => {}
            }
        }
        let _ = self.push_flagged(topic, field, (time_ns, flags), payload)?;
        Ok(false)
    }

    /// Publishes the oldest ready pending sample onto `link` if `link.is_free()`.
    ///
    /// Samples whose topic is not yet `Open` are left queued without blocking already-open
    /// topics. Returns `Ok(true)` when a frame was staged onto `link`, or `Ok(false)` when the
    /// queue has nothing ready or `link` is busy (never incrementing `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`] if encoding or framing into `link` fails (for example `TooLarge`).
    pub fn flush_one<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
    ) -> Result<bool, PublishError> {
        self.flush_inner(topics, link, false)
    }

    /// As [`LatestQueue::flush_one`], but only publishes samples whose topic currently has at
    /// least one subscriber (`subscribers > 0`), discarding pending samples for open topics
    /// that nobody is listening to.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if encoding or framing into `link` fails.
    pub fn flush_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
    ) -> Result<bool, PublishError> {
        self.flush_inner(topics, link, true)
    }

    fn flush_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        only_wanted: bool,
    ) -> Result<bool, PublishError> {
        if self.len == 0 || !link.is_free() {
            return Ok(false);
        }
        let mut pick: Option<usize> = None;
        for idx in 0..SLOTS {
            let Some(slot) = self.slots.get_mut(idx) else {
                break;
            };
            if !slot.occupied {
                continue;
            }
            match topics.state(slot.topic) {
                Some(TopicState::Open { subscribers, .. }) => {
                    if only_wanted && subscribers == 0 {
                        slot.occupied = false;
                        self.len = self.len.saturating_sub(1);
                        continue;
                    }
                    let order = slot.order;
                    let is_older = pick.is_none_or(|best| {
                        self.slots.get(best).is_some_and(|b| older(order, b.order))
                    });
                    if is_older {
                        pick = Some(idx);
                    }
                }
                Some(TopicState::Refused { .. }) | None => {
                    slot.occupied = false;
                    self.len = self.len.saturating_sub(1);
                }
                Some(TopicState::Declaring(_)) => {}
            }
        }
        let Some(idx) = pick else {
            return Ok(false);
        };
        let Some(slot) = self.slots.get_mut(idx) else {
            return Ok(false);
        };
        let payload = slot
            .buf
            .get(..slot.len)
            .ok_or(PublishError::Link(SendError::TooLarge))?;
        let result = topics.publish_parts_flagged(
            link,
            slot.topic,
            slot.field,
            slot.time_ns,
            slot.flags,
            &[payload],
        );
        match result {
            Ok(_) => {
                slot.occupied = false;
                self.len = self.len.saturating_sub(1);
                self.stats.sent = self.stats.sent.wrapping_add(1);
                Ok(true)
            }
            Err(err @ (PublishError::NoSuchTopic | PublishError::Link(SendError::TooLarge))) => {
                // Drop permanently unsendable sample so it cannot wedge the queue.
                slot.occupied = false;
                self.len = self.len.saturating_sub(1);
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}
