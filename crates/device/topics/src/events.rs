//! Zero-alloc `#![no_std]` buffered diagnostic event emitter with automatic reconnect burst-flush.
//!
//! [`EventEmitter`] wraps an [`EventRing`] so firmware can record structured fault, boot,
//! thermal, or OTA rollback events at any time — including while disconnected from the host —
//! and automatically burst-flush them in exact ascending `seq` order once the [`Link`] session
//! reconnects and a host subscriber is attached.
//!
//! - **Zero heap allocation, `const fn new()`**
//! - **Zero `busy_drops`:** checks [`Link::is_free`] and computes an exact batch fit before
//!   encoding directly into the link send buffer.
//! - **Zero soft-float, zero integer division.**

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::events::{EventError, EventRecord, EventRing};

use crate::{PublishError, TopicState, Topics};

/// Conservative upper bound for `TOPIC_SAMPLE` frame + varint header overhead inside `Link<TX>`.
const SAMPLE_OVERHEAD_BYTES: usize = 40;

/// Configuration for [`EventEmitter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventEmitConfig {
    /// Maximum number of 20-byte [`EventRecord`]s packed into a single published batch (`1..=255`).
    pub max_batch_records: u8,
    /// Minimum interval in milliseconds between steady-state batch flushes (`0` = flush immediately
    /// whenever the link is free). Reconnect burst flushes bypass this pacing to drain backlogs
    /// quickly.
    pub min_flush_ms: u32,
    /// When `true` (default), keep events buffered until at least one host subscriber is attached
    /// (`TopicState::Open { subscribers >= 1 }`) so boot or offline events are never published
    /// into an unlistened topic.
    pub require_subscriber: bool,
}

impl EventEmitConfig {
    /// Defaults: up to 16 records per batch (328 bytes), immediate flush (`min_flush_ms = 0`),
    /// and wait for a host subscriber (`require_subscriber = true`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_batch_records: 16,
            min_flush_ms: 0,
            require_subscriber: true,
        }
    }
}

impl Default for EventEmitConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters maintained by [`EventEmitter`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EventEmitterStats {
    /// Total events accepted via [`EventEmitter::record`] or [`EventEmitter::record_raw`].
    pub events_recorded: u32,
    /// Total events flushed onto a [`Link`].
    pub events_flushed: u32,
    /// Total wire event batches staged onto a [`Link`].
    pub batches_sent: u32,
    /// Cumulative oldest events overwritten because the ring was full while disconnected/busy.
    pub dropped_when_full: u32,
    /// Number of [`Link::session`] transitions observed after the initial session.
    pub session_resets: u32,
    /// Number of batches flushed as part of an automatic post-reconnect burst.
    pub reconnect_flushes: u32,
}

impl EventEmitterStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            events_recorded: 0,
            events_flushed: 0,
            batches_sent: 0,
            dropped_when_full: 0,
            session_resets: 0,
            reconnect_flushes: 0,
        }
    }
}

/// Bounded `#![no_std]` diagnostic event ring with automatic session-reconnect burst-flush.
#[derive(Debug)]
pub struct EventEmitter<const CAP: usize> {
    ring: EventRing<CAP>,
    cfg: EventEmitConfig,
    session: Option<u32>,
    in_reconnect_burst: bool,
    has_flushed: bool,
    next_flush_ms: u32,
    stats: EventEmitterStats,
}

impl<const CAP: usize> EventEmitter<CAP> {
    /// Creates an emitter with [`EventEmitConfig::new`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(EventEmitConfig::new())
    }

    /// Creates an emitter with explicit [`EventEmitConfig`].
    #[must_use]
    pub const fn with_config(cfg: EventEmitConfig) -> Self {
        Self {
            ring: EventRing::new(),
            cfg,
            session: None,
            in_reconnect_burst: false,
            has_flushed: false,
            next_flush_ms: 0,
            stats: EventEmitterStats::new(),
        }
    }

    /// Records one structured event into the bounded ring, returning its assigned `seq`.
    ///
    /// Safe to call whether connected or disconnected. If the ring is full, the oldest buffered
    /// event is overwritten and [`Self::dropped_when_full`] increments.
    ///
    /// # Errors
    ///
    /// [`EventError::InvalidSeverity`] if `severity > event_severity::MAX`.
    pub fn record(
        &mut self,
        ts_us: u64,
        severity: u8,
        subsystem: u8,
        code: u16,
        arg0: u32,
    ) -> Result<u32, EventError> {
        let seq = self.ring.push(ts_us, severity, subsystem, code, arg0)?;
        self.stats.events_recorded = self.stats.events_recorded.wrapping_add(1);
        self.stats.dropped_when_full = self.ring.dropped_when_full();
        Ok(seq)
    }

    /// Inserts a pre-built [`EventRecord`] (for example restored from retained boot RAM).
    ///
    /// # Errors
    ///
    /// [`EventError::InvalidSeverity`] if `rec.severity > event_severity::MAX`.
    pub fn record_raw(&mut self, rec: EventRecord) -> Result<(), EventError> {
        self.ring.push_record(rec)?;
        self.stats.events_recorded = self.stats.events_recorded.wrapping_add(1);
        self.stats.dropped_when_full = self.ring.dropped_when_full();
        Ok(())
    }

    /// Number of events currently buffered waiting to flush.
    #[must_use]
    pub const fn pending(&self) -> usize {
        self.ring.len()
    }

    /// Whether no events are buffered.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    /// Whether the internal ring is currently full.
    #[must_use]
    pub const fn is_full(&self) -> bool {
        self.ring.is_full()
    }

    /// Cumulative oldest events overwritten while the ring was full.
    #[must_use]
    pub const fn dropped_when_full(&self) -> u32 {
        self.ring.dropped_when_full()
    }

    /// Next sequence number to be assigned by [`Self::record`].
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.ring.next_seq()
    }

    /// Cumulative emitter statistics.
    #[must_use]
    pub const fn stats(&self) -> EventEmitterStats {
        self.stats
    }

    /// Direct read-only view of the underlying [`EventRing`].
    #[must_use]
    pub const fn ring(&self) -> &EventRing<CAP> {
        &self.ring
    }

    /// Stages up to one batch of buffered events onto `link` as field `field` of `topic`.
    ///
    /// Returns the number of events popped and staged (`0` if nothing was sent because the ring
    /// is empty, the topic is not open, no subscriber is attached when `require_subscriber` is
    /// set, pacing has not elapsed, or the link is busy). Never increments `busy_drops` and never
    /// pops events unless transmission succeeded.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is invalid/refused or `TX` cannot fit even one event batch.
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        host_time_ns: u64,
    ) -> Result<usize, PublishError> {
        let cur_session = link.session();
        if cur_session != self.session {
            let had = self.session.is_some();
            self.session = cur_session;
            if had {
                self.stats.session_resets = self.stats.session_resets.wrapping_add(1);
            }
            if cur_session.is_some() && !self.ring.is_empty() {
                self.in_reconnect_burst = true;
            }
        }
        if self.ring.is_empty() {
            self.in_reconnect_burst = false;
            return Ok(0);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(0),
            Some(TopicState::Open { subscribers, .. }) => {
                if self.cfg.require_subscriber && subscribers == 0 {
                    return Ok(0);
                }
            }
        }
        if !self.in_reconnect_burst
            && self.cfg.min_flush_ms > 0
            && self.has_flushed
            && (now_ms.wrapping_sub(self.next_flush_ms) as i32) < 0
        {
            return Ok(0);
        }
        if !link.is_free() {
            return Ok(0);
        }

        let max_records = usize::from(self.cfg.max_batch_records.max(1));
        let max_payload = TX.saturating_sub(SAMPLE_OVERHEAD_BYTES);
        let (count, payload_len) = self.ring.batch_plan(max_records, max_payload);
        if count == 0 {
            return Err(PublishError::Link(SendError::TooLarge));
        }

        let ring = &self.ring;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            payload_len,
            |dst| {
                ring.encode_batch(count, dst)
                    .ok()
                    .and_then(|written| (written == payload_len).then_some(()))
            },
        )?;

        let popped = self.ring.pop_n(count);
        self.stats.events_flushed = self.stats.events_flushed.wrapping_add(popped as u32);
        self.stats.batches_sent = self.stats.batches_sent.wrapping_add(1);
        self.stats.dropped_when_full = self.ring.dropped_when_full();
        if self.in_reconnect_burst {
            if self.stats.session_resets > 0 {
                self.stats.reconnect_flushes = self.stats.reconnect_flushes.wrapping_add(1);
            }
            if self.ring.is_empty() {
                self.in_reconnect_burst = false;
            }
        }
        self.has_flushed = true;
        if self.cfg.min_flush_ms > 0 {
            self.next_flush_ms = now_ms.wrapping_add(self.cfg.min_flush_ms);
        }
        Ok(popped)
    }
}

impl<const CAP: usize> Default for EventEmitter<CAP> {
    fn default() -> Self {
        Self::new()
    }
}
