//! Zero-alloc `#![no_std]` periodic [`HealthBeacon`] reporter for microcontrollers.
//!
//! [`HealthReporter`] emits a fixed 24-byte [`HealthBeacon`] on a configurable cadence (default
//! `500 ms`) and optionally right after a new session starts so host monitors observe the device
//! `Online` (or `Rebooted`) immediately after reconnect.
//!
//! - **Zero heap allocation, `const fn new()`**
//! - **Zero `busy_drops`:** checks [`Link::is_free`] before staging and invokes the caller's
//!   `build` closure lazily only when actually ready to transmit.
//! - **Zero soft-float, zero 64-bit division.**

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::health::{HEALTH_BEACON_LEN, HealthBeacon};

use crate::{PublishError, TopicState, Topics};

/// Cadence and reconnect configuration for [`HealthReporter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthReportConfig {
    /// Heartbeat period in milliseconds (default `500`).
    pub period_ms: u32,
    /// Whether to emit an immediate beacon as soon as a new link session opens (default `true`).
    pub immediate_on_session: bool,
}

impl HealthReportConfig {
    /// Default configuration: `period_ms = 500`, `immediate_on_session = true`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            period_ms: 500,
            immediate_on_session: true,
        }
    }
}

impl Default for HealthReportConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters kept by [`HealthReporter`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HealthReporterStats {
    /// Total health beacons staged onto a [`Link`].
    pub beacons_sent: u32,
    /// Session changes observed on the [`Link`].
    pub session_resets: u32,
}

impl HealthReporterStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            beacons_sent: 0,
            session_resets: 0,
        }
    }
}

/// Periodic `#![no_std]` [`HealthBeacon`] emitter backed by a topic field.
#[derive(Debug)]
pub struct HealthReporter {
    cfg: HealthReportConfig,
    session: Option<u32>,
    next_due_ms: u32,
    due_now: bool,
    stats: HealthReporterStats,
}

impl Default for HealthReporter {
    fn default() -> Self {
        Self::new()
    }
}

impl HealthReporter {
    /// Creates a reporter with default [`HealthReportConfig`] (`500 ms` cadence).
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(HealthReportConfig::new())
    }

    /// Creates a reporter with explicit [`HealthReportConfig`].
    #[must_use]
    pub const fn with_config(cfg: HealthReportConfig) -> Self {
        Self {
            cfg,
            session: None,
            next_due_ms: 0,
            due_now: cfg.immediate_on_session,
            stats: HealthReporterStats::new(),
        }
    }

    /// Cumulative counters.
    #[must_use]
    pub const fn stats(&self) -> HealthReporterStats {
        self.stats
    }

    /// Resets cumulative counters without altering schedule state.
    pub fn reset_stats(&mut self) {
        self.stats = HealthReporterStats::new();
    }

    /// Requests an immediate beacon on the next [`Self::poll`] (for example when a fault flag
    /// changes).
    pub fn trigger_now(&mut self) {
        self.due_now = true;
    }

    /// Whether a beacon is due at monotonic `now_ms`.
    #[must_use]
    pub const fn is_due(&self, now_ms: u32) -> bool {
        self.due_now || (now_ms.wrapping_sub(self.next_due_ms) as i32) >= 0
    }

    /// Stages a [`HealthBeacon`] onto `link` as one sample of `(topic, field)` at `host_time_ns`
    /// if a beacon is due, `topic` is open, and `link.is_free()`.
    ///
    /// Calls `build` lazily only when ready to encode straight into the link's send buffer.
    /// Returns `Ok(true)` if a beacon was staged, or `Ok(false)` if not yet due, declaring, or
    /// `link` is occupied (never incrementing `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is out of range, refused, or `build()` returned an invalid
    /// beacon (for example `cpu_permille > 1000`).
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        host_time_ns: u64,
        build: impl FnOnce() -> HealthBeacon,
    ) -> Result<bool, PublishError> {
        let cur_session = link.session();
        if cur_session != self.session {
            let had = self.session.is_some();
            self.session = cur_session;
            if had {
                self.stats.session_resets = self.stats.session_resets.wrapping_add(1);
            }
            if cur_session.is_some() && self.cfg.immediate_on_session {
                self.due_now = true;
            }
        }
        if !self.is_due(now_ms) {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { .. }) => {}
        }
        if !link.is_free() {
            return Ok(false);
        }
        let beacon = build();
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            HEALTH_BEACON_LEN,
            |dst| beacon.encode(dst).map(|_| ()),
        )?;
        self.due_now = false;
        let period = if self.cfg.period_ms == 0 {
            1
        } else {
            self.cfg.period_ms
        };
        self.next_due_ms = now_ms.wrapping_add(period);
        self.stats.beacons_sent = self.stats.beacons_sent.wrapping_add(1);
        Ok(true)
    }
}
