//! Zero-alloc `#![no_std]` 2-way clock-synchronization client and estimator.
//!
//! Sends [`orion_wire::kind::TIME_REQUEST`] probes to the host comm core's native `TimeService`
//! and filters the returned [`orion_wire::kind::TIME_REPLY`] timestamps using a fixed-window
//! median filter followed by a power-of-2 shift EWMA.
//!
//! - **Zero heap allocation, `const fn new()`:** fixed `[i64; 5]` median window.
//! - **Zero soft-float, zero 64-bit division on RV32IMC:** uses arithmetic right shifts (`>> 1`,
//!   `>> ewma_shift`) and exact division-free `ns_to_us` reciprocal math.
//! - **Automatic session re-lock:** resets its filter and immediately bursts fast probes whenever
//!   `link.session()` changes (for example after an OTA reboot or cable reconnect).
//! - **Zero `busy_drops`:** checks [`Link::is_free`] before staging a request.

use orion_device_core::Link;
use orion_wire::clock::{CLOCK_MONOTONIC, SyncReply, SyncRequest, ns_to_us_i64, ns_to_us_u64};
use orion_wire::{FrameView, kind};

/// Fixed median-filter window size (odd so the middle element is exact without division).
const WINDOW: usize = 5;

/// Tuning parameters for [`ClockSync`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockConfig {
    /// Requested host clock (`CLOCK_MONOTONIC = 1` for topic sample alignment, `CLOCK_REALTIME = 0`
    /// for wall time).
    pub clock: u8,
    /// Steady-state beacon interval once the median window is full, in milliseconds.
    pub poll_ms: u32,
    /// Fast initial-lock / post-reconnect beacon interval until `WINDOW` samples arrive, in ms.
    pub fast_poll_ms: u32,
    /// Retry interval when an in-flight probe gets no reply, in milliseconds.
    pub retry_ms: u32,
    /// Outlier rejection threshold in microseconds once locked (`0` disables RTT gating).
    pub max_rtt_us: u32,
    /// Power-of-2 shift for post-median EWMA smoothing (`0..=6`; `2` = `1/4` step).
    pub ewma_shift: u8,
}

impl ClockConfig {
    /// Defaults suitable for USB, serial, TCP, and CAN links aligned to host `CLOCK_MONOTONIC`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            clock: CLOCK_MONOTONIC,
            poll_ms: 1_000,
            fast_poll_ms: 40,
            retry_ms: 250,
            max_rtt_us: 50_000,
            ewma_shift: 2,
        }
    }
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters kept by [`ClockSync`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClockStats {
    /// `TIME_REQUEST` probes staged onto the link.
    pub requests: u32,
    /// Accepted `TIME_REPLY` samples folded into the estimator.
    pub replies: u32,
    /// Replies rejected for exceeding `max_rtt_us` while already locked.
    pub rejected: u32,
    /// Automatic filter resets triggered by a new session (`link.session()` changed).
    pub relocks: u32,
}

impl ClockStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            requests: 0,
            replies: 0,
            rejected: 0,
            relocks: 0,
        }
    }
}

/// What a received frame meant to [`ClockSync`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockHeard {
    /// Not a `TIME_REPLY`: pass to another layer.
    Other,
    /// A `TIME_REPLY` that did not match the in-flight probe or could not be decoded.
    Quiet,
    /// A matching reply whose RTT exceeded `max_rtt_us` while already locked (ignored).
    Rejected {
        /// Measured RTT in microseconds.
        rtt_us: u32,
    },
    /// A valid reply was folded into the median/EWMA estimator.
    Updated {
        /// Filtered `host - local` offset in microseconds.
        offset_us: i64,
        /// Latest accepted RTT in microseconds.
        rtt_us: u32,
    },
}

/// Zero-alloc `#![no_std]` 2-way clock-sync beacon and median+EWMA offset estimator.
#[derive(Debug)]
pub struct ClockSync {
    config: ClockConfig,
    session: Option<u32>,
    inflight_sent_ns: Option<u64>,
    inflight_ms: u32,
    last_reply_ms: u32,
    window: [i64; WINDOW],
    win_len: u8,
    win_pos: u8,
    offset_ns: i64,
    rtt_ns: u64,
    min_rtt_us: u32,
    locked: bool,
    stats: ClockStats,
}

impl Default for ClockSync {
    fn default() -> Self {
        Self::new()
    }
}

impl ClockSync {
    /// Creates an unlocked `ClockSync` with default [`ClockConfig`] (`CLOCK_MONOTONIC`).
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(ClockConfig::new())
    }

    /// Creates an unlocked `ClockSync` with explicit tuning parameters.
    #[must_use]
    pub const fn with_config(config: ClockConfig) -> Self {
        Self {
            config,
            session: None,
            inflight_sent_ns: None,
            inflight_ms: 0,
            last_reply_ms: 0,
            window: [0; WINDOW],
            win_len: 0,
            win_pos: 0,
            offset_ns: 0,
            rtt_ns: 0,
            min_rtt_us: u32::MAX,
            locked: false,
            stats: ClockStats::new(),
        }
    }

    /// Whether at least one valid 2-way sync reply has locked the offset in this session.
    #[must_use]
    pub const fn is_locked(&self) -> bool {
        self.locked
    }

    /// Whether the full median window (`5` accepted replies) has been populated in this session.
    #[must_use]
    pub const fn is_settled(&self) -> bool {
        self.win_len as usize >= WINDOW
    }

    /// Filtered `host_ns - local_ns` offset in nanoseconds (`0` before lock).
    #[must_use]
    pub const fn offset_ns(&self) -> i64 {
        self.offset_ns
    }

    /// Filtered `host_us - local_us` offset in microseconds (zero 64-bit division).
    #[must_use]
    pub const fn offset_us(&self) -> i64 {
        ns_to_us_i64(self.offset_ns)
    }

    /// Latest accepted round-trip time in microseconds (zero 64-bit division).
    #[must_use]
    pub const fn rtt_us(&self) -> u32 {
        let us = ns_to_us_u64(self.rtt_ns);
        if us > u32::MAX as u64 {
            u32::MAX
        } else {
            us as u32
        }
    }

    /// Minimum accepted round-trip time seen in this session, in microseconds (`u32::MAX` before
    /// the first accepted reply).
    #[must_use]
    pub const fn min_rtt_us(&self) -> u32 {
        self.min_rtt_us
    }

    /// Converts a local monotonic timestamp in nanoseconds to the aligned host clock.
    ///
    /// Returns `local_ns` unchanged while unlocked.
    #[must_use]
    pub const fn to_host_ns(&self, local_ns: u64) -> u64 {
        if self.locked {
            local_ns.wrapping_add_signed(self.offset_ns)
        } else {
            local_ns
        }
    }

    /// Converts a local monotonic timestamp in microseconds to the aligned host clock.
    ///
    /// Returns `local_us` unchanged while unlocked.
    #[must_use]
    pub const fn to_host_us(&self, local_us: u64) -> u64 {
        if self.locked {
            local_us.wrapping_add_signed(self.offset_us())
        } else {
            local_us
        }
    }

    /// Cumulative request, reply, rejection, and relock counters.
    #[must_use]
    pub const fn stats(&self) -> ClockStats {
        self.stats
    }

    /// Resets the estimator state (for example after a local clock step or manual relock).
    pub fn reset(&mut self) {
        self.inflight_sent_ns = None;
        self.win_len = 0;
        self.win_pos = 0;
        self.offset_ns = 0;
        self.rtt_ns = 0;
        self.min_rtt_us = u32::MAX;
        self.locked = false;
    }

    /// Drives the 2-way sync beacon: resets on a new session, retries unanswered probes, and
    /// sends periodic probes while `link.is_free()`.
    ///
    /// Returns `true` if a `TIME_REQUEST` frame was staged onto `link` (never incrementing
    /// `busy_drops`).
    pub fn poll<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        now_ms: u32,
        now_local_ns: u64,
    ) -> bool {
        let Some(session) = link.session() else {
            return false;
        };
        if self.session != Some(session) {
            if self.session.is_some() {
                self.stats.relocks = self.stats.relocks.wrapping_add(1);
            }
            self.session = Some(session);
            self.reset();
        }
        if !link.is_free() {
            return false;
        }
        let due = if self.inflight_sent_ns.is_some() {
            now_ms.wrapping_sub(self.inflight_ms) >= self.config.retry_ms
        } else if self.win_len == 0 {
            true
        } else {
            let period = if (self.win_len as usize) < WINDOW {
                self.config.fast_poll_ms
            } else {
                self.config.poll_ms
            };
            now_ms.wrapping_sub(self.last_reply_ms) >= period
        };
        if !due {
            return false;
        }
        // Keep `sent_ns` non-zero so it is always a distinct valid token.
        let sent_ns = if now_local_ns == 0 { 1 } else { now_local_ns };
        let req = SyncRequest {
            sent_ns,
            clock: self.config.clock,
        };
        if link
            .send_with(kind::TIME_REQUEST, |out| req.encode(out))
            .is_ok()
        {
            self.inflight_sent_ns = Some(sent_ns);
            self.inflight_ms = now_ms;
            self.stats.requests = self.stats.requests.wrapping_add(1);
            true
        } else {
            false
        }
    }

    /// Feeds an incoming frame into the clock-sync estimator together with the local monotonic
    /// receive timestamp `now_local_ns` (and millisecond counter `now_ms`).
    pub fn handle(&mut self, frame: &FrameView<'_>, now_ms: u32, now_local_ns: u64) -> ClockHeard {
        if frame.kind() != kind::TIME_REPLY {
            return ClockHeard::Other;
        }
        let Some(expected_sent) = self.inflight_sent_ns else {
            return ClockHeard::Quiet;
        };
        let Some(reply) = SyncReply::decode(frame.payload()) else {
            return ClockHeard::Quiet;
        };
        if reply.sent_ns != expected_sent {
            return ClockHeard::Quiet;
        }
        self.inflight_sent_ns = None;
        self.last_reply_ms = now_ms;

        let Some(sample) = reply.sample(now_local_ns) else {
            return ClockHeard::Quiet;
        };
        let rtt_us = sample.rtt_us();
        if self.locked && self.config.max_rtt_us > 0 && rtt_us > self.config.max_rtt_us {
            self.stats.rejected = self.stats.rejected.wrapping_add(1);
            return ClockHeard::Rejected { rtt_us };
        }

        // Push into the fixed circular median window.
        let pos = usize::from(self.win_pos);
        if let Some(slot) = self.window.get_mut(pos) {
            *slot = sample.offset_ns;
        }
        self.win_pos = if pos + 1 >= WINDOW {
            0
        } else {
            (pos + 1) as u8
        };
        if (self.win_len as usize) < WINDOW {
            self.win_len += 1;
        }

        let median = median_of(&self.window, usize::from(self.win_len));
        if !self.locked || self.win_len <= 2 {
            self.offset_ns = median;
            self.locked = true;
        } else {
            let shift = self.config.ewma_shift.min(6);
            let delta = median.wrapping_sub(self.offset_ns);
            self.offset_ns = self.offset_ns.wrapping_add(delta >> shift);
        }
        self.rtt_ns = sample.rtt_ns;
        if rtt_us < self.min_rtt_us {
            self.min_rtt_us = rtt_us;
        }
        self.stats.replies = self.stats.replies.wrapping_add(1);
        ClockHeard::Updated {
            offset_us: self.offset_us(),
            rtt_us,
        }
    }
}

/// Computes the exact median of the first `len` (`1..=WINDOW`) entries using insertion sort on
/// the stack (zero allocation, zero panics, zero division).
fn median_of(window: &[i64; WINDOW], len: usize) -> i64 {
    let n = if len > WINDOW { WINDOW } else { len };
    let mut sorted = *window;
    let mut i = 1_usize;
    while i < n {
        let key = sorted[i];
        let mut j = i;
        while j > 0 && sorted[j - 1] > key {
            sorted[j] = sorted[j - 1];
            j -= 1;
        }
        sorted[j] = key;
        i += 1;
    }
    sorted[n >> 1]
}
