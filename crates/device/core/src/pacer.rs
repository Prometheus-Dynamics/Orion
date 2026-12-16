//! Zero-alloc priority and anti-starvation TX arbiter for microcontrollers.
//!
//! A device has one outbound application frame slot in [`Link`]. When firmware produces three
//! classes of traffic on the same link — urgent replies (action progress/results, firmware
//! status, declarations), small periodic latest-value telemetry, and large multi-chunk
//! bursts — [`TxPacer`] picks which lane gets the next frame in one closure call with no
//! borrow conflicts:
//!
//! - [`Lane::Urgent`] always goes first and is never throttled.
//! - [`Lane::High`] preempts [`Lane::Bulk`] for up to `high_quota` consecutive frames.
//! - Once `high_streak >= high_quota` (for `high_quota > 0`), [`Lane::Bulk`] is guaranteed a
//!   turn so high-rate telemetry can never starve large bursts.

use crate::Link;

/// Priority lane selected by [`TxPacer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    /// Control replies and time-critical responses (action progress/finish, firmware status).
    Urgent,
    /// Small periodic latest-value telemetry.
    High,
    /// Large multi-chunk transfers.
    Bulk,
}

/// Two-byte zero-alloc priority and anti-starvation TX arbiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxPacer {
    high_quota: u8,
    high_streak: u8,
}

impl Default for TxPacer {
    fn default() -> Self {
        Self::new(4)
    }
}

impl TxPacer {
    /// A pacer that lets up to `high_quota` consecutive [`Lane::High`] frames preempt
    /// [`Lane::Bulk`] before guaranteeing [`Lane::Bulk`] a turn.
    ///
    /// Pass `0` for strict priority ([`Lane::High`] always ahead of [`Lane::Bulk`]).
    #[must_use]
    pub const fn new(high_quota: u8) -> Self {
        Self {
            high_quota,
            high_streak: 0,
        }
    }

    /// Strict priority: [`Lane::Urgent`], then [`Lane::High`], then [`Lane::Bulk`].
    #[must_use]
    pub const fn strict() -> Self {
        Self::new(0)
    }

    /// Which non-urgent lane (`High` or `Bulk`) should be tried first next.
    #[must_use]
    pub const fn prefer(&self) -> Lane {
        if self.high_quota != 0 && self.high_streak >= self.high_quota {
            Lane::Bulk
        } else {
            Lane::High
        }
    }

    /// Updates internal anti-starvation state after a frame from `lane` was sent.
    pub fn record(&mut self, lane: Lane) {
        match lane {
            Lane::Urgent => {}
            Lane::High => {
                self.high_streak = self.high_streak.saturating_add(1);
            }
            Lane::Bulk => {
                self.high_streak = 0;
            }
        }
    }

    /// Resets the consecutive `High` streak counter.
    pub fn reset(&mut self) {
        self.high_streak = 0;
    }

    /// Schedules at most one frame into `link` if `link.is_free()`.
    ///
    /// Returns `Ok(false)` immediately when `!link.is_free()` (never causing `busy_drops`).
    /// Otherwise tries [`Lane::Urgent`] first, then arbitrates [`Lane::High`] vs [`Lane::Bulk`]
    /// according to [`TxPacer::prefer`], falling back to the other lane if the preferred one
    /// has nothing to send.
    ///
    /// # Errors
    ///
    /// Propagates any error returned by `try_send`.
    pub fn schedule_one<const TX: usize, E>(
        &mut self,
        link: &mut Link<TX>,
        mut try_send: impl FnMut(Lane, &mut Link<TX>) -> Result<bool, E>,
    ) -> Result<bool, E> {
        if !link.is_free() {
            return Ok(false);
        }
        if try_send(Lane::Urgent, link)? {
            self.record(Lane::Urgent);
            return Ok(true);
        }
        match self.prefer() {
            Lane::High => {
                if try_send(Lane::High, link)? {
                    self.record(Lane::High);
                    return Ok(true);
                }
                if try_send(Lane::Bulk, link)? {
                    self.record(Lane::Bulk);
                    return Ok(true);
                }
            }
            Lane::Bulk | Lane::Urgent => {
                if try_send(Lane::Bulk, link)? {
                    self.record(Lane::Bulk);
                    return Ok(true);
                }
                // Bulk is idle: reset the streak so High does not re-probe Bulk on every call.
                self.high_streak = 0;
                if try_send(Lane::High, link)? {
                    self.record(Lane::High);
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}
