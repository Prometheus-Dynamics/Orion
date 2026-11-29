//! Node-side zero-alloc `#![no_std]` pacing command responder ([`PacingNodeResponder`]) with
//! idempotent sequence replay, hardware bounds clamping, and safe exposure-first gating.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::pacing::{
    PACING_ACK_LEN, PC_FLAG_REQUIRE_ACK, PC_FLAG_SAFE_EXPOSURE_FIRST, PacingAckFrame,
    PacingAckStatus, PacingAction, PacingCommandFrame, PacingError,
};

use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;
const ACK_RING_MASK: usize = ACK_RING_CAP - 1;

/// Sensor VTS / period / exposure hardware capabilities enforced by [`PacingNodeResponder`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacingHardwareCaps {
    /// Lowest supported sensor VTS register value (`>= 1`).
    pub vts_lo: u32,
    /// Highest supported sensor VTS register value (`<= PACING_VTS_HI`).
    pub vts_hi: u32,
    /// Default operating VTS restored on [`PacingAction::RestoreDefault`].
    pub default_vts: u32,
    /// Shortest supported frame period in microseconds (`>= 1_000`).
    pub period_lo_us: u32,
    /// Longest supported frame period in microseconds (`<= 2_000_000`).
    pub period_hi_us: u32,
    /// Default operating frame period in microseconds (e.g. `16_666` for 60 Hz).
    pub default_period_us: u32,
    /// Shortest supported exposure in microseconds.
    pub exposure_lo_us: u32,
    /// Longest supported exposure in microseconds.
    pub exposure_hi_us: u32,
    /// Default operating exposure in microseconds.
    pub default_exposure_us: u32,
    /// Mandatory blanking headroom (us) preserved when [`PC_FLAG_SAFE_EXPOSURE_FIRST`] is set.
    pub exposure_margin_us: u32,
}

impl PacingHardwareCaps {
    /// Typical 60 Hz rolling/global-shutter camera sensor bounds.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            vts_lo: 600,
            vts_hi: 4_096,
            default_vts: 1_200,
            period_lo_us: 8_333,
            period_hi_us: 100_000,
            default_period_us: 16_666,
            exposure_lo_us: 50,
            exposure_hi_us: 30_000,
            default_exposure_us: 4_000,
            exposure_margin_us: 500,
        }
    }
}

impl Default for PacingHardwareCaps {
    fn default() -> Self {
        Self::new()
    }
}

/// Active applied hardware pacing state on a camera node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacingActiveState {
    /// Currently applied sensor VTS.
    pub vts: u32,
    /// Currently applied frame period in microseconds.
    pub period_us: u32,
    /// Currently applied exposure in microseconds.
    pub exposure_us: u32,
    /// Currently applied slice count.
    pub slices: u16,
    /// Remaining timing headroom (`period_us.saturating_sub(exposure_us)`).
    pub headroom_us: u32,
}

/// Outcome returned by [`PacingNodeResponder::handle_cmd_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacingCmdOutcome {
    /// Fresh command applied (or clamped / already-at-target) and ACK generated.
    Processed(PacingAckFrame),
    /// Duplicate `cmd_seq` detected: cached `"PA"` ACK replayed without double-applying.
    DuplicateReplayed(PacingAckFrame),
    /// Older out-of-order `cmd_seq` rejected without mutating hardware state.
    StaleRejected {
        /// Rejected sequence number.
        seq: u32,
        /// Last applied sequence number.
        last_seq: u32,
    },
    /// Valid command from an unauthorized coordinator rejected fail-closed.
    WrongCoordinator {
        /// Coordinator ID inside the command.
        coordinator_id: u32,
    },
}

/// Cumulative counters kept by [`PacingNodeResponder`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PacingResponderStats {
    /// Total unique commands applied (`Applied | Clamped | AlreadyAtTarget`).
    pub apply_count: u32,
    /// Total commands clamped to hardware limits (`PacingAckStatus::Clamped`).
    pub clamped_count: u32,
    /// Total duplicate `cmd_seq` commands that replayed cached `"PA"` without double-applying.
    pub duplicate_replays: u32,
    /// Total out-of-order stale `cmd_seq` commands rejected.
    pub stale_rejected: u32,
    /// Total malformed or bad-CRC `"PC"` commands rejected fail-closed.
    pub cmds_bad: u32,
    /// Total `"PA"` v1 ACKs published onto a [`Link`].
    pub acks_sent: u32,
    /// Total publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` node-side `"PC"` command executor & `"PA"` ACK emitter.
#[derive(Clone, Debug)]
pub struct PacingNodeResponder {
    node_id: u32,
    expected_coordinator: u32,
    caps: PacingHardwareCaps,
    active: PacingActiveState,
    last_cmd_seq: u32,
    cached_ack: Option<PacingAckFrame>,
    ack_ring: [Option<PacingAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: PacingResponderStats,
}

impl PacingNodeResponder {
    /// Creates a node responder for `node_id`, accepting commands from `expected_coordinator`
    /// (`0` accepts any non-zero coordinator).
    #[must_use]
    pub const fn new(node_id: u32, expected_coordinator: u32, caps: PacingHardwareCaps) -> Self {
        let headroom_us = caps
            .default_period_us
            .saturating_sub(caps.default_exposure_us);
        Self {
            node_id,
            expected_coordinator,
            caps,
            active: PacingActiveState {
                vts: caps.default_vts,
                period_us: caps.default_period_us,
                exposure_us: caps.default_exposure_us,
                slices: 1,
                headroom_us,
            },
            last_cmd_seq: 0,
            cached_ack: None,
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: PacingResponderStats {
                apply_count: 0,
                clamped_count: 0,
                duplicate_replays: 0,
                stale_rejected: 0,
                cmds_bad: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Node identifier.
    #[must_use]
    pub const fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Currently active applied hardware pacing state.
    #[must_use]
    pub const fn active(&self) -> PacingActiveState {
        self.active
    }

    /// Last applied command sequence (`0` before first command).
    #[must_use]
    pub const fn last_cmd_seq(&self) -> u32 {
        self.last_cmd_seq
    }

    /// Cumulative responder statistics.
    #[must_use]
    pub const fn stats(&self) -> PacingResponderStats {
        self.stats
    }

    /// Resets sequence cache after a transport reconnect/reboot so fresh commands apply cleanly.
    pub fn reset_session(&mut self) {
        self.last_cmd_seq = 0;
        self.cached_ack = None;
    }

    /// Decodes and handles a raw `"PC"` v1 wire frame fail-closed.
    ///
    /// - Returns `Ok(None)` if valid but addressed to a different `target_node_id`.
    /// - Replays cached `"PA"` ACK idempotently on duplicate `cmd_seq` without double-applying.
    /// - Clamps out-of-range VTS/period to [`PacingHardwareCaps`] and reports `Clamped`.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] fail-closed on malformed wire bytes or CRC-32C mismatch.
    pub fn handle_cmd_bytes(
        &mut self,
        raw: &[u8],
    ) -> Result<Option<PacingCmdOutcome>, PacingError> {
        let cmd = match PacingCommandFrame::decode(raw) {
            Ok(c) => c,
            Err(e) => {
                self.stats.cmds_bad = self.stats.cmds_bad.wrapping_add(1);
                return Err(e);
            }
        };
        if cmd.target_node_id != self.node_id {
            return Ok(None);
        }
        if self.expected_coordinator != 0 && cmd.coordinator_id != self.expected_coordinator {
            return Ok(Some(PacingCmdOutcome::WrongCoordinator {
                coordinator_id: cmd.coordinator_id,
            }));
        }

        // Idempotent duplicate replay: never double-apply!
        if cmd.cmd_seq == self.last_cmd_seq
            && let Some(cached) = self.cached_ack
        {
            self.stats.duplicate_replays = self.stats.duplicate_replays.wrapping_add(1);
            if (cmd.flags & PC_FLAG_REQUIRE_ACK) != 0 {
                self.enqueue_ack(cached);
            }
            return Ok(Some(PacingCmdOutcome::DuplicateReplayed(cached)));
        }

        if cmd.cmd_seq < self.last_cmd_seq {
            self.stats.stale_rejected = self.stats.stale_rejected.wrapping_add(1);
            return Ok(Some(PacingCmdOutcome::StaleRejected {
                seq: cmd.cmd_seq,
                last_seq: self.last_cmd_seq,
            }));
        }

        let prev = self.active;
        let mut clamped = false;
        let mut next_vts = prev.vts;
        let mut next_period = prev.period_us;
        let mut next_exp = prev.exposure_us;
        let mut next_slices = if cmd.requested_slices > 0 {
            cmd.requested_slices
        } else {
            prev.slices
        };

        match cmd.action {
            PacingAction::Hold => {}
            PacingAction::SetVts => {
                let (v, c) = clamp_u32(cmd.requested_vts, self.caps.vts_lo, self.caps.vts_hi);
                next_vts = v;
                clamped |= c;
            }
            PacingAction::SetTargetPeriodUs => {
                let (p, c) = clamp_u32(
                    cmd.requested_period_us,
                    self.caps.period_lo_us,
                    self.caps.period_hi_us,
                );
                next_period = p;
                clamped |= c;
            }
            PacingAction::ThrottleFps => {
                if cmd.requested_vts != 0 {
                    let (v, c) = clamp_u32(cmd.requested_vts, self.caps.vts_lo, self.caps.vts_hi);
                    next_vts = v;
                    clamped |= c;
                }
                if cmd.requested_period_us != 0 {
                    let (p, c) = clamp_u32(
                        cmd.requested_period_us,
                        self.caps.period_lo_us,
                        self.caps.period_hi_us,
                    );
                    next_period = p;
                    clamped |= c;
                }
            }
            PacingAction::RestoreDefault => {
                next_vts = self.caps.default_vts;
                next_period = self.caps.default_period_us;
                next_exp = self.caps.default_exposure_us;
                next_slices = 1;
            }
        }

        // Enforce safe exposure-first gating before applying VTS/period.
        let safe_ceiling = if (cmd.flags & PC_FLAG_SAFE_EXPOSURE_FIRST) != 0 {
            next_period.saturating_sub(self.caps.exposure_margin_us)
        } else {
            next_period
        };
        let exp_hi = if safe_ceiling < self.caps.exposure_hi_us {
            safe_ceiling
        } else {
            self.caps.exposure_hi_us
        };
        let exp_lo = if self.caps.exposure_lo_us > exp_hi {
            exp_hi
        } else {
            self.caps.exposure_lo_us
        };
        let (clamped_exp, _) = clamp_u32(next_exp, exp_lo, exp_hi);
        next_exp = clamped_exp;

        let headroom_us = next_period.saturating_sub(next_exp);
        let next_state = PacingActiveState {
            vts: next_vts,
            period_us: next_period,
            exposure_us: next_exp,
            slices: next_slices,
            headroom_us,
        };

        let status = if clamped {
            self.stats.clamped_count = self.stats.clamped_count.wrapping_add(1);
            PacingAckStatus::Clamped
        } else if next_state == prev {
            PacingAckStatus::AlreadyAtTarget
        } else {
            PacingAckStatus::Applied
        };

        self.active = next_state;
        self.last_cmd_seq = cmd.cmd_seq;
        self.stats.apply_count = self.stats.apply_count.wrapping_add(1);

        let ack = PacingAckFrame {
            node_id: self.node_id,
            coordinator_id: cmd.coordinator_id,
            acked_cmd_seq: cmd.cmd_seq,
            status,
            applied_vts: next_state.vts,
            applied_period_us: next_state.period_us,
            applied_exposure_us: next_state.exposure_us,
            headroom_us: next_state.headroom_us,
        };
        self.cached_ack = Some(ack);
        if (cmd.flags & PC_FLAG_REQUIRE_ACK) != 0 {
            self.enqueue_ack(ack);
        }
        Ok(Some(PacingCmdOutcome::Processed(ack)))
    }

    /// Pops the next queued `"PA"` v1 acknowledgement without publishing (useful for unit tests).
    pub fn pop_ack(&mut self) -> Option<PacingAckFrame> {
        if self.ack_len == 0 {
            return None;
        }
        let item = self.ack_ring[self.ack_head].take();
        self.ack_head = (self.ack_head + 1) & ACK_RING_MASK;
        self.ack_len -= 1;
        item
    }

    /// Publishes the next queued `"PA"` v1 ACK onto `topics` / `link` with zero heap allocations.
    /// Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        if self.ack_len == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let Some(ack) = self.ack_ring[self.ack_head] else {
            return Ok(false);
        };
        if ack.validate().is_err() {
            let _ = self.pop_ack();
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            PACING_ACK_LEN,
            |dst| ack.encode(dst).ok().map(|_| ()),
        )?;
        let _ = self.pop_ack();
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: PacingAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_ring[self.ack_head] = Some(ack);
            self.ack_head = (self.ack_head + 1) & ACK_RING_MASK;
        } else {
            let tail = (self.ack_head + self.ack_len) & ACK_RING_MASK;
            self.ack_ring[tail] = Some(ack);
            self.ack_len += 1;
        }
    }
}

const fn clamp_u32(val: u32, lo: u32, hi: u32) -> (u32, bool) {
    if val < lo {
        (lo, true)
    } else if val > hi {
        (hi, true)
    } else {
        (val, false)
    }
}
