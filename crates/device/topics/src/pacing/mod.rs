//! Zero-alloc `#![no_std]` closed-loop fleet VTS/FPS pacing coordinator
//! ([`FleetPacingCoordinator`]) and node responder ([`PacingNodeResponder`]).
//!
//! Pairs with `"VH"` v1 [`VisionHealthFrame`] telemetry to automatically throttle nodes on
//! loop-max ceiling breach or thermal warning (`PacingAction::ThrottleFps` / `SetVts`) and
//! restore defaults once healthy (`PacingAction::RestoreDefault`), while providing bounded
//! timeout/retry, idempotent sequence replay, out-of-range hardware clamping (`Applied` vs
//! `Clamped`), and fail-closed Castagnoli CRC-32C verification.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

mod responder;

pub use responder::{
    PacingActiveState, PacingCmdOutcome, PacingHardwareCaps, PacingNodeResponder,
    PacingResponderStats,
};

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::pacing::{
    PACING_CMD_LEN, PC_FLAG_REQUIRE_ACK, PC_FLAG_SAFE_EXPOSURE_FIRST, PC_FLAG_URGENT,
    PacingAckFrame, PacingAckStatus, PacingAction, PacingCommandFrame, PacingError,
};
use orion_wire::vision_health::{VH_FLAG_THERMAL_WARN, VH_TEMP_UNAVAILABLE, VisionHealthFrame};

use crate::{PublishError, TopicState, Topics};

/// Errors returned by [`FleetPacingCoordinator::issue_command`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacingCoordError {
    /// Wire validation error on the constructed `"PC"` command.
    Wire(PacingError),
    /// Coordinator node table is full (`NODES` slots occupied).
    TableFull,
    /// Target node already has an unacknowledged command in flight.
    NodeBusy,
}

/// Configuration for [`FleetPacingCoordinator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacingCoordinatorConfig {
    /// Loop-max threshold (us) above which `evaluate_vision_health` triggers `ThrottleFps`.
    pub loop_breach_us: u32,
    /// Loop-max hysteresis threshold (us) at or below which a throttled node may restore default.
    pub loop_restore_us: u32,
    /// Thermal warning threshold (deci-Celsius) triggering `ThrottleFps`.
    pub thermal_warn_dc: i16,
    /// Thermal hysteresis threshold (deci-Celsius) at or below which a throttled node may restore.
    pub thermal_restore_dc: i16,
    /// Target VTS sent on closed-loop `ThrottleFps`.
    pub throttled_vts: u32,
    /// Target frame period (us) sent on closed-loop `ThrottleFps` (e.g. `33_333` = 30 Hz).
    pub throttled_period_us: u32,
    /// Target slice count sent on closed-loop `ThrottleFps`.
    pub throttled_slices: u16,
    /// Milliseconds to wait for a `"PA"` ACK before retrying an in-flight `"PC"` command.
    pub ack_timeout_ms: u32,
    /// Maximum bounded retries per command before timing out cleanly.
    pub max_retries: u8,
    /// Defer `"PC"` publishes until at least one subscriber is attached.
    pub require_subscriber: bool,
}

impl PacingCoordinatorConfig {
    /// Production defaults for 60 Hz -> 30 Hz closed-loop thermal/loop-latency pacing.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            loop_breach_us: 22_000,
            loop_restore_us: 14_000,
            thermal_warn_dc: 750,
            thermal_restore_dc: 650,
            throttled_vts: 2_400,
            throttled_period_us: 33_333,
            throttled_slices: 2,
            ack_timeout_ms: 80,
            max_retries: 4,
            require_subscriber: true,
        }
    }

    const fn normalized(self) -> Self {
        let ack_timeout_ms = if self.ack_timeout_ms < 15 {
            15
        } else {
            self.ack_timeout_ms
        };
        let loop_restore_us = if self.loop_restore_us > self.loop_breach_us {
            self.loop_breach_us
        } else {
            self.loop_restore_us
        };
        let thermal_restore_dc = if self.thermal_restore_dc > self.thermal_warn_dc {
            self.thermal_warn_dc
        } else {
            self.thermal_restore_dc
        };
        Self {
            loop_breach_us: self.loop_breach_us,
            loop_restore_us,
            thermal_warn_dc: self.thermal_warn_dc,
            thermal_restore_dc,
            throttled_vts: self.throttled_vts,
            throttled_period_us: self.throttled_period_us,
            throttled_slices: self.throttled_slices,
            ack_timeout_ms,
            max_retries: self.max_retries,
            require_subscriber: self.require_subscriber,
        }
    }
}

impl Default for PacingCoordinatorConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Read-only per-node pacing state inside [`FleetPacingCoordinator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacingNodeSnapshot {
    /// Target camera node ID.
    pub node_id: u32,
    /// Whether closed-loop pacing currently holds this node in throttled state.
    pub throttled: bool,
    /// Currently unacknowledged in-flight command, if any.
    pub in_flight: Option<PacingCommandFrame>,
    /// Most recent valid `"PA"` ACK received from this node.
    pub last_ack: Option<PacingAckFrame>,
    /// Total `"PC"` commands issued to this node (excluding retries).
    pub cmds_issued: u32,
    /// Total bounded retries transmitted for this node.
    pub retries: u32,
    /// Total commands that exhausted `max_retries` and timed out cleanly.
    pub timeouts: u32,
    /// Total matching `"PA"` ACKs received from this node.
    pub acks_ok: u32,
    /// Total `"PA"` ACKs with [`PacingAckStatus::Clamped`].
    pub clamped_acks: u32,
}

/// Outcome returned by [`FleetPacingCoordinator::handle_ack_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacingAckOutcome {
    /// Matching `"PA"` ACK completed the node's in-flight command.
    Completed {
        /// Validated ACK payload.
        ack: PacingAckFrame,
        /// Measured command-to-ACK RTT in microseconds.
        rtt_us: u32,
    },
    /// Valid `"PA"` ACK for an already-completed or duplicate sequence (ignored cleanly).
    DuplicateOrLate(PacingAckFrame),
    /// Valid `"PA"` ACK addressed to a different coordinator ID.
    WrongCoordinator {
        /// Coordinator ID inside the ACK.
        coordinator_id: u32,
    },
    /// Valid `"PA"` ACK from an unregistered node ID.
    UnknownNode {
        /// Unregistered node ID.
        node_id: u32,
    },
}

/// Cumulative counters kept by [`FleetPacingCoordinator`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PacingCoordStats {
    /// Total unique `"PC"` commands issued.
    pub cmds_issued: u32,
    /// Total `"PC"` wire packets transmitted (initial + retries).
    pub packets_sent: u32,
    /// Total bounded retries scheduled after `ack_timeout_ms`.
    pub retries: u32,
    /// Total commands timed out cleanly after exhausting `max_retries`.
    pub timeouts: u32,
    /// Total matching `"PA"` ACKs completed.
    pub acks_ok: u32,
    /// Total completed ACKs with [`PacingAckStatus::Clamped`].
    pub clamped_acks: u32,
    /// Total malformed or bad-CRC `"PA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// Total closed-loop `ThrottleFps` commands auto-triggered from `"VH"` telemetry.
    pub auto_throttles: u32,
    /// Total closed-loop `RestoreDefault` commands auto-triggered after recovery.
    pub auto_restores: u32,
    /// Total publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct NodeSlot {
    node_id: u32,
    next_cmd_seq: u32,
    throttled: bool,
    in_flight: Option<PacingCommandFrame>,
    tx_pending: bool,
    last_tx_ms: u32,
    last_tx_us: u64,
    retries_used: u8,
    last_ack: Option<PacingAckFrame>,
    cmds_issued: u32,
    retries: u32,
    timeouts: u32,
    acks_ok: u32,
    clamped_acks: u32,
}

impl NodeSlot {
    const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            next_cmd_seq: 1,
            throttled: false,
            in_flight: None,
            tx_pending: false,
            last_tx_ms: 0,
            last_tx_us: 0,
            retries_used: 0,
            last_ack: None,
            cmds_issued: 0,
            retries: 0,
            timeouts: 0,
            acks_ok: 0,
            clamped_acks: 0,
        }
    }

    const fn snapshot(&self) -> PacingNodeSnapshot {
        PacingNodeSnapshot {
            node_id: self.node_id,
            throttled: self.throttled,
            in_flight: self.in_flight,
            last_ack: self.last_ack,
            cmds_issued: self.cmds_issued,
            retries: self.retries,
            timeouts: self.timeouts,
            acks_ok: self.acks_ok,
            clamped_acks: self.clamped_acks,
        }
    }
}

/// Zero-alloc `#![no_std]` closed-loop fleet VTS/FPS pacing coordinator (`"PC"` / `"PA"` v1).
#[derive(Clone, Debug)]
pub struct FleetPacingCoordinator<const NODES: usize = 8> {
    coordinator_id: u32,
    cfg: PacingCoordinatorConfig,
    slots: [Option<NodeSlot>; NODES],
    rr_cursor: usize,
    stats: PacingCoordStats,
}

impl<const NODES: usize> FleetPacingCoordinator<NODES> {
    /// Creates a coordinator for `coordinator_id` (`!= 0`) with default config.
    #[must_use]
    pub const fn new(coordinator_id: u32) -> Self {
        Self::with_config(coordinator_id, PacingCoordinatorConfig::new())
    }

    /// Creates a coordinator with custom [`PacingCoordinatorConfig`].
    #[must_use]
    pub const fn with_config(coordinator_id: u32, cfg: PacingCoordinatorConfig) -> Self {
        Self {
            coordinator_id,
            cfg: cfg.normalized(),
            slots: [None; NODES],
            rr_cursor: 0,
            stats: PacingCoordStats {
                cmds_issued: 0,
                packets_sent: 0,
                retries: 0,
                timeouts: 0,
                acks_ok: 0,
                clamped_acks: 0,
                acks_bad: 0,
                auto_throttles: 0,
                auto_restores: 0,
                busy_skips: 0,
            },
        }
    }

    /// Coordinator node identifier.
    #[must_use]
    pub const fn coordinator_id(&self) -> u32 {
        self.coordinator_id
    }

    /// Cumulative coordinator statistics.
    #[must_use]
    pub const fn stats(&self) -> PacingCoordStats {
        self.stats
    }

    /// Registers a target node ID (`!= 0`). Idempotent if already registered.
    pub fn register_node(&mut self, node_id: u32) -> bool {
        if node_id == 0 {
            return false;
        }
        let mut free_idx = None;
        let mut i = 0;
        while i < NODES {
            match &self.slots[i] {
                Some(s) if s.node_id == node_id => return true,
                None if free_idx.is_none() => free_idx = Some(i),
                _ => {}
            }
            i += 1;
        }
        if let Some(idx) = free_idx {
            self.slots[idx] = Some(NodeSlot::new(node_id));
            true
        } else {
            false
        }
    }

    /// Returns a read-only snapshot for `node_id`, if registered.
    #[must_use]
    pub fn node_snapshot(&self, node_id: u32) -> Option<PacingNodeSnapshot> {
        let idx = self.find_slot(node_id)?;
        self.slots[idx].map(|s| s.snapshot())
    }

    /// Issues an explicit `"PC"` v1 command to `target_node_id` (auto-registering the node if space
    /// is available). Returns [`PacingCoordError::NodeBusy`] if a prior command is still in flight.
    ///
    /// # Errors
    ///
    /// Returns [`PacingCoordError`] if wire validation fails, the table is full, or the node has
    /// an unacknowledged command in flight.
    #[allow(clippy::too_many_arguments)]
    pub fn issue_command(
        &mut self,
        target_node_id: u32,
        action: PacingAction,
        requested_vts: u32,
        requested_period_us: u32,
        requested_slices: u16,
        flags: u8,
        now_ms: u32,
    ) -> Result<PacingCommandFrame, PacingCoordError> {
        if !self.register_node(target_node_id) {
            return Err(PacingCoordError::TableFull);
        }
        let Some(idx) = self.find_slot(target_node_id) else {
            return Err(PacingCoordError::TableFull);
        };
        let Some(slot) = self.slots[idx].as_mut() else {
            return Err(PacingCoordError::TableFull);
        };
        if slot.in_flight.is_some() {
            return Err(PacingCoordError::NodeBusy);
        }

        let cmd = PacingCommandFrame {
            coordinator_id: self.coordinator_id,
            target_node_id,
            cmd_seq: slot.next_cmd_seq,
            action,
            requested_vts,
            requested_period_us,
            requested_slices,
            flags,
        };
        cmd.validate().map_err(PacingCoordError::Wire)?;

        slot.next_cmd_seq = slot.next_cmd_seq.wrapping_add(1).max(1);
        slot.in_flight = Some(cmd);
        slot.tx_pending = true;
        slot.last_tx_ms = now_ms;
        slot.retries_used = 0;
        slot.cmds_issued = slot.cmds_issued.wrapping_add(1);
        self.stats.cmds_issued = self.stats.cmds_issued.wrapping_add(1);
        Ok(cmd)
    }

    /// Evaluates an incoming `"VH"` v1 [`VisionHealthFrame`] for closed-loop throttling and
    /// hysteresis recovery, issuing `ThrottleFps` or `RestoreDefault` automatically when needed.
    pub fn evaluate_vision_health(
        &mut self,
        now_ms: u32,
        vh: &VisionHealthFrame,
    ) -> Option<PacingCommandFrame> {
        if !self.register_node(vh.node_id) {
            return None;
        }
        let idx = self.find_slot(vh.node_id)?;
        let slot = self.slots[idx]?;
        if slot.in_flight.is_some() {
            return None;
        }

        let temp_valid = vh.temp_dc != VH_TEMP_UNAVAILABLE;
        let hot = (vh.flags & VH_FLAG_THERMAL_WARN) != 0
            || (temp_valid && vh.temp_dc >= self.cfg.thermal_warn_dc);
        let cool = (vh.flags & VH_FLAG_THERMAL_WARN) == 0
            && (!temp_valid || vh.temp_dc <= self.cfg.thermal_restore_dc);
        let loop_hot = vh.loop_max_us > self.cfg.loop_breach_us;
        let loop_cool = vh.loop_max_us <= self.cfg.loop_restore_us;

        if !slot.throttled && (hot || loop_hot) {
            let cmd = self
                .issue_command(
                    vh.node_id,
                    PacingAction::ThrottleFps,
                    self.cfg.throttled_vts,
                    self.cfg.throttled_period_us,
                    self.cfg.throttled_slices,
                    PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                    now_ms,
                )
                .ok()?;
            self.stats.auto_throttles = self.stats.auto_throttles.wrapping_add(1);
            return Some(cmd);
        }

        if slot.throttled && cool && loop_cool {
            let cmd = self
                .issue_command(
                    vh.node_id,
                    PacingAction::RestoreDefault,
                    0,
                    0,
                    0,
                    PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                    now_ms,
                )
                .ok()?;
            self.stats.auto_restores = self.stats.auto_restores.wrapping_add(1);
            return Some(cmd);
        }

        None
    }

    /// Checks all in-flight commands for `ack_timeout_ms` expiration, scheduling bounded retries up
    /// to `max_retries` and cleanly timing out commands that exhaust their retry budget.
    ///
    /// Returns `(retries_scheduled, commands_timed_out)`.
    pub fn poll_retries(&mut self, now_ms: u32) -> (usize, usize) {
        let mut scheduled = 0;
        let mut timed_out = 0;
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i].as_mut()
                && slot.in_flight.is_some()
                && !slot.tx_pending
                && now_ms.wrapping_sub(slot.last_tx_ms) >= self.cfg.ack_timeout_ms
            {
                if slot.retries_used < self.cfg.max_retries {
                    slot.retries_used = slot.retries_used.saturating_add(1);
                    slot.tx_pending = true;
                    slot.retries = slot.retries.wrapping_add(1);
                    self.stats.retries = self.stats.retries.wrapping_add(1);
                    scheduled += 1;
                } else {
                    slot.in_flight = None;
                    slot.tx_pending = false;
                    slot.timeouts = slot.timeouts.wrapping_add(1);
                    self.stats.timeouts = self.stats.timeouts.wrapping_add(1);
                    timed_out += 1;
                }
            }
            i += 1;
        }
        (scheduled, timed_out)
    }

    /// Decodes and processes a raw `"PA"` v1 acknowledgement fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] on malformed wire bytes or CRC-32C mismatch (`acks_bad += 1`).
    pub fn handle_ack_bytes(
        &mut self,
        now_us: u64,
        raw: &[u8],
    ) -> Result<PacingAckOutcome, PacingError> {
        let ack = match PacingAckFrame::decode(raw) {
            Ok(a) => a,
            Err(e) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(e);
            }
        };
        if ack.coordinator_id != self.coordinator_id {
            return Ok(PacingAckOutcome::WrongCoordinator {
                coordinator_id: ack.coordinator_id,
            });
        }
        let Some(idx) = self.find_slot(ack.node_id) else {
            return Ok(PacingAckOutcome::UnknownNode {
                node_id: ack.node_id,
            });
        };
        let Some(slot) = self.slots[idx].as_mut() else {
            return Ok(PacingAckOutcome::UnknownNode {
                node_id: ack.node_id,
            });
        };

        let Some(cmd) = slot.in_flight else {
            return Ok(PacingAckOutcome::DuplicateOrLate(ack));
        };
        if cmd.cmd_seq != ack.acked_cmd_seq {
            return Ok(PacingAckOutcome::DuplicateOrLate(ack));
        }

        let rtt = now_us.saturating_sub(slot.last_tx_us);
        let rtt_us = if rtt > u64::from(u32::MAX) {
            u32::MAX
        } else {
            rtt as u32
        };

        slot.in_flight = None;
        slot.tx_pending = false;
        slot.last_ack = Some(ack);
        slot.acks_ok = slot.acks_ok.wrapping_add(1);
        self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);
        if ack.status == PacingAckStatus::Clamped {
            slot.clamped_acks = slot.clamped_acks.wrapping_add(1);
            self.stats.clamped_acks = self.stats.clamped_acks.wrapping_add(1);
        }
        if matches!(
            ack.status,
            PacingAckStatus::Applied | PacingAckStatus::Clamped | PacingAckStatus::AlreadyAtTarget
        ) {
            match cmd.action {
                PacingAction::ThrottleFps => slot.throttled = true,
                PacingAction::RestoreDefault => slot.throttled = false,
                PacingAction::Hold | PacingAction::SetVts | PacingAction::SetTargetPeriodUs => {}
            }
        }

        Ok(PacingAckOutcome::Completed { ack, rtt_us })
    }

    /// Encodes the next pending `"PC"` v1 command (initial or retry) into `dst`, returning
    /// `Some((cmd, PACING_CMD_LEN))` if a packet was produced.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] if `dst` is too small.
    pub fn next_cmd_into(
        &mut self,
        now_ms: u32,
        now_us: u64,
        dst: &mut [u8],
    ) -> Result<Option<(PacingCommandFrame, usize)>, PacingError> {
        let _ = self.poll_retries(now_ms);
        let Some((slot_idx, cmd)) = self.pick_next_pending() else {
            return Ok(None);
        };
        let n = cmd.encode(dst)?;
        self.mark_transmitted(slot_idx, cmd, now_ms, now_us);
        Ok(Some((cmd, n)))
    }

    /// Publishes at most one pending `"PC"` v1 command onto `topics` / `link` with zero heap
    /// allocations. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        now_us: u64,
        host_time_ns: u64,
    ) -> Result<Option<PacingCommandFrame>, PublishError> {
        let _ = self.poll_retries(now_ms);
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(None),
            Some(TopicState::Open { subscribers, .. }) => {
                if self.cfg.require_subscriber && subscribers == 0 {
                    return Ok(None);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(None);
        }
        let Some((slot_idx, cmd)) = self.pick_next_pending() else {
            return Ok(None);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            PACING_CMD_LEN,
            |dst| cmd.encode(dst).ok().map(|_| ()),
        )?;
        self.mark_transmitted(slot_idx, cmd, now_ms, now_us);
        Ok(Some(cmd))
    }

    fn find_slot(&self, node_id: u32) -> Option<usize> {
        let mut i = 0;
        while i < NODES {
            if let Some(s) = &self.slots[i]
                && s.node_id == node_id
            {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn pick_next_pending(&self) -> Option<(usize, PacingCommandFrame)> {
        if NODES == 0 {
            return None;
        }
        let mut checked = 0;
        while checked < NODES {
            let raw_idx = self.rr_cursor + checked;
            let idx = if raw_idx >= NODES {
                raw_idx - NODES
            } else {
                raw_idx
            };
            checked += 1;
            if let Some(slot) = &self.slots[idx]
                && slot.tx_pending
                && let Some(cmd) = slot.in_flight
            {
                return Some((idx, cmd));
            }
        }
        None
    }

    fn mark_transmitted(
        &mut self,
        slot_idx: usize,
        cmd: PacingCommandFrame,
        now_ms: u32,
        now_us: u64,
    ) {
        if let Some(slot) = self.slots[slot_idx].as_mut() {
            slot.tx_pending = false;
            slot.last_tx_ms = now_ms;
            slot.last_tx_us = now_us;
            if (cmd.flags & PC_FLAG_REQUIRE_ACK) == 0 {
                slot.in_flight = None;
            }
        }
        self.rr_cursor = if slot_idx + 1 >= NODES {
            0
        } else {
            slot_idx + 1
        };
        self.stats.packets_sent = self.stats.packets_sent.wrapping_add(1);
    }
}
