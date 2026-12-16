//! Zero-alloc `#![no_std]` staged canary-then-fleet OTA rollout & trial-boot health consensus
//! coordinator ([`FleetOtaRolloutCoordinator`]) and follower subscriber ([`OtaRolloutSubscriber`])
//! over `"OR"` v1 [`OtaRolloutDirectiveFrame`] and `"OA"` v1 [`OtaRolloutAckFrame`].
//!
//! - [`FleetOtaRolloutCoordinator`]: advances `Canary -> Fleet -> Commit` strictly once 100% of
//!   canary peers confirm healthy trial boots (`slot_state == Confirmed && healthy_ticks >=
//!   required_healthy_ticks && fault_mask == 0`), and immediately halts and broadcasts
//!   `AbortRollback` if ANY canary/fleet peer reports `RollbackRequired`, `RolledBack`, or any
//!   latched hardware/camera/link fault (or if `deadline_ms` expires).
//! - [`OtaRolloutSubscriber`]: integrates with [`FleetCoordinatorElector`] epoch authority and
//!   [`McuFaultFrame`] camera/sensor faults, rejecting stale-epoch and non-coordinator directives
//!   fail-closed, keeping non-canary peers `Idle` during `Canary`, accumulating healthy ticks
//!   during `TrialPending`, and immediately emitting `RollbackRequired` on fault.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod subscriber;

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::ota_rollout::{
    OTA_ROLLOUT_ACK_LEN, OTA_ROLLOUT_LEN, OtaRolloutAckFrame, OtaRolloutDirectiveFrame,
    OtaRolloutError, OtaRolloutPhase, OtaSlotState, ROLLOUT_FAULT_BROWNOUT, ROLLOUT_FAULT_CAMERA,
    ROLLOUT_FAULT_FLASH, ROLLOUT_FAULT_LINK, ROLLOUT_FAULT_STALE_EPOCH, ROLLOUT_FAULT_WATCHDOG,
    ROLLOUT_FAULT_WRONG_COORDINATOR, ROLLOUT_HW_FAULT_MASK,
};
pub use subscriber::{OtaRolloutSubscriber, RolloutRxOutcome, RolloutSubStats};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const TX_RING_CAP: usize = 8;

/// Staged canary-then-fleet rollout plan driven by [`FleetOtaRolloutCoordinator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RolloutPlan {
    /// Monotonic rollout identifier (`!= 0`).
    pub rollout_id: u32,
    /// Low 64 bits of candidate firmware SHA-256 (`!= 0`).
    pub target_release_hash_lo64: u64,
    /// Bitmask of canary peers (`!= 0`, must be subset of `fleet_mask`).
    pub canary_mask: u16,
    /// Bitmask of all targeted fleet peers (`!= 0`).
    pub fleet_mask: u16,
    /// Required healthy camera/link ticks before confirming trial boot (`1..=10_000`).
    pub required_healthy_ticks: u16,
    /// Per-phase convergence deadline in milliseconds (`100..=3_600_000`).
    pub deadline_ms: u32,
}

impl RolloutPlan {
    /// Validates plan invariants fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub const fn validate(&self) -> Result<(), OtaRolloutError> {
        if self.rollout_id == 0
            || self.target_release_hash_lo64 == 0
            || self.canary_mask == 0
            || self.fleet_mask == 0
        {
            return Err(OtaRolloutError::ZeroIdentifier);
        }
        if (self.canary_mask & self.fleet_mask) != self.canary_mask {
            return Err(OtaRolloutError::InvalidRolloutPlan);
        }
        if self.required_healthy_ticks == 0 || self.required_healthy_ticks > 10_000 {
            return Err(OtaRolloutError::HealthyTicksOutOfRange(
                self.required_healthy_ticks,
            ));
        }
        if self.deadline_ms < 100 || self.deadline_ms > 3_600_000 {
            return Err(OtaRolloutError::DeadlineOutOfRange(self.deadline_ms));
        }
        Ok(())
    }
}

/// Phase transition event emitted by [`FleetOtaRolloutCoordinator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RolloutPhaseEvent {
    /// All canary peers confirmed healthy; advancing to full fleet rollout.
    AdvancedToFleet {
        /// Active rollout ID.
        rollout_id: u32,
        /// Confirmed canary peer bitmask.
        confirmed_mask: u16,
    },
    /// All fleet peers confirmed healthy; broadcasting permanent `Commit`.
    Committed {
        /// Active rollout ID.
        rollout_id: u32,
        /// Confirmed fleet peer bitmask.
        confirmed_mask: u16,
    },
    /// Halted rollout and broadcast `AbortRollback` due to peer fault or rollback signal.
    AbortedRollback {
        /// Active rollout ID.
        rollout_id: u32,
        /// Triggering peer ID (`0` on deadline timeout).
        trigger_peer_id: u32,
        /// Triggering fault mask (`0` on deadline timeout).
        fault_mask: u16,
    },
    /// All targeted peers reported `RolledBack` or `Idle` after `AbortRollback`.
    RollbackConverged {
        /// Aborted rollout ID.
        rollout_id: u32,
        /// Bitmask of peers confirmed rolled back.
        rolled_back_mask: u16,
    },
}

/// Cumulative counters kept by [`FleetOtaRolloutCoordinator`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RolloutCoordStats {
    /// Total `"OR"` v1 directives transmitted onto a [`Link`].
    pub directives_sent: u32,
    /// Total valid `"OA"` v1 ACKs ingested for the active rollout.
    pub acks_ok: u32,
    /// `"OA"` ACKs ignored for stale/unknown rollout or non-matching epoch.
    pub acks_stale_or_other: u32,
    /// Malformed or bad-CRC `"OA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// Rollouts cleanly committed across the entire fleet.
    pub rollouts_committed: u32,
    /// Rollouts automatically halted with `AbortRollback`.
    pub rollouts_aborted: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct PeerRolloutSlot {
    peer_id: u32,
    bit: u16,
    slot_state: OtaSlotState,
    healthy_ticks: u16,
    fault_mask: u16,
    boot_attempt: u16,
}

/// Zero-alloc `#![no_std]` coordinator-side staged canary-then-fleet OTA rollout engine.
#[derive(Clone, Debug)]
pub struct FleetOtaRolloutCoordinator<const MAX_PEERS: usize> {
    coordinator_peer_id: u32,
    epoch: u32,
    peers: [Option<PeerRolloutSlot>; MAX_PEERS],
    peer_count: usize,
    active_plan: Option<RolloutPlan>,
    phase: Option<OtaRolloutPhase>,
    phase_start_ms: u32,
    rollback_done_reported: bool,
    tx_ring: [Option<OtaRolloutDirectiveFrame>; TX_RING_CAP],
    tx_head: usize,
    tx_len: usize,
    stats: RolloutCoordStats,
}

impl<const MAX_PEERS: usize> FleetOtaRolloutCoordinator<MAX_PEERS> {
    /// Creates a coordinator authorized for `(coordinator_peer_id, epoch)`.
    #[must_use]
    pub const fn new(coordinator_peer_id: u32, epoch: u32) -> Self {
        Self {
            coordinator_peer_id,
            epoch: if epoch == 0 { 1 } else { epoch },
            peers: [None; MAX_PEERS],
            peer_count: 0,
            active_plan: None,
            phase: None,
            phase_start_ms: 0,
            rollback_done_reported: false,
            tx_ring: [None; TX_RING_CAP],
            tx_head: 0,
            tx_len: 0,
            stats: RolloutCoordStats {
                directives_sent: 0,
                acks_ok: 0,
                acks_stale_or_other: 0,
                acks_bad: 0,
                rollouts_committed: 0,
                rollouts_aborted: 0,
                busy_skips: 0,
            },
        }
    }

    /// Registers a follower `peer_id` mapped to bit index `bit_index` (`0..16`).
    pub fn register_peer(&mut self, peer_id: u32, bit_index: u8) -> bool {
        if peer_id == 0 || bit_index >= 16 {
            return false;
        }
        let bit = 1_u16 << bit_index;
        for slot in self.peers[..self.peer_count].iter_mut().flatten() {
            if slot.peer_id == peer_id {
                slot.bit = bit;
                return true;
            }
        }
        if self.peer_count >= MAX_PEERS {
            return false;
        }
        self.peers[self.peer_count] = Some(PeerRolloutSlot {
            peer_id,
            bit,
            slot_state: OtaSlotState::Idle,
            healthy_ticks: 0,
            fault_mask: 0,
            boot_attempt: 0,
        });
        self.peer_count += 1;
        true
    }

    /// Updates coordinator authority `(coordinator_peer_id, epoch)`.
    pub fn set_authority(&mut self, coordinator_peer_id: u32, epoch: u32) {
        self.coordinator_peer_id = coordinator_peer_id;
        if epoch != 0 {
            self.epoch = epoch;
        }
    }

    /// Synchronizes coordinator authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        if elector.is_coordinator() {
            self.set_authority(elector.self_peer_id(), elector.current_term());
        }
    }

    /// Current rollout phase if a rollout is active.
    #[must_use]
    pub const fn phase(&self) -> Option<OtaRolloutPhase> {
        self.phase
    }

    /// Current coordinator epoch.
    #[must_use]
    pub const fn epoch(&self) -> u32 {
        self.epoch
    }

    /// Cumulative coordinator statistics.
    #[must_use]
    pub const fn stats(&self) -> RolloutCoordStats {
        self.stats
    }

    /// Starts a new staged canary-then-fleet rollout in [`OtaRolloutPhase::Canary`].
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn start_rollout(
        &mut self,
        plan: RolloutPlan,
        now_ms: u32,
    ) -> Result<OtaRolloutDirectiveFrame, OtaRolloutError> {
        plan.validate()?;
        self.reset_peer_states();
        self.active_plan = Some(plan);
        self.phase = Some(OtaRolloutPhase::Canary);
        self.phase_start_ms = now_ms;
        self.rollback_done_reported = false;
        let frame = self.make_directive(plan, OtaRolloutPhase::Canary, plan.canary_mask);
        frame.validate()?;
        self.enqueue_tx(frame);
        Ok(frame)
    }

    /// Adopts an in-flight rollout after live coordinator failover in a higher epoch, broadcasting
    /// the current phase directive so followers advance to the new coordinator epoch and re-sync
    /// their health state cleanly without rebooting already-confirmed peers.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn adopt_active_rollout(
        &mut self,
        plan: RolloutPlan,
        phase: OtaRolloutPhase,
        now_ms: u32,
    ) -> Result<OtaRolloutDirectiveFrame, OtaRolloutError> {
        plan.validate()?;
        self.reset_peer_states();
        self.active_plan = Some(plan);
        self.phase = Some(phase);
        self.phase_start_ms = now_ms;
        self.rollback_done_reported = false;
        let mask = match phase {
            OtaRolloutPhase::Canary => plan.canary_mask,
            OtaRolloutPhase::Fleet | OtaRolloutPhase::Commit | OtaRolloutPhase::AbortRollback => {
                plan.fleet_mask
            }
        };
        let frame = self.make_directive(plan, phase, mask);
        frame.validate()?;
        self.enqueue_tx(frame);
        Ok(frame)
    }

    /// Enqueues a custom raw `"OR"` v1 frame (for negative stale-epoch probes in tests).
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn enqueue_raw_directive(
        &mut self,
        frame: OtaRolloutDirectiveFrame,
    ) -> Result<(), OtaRolloutError> {
        frame.validate()?;
        self.enqueue_tx(frame);
        Ok(())
    }

    /// Checks phase deadline expiration, automatically triggering `AbortRollback` on timeout.
    pub fn tick(&mut self, now_ms: u32) -> Option<RolloutPhaseEvent> {
        let plan = self.active_plan?;
        let phase = self.phase?;
        if matches!(phase, OtaRolloutPhase::Canary | OtaRolloutPhase::Fleet)
            && now_ms.wrapping_sub(self.phase_start_ms) >= plan.deadline_ms
        {
            return Some(self.trigger_abort(plan, 0, 0, now_ms));
        }
        None
    }

    /// Decodes a raw `28`-byte `"OA"` v1 follower ACK fail-closed, advancing `Canary -> Fleet ->
    /// Commit` strictly on full health consensus or halting with `AbortRollback` immediately on
    /// any peer fault / rollback signal.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn ingest_ack(
        &mut self,
        payload: &[u8],
        now_ms: u32,
    ) -> Result<(OtaRolloutAckFrame, Option<RolloutPhaseEvent>), OtaRolloutError> {
        let ack = match OtaRolloutAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };

        let (Some(plan), Some(phase)) = (self.active_plan, self.phase) else {
            self.stats.acks_stale_or_other = self.stats.acks_stale_or_other.wrapping_add(1);
            return Ok((ack, None));
        };
        if ack.rollout_id != plan.rollout_id || ack.epoch < self.epoch {
            self.stats.acks_stale_or_other = self.stats.acks_stale_or_other.wrapping_add(1);
            return Ok((ack, None));
        }

        let mut matched_peer = false;
        for slot in self.peers[..self.peer_count].iter_mut().flatten() {
            if slot.peer_id == ack.peer_id {
                slot.slot_state = ack.slot_state;
                slot.healthy_ticks = ack.healthy_ticks;
                slot.fault_mask = ack.fault_mask;
                slot.boot_attempt = ack.boot_attempt;
                matched_peer = true;
                break;
            }
        }
        if !matched_peer {
            self.stats.acks_stale_or_other = self.stats.acks_stale_or_other.wrapping_add(1);
            return Ok((ack, None));
        }
        self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);

        // 1) Any fault or rollback signal during Canary/Fleet triggers immediate AbortRollback!
        let hw_fault = (ack.fault_mask & ROLLOUT_HW_FAULT_MASK) != 0;
        let peer_rollback = matches!(
            ack.slot_state,
            OtaSlotState::RollbackRequired | OtaSlotState::RolledBack
        );
        if matches!(phase, OtaRolloutPhase::Canary | OtaRolloutPhase::Fleet)
            && (hw_fault || peer_rollback)
        {
            let ev = self.trigger_abort(plan, ack.peer_id, ack.fault_mask, now_ms);
            return Ok((ack, Some(ev)));
        }

        // 2) Phase convergence checks.
        match phase {
            OtaRolloutPhase::Canary => {
                let confirmed = self.confirmed_mask(plan.required_healthy_ticks);
                if (confirmed & plan.canary_mask) == plan.canary_mask {
                    self.phase = Some(OtaRolloutPhase::Fleet);
                    self.phase_start_ms = now_ms;
                    let dir = self.make_directive(plan, OtaRolloutPhase::Fleet, plan.fleet_mask);
                    self.enqueue_tx(dir);
                    return Ok((
                        ack,
                        Some(RolloutPhaseEvent::AdvancedToFleet {
                            rollout_id: plan.rollout_id,
                            confirmed_mask: confirmed,
                        }),
                    ));
                }
            }
            OtaRolloutPhase::Fleet => {
                let confirmed = self.confirmed_mask(plan.required_healthy_ticks);
                if (confirmed & plan.fleet_mask) == plan.fleet_mask {
                    self.phase = Some(OtaRolloutPhase::Commit);
                    self.phase_start_ms = now_ms;
                    self.stats.rollouts_committed = self.stats.rollouts_committed.wrapping_add(1);
                    let dir = self.make_directive(plan, OtaRolloutPhase::Commit, plan.fleet_mask);
                    self.enqueue_tx(dir);
                    return Ok((
                        ack,
                        Some(RolloutPhaseEvent::Committed {
                            rollout_id: plan.rollout_id,
                            confirmed_mask: confirmed,
                        }),
                    ));
                }
            }
            OtaRolloutPhase::AbortRollback => {
                if !self.rollback_done_reported {
                    let rb_mask = self.rolled_back_mask();
                    if (rb_mask & plan.fleet_mask) == plan.fleet_mask {
                        self.rollback_done_reported = true;
                        return Ok((
                            ack,
                            Some(RolloutPhaseEvent::RollbackConverged {
                                rollout_id: plan.rollout_id,
                                rolled_back_mask: rb_mask,
                            }),
                        ));
                    }
                }
            }
            OtaRolloutPhase::Commit => {}
        }

        Ok((ack, None))
    }

    /// Emits the next queued `36`-byte `"OR"` v1 directive when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_directive_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_directive_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued `36`-byte `"OR"` v1 directive when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_directive<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_directive_inner(topics, link, target, host_time_ns, false)
    }

    fn trigger_abort(
        &mut self,
        plan: RolloutPlan,
        trigger_peer_id: u32,
        fault_mask: u16,
        now_ms: u32,
    ) -> RolloutPhaseEvent {
        self.phase = Some(OtaRolloutPhase::AbortRollback);
        self.phase_start_ms = now_ms;
        self.rollback_done_reported = false;
        self.stats.rollouts_aborted = self.stats.rollouts_aborted.wrapping_add(1);
        let dir = self.make_directive(plan, OtaRolloutPhase::AbortRollback, plan.fleet_mask);
        self.enqueue_tx(dir);
        RolloutPhaseEvent::AbortedRollback {
            rollout_id: plan.rollout_id,
            trigger_peer_id,
            fault_mask,
        }
    }

    fn confirmed_mask(&self, required_ticks: u16) -> u16 {
        let mut mask = 0_u16;
        for slot in self.peers[..self.peer_count].iter().flatten() {
            if slot.slot_state == OtaSlotState::Confirmed
                && slot.healthy_ticks >= required_ticks
                && slot.fault_mask == 0
            {
                mask |= slot.bit;
            }
        }
        mask
    }

    fn rolled_back_mask(&self) -> u16 {
        let mut mask = 0_u16;
        for slot in self.peers[..self.peer_count].iter().flatten() {
            if matches!(slot.slot_state, OtaSlotState::RolledBack) {
                mask |= slot.bit;
            }
        }
        mask
    }

    fn reset_peer_states(&mut self) {
        for slot in self.peers[..self.peer_count].iter_mut().flatten() {
            slot.slot_state = OtaSlotState::Idle;
            slot.healthy_ticks = 0;
            slot.fault_mask = 0;
            slot.boot_attempt = 0;
        }
    }

    const fn make_directive(
        &self,
        plan: RolloutPlan,
        phase: OtaRolloutPhase,
        target_peer_mask: u16,
    ) -> OtaRolloutDirectiveFrame {
        OtaRolloutDirectiveFrame {
            coordinator_peer_id: self.coordinator_peer_id,
            epoch: self.epoch,
            rollout_id: plan.rollout_id,
            target_release_hash_lo64: plan.target_release_hash_lo64,
            phase,
            target_peer_mask,
            required_healthy_ticks: plan.required_healthy_ticks,
            deadline_ms: plan.deadline_ms,
        }
    }

    fn poll_directive_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.tx_len == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let Some(frame) = self.tx_ring[self.tx_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            OTA_ROLLOUT_LEN,
            |dst| {
                frame
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == OTA_ROLLOUT_LEN)
                    .map(|_| ())
            },
        )?;
        self.tx_ring[self.tx_head] = None;
        self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
        self.tx_len -= 1;
        self.stats.directives_sent = self.stats.directives_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_tx(&mut self, frame: OtaRolloutDirectiveFrame) {
        if self.tx_len == TX_RING_CAP {
            self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
            self.tx_len -= 1;
        }
        let tail = (self.tx_head + self.tx_len) & (TX_RING_CAP - 1);
        self.tx_ring[tail] = Some(frame);
        self.tx_len += 1;
    }
}
