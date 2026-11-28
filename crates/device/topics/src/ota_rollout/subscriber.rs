//! Follower-side zero-alloc `#![no_std]` OTA rollout & trial-boot health subscriber.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::fault::{FaultSeverity, McuFaultCode, McuFaultFrame, fault_triggers_failover};
use orion_wire::ota_rollout::{
    OTA_ROLLOUT_ACK_LEN, OTA_ROLLOUT_MAX_BOOT_ATTEMPT, OtaRolloutAckFrame,
    OtaRolloutDirectiveFrame, OtaRolloutError, OtaRolloutPhase, OtaSlotState,
    ROLLOUT_FAULT_BROWNOUT, ROLLOUT_FAULT_CAMERA, ROLLOUT_FAULT_STALE_EPOCH,
    ROLLOUT_FAULT_WRONG_COORDINATOR, ROLLOUT_HW_FAULT_MASK,
};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Immediate outcome returned by [`OtaRolloutSubscriber::ingest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RolloutRxOutcome {
    /// Peer bit not selected in `target_peer_mask` (e.g. non-canary peer during `Canary`).
    NotTargeted {
        /// Rollout identifier.
        rollout_id: u32,
        /// Directive phase.
        phase: OtaRolloutPhase,
    },
    /// Entered candidate trial boot (`TrialPending`); call [`OtaRolloutSubscriber::record_healthy_tick`].
    TrialStarted {
        /// Rollout identifier.
        rollout_id: u32,
        /// Candidate release hash (low 64 bits).
        target_release_hash_lo64: u64,
        /// Trial boot attempt count.
        boot_attempt: u16,
    },
    /// Re-acknowledged already-confirmed trial boot (e.g. canary receiving `Fleet` or failover resync).
    AlreadyConfirmed {
        /// Rollout identifier.
        rollout_id: u32,
        /// Confirmed healthy ticks.
        healthy_ticks: u16,
    },
    /// Permanently committed candidate release after fleet consensus.
    Committed {
        /// Rollout identifier.
        rollout_id: u32,
        /// Committed release hash (low 64 bits).
        release_hash_lo64: u64,
    },
    /// Trial refused immediately because a hardware/camera fault is already latched.
    RollbackRequired {
        /// Rollout identifier.
        rollout_id: u32,
        /// Latched hardware fault mask.
        fault_mask: u16,
    },
    /// Executed emergency rollback to previous known-good slot on `AbortRollback`.
    RolledBack {
        /// Aborted rollout identifier.
        rollout_id: u32,
    },
    /// Rejected fail-closed due to stale coordinator epoch or conflicting coordinator peer ID.
    StaleEpochRejected {
        /// Rejected rollout identifier.
        rollout_id: u32,
        /// Subscriber's active epoch.
        active_epoch: u32,
        /// `ROLLOUT_FAULT_STALE_EPOCH` or `ROLLOUT_FAULT_WRONG_COORDINATOR`.
        reason_mask: u16,
    },
}

/// Cumulative counters kept by [`OtaRolloutSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RolloutSubStats {
    /// Valid authorized `"OR"` directives processed.
    pub directives_ok: u32,
    /// Candidate trial boots started.
    pub trials_started: u32,
    /// Trial boots confirmed healthy.
    pub trials_confirmed: u32,
    /// Rollouts permanently committed.
    pub commits_applied: u32,
    /// Rollbacks triggered (via fault or `AbortRollback` directive).
    pub rollbacks_triggered: u32,
    /// Stale-epoch or non-coordinator directives rejected fail-closed.
    pub stale_epoch_rejected: u32,
    /// Malformed or bad-CRC `"OR"` frames rejected fail-closed.
    pub bad_frames: u32,
    /// `"OA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` follower-side OTA rollout & trial-boot health subscriber.
#[derive(Clone, Debug)]
pub struct OtaRolloutSubscriber {
    peer_id: u32,
    peer_bit: u16,
    active_epoch: u32,
    active_coordinator: Option<u32>,
    active_rollout_id: u32,
    target_release_hash_lo64: u64,
    committed_release_hash_lo64: u64,
    slot_state: OtaSlotState,
    required_healthy_ticks: u16,
    healthy_ticks: u16,
    boot_attempt: u16,
    latched_fault_mask: u16,
    ack_ring: [Option<OtaRolloutAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: RolloutSubStats,
}

impl OtaRolloutSubscriber {
    /// Creates a follower subscriber for `peer_id` mapped to `bit_index` (`0..16`) running initial
    /// confirmed release `initial_release_hash_lo64`.
    #[must_use]
    pub const fn new(peer_id: u32, bit_index: u8, initial_release_hash_lo64: u64) -> Self {
        let peer_bit = if bit_index < 16 {
            1_u16 << bit_index
        } else {
            0
        };
        Self {
            peer_id,
            peer_bit,
            active_epoch: 0,
            active_coordinator: None,
            active_rollout_id: 0,
            target_release_hash_lo64: 0,
            committed_release_hash_lo64: initial_release_hash_lo64,
            slot_state: OtaSlotState::Idle,
            required_healthy_ticks: 0,
            healthy_ticks: 0,
            boot_attempt: 0,
            latched_fault_mask: 0,
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: RolloutSubStats {
                directives_ok: 0,
                trials_started: 0,
                trials_confirmed: 0,
                commits_applied: 0,
                rollbacks_triggered: 0,
                stale_epoch_rejected: 0,
                bad_frames: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Sets coordinator epoch authority monotonically.
    pub fn set_epoch_authority(&mut self, epoch: u32, coordinator_peer_id: Option<u32>) {
        if epoch >= self.active_epoch {
            self.active_epoch = epoch;
            self.active_coordinator = coordinator_peer_id;
        }
    }

    /// Synchronizes coordinator epoch authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        if elector.current_term() >= self.active_epoch {
            self.active_epoch = elector.current_term();
            self.active_coordinator = elector.elected_peer_id();
        }
    }

    /// Latches local hardware/link/watchdog/flash/brownout fault bits (`ROLLOUT_HW_FAULT_MASK`).
    /// If a trial boot is currently active, immediately switches to `RollbackRequired` and queues
    /// an urgent `"OA"` v1 ACK so the coordinator halts the rollout fleet-wide.
    pub fn latch_fault(&mut self, fault_bits: u16) -> Option<OtaRolloutAckFrame> {
        let hw = fault_bits & ROLLOUT_HW_FAULT_MASK;
        if hw == 0 {
            return None;
        }
        self.latched_fault_mask |= hw;
        if self.active_rollout_id != 0
            && matches!(
                self.slot_state,
                OtaSlotState::TrialPending | OtaSlotState::Confirmed
            )
        {
            self.slot_state = OtaSlotState::RollbackRequired;
            self.healthy_ticks = 0;
            self.stats.rollbacks_triggered = self.stats.rollbacks_triggered.wrapping_add(1);
            let ack = OtaRolloutAckFrame {
                peer_id: self.peer_id,
                epoch: self.active_epoch.max(1),
                rollout_id: self.active_rollout_id,
                slot_state: OtaSlotState::RollbackRequired,
                healthy_ticks: 0,
                fault_mask: self.latched_fault_mask,
                boot_attempt: self.boot_attempt,
            };
            self.enqueue_ack(ack);
            return Some(ack);
        }
        None
    }

    /// Clears local hardware fault bits once the sensor/link recovers.
    pub fn clear_fault(&mut self, fault_bits: u16) {
        self.latched_fault_mask &= !(fault_bits & ROLLOUT_HW_FAULT_MASK);
    }

    /// Applies an [`McuFaultFrame`] targeting this peer.
    pub fn observe_fault(&mut self, fault: &McuFaultFrame) -> Option<OtaRolloutAckFrame> {
        if fault.node_id != self.peer_id {
            return None;
        }
        let bit = match fault.fault_code {
            McuFaultCode::None => 0,
            McuFaultCode::CsiTimeout
            | McuFaultCode::IspError
            | McuFaultCode::BlankFrame
            | McuFaultCode::DmaUnderrun
            | McuFaultCode::SensorError => ROLLOUT_FAULT_CAMERA,
            McuFaultCode::ThermalThrottle => ROLLOUT_FAULT_BROWNOUT,
        };
        if fault.severity == FaultSeverity::Cleared {
            if bit == 0 {
                self.latched_fault_mask = 0;
            } else {
                self.clear_fault(bit);
            }
            return None;
        }
        if bit != 0 && fault_triggers_failover(fault.fault_code, fault.severity) {
            return self.latch_fault(bit);
        }
        None
    }

    /// Records one healthy camera/link heartbeat tick during `TrialPending`, automatically
    /// promoting to `Confirmed` and enqueueing `"OA"` once `required_healthy_ticks` is reached.
    pub fn record_healthy_tick(&mut self) -> Option<OtaRolloutAckFrame> {
        if self.slot_state != OtaSlotState::TrialPending || self.latched_fault_mask != 0 {
            return None;
        }
        self.healthy_ticks = self.healthy_ticks.saturating_add(1).min(10_000);
        if self.healthy_ticks >= self.required_healthy_ticks {
            self.slot_state = OtaSlotState::Confirmed;
            self.stats.trials_confirmed = self.stats.trials_confirmed.wrapping_add(1);
            let ack = OtaRolloutAckFrame {
                peer_id: self.peer_id,
                epoch: self.active_epoch.max(1),
                rollout_id: self.active_rollout_id,
                slot_state: OtaSlotState::Confirmed,
                healthy_ticks: self.healthy_ticks,
                fault_mask: 0,
                boot_attempt: self.boot_attempt,
            };
            self.enqueue_ack(ack);
            return Some(ack);
        }
        None
    }

    /// Current follower slot state.
    #[must_use]
    pub const fn slot_state(&self) -> OtaSlotState {
        self.slot_state
    }

    /// Permanently committed firmware release hash (low 64 bits).
    #[must_use]
    pub const fn committed_release_hash(&self) -> u64 {
        self.committed_release_hash_lo64
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> RolloutSubStats {
        self.stats
    }

    /// Decodes a raw `36`-byte `"OR"` v1 directive fail-closed, enforcing monotonic coordinator
    /// epoch authority and driving trial boot, confirmation resync, commit, or rollback.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn ingest(&mut self, payload: &[u8]) -> Result<RolloutRxOutcome, OtaRolloutError> {
        let dir = match OtaRolloutDirectiveFrame::decode(payload) {
            Ok(d) => d,
            Err(err) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                return Err(err);
            }
        };

        // 1) Fail-closed coordinator epoch & identity gate.
        let stale = dir.epoch < self.active_epoch;
        let wrong_coord = dir.epoch == self.active_epoch
            && self
                .active_coordinator
                .is_some_and(|c| c != dir.coordinator_peer_id);
        if stale || wrong_coord {
            let reason_mask = if stale {
                ROLLOUT_FAULT_STALE_EPOCH
            } else {
                ROLLOUT_FAULT_WRONG_COORDINATOR
            };
            self.stats.stale_epoch_rejected = self.stats.stale_epoch_rejected.wrapping_add(1);
            self.enqueue_ack(OtaRolloutAckFrame {
                peer_id: self.peer_id,
                epoch: self.active_epoch.max(1),
                rollout_id: dir.rollout_id,
                slot_state: self.slot_state,
                healthy_ticks: 0,
                fault_mask: reason_mask,
                boot_attempt: self.boot_attempt,
            });
            return Ok(RolloutRxOutcome::StaleEpochRejected {
                rollout_id: dir.rollout_id,
                active_epoch: self.active_epoch,
                reason_mask,
            });
        }
        if dir.epoch > self.active_epoch {
            self.active_epoch = dir.epoch;
            self.active_coordinator = Some(dir.coordinator_peer_id);
        }
        self.stats.directives_ok = self.stats.directives_ok.wrapping_add(1);

        // 2) Check peer targeting mask.
        let targeted = (dir.target_peer_mask & self.peer_bit) != 0;
        if !targeted {
            return Ok(RolloutRxOutcome::NotTargeted {
                rollout_id: dir.rollout_id,
                phase: dir.phase,
            });
        }

        // 3) Execute authorized phase transition.
        match dir.phase {
            OtaRolloutPhase::AbortRollback => {
                self.active_rollout_id = dir.rollout_id;
                self.slot_state = OtaSlotState::RolledBack;
                self.healthy_ticks = 0;
                self.stats.rollbacks_triggered = self.stats.rollbacks_triggered.wrapping_add(1);
                self.enqueue_ack(OtaRolloutAckFrame {
                    peer_id: self.peer_id,
                    epoch: dir.epoch,
                    rollout_id: dir.rollout_id,
                    slot_state: OtaSlotState::RolledBack,
                    healthy_ticks: 0,
                    fault_mask: self.latched_fault_mask,
                    boot_attempt: self.boot_attempt,
                });
                Ok(RolloutRxOutcome::RolledBack {
                    rollout_id: dir.rollout_id,
                })
            }
            OtaRolloutPhase::Canary | OtaRolloutPhase::Fleet => {
                let same_rollout = self.active_rollout_id == dir.rollout_id;
                if same_rollout && self.slot_state == OtaSlotState::Confirmed {
                    // Already confirmed (e.g., canary receiving Fleet or coordinator failover
                    // resync): re-emit Confirmed ACK without rebooting!
                    self.enqueue_ack(OtaRolloutAckFrame {
                        peer_id: self.peer_id,
                        epoch: dir.epoch,
                        rollout_id: dir.rollout_id,
                        slot_state: OtaSlotState::Confirmed,
                        healthy_ticks: self.healthy_ticks,
                        fault_mask: 0,
                        boot_attempt: self.boot_attempt,
                    });
                    return Ok(RolloutRxOutcome::AlreadyConfirmed {
                        rollout_id: dir.rollout_id,
                        healthy_ticks: self.healthy_ticks,
                    });
                }
                if self.latched_fault_mask != 0 {
                    self.active_rollout_id = dir.rollout_id;
                    self.slot_state = OtaSlotState::RollbackRequired;
                    self.healthy_ticks = 0;
                    self.enqueue_ack(OtaRolloutAckFrame {
                        peer_id: self.peer_id,
                        epoch: dir.epoch,
                        rollout_id: dir.rollout_id,
                        slot_state: OtaSlotState::RollbackRequired,
                        healthy_ticks: 0,
                        fault_mask: self.latched_fault_mask,
                        boot_attempt: self.boot_attempt,
                    });
                    return Ok(RolloutRxOutcome::RollbackRequired {
                        rollout_id: dir.rollout_id,
                        fault_mask: self.latched_fault_mask,
                    });
                }
                if !same_rollout
                    || matches!(
                        self.slot_state,
                        OtaSlotState::Idle
                            | OtaSlotState::RolledBack
                            | OtaSlotState::RollbackRequired
                    )
                {
                    self.active_rollout_id = dir.rollout_id;
                    self.target_release_hash_lo64 = dir.target_release_hash_lo64;
                    self.required_healthy_ticks = dir.required_healthy_ticks;
                    self.healthy_ticks = 0;
                    self.boot_attempt = self
                        .boot_attempt
                        .saturating_add(1)
                        .min(OTA_ROLLOUT_MAX_BOOT_ATTEMPT);
                    self.slot_state = OtaSlotState::TrialPending;
                    self.stats.trials_started = self.stats.trials_started.wrapping_add(1);
                }
                self.enqueue_ack(OtaRolloutAckFrame {
                    peer_id: self.peer_id,
                    epoch: dir.epoch,
                    rollout_id: dir.rollout_id,
                    slot_state: OtaSlotState::TrialPending,
                    healthy_ticks: self.healthy_ticks,
                    fault_mask: 0,
                    boot_attempt: self.boot_attempt,
                });
                Ok(RolloutRxOutcome::TrialStarted {
                    rollout_id: dir.rollout_id,
                    target_release_hash_lo64: dir.target_release_hash_lo64,
                    boot_attempt: self.boot_attempt,
                })
            }
            OtaRolloutPhase::Commit => {
                if self.active_rollout_id == dir.rollout_id
                    && self.slot_state == OtaSlotState::Confirmed
                    && self.latched_fault_mask == 0
                {
                    self.committed_release_hash_lo64 = dir.target_release_hash_lo64;
                    self.slot_state = OtaSlotState::Idle;
                    self.stats.commits_applied = self.stats.commits_applied.wrapping_add(1);
                    self.enqueue_ack(OtaRolloutAckFrame {
                        peer_id: self.peer_id,
                        epoch: dir.epoch,
                        rollout_id: dir.rollout_id,
                        slot_state: OtaSlotState::Confirmed,
                        healthy_ticks: self.healthy_ticks,
                        fault_mask: 0,
                        boot_attempt: self.boot_attempt,
                    });
                    return Ok(RolloutRxOutcome::Committed {
                        rollout_id: dir.rollout_id,
                        release_hash_lo64: dir.target_release_hash_lo64,
                    });
                }
                Ok(RolloutRxOutcome::NotTargeted {
                    rollout_id: dir.rollout_id,
                    phase: dir.phase,
                })
            }
        }
    }

    /// Emits the next queued `28`-byte `"OA"` v1 ACK when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued `28`-byte `"OA"` v1 ACK when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, false)
    }

    fn poll_ack_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.ack_len == 0 {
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
        let Some(ack) = self.ack_ring[self.ack_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            OTA_ROLLOUT_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == OTA_ROLLOUT_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ack_head] = None;
        self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
        self.ack_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: OtaRolloutAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
            self.ack_len -= 1;
        }
        let tail = (self.ack_head + self.ack_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ack_len += 1;
    }
}
