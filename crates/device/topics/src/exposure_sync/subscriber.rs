//! Follower-side zero-alloc `#![no_std]` exposure/gain & AWB synchronization subscriber.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::exposure_sync::{
    AWB_GAIN_MAX_Q8_8, AWB_GAIN_MIN_Q8_8, EXP_ACK_ANTI_FLICKER_UNSUPPORTED, EXP_ACK_CLAMP_AWB,
    EXP_ACK_CLAMP_EXPOSURE, EXP_ACK_CLAMP_GAIN, EXP_ACK_SENSOR_FAULT, EXP_ACK_STALE_EPOCH,
    EXP_ACK_WRONG_COORDINATOR, EXPOSURE_ACK_LEN, EXPOSURE_GAIN_MAX_Q8_8, EXPOSURE_GAIN_MIN_Q8_8,
    EXPOSURE_MAX_US, EXPOSURE_MIN_US, EXPOSURE_Q8_8_ONE, ExposureAckFrame, ExposureAckStatus,
    ExposureSyncError, ExposureSyncFrame,
};
use orion_wire::fault::{FaultSeverity, McuFaultFrame, fault_triggers_failover};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Local camera sensor hardware bounds used by [`ExposureSyncSubscriber`] to clamp incoming
/// `"EX"` broadcasts and report exact clamp bits in `"EA"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorExposureCaps {
    /// Minimum hardware exposure in microseconds.
    pub min_exposure_us: u32,
    /// Maximum hardware exposure in microseconds.
    pub max_exposure_us: u32,
    /// Minimum hardware Q8.8 sensor gain.
    pub min_gain_q8_8: u16,
    /// Maximum hardware Q8.8 sensor gain.
    pub max_gain_q8_8: u16,
    /// Minimum hardware Q8.8 AWB channel gain.
    pub min_awb_q8_8: u16,
    /// Maximum hardware Q8.8 AWB channel gain.
    pub max_awb_q8_8: u16,
    /// Whether the sensor supports 50/60 Hz anti-flicker banding suppression.
    pub supports_anti_flicker: bool,
}

impl SensorExposureCaps {
    /// Full protocol wire range with anti-flicker supported (never clamps valid wire values).
    #[must_use]
    pub const fn full_range() -> Self {
        Self {
            min_exposure_us: EXPOSURE_MIN_US,
            max_exposure_us: EXPOSURE_MAX_US,
            min_gain_q8_8: EXPOSURE_GAIN_MIN_Q8_8,
            max_gain_q8_8: EXPOSURE_GAIN_MAX_Q8_8,
            min_awb_q8_8: AWB_GAIN_MIN_Q8_8,
            max_awb_q8_8: AWB_GAIN_MAX_Q8_8,
            supports_anti_flicker: true,
        }
    }
}

impl Default for SensorExposureCaps {
    fn default() -> Self {
        Self::full_range()
    }
}

/// Active exposure/gain/AWB state last applied by [`ExposureSyncSubscriber`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppliedExposureState {
    /// Coordinator epoch of last accepted update (`0` before first apply).
    pub epoch: u32,
    /// Sequence number of last accepted update (`0` before first apply).
    pub seq: u32,
    /// Applied manual exposure in microseconds.
    pub exposure_us: u32,
    /// Applied Q8.8 sensor gain.
    pub gain_q8_8: u16,
    /// Applied anti-flicker mains frequency (`0 | 50 | 60`).
    pub anti_flicker_hz: u8,
    /// Applied Q8.8 AWB red gain.
    pub awb_r_q8_8: u16,
    /// Applied Q8.8 AWB green gain.
    pub awb_g_q8_8: u16,
    /// Applied Q8.8 AWB blue gain.
    pub awb_b_q8_8: u16,
    /// Applied lock flags.
    pub lock_flags: u16,
    /// Clamp flags from last apply (`0` when exact).
    pub last_clamp_flags: u16,
}

impl AppliedExposureState {
    const fn initial() -> Self {
        Self {
            epoch: 0,
            seq: 0,
            exposure_us: 0,
            gain_q8_8: EXPOSURE_Q8_8_ONE,
            anti_flicker_hz: 0,
            awb_r_q8_8: EXPOSURE_Q8_8_ONE,
            awb_g_q8_8: EXPOSURE_Q8_8_ONE,
            awb_b_q8_8: EXPOSURE_Q8_8_ONE,
            lock_flags: 0,
            last_clamp_flags: 0,
        }
    }
}

/// Immediate outcome returned by [`ExposureSyncSubscriber::ingest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExposureRxOutcome {
    /// Applied exact settings with zero clamping.
    Applied(AppliedExposureState),
    /// Applied settings after clamping one or more parameters to local [`SensorExposureCaps`].
    AppliedClamped {
        /// Effective post-clamp state written to the sensor.
        state: AppliedExposureState,
        /// Exact `EXP_ACK_CLAMP_*` bitmask describing what was clamped.
        clamp_flags: u16,
    },
    /// Rejected fail-closed due to stale epoch or conflicting coordinator peer ID.
    StaleEpochRejected {
        /// Rejected broadcast sequence.
        seq: u32,
        /// Subscriber's active epoch.
        active_epoch: u32,
        /// `EXP_ACK_STALE_EPOCH` or `EXP_ACK_WRONG_COORDINATOR`.
        reason_flags: u16,
    },
    /// Skipped cleanly because this peer's camera sensor is locally faulted.
    FaultedSkipped {
        /// Skipped broadcast sequence.
        seq: u32,
    },
}

/// Cumulative counters kept by [`ExposureSyncSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExposureSubStats {
    /// Broadcasts applied cleanly without clamping.
    pub applied: u32,
    /// Broadcasts applied with one or more sensor clamps.
    pub applied_clamped: u32,
    /// Stale-epoch or conflicting-coordinator broadcasts rejected fail-closed.
    pub stale_epoch_rejected: u32,
    /// Broadcasts skipped due to local sensor fault.
    pub faulted_skipped: u32,
    /// Malformed, out-of-bounds, or bad-CRC `"EX"` frames rejected fail-closed.
    pub bad_frames: u32,
    /// `"EA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` follower-side exposure/gain & AWB synchronization subscriber.
#[derive(Clone, Debug)]
pub struct ExposureSyncSubscriber {
    peer_id: u32,
    active_epoch: u32,
    active_coordinator: Option<u32>,
    locally_faulted: bool,
    caps: SensorExposureCaps,
    applied: AppliedExposureState,
    ack_ring: [Option<ExposureAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: ExposureSubStats,
}

impl ExposureSyncSubscriber {
    /// Creates a follower subscriber for `peer_id` (`!= 0`) with local sensor limits `caps`.
    #[must_use]
    pub const fn new(peer_id: u32, caps: SensorExposureCaps) -> Self {
        Self {
            peer_id,
            active_epoch: 0,
            active_coordinator: None,
            locally_faulted: false,
            caps,
            applied: AppliedExposureState::initial(),
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: ExposureSubStats {
                applied: 0,
                applied_clamped: 0,
                stale_epoch_rejected: 0,
                faulted_skipped: 0,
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

    /// Sets or clears this peer's local sensor fault gate.
    pub fn set_faulted(&mut self, faulted: bool) {
        self.locally_faulted = faulted;
    }

    /// Applies an [`McuFaultFrame`] targeting this peer.
    pub fn observe_fault(&mut self, fault: &McuFaultFrame) {
        if fault.node_id != self.peer_id {
            return;
        }
        if fault.severity == FaultSeverity::Cleared {
            self.locally_faulted = false;
        } else if fault_triggers_failover(fault.fault_code, fault.severity) {
            self.locally_faulted = true;
        }
    }

    /// Current applied exposure/gain/AWB state.
    #[must_use]
    pub const fn applied(&self) -> AppliedExposureState {
        self.applied
    }

    /// Active coordinator epoch tracked by this follower.
    #[must_use]
    pub const fn active_epoch(&self) -> u32 {
        self.active_epoch
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> ExposureSubStats {
        self.stats
    }

    /// Decodes a raw `36`-byte `"EX"` v1 frame fail-closed, enforcing coordinator epoch authority,
    /// local fault gating, and hardware clamping, and enqueues an `"EA"` v1 acknowledgement.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`] if the frame is malformed, out of bounds, or fails CRC-32C.
    pub fn ingest(&mut self, payload: &[u8]) -> Result<ExposureRxOutcome, ExposureSyncError> {
        let frame = match ExposureSyncFrame::decode(payload) {
            Ok(f) => f,
            Err(err) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                return Err(err);
            }
        };

        // 1) Fail-closed coordinator epoch authority check.
        let stale_epoch = frame.epoch < self.active_epoch;
        let wrong_coord = frame.epoch == self.active_epoch
            && self
                .active_coordinator
                .is_some_and(|c| c != frame.coordinator_peer_id);
        if stale_epoch || wrong_coord {
            let reason_flags = if stale_epoch {
                EXP_ACK_STALE_EPOCH
            } else {
                EXP_ACK_WRONG_COORDINATOR
            };
            self.stats.stale_epoch_rejected = self.stats.stale_epoch_rejected.wrapping_add(1);
            self.enqueue_ack(ExposureAckFrame {
                peer_id: self.peer_id,
                epoch: self.active_epoch.max(1),
                seq: frame.seq,
                applied_exposure_us: 0,
                applied_gain_q8_8: 0,
                applied_awb_r_q8_8: 0,
                applied_awb_g_q8_8: 0,
                applied_awb_b_q8_8: 0,
                clamp_fault_flags: reason_flags,
                status: ExposureAckStatus::StaleEpochRejected,
            });
            return Ok(ExposureRxOutcome::StaleEpochRejected {
                seq: frame.seq,
                active_epoch: self.active_epoch,
                reason_flags,
            });
        }
        if frame.epoch > self.active_epoch {
            self.active_epoch = frame.epoch;
            self.active_coordinator = Some(frame.coordinator_peer_id);
        }

        // 2) Local camera sensor fault gate.
        if self.locally_faulted {
            self.stats.faulted_skipped = self.stats.faulted_skipped.wrapping_add(1);
            self.enqueue_ack(ExposureAckFrame {
                peer_id: self.peer_id,
                epoch: frame.epoch,
                seq: frame.seq,
                applied_exposure_us: 0,
                applied_gain_q8_8: 0,
                applied_awb_r_q8_8: 0,
                applied_awb_g_q8_8: 0,
                applied_awb_b_q8_8: 0,
                clamp_fault_flags: EXP_ACK_SENSOR_FAULT,
                status: ExposureAckStatus::FaultedSkipped,
            });
            return Ok(ExposureRxOutcome::FaultedSkipped { seq: frame.seq });
        }

        // 3) Clamp requested parameters to local hardware sensor limits cleanly.
        let mut clamp_flags = 0_u16;
        let exp = frame
            .exposure_us
            .clamp(self.caps.min_exposure_us, self.caps.max_exposure_us);
        if exp != frame.exposure_us {
            clamp_flags |= EXP_ACK_CLAMP_EXPOSURE;
        }
        let gain = frame
            .gain_q8_8
            .clamp(self.caps.min_gain_q8_8, self.caps.max_gain_q8_8);
        if gain != frame.gain_q8_8 {
            clamp_flags |= EXP_ACK_CLAMP_GAIN;
        }
        let awb_r = frame
            .awb_r_q8_8
            .clamp(self.caps.min_awb_q8_8, self.caps.max_awb_q8_8);
        let awb_g = frame
            .awb_g_q8_8
            .clamp(self.caps.min_awb_q8_8, self.caps.max_awb_q8_8);
        let awb_b = frame
            .awb_b_q8_8
            .clamp(self.caps.min_awb_q8_8, self.caps.max_awb_q8_8);
        if awb_r != frame.awb_r_q8_8 || awb_g != frame.awb_g_q8_8 || awb_b != frame.awb_b_q8_8 {
            clamp_flags |= EXP_ACK_CLAMP_AWB;
        }
        let anti_flicker_hz = if frame.anti_flicker_hz != 0 && !self.caps.supports_anti_flicker {
            clamp_flags |= EXP_ACK_ANTI_FLICKER_UNSUPPORTED;
            0
        } else {
            frame.anti_flicker_hz
        };

        let state = AppliedExposureState {
            epoch: frame.epoch,
            seq: frame.seq,
            exposure_us: exp,
            gain_q8_8: gain,
            anti_flicker_hz,
            awb_r_q8_8: awb_r,
            awb_g_q8_8: awb_g,
            awb_b_q8_8: awb_b,
            lock_flags: frame.lock_flags,
            last_clamp_flags: clamp_flags,
        };
        self.applied = state;

        let status = if clamp_flags == 0 {
            self.stats.applied = self.stats.applied.wrapping_add(1);
            ExposureAckStatus::Applied
        } else {
            self.stats.applied_clamped = self.stats.applied_clamped.wrapping_add(1);
            ExposureAckStatus::AppliedClamped
        };
        self.enqueue_ack(ExposureAckFrame {
            peer_id: self.peer_id,
            epoch: frame.epoch,
            seq: frame.seq,
            applied_exposure_us: exp,
            applied_gain_q8_8: gain,
            applied_awb_r_q8_8: awb_r,
            applied_awb_g_q8_8: awb_g,
            applied_awb_b_q8_8: awb_b,
            clamp_fault_flags: clamp_flags,
            status,
        });

        if clamp_flags == 0 {
            Ok(ExposureRxOutcome::Applied(state))
        } else {
            Ok(ExposureRxOutcome::AppliedClamped { state, clamp_flags })
        }
    }

    /// Emits the next queued `36`-byte `"EA"` v1 ACK when open, subscribed, and free.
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

    /// Emits the next queued `36`-byte `"EA"` v1 ACK when open and free.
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
            EXPOSURE_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == EXPOSURE_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ack_head] = None;
        self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
        self.ack_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: ExposureAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
            self.ack_len -= 1;
        }
        let tail = (self.ack_head + self.ack_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ack_len += 1;
    }
}
