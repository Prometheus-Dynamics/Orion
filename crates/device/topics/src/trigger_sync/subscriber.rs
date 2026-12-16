//! Peer-side zero-alloc `#![no_std]` term-gated synchronized camera trigger subscriber.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::fault::{FaultSeverity, McuFaultFrame, fault_triggers_failover};
use orion_wire::trigger_sync::{
    TRIGGER_ACK_LEN, TriggerAckFrame, TriggerAckStatus, TriggerSyncError, TriggerSyncFrame,
};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Immediate outcome returned by [`TriggerSyncSubscriber::ingest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TriggerRxOutcome {
    /// Future trigger armed; will fire on [`TriggerSyncSubscriber::poll_capture`].
    Armed {
        /// Trigger sequence number.
        trigger_seq: u32,
        /// Target capture timestamp in microseconds.
        target_capture_ts_us: u64,
    },
    /// Trigger fired immediately (already at `target_capture_ts_us` within `max_late_us`).
    Captured(TriggerCaptureEvent),
    /// Trigger arrived past `target_capture_ts_us + max_late_us`; dropped cleanly.
    LateDropped {
        /// Trigger sequence number.
        trigger_seq: u32,
        /// Lateness in microseconds.
        late_by_us: u32,
    },
    /// Trigger failed coordinator term authority check; rejected fail-closed.
    StaleTermRejected {
        /// Trigger sequence number.
        trigger_seq: u32,
        /// Peer's active term.
        active_term: u32,
    },
    /// Peer is locally faulted; capture skipped cleanly.
    FaultedSkipped {
        /// Trigger sequence number.
        trigger_seq: u32,
    },
}

/// Synchronized capture event emitted when a peer camera fires at `target_capture_ts_us`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TriggerCaptureEvent {
    /// Trigger sequence number.
    pub trigger_seq: u32,
    /// Coordinator term.
    pub term: u32,
    /// Scheduled target capture timestamp in microseconds.
    pub target_capture_ts_us: u64,
    /// Actual fleet-clock capture timestamp in microseconds.
    pub actual_capture_ts_us: u64,
    /// Signed skew (`actual - target`) in microseconds.
    pub skew_us: i32,
    /// Applied locked exposure duration in microseconds.
    pub exposure_us: u32,
    /// Applied locked Q8 sensor gain.
    pub gain_q8: u16,
    /// Applied trigger flags.
    pub flags: u16,
}

/// Cumulative counters kept by [`TriggerSyncSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TriggerSubStats {
    /// Synchronized captures fired.
    pub captured: u32,
    /// Past/expired triggers dropped cleanly.
    pub late_dropped: u32,
    /// Stale-term or wrong-coordinator triggers rejected fail-closed.
    pub stale_term_rejected: u32,
    /// Triggers skipped because peer was locally faulted.
    pub faulted_skipped: u32,
    /// Malformed or bad-CRC `"TS"` frames rejected fail-closed.
    pub bad_frames: u32,
    /// `"TA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` term-gated synchronized camera trigger subscriber.
#[derive(Clone, Debug)]
pub struct TriggerSyncSubscriber {
    peer_id: u32,
    active_term: u32,
    active_coordinator: Option<u32>,
    locally_faulted: bool,
    max_late_us: u32,
    pending_trigger: Option<TriggerSyncFrame>,
    last_exposure_us: u32,
    last_gain_q8: u16,
    last_flags: u16,
    ack_ring: [Option<TriggerAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: TriggerSubStats,
}

impl TriggerSyncSubscriber {
    /// Creates a subscriber for `peer_id` (`!= 0`) with `max_late_us` grace tolerance (default
    /// e.g. `1_000 us`).
    #[must_use]
    pub const fn new(peer_id: u32, max_late_us: u32) -> Self {
        Self {
            peer_id,
            active_term: 0,
            active_coordinator: None,
            locally_faulted: false,
            max_late_us,
            pending_trigger: None,
            last_exposure_us: 0,
            last_gain_q8: 0,
            last_flags: 0,
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: TriggerSubStats {
                captured: 0,
                late_dropped: 0,
                stale_term_rejected: 0,
                faulted_skipped: 0,
                bad_frames: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Sets the active coordinator term authority (monotonically).
    pub fn set_term_authority(&mut self, term: u32, coordinator_peer_id: Option<u32>) {
        if term >= self.active_term {
            self.active_term = term;
            self.active_coordinator = coordinator_peer_id;
        }
    }

    /// Synchronizes coordinator term authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        if elector.current_term() >= self.active_term {
            self.active_term = elector.current_term();
            self.active_coordinator = elector.elected_peer_id();
        }
    }

    /// Sets or clears this peer's local fault state.
    pub fn set_faulted(&mut self, faulted: bool) {
        self.locally_faulted = faulted;
    }

    /// Applies a local [`McuFaultFrame`] targeting this peer.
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

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> TriggerSubStats {
        self.stats
    }

    /// Last applied `(exposure_us, gain_q8, flags)` from a captured trigger.
    #[must_use]
    pub const fn applied_exposure_lock(&self) -> (u32, u16, u16) {
        (self.last_exposure_us, self.last_gain_q8, self.last_flags)
    }

    /// Decodes a raw 36-byte `"TS"` v1 trigger fail-closed, enforcing coordinator term authority,
    /// local fault gating, and lateness bounds.
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError`].
    pub fn ingest(
        &mut self,
        payload: &[u8],
        now_fleet_us: u64,
    ) -> Result<TriggerRxOutcome, TriggerSyncError> {
        let frame = match TriggerSyncFrame::decode(payload) {
            Ok(f) => f,
            Err(err) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                return Err(err);
            }
        };

        // 1) Fail-closed coordinator term authority check.
        let wrong_coord = frame.term == self.active_term
            && self
                .active_coordinator
                .is_some_and(|c| c != frame.coordinator_peer_id);
        if frame.term < self.active_term || wrong_coord {
            self.stats.stale_term_rejected = self.stats.stale_term_rejected.wrapping_add(1);
            self.enqueue_ack(TriggerAckFrame {
                peer_id: self.peer_id,
                trigger_seq: frame.trigger_seq,
                term: self.active_term.max(1),
                actual_capture_ts_us: 0,
                skew_us: 0,
                status: TriggerAckStatus::StaleTermRejected,
            });
            return Ok(TriggerRxOutcome::StaleTermRejected {
                trigger_seq: frame.trigger_seq,
                active_term: self.active_term,
            });
        }
        if frame.term > self.active_term {
            self.active_term = frame.term;
            self.active_coordinator = Some(frame.coordinator_peer_id);
        }

        // 2) Local fault gate.
        if self.locally_faulted {
            self.stats.faulted_skipped = self.stats.faulted_skipped.wrapping_add(1);
            self.enqueue_ack(TriggerAckFrame {
                peer_id: self.peer_id,
                trigger_seq: frame.trigger_seq,
                term: frame.term,
                actual_capture_ts_us: 0,
                skew_us: 0,
                status: TriggerAckStatus::FaultedSkipped,
            });
            return Ok(TriggerRxOutcome::FaultedSkipped {
                trigger_seq: frame.trigger_seq,
            });
        }

        // 3) Past / late target timestamp gate.
        let deadline = frame
            .target_capture_ts_us
            .saturating_add(u64::from(self.max_late_us));
        if now_fleet_us > deadline {
            let late_by = now_fleet_us
                .saturating_sub(frame.target_capture_ts_us)
                .min(i32::MAX as u64) as u32;
            self.stats.late_dropped = self.stats.late_dropped.wrapping_add(1);
            self.enqueue_ack(TriggerAckFrame {
                peer_id: self.peer_id,
                trigger_seq: frame.trigger_seq,
                term: frame.term,
                actual_capture_ts_us: 0,
                skew_us: late_by as i32,
                status: TriggerAckStatus::LateDropped,
            });
            return Ok(TriggerRxOutcome::LateDropped {
                trigger_seq: frame.trigger_seq,
                late_by_us: late_by,
            });
        }

        // 4) Fire immediately if within window, else arm for exact future `target_capture_ts_us`.
        if now_fleet_us >= frame.target_capture_ts_us {
            let ev = self.fire_capture(frame, now_fleet_us);
            Ok(TriggerRxOutcome::Captured(ev))
        } else {
            self.pending_trigger = Some(frame);
            Ok(TriggerRxOutcome::Armed {
                trigger_seq: frame.trigger_seq,
                target_capture_ts_us: frame.target_capture_ts_us,
            })
        }
    }

    /// Checks any armed future trigger against `now_fleet_us`, firing synchronized capture once
    /// `now_fleet_us >= target_capture_ts_us`.
    pub fn poll_capture(&mut self, now_fleet_us: u64) -> Option<TriggerCaptureEvent> {
        let frame = self.pending_trigger?;
        if now_fleet_us < frame.target_capture_ts_us {
            return None;
        }
        self.pending_trigger = None;
        if self.locally_faulted {
            self.stats.faulted_skipped = self.stats.faulted_skipped.wrapping_add(1);
            self.enqueue_ack(TriggerAckFrame {
                peer_id: self.peer_id,
                trigger_seq: frame.trigger_seq,
                term: frame.term,
                actual_capture_ts_us: 0,
                skew_us: 0,
                status: TriggerAckStatus::FaultedSkipped,
            });
            return None;
        }
        Some(self.fire_capture(frame, now_fleet_us))
    }

    /// Emits the next queued 32-byte `"TA"` v1 ACK when open, subscribed, and free.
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

    /// Emits the next queued 32-byte `"TA"` v1 ACK when open and free.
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

    fn fire_capture(&mut self, frame: TriggerSyncFrame, now_fleet_us: u64) -> TriggerCaptureEvent {
        let diff = (now_fleet_us as i64).saturating_sub(frame.target_capture_ts_us as i64);
        let skew_us = diff.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32;
        self.last_exposure_us = frame.exposure_us;
        self.last_gain_q8 = frame.gain_q8;
        self.last_flags = frame.flags;
        self.stats.captured = self.stats.captured.wrapping_add(1);
        self.enqueue_ack(TriggerAckFrame {
            peer_id: self.peer_id,
            trigger_seq: frame.trigger_seq,
            term: frame.term,
            actual_capture_ts_us: now_fleet_us,
            skew_us,
            status: TriggerAckStatus::Captured,
        });
        TriggerCaptureEvent {
            trigger_seq: frame.trigger_seq,
            term: frame.term,
            target_capture_ts_us: frame.target_capture_ts_us,
            actual_capture_ts_us: now_fleet_us,
            skew_us,
            exposure_us: frame.exposure_us,
            gain_q8: frame.gain_q8,
            flags: frame.flags,
        }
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
            TRIGGER_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == TRIGGER_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ack_head] = None;
        self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
        self.ack_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: TriggerAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
            self.ack_len -= 1;
        }
        let tail = (self.ack_head + self.ack_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ack_len += 1;
    }
}
