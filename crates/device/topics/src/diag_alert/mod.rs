//! Zero-alloc `#![no_std]` fleet-wide diagnostic alert & NVRAM crash-breadcrumb aggregator
//! ([`FleetAlertAggregator`]) and peer reporter ([`AlertReporter`]) over `"AL"` v1
//! [`DiagAlertReportFrame`] and `"AA"` v1 [`DiagAlertAckFrame`].
//!
//! - [`FleetAlertAggregator`]: coordinator-side fleet health aggregator paired with
//!   [`FleetCoordinatorElector`] epoch authority; computes fleet worst severity, degraded/isolated
//!   peer bitmasks, and automatic `ShedLoad | HaltOta | IsolatePeer` actions on `Critical`/`Fatal`
//!   alerts, rejecting stale-epoch and tampered reports fail-closed.
//! - [`AlertReporter`]: peer-side reporter integrating with [`McuFaultFrame`], thermal thresholds,
//!   and NVRAM watchdog crash breadcrumbs with immediate priority escalation (`< 1` tick) on
//!   `Critical`/`Fatal` transitions and clean recovery reporting.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod reporter;

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::diag_alert::{
    ALERT_BROWNOUT, ALERT_CAMERA_FAULT, ALERT_LINK_DEGRADED, ALERT_MEM_LOW, ALERT_TASK_HUNG,
    ALERT_THERMAL_CRIT, ALERT_THERMAL_WARN, ALERT_WDT_CRASH, AlertSeverity, CAM_FAULT_BLANK_FRAME,
    CAM_FAULT_CSI_TIMEOUT, CAM_FAULT_DMA_UNDERRUN, CAM_FAULT_ISP_ERR, CAM_FAULT_SENSOR_I2C,
    CAM_FAULT_STUCK_FRAME, CrashKind, DIAG_ACTION_HALT_OTA, DIAG_ACTION_ISOLATE_PEER,
    DIAG_ACTION_NONE, DIAG_ACTION_SHED_LOAD, DIAG_ACTION_STALE_EPOCH,
    DIAG_ACTION_WRONG_COORDINATOR, DIAG_ALERT_ACK_LEN, DIAG_ALERT_LEN, DIAG_TEMP_UNAVAILABLE,
    DiagAlertAckFrame, DiagAlertError, DiagAlertReportFrame,
};
pub use reporter::{AlertAckOutcome, AlertReporter, AlertReporterStats};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Snapshot of fleet-wide diagnostic health computed by [`FleetAlertAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetAlertSummary {
    /// Worst active severity across all registered peers.
    pub fleet_worst_severity: AlertSeverity,
    /// Bitmask of peers currently at `Warning`, `Critical`, or `Fatal`.
    pub degraded_peer_mask: u16,
    /// Bitmask of peers automatically isolated (`Critical` or `Fatal`).
    pub isolated_peer_mask: u16,
    /// Recommended fleet mitigation flags (`DIAG_ACTION_*`).
    pub action_flags: u16,
    /// Whether OTA rollouts must be halted immediately (`fleet_worst >= Critical`).
    pub halt_ota: bool,
}

/// Cumulative counters kept by [`FleetAlertAggregator`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AlertAggStats {
    /// Valid authorized `"AL"` v1 reports ingested.
    pub reports_ok: u32,
    /// Reports received at `Critical` or `Fatal` severity.
    pub reports_critical_fatal: u32,
    /// Stale-epoch `"AL"` reports rejected fail-closed.
    pub reports_stale_epoch: u32,
    /// Malformed or bad-CRC `"AL"` frames rejected fail-closed.
    pub reports_bad: u32,
    /// Peer isolation transitions triggered (`DIAG_ACTION_ISOLATE_PEER`).
    pub isolations_triggered: u32,
    /// `DIAG_ACTION_HALT_OTA` directives emitted.
    pub halt_ota_triggered: u32,
    /// `"AA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct PeerAlertSlot {
    peer_id: u32,
    bit: u16,
    severity: AlertSeverity,
    alert_bitmask: u32,
    camera_fault_mask: u16,
    temp_c_x10: i16,
    last_crash_seq: u32,
    last_crash_kind: u8,
    hung_task_mask: u32,
    last_epoch: u32,
    last_seq: u32,
    isolated: bool,
}

/// Zero-alloc `#![no_std]` coordinator-side fleet diagnostic alert & crash-breadcrumb aggregator.
#[derive(Clone, Debug)]
pub struct FleetAlertAggregator<const MAX_PEERS: usize> {
    coordinator_peer_id: u32,
    epoch: u32,
    peers: [Option<PeerAlertSlot>; MAX_PEERS],
    peer_count: usize,
    ack_ring: [Option<DiagAlertAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: AlertAggStats,
}

impl<const MAX_PEERS: usize> FleetAlertAggregator<MAX_PEERS> {
    /// Creates an aggregator authorized for `(coordinator_peer_id, epoch)`.
    #[must_use]
    pub const fn new(coordinator_peer_id: u32, epoch: u32) -> Self {
        Self {
            coordinator_peer_id,
            epoch: if epoch == 0 { 1 } else { epoch },
            peers: [None; MAX_PEERS],
            peer_count: 0,
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: AlertAggStats {
                reports_ok: 0,
                reports_critical_fatal: 0,
                reports_stale_epoch: 0,
                reports_bad: 0,
                isolations_triggered: 0,
                halt_ota_triggered: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Registers a peer mapped to bit index `bit_index` (`0..16`).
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
        self.peers[self.peer_count] = Some(PeerAlertSlot {
            peer_id,
            bit,
            severity: AlertSeverity::None,
            alert_bitmask: 0,
            camera_fault_mask: 0,
            temp_c_x10: DIAG_TEMP_UNAVAILABLE,
            last_crash_seq: 0,
            last_crash_kind: CrashKind::None as u8,
            hung_task_mask: 0,
            last_epoch: 0,
            last_seq: 0,
            isolated: false,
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

    /// Current fleet-wide health summary across all registered peers.
    #[must_use]
    pub fn summary(&self) -> FleetAlertSummary {
        let mut worst = AlertSeverity::None;
        let mut degraded = 0_u16;
        let mut isolated = 0_u16;
        for slot in self.peers[..self.peer_count].iter().flatten() {
            if slot.severity > worst {
                worst = slot.severity;
            }
            if slot.severity >= AlertSeverity::Warning {
                degraded |= slot.bit;
            }
            if slot.isolated {
                isolated |= slot.bit;
            }
        }
        let halt_ota = worst >= AlertSeverity::Critical;
        let mut action_flags = DIAG_ACTION_NONE;
        if worst >= AlertSeverity::Warning {
            action_flags |= DIAG_ACTION_SHED_LOAD;
        }
        if halt_ota {
            action_flags |= DIAG_ACTION_HALT_OTA;
        }
        if isolated != 0 {
            action_flags |= DIAG_ACTION_ISOLATE_PEER;
        }
        FleetAlertSummary {
            fleet_worst_severity: worst,
            degraded_peer_mask: degraded,
            isolated_peer_mask: isolated,
            action_flags,
            halt_ota,
        }
    }

    /// Last recorded crash breadcrumb `(last_crash_seq, last_crash_kind, hung_task_mask)` for
    /// `peer_id`.
    #[must_use]
    pub fn peer_crash_breadcrumb(&self, peer_id: u32) -> Option<(u32, u8, u32)> {
        for slot in self.peers[..self.peer_count].iter().flatten() {
            if slot.peer_id == peer_id {
                return Some((
                    slot.last_crash_seq,
                    slot.last_crash_kind,
                    slot.hung_task_mask,
                ));
            }
        }
        None
    }

    /// Cumulative aggregator statistics.
    #[must_use]
    pub const fn stats(&self) -> AlertAggStats {
        self.stats
    }

    /// Enqueues a raw `"AA"` ACK frame (useful for negative stale-epoch probes in tests).
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn enqueue_raw_ack(&mut self, ack: DiagAlertAckFrame) -> Result<(), DiagAlertError> {
        ack.validate()?;
        self.enqueue_ack(ack);
        Ok(())
    }

    /// Decodes a raw `44`-byte `"AL"` v1 report fail-closed, updates peer health and isolation
    /// status, and queues an `"AA"` v1 acknowledgement with fleet-health summary & mitigation
    /// action flags.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn ingest_report(
        &mut self,
        payload: &[u8],
    ) -> Result<(DiagAlertReportFrame, FleetAlertSummary, bool), DiagAlertError> {
        let rep = match DiagAlertReportFrame::decode(payload) {
            Ok(r) => r,
            Err(err) => {
                self.stats.reports_bad = self.stats.reports_bad.wrapping_add(1);
                return Err(err);
            }
        };

        // 1) Fail-closed stale-epoch check.
        if rep.epoch < self.epoch {
            self.stats.reports_stale_epoch = self.stats.reports_stale_epoch.wrapping_add(1);
            let sum = self.summary();
            self.enqueue_ack(DiagAlertAckFrame {
                coordinator_peer_id: self.coordinator_peer_id,
                target_peer_id: rep.peer_id,
                epoch: self.epoch,
                ack_seq: rep.seq,
                fleet_worst_severity: sum.fleet_worst_severity,
                degraded_peer_mask: sum.degraded_peer_mask,
                action_flags: DIAG_ACTION_STALE_EPOCH,
            });
            return Ok((rep, sum, false));
        }

        // 2) Update peer slot if registered and sequence is fresh.
        let mut newly_isolated = false;
        let mut peer_isolated = false;
        let mut peer_sev = rep.highest_severity;
        for slot in self.peers[..self.peer_count].iter_mut().flatten() {
            if slot.peer_id == rep.peer_id {
                if rep.epoch == slot.last_epoch && rep.seq < slot.last_seq {
                    let sum = self.summary();
                    return Ok((rep, sum, false));
                }
                slot.last_epoch = rep.epoch;
                slot.last_seq = rep.seq;
                slot.severity = rep.highest_severity;
                slot.alert_bitmask = rep.alert_bitmask;
                slot.camera_fault_mask = rep.camera_fault_mask;
                slot.temp_c_x10 = rep.temp_c_x10;
                slot.last_crash_seq = rep.last_crash_seq;
                slot.last_crash_kind = rep.last_crash_kind;
                slot.hung_task_mask = rep.hung_task_mask;
                let should_isolate = rep.highest_severity >= AlertSeverity::Critical;
                if should_isolate && !slot.isolated {
                    newly_isolated = true;
                }
                slot.isolated = should_isolate;
                peer_isolated = slot.isolated;
                peer_sev = slot.severity;
                break;
            }
        }

        self.stats.reports_ok = self.stats.reports_ok.wrapping_add(1);
        if rep.highest_severity >= AlertSeverity::Critical {
            self.stats.reports_critical_fatal = self.stats.reports_critical_fatal.wrapping_add(1);
        }
        if newly_isolated {
            self.stats.isolations_triggered = self.stats.isolations_triggered.wrapping_add(1);
        }

        let sum = self.summary();
        let mut peer_actions = DIAG_ACTION_NONE;
        if sum.fleet_worst_severity >= AlertSeverity::Warning {
            peer_actions |= DIAG_ACTION_SHED_LOAD;
        }
        if sum.halt_ota {
            peer_actions |= DIAG_ACTION_HALT_OTA;
            self.stats.halt_ota_triggered = self.stats.halt_ota_triggered.wrapping_add(1);
        }
        if peer_isolated || peer_sev >= AlertSeverity::Critical {
            peer_actions |= DIAG_ACTION_ISOLATE_PEER;
        }

        self.enqueue_ack(DiagAlertAckFrame {
            coordinator_peer_id: self.coordinator_peer_id,
            target_peer_id: rep.peer_id,
            epoch: self.epoch,
            ack_seq: rep.seq,
            fleet_worst_severity: sum.fleet_worst_severity,
            degraded_peer_mask: sum.degraded_peer_mask,
            action_flags: peer_actions,
        });
        Ok((rep, sum, true))
    }

    /// Emits the next queued `28`-byte `"AA"` v1 ACK when open, subscribed, and free.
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

    /// Emits the next queued `28`-byte `"AA"` v1 ACK when open and free.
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
            DIAG_ALERT_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == DIAG_ALERT_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ack_head] = None;
        self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
        self.ack_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: DiagAlertAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
            self.ack_len -= 1;
        }
        let tail = (self.ack_head + self.ack_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ack_len += 1;
    }
}
