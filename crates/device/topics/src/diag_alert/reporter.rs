//! Peer-side zero-alloc `#![no_std]` diagnostic alert & NVRAM crash-breadcrumb reporter.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::diag_alert::{
    ALERT_CAMERA_FAULT, ALERT_TASK_HUNG, ALERT_THERMAL_CRIT, ALERT_THERMAL_WARN, ALERT_WDT_CRASH,
    AlertSeverity, CAM_FAULT_BLANK_FRAME, CAM_FAULT_CSI_TIMEOUT, CAM_FAULT_DMA_UNDERRUN,
    CAM_FAULT_ISP_ERR, CAM_FAULT_SENSOR_I2C, CrashKind, DIAG_ACTION_NONE, DIAG_ALERT_LEN,
    DIAG_TEMP_MAX_CX10, DIAG_TEMP_MIN_CX10, DIAG_TEMP_UNAVAILABLE, DiagAlertAckFrame,
    DiagAlertError, DiagAlertReportFrame,
};
use orion_wire::fault::{FaultSeverity, McuFaultCode, McuFaultFrame, fault_triggers_failover};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const TX_RING_CAP: usize = 8;
const THERMAL_WARN_CX10: i16 = 750; // 75.0 C
const THERMAL_CRIT_CX10: i16 = 900; // 90.0 C
const THERMAL_CLEAR_CX10: i16 = 700; // 70.0 C (hysteresis)

/// Outcome returned by [`AlertReporter::ingest_ack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlertAckOutcome {
    /// Authorized `"AA"` ACK targeting this peer applied cleanly.
    Accepted(DiagAlertAckFrame),
    /// Authorized `"AA"` ACK targeting another peer (fleet worst updated).
    OtherPeer(DiagAlertAckFrame),
    /// Rejected fail-closed due to stale epoch or conflicting coordinator peer ID.
    StaleEpochRejected {
        /// Coordinator's claimed epoch.
        claimed_epoch: u32,
        /// Peer's active epoch.
        active_epoch: u32,
    },
}

/// Cumulative counters kept by [`AlertReporter`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AlertReporterStats {
    /// Total `"AL"` v1 reports transmitted onto a [`Link`].
    pub reports_sent: u32,
    /// Immediate `< 1` tick priority escalations emitted on `Critical`/`Fatal` transitions.
    pub urgent_escalations: u32,
    /// Authorized `"AA"` v1 ACKs accepted.
    pub acks_ok: u32,
    /// Stale-epoch or wrong-coordinator `"AA"` ACKs rejected fail-closed.
    pub acks_stale_epoch: u32,
    /// Malformed or bad-CRC `"AA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` peer-side diagnostic alert & NVRAM crash-breadcrumb reporter.
#[derive(Clone, Debug)]
pub struct AlertReporter {
    peer_id: u32,
    active_epoch: u32,
    active_coordinator: Option<u32>,
    next_seq: u32,
    current_severity: AlertSeverity,
    alert_bitmask: u32,
    camera_fault_mask: u16,
    temp_c_x10: i16,
    last_crash_seq: u32,
    last_crash_kind: u8,
    hung_task_mask: u32,
    last_fleet_worst: AlertSeverity,
    last_degraded_mask: u16,
    last_action_flags: u16,
    last_ack_seq: u32,
    heartbeat_ms: u32,
    last_sent_ms: u32,
    tx_ring: [Option<DiagAlertReportFrame>; TX_RING_CAP],
    tx_head: usize,
    tx_len: usize,
    stats: AlertReporterStats,
}

impl AlertReporter {
    /// Creates a reporter for `peer_id` (`!= 0`) with periodic heartbeat interval `heartbeat_ms`.
    #[must_use]
    pub const fn new(peer_id: u32, heartbeat_ms: u32) -> Self {
        Self {
            peer_id,
            active_epoch: 1,
            active_coordinator: None,
            next_seq: 1,
            current_severity: AlertSeverity::None,
            alert_bitmask: 0,
            camera_fault_mask: 0,
            temp_c_x10: DIAG_TEMP_UNAVAILABLE,
            last_crash_seq: 0,
            last_crash_kind: CrashKind::None as u8,
            hung_task_mask: 0,
            last_fleet_worst: AlertSeverity::None,
            last_degraded_mask: 0,
            last_action_flags: DIAG_ACTION_NONE,
            last_ack_seq: 0,
            heartbeat_ms: if heartbeat_ms == 0 {
                1_000
            } else {
                heartbeat_ms
            },
            last_sent_ms: 0,
            tx_ring: [None; TX_RING_CAP],
            tx_head: 0,
            tx_len: 0,
            stats: AlertReporterStats {
                reports_sent: 0,
                urgent_escalations: 0,
                acks_ok: 0,
                acks_stale_epoch: 0,
                acks_bad: 0,
                busy_skips: 0,
            },
        }
    }

    /// Sets coordinator epoch authority monotonically.
    pub fn set_epoch_authority(&mut self, epoch: u32, coordinator_peer_id: Option<u32>) {
        if epoch >= self.active_epoch {
            self.active_epoch = epoch.max(1);
            self.active_coordinator = coordinator_peer_id;
        }
    }

    /// Synchronizes coordinator epoch authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        let term = elector.current_term().max(1);
        if term >= self.active_epoch {
            self.active_epoch = term;
            self.active_coordinator = elector.elected_peer_id();
        }
    }

    /// Current highest active severity on this peer.
    #[must_use]
    pub const fn current_severity(&self) -> AlertSeverity {
        self.current_severity
    }

    /// Last mitigation action flags received from the active coordinator.
    #[must_use]
    pub const fn last_action_flags(&self) -> u16 {
        self.last_action_flags
    }

    /// Last fleet-wide worst severity reported by the active coordinator.
    #[must_use]
    pub const fn last_fleet_worst(&self) -> AlertSeverity {
        self.last_fleet_worst
    }

    /// Last acknowledged report sequence from the active coordinator.
    #[must_use]
    pub const fn last_ack_seq(&self) -> u32 {
        self.last_ack_seq
    }

    /// Whether an urgent report is queued for immediate `Lane::Urgent` transmission.
    #[must_use]
    pub const fn has_pending_report(&self) -> bool {
        self.tx_len > 0
    }

    /// Cumulative reporter statistics.
    #[must_use]
    pub const fn stats(&self) -> AlertReporterStats {
        self.stats
    }

    /// Applies an [`McuFaultFrame`] targeting this peer, escalating immediately (`< 1` tick)
    /// whenever severity jumps to `Critical`/`Fatal` or clears back to healthy.
    pub fn observe_fault(
        &mut self,
        fault: &McuFaultFrame,
        uptime_ms: u32,
    ) -> Option<DiagAlertReportFrame> {
        if fault.node_id != self.peer_id {
            return None;
        }
        let cam_bit = match fault.fault_code {
            McuFaultCode::CsiTimeout => CAM_FAULT_CSI_TIMEOUT,
            McuFaultCode::IspError => CAM_FAULT_ISP_ERR,
            McuFaultCode::BlankFrame => CAM_FAULT_BLANK_FRAME,
            McuFaultCode::DmaUnderrun => CAM_FAULT_DMA_UNDERRUN,
            McuFaultCode::SensorError => CAM_FAULT_SENSOR_I2C,
            McuFaultCode::None | McuFaultCode::ThermalThrottle => 0,
        };
        if fault.severity == FaultSeverity::Cleared {
            if cam_bit != 0 {
                self.camera_fault_mask &= !cam_bit;
                if self.camera_fault_mask == 0 {
                    self.alert_bitmask &= !ALERT_CAMERA_FAULT;
                }
            } else if fault.fault_code == McuFaultCode::ThermalThrottle {
                self.alert_bitmask &= !(ALERT_THERMAL_CRIT | ALERT_THERMAL_WARN);
            }
            return Some(self.recompute_and_emit(uptime_ms, false));
        }
        if fault_triggers_failover(fault.fault_code, fault.severity) {
            if cam_bit != 0 {
                self.camera_fault_mask |= cam_bit;
                self.alert_bitmask |= ALERT_CAMERA_FAULT;
            } else if fault.fault_code == McuFaultCode::ThermalThrottle {
                self.alert_bitmask |= ALERT_THERMAL_CRIT;
            }
            return Some(self.recompute_and_emit(uptime_ms, true));
        }
        None
    }

    /// Records a latched NVRAM watchdog/panic crash breadcrumb and immediately escalates to
    /// [`AlertSeverity::Fatal`] (`< 1` tick).
    pub fn record_crash_breadcrumb(
        &mut self,
        crash_seq: u32,
        crash_kind: CrashKind,
        hung_task_mask: u32,
        uptime_ms: u32,
    ) -> DiagAlertReportFrame {
        self.last_crash_seq = crash_seq.max(1);
        self.last_crash_kind = crash_kind as u8;
        self.hung_task_mask = hung_task_mask;
        self.alert_bitmask |= ALERT_WDT_CRASH;
        if hung_task_mask != 0 {
            self.alert_bitmask |= ALERT_TASK_HUNG;
        }
        self.recompute_and_emit(uptime_ms, true)
    }

    /// Updates board/SoC temperature (`temp_c_x10`, tenths of C), immediately escalating on
    /// `>= 75.0 C` (`Warning`) or `>= 90.0 C` (`Critical`) and reporting recovery below `70.0 C`.
    pub fn update_thermal(
        &mut self,
        temp_c_x10: i16,
        uptime_ms: u32,
    ) -> Option<DiagAlertReportFrame> {
        let clamped = if temp_c_x10 == DIAG_TEMP_UNAVAILABLE {
            DIAG_TEMP_UNAVAILABLE
        } else {
            temp_c_x10.clamp(DIAG_TEMP_MIN_CX10, DIAG_TEMP_MAX_CX10)
        };
        self.temp_c_x10 = clamped;
        let prev_bits = self.alert_bitmask & (ALERT_THERMAL_WARN | ALERT_THERMAL_CRIT);
        if clamped != DIAG_TEMP_UNAVAILABLE {
            if clamped >= THERMAL_CRIT_CX10 {
                self.alert_bitmask |= ALERT_THERMAL_CRIT | ALERT_THERMAL_WARN;
            } else if clamped >= THERMAL_WARN_CX10 {
                self.alert_bitmask =
                    (self.alert_bitmask & !ALERT_THERMAL_CRIT) | ALERT_THERMAL_WARN;
            } else if clamped <= THERMAL_CLEAR_CX10 {
                self.alert_bitmask &= !(ALERT_THERMAL_WARN | ALERT_THERMAL_CRIT);
            }
        }
        let new_bits = self.alert_bitmask & (ALERT_THERMAL_WARN | ALERT_THERMAL_CRIT);
        if new_bits != prev_bits {
            let urgent = (new_bits & ALERT_THERMAL_CRIT) != 0;
            return Some(self.recompute_and_emit(uptime_ms, urgent));
        }
        None
    }

    /// Clears all active alerts and crash-breadcrumb flags cleanly and immediately reports
    /// recovery (`AlertSeverity::None`).
    pub fn clear_all_alerts(&mut self, uptime_ms: u32) -> DiagAlertReportFrame {
        self.alert_bitmask = 0;
        self.camera_fault_mask = 0;
        self.hung_task_mask = 0;
        self.last_crash_kind = CrashKind::None as u8;
        self.last_crash_seq = 0;
        self.recompute_and_emit(uptime_ms, false)
    }

    /// Periodic heartbeat tick; enqueues a steady-state `"AL"` report every `heartbeat_ms`.
    pub fn tick(&mut self, uptime_ms: u32) -> Option<DiagAlertReportFrame> {
        if uptime_ms.wrapping_sub(self.last_sent_ms) >= self.heartbeat_ms {
            return Some(self.recompute_and_emit(uptime_ms, false));
        }
        None
    }

    /// Decodes a raw `28`-byte `"AA"` v1 coordinator ACK fail-closed, rejecting stale-epoch or
    /// conflicting-coordinator ACKs without corrupting active mitigation flags.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn ingest_ack(&mut self, payload: &[u8]) -> Result<AlertAckOutcome, DiagAlertError> {
        let ack = match DiagAlertAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };
        let stale = ack.epoch < self.active_epoch;
        let wrong_coord = ack.epoch == self.active_epoch
            && self
                .active_coordinator
                .is_some_and(|c| c != ack.coordinator_peer_id);
        if stale || wrong_coord {
            self.stats.acks_stale_epoch = self.stats.acks_stale_epoch.wrapping_add(1);
            return Ok(AlertAckOutcome::StaleEpochRejected {
                claimed_epoch: ack.epoch,
                active_epoch: self.active_epoch,
            });
        }
        if ack.epoch > self.active_epoch {
            self.active_epoch = ack.epoch;
            self.active_coordinator = Some(ack.coordinator_peer_id);
        }
        self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);
        self.last_fleet_worst = ack.fleet_worst_severity;
        self.last_degraded_mask = ack.degraded_peer_mask;
        if ack.target_peer_id == self.peer_id {
            self.last_action_flags = ack.action_flags;
            self.last_ack_seq = ack.ack_seq;
            Ok(AlertAckOutcome::Accepted(ack))
        } else {
            Ok(AlertAckOutcome::OtherPeer(ack))
        }
    }

    /// Emits the next queued `44`-byte `"AL"` v1 report when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_report_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_report_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued `44`-byte `"AL"` v1 report when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_report<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_report_inner(topics, link, target, host_time_ns, false)
    }

    fn recompute_and_emit(&mut self, uptime_ms: u32, urgent: bool) -> DiagAlertReportFrame {
        let sev = if (self.alert_bitmask & (ALERT_WDT_CRASH | ALERT_TASK_HUNG)) != 0
            || self.hung_task_mask != 0
            || self.last_crash_kind != CrashKind::None as u8
        {
            AlertSeverity::Fatal
        } else if (self.alert_bitmask & (ALERT_CAMERA_FAULT | ALERT_THERMAL_CRIT)) != 0
            || self.camera_fault_mask != 0
        {
            AlertSeverity::Critical
        } else if (self.alert_bitmask & ALERT_THERMAL_WARN) != 0 {
            AlertSeverity::Warning
        } else if self.alert_bitmask != 0 {
            AlertSeverity::Info
        } else {
            AlertSeverity::None
        };
        self.current_severity = sev;
        self.last_sent_ms = uptime_ms;
        if urgent && sev >= AlertSeverity::Critical {
            self.stats.urgent_escalations = self.stats.urgent_escalations.wrapping_add(1);
        }
        let seq = self.alloc_seq();
        let frame = DiagAlertReportFrame {
            peer_id: self.peer_id,
            epoch: self.active_epoch.max(1),
            seq,
            highest_severity: sev,
            alert_bitmask: self.alert_bitmask,
            camera_fault_mask: self.camera_fault_mask,
            temp_c_x10: self.temp_c_x10,
            last_crash_seq: self.last_crash_seq,
            last_crash_kind: self.last_crash_kind,
            hung_task_mask: self.hung_task_mask,
            uptime_ms,
        };
        self.enqueue_tx(frame);
        frame
    }

    fn alloc_seq(&mut self) -> u32 {
        let s = self.next_seq;
        let next = s.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        s
    }

    fn poll_report_inner<const N: usize, const TX: usize>(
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
            DIAG_ALERT_LEN,
            |dst| {
                frame
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == DIAG_ALERT_LEN)
                    .map(|_| ())
            },
        )?;
        self.tx_ring[self.tx_head] = None;
        self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
        self.tx_len -= 1;
        self.stats.reports_sent = self.stats.reports_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_tx(&mut self, frame: DiagAlertReportFrame) {
        if self.tx_len == TX_RING_CAP {
            self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
            self.tx_len -= 1;
        }
        let tail = (self.tx_head + self.tx_len) & (TX_RING_CAP - 1);
        self.tx_ring[tail] = Some(frame);
        self.tx_len += 1;
    }
}
