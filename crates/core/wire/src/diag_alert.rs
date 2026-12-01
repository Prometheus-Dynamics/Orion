//! Zero-float `#![no_std]` fleet-wide diagnostic alert & NVRAM crash-breadcrumb aggregation wire
//! codecs (`"AL"` v1 peer report + `"AA"` v1 coordinator acknowledgement & fleet-health summary).
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{
    WireWriter, has_magic, rd_array, rd_i16, rd_u8, rd_u16, rd_u32, verify_crc32c,
};

/// Magic bytes for `"AL"` v1 peer diagnostic alert & crash-breadcrumb reports.
pub const DIAG_ALERT_MAGIC: [u8; 2] = *b"AL";
/// Magic bytes for `"AA"` v1 coordinator alert acknowledgement & fleet-health summaries.
pub const DIAG_ALERT_ACK_MAGIC: [u8; 2] = *b"AA";
/// Protocol version for `"AL"` / `"AA"` frames.
pub const DIAG_ALERT_VERSION: u8 = 1;

/// Exact wire length of an `"AL"` v1 [`DiagAlertReportFrame`] (`40 B` body + `4 B` CRC-32C).
pub const DIAG_ALERT_LEN: usize = 44;
/// Exact wire length of an `"AA"` v1 [`DiagAlertAckFrame`] (`24 B` body + `4 B` CRC-32C).
pub const DIAG_ALERT_ACK_LEN: usize = 28;

/// Minimum valid reported temperature in tenths of a degree Celsius (`-50.0 C`).
pub const DIAG_TEMP_MIN_CX10: i16 = -500;
/// Maximum valid reported temperature in tenths of a degree Celsius (`150.0 C`).
pub const DIAG_TEMP_MAX_CX10: i16 = 1_500;
/// Sentinel indicating temperature sensor is unavailable.
pub const DIAG_TEMP_UNAVAILABLE: i16 = i16::MIN;

/// Active camera / CSI / ISP / DMA fault.
pub const ALERT_CAMERA_FAULT: u32 = 1 << 0;
/// Thermal warning threshold exceeded.
pub const ALERT_THERMAL_WARN: u32 = 1 << 1;
/// Thermal critical threshold exceeded.
pub const ALERT_THERMAL_CRIT: u32 = 1 << 2;
/// Watchdog or fatal crash breadcrumb latched in NVRAM.
pub const ALERT_WDT_CRASH: u32 = 1 << 3;
/// One or more firmware tasks hung past watchdog window.
pub const ALERT_TASK_HUNG: u32 = 1 << 4;
/// Supply rail brownout / sag event.
pub const ALERT_BROWNOUT: u32 = 1 << 5;
/// Transport link degraded or experiencing heavy retries.
pub const ALERT_LINK_DEGRADED: u32 = 1 << 6;
/// Static memory / buffer headroom critically low.
pub const ALERT_MEM_LOW: u32 = 1 << 7;
/// Valid mask of `alert_bitmask` bits in `"AL"`.
pub const ALERT_BIT_MASK: u32 = ALERT_CAMERA_FAULT
    | ALERT_THERMAL_WARN
    | ALERT_THERMAL_CRIT
    | ALERT_WDT_CRASH
    | ALERT_TASK_HUNG
    | ALERT_BROWNOUT
    | ALERT_LINK_DEGRADED
    | ALERT_MEM_LOW;

/// Camera fault sub-bit: MIPI-CSI receiver timeout.
pub const CAM_FAULT_CSI_TIMEOUT: u16 = 1 << 0;
/// Camera fault sub-bit: ISP pipeline / FIFO error.
pub const CAM_FAULT_ISP_ERR: u16 = 1 << 1;
/// Camera fault sub-bit: blank or stuck frame detected.
pub const CAM_FAULT_BLANK_FRAME: u16 = 1 << 2;
/// Camera fault sub-bit: DMA underrun during capture.
pub const CAM_FAULT_DMA_UNDERRUN: u16 = 1 << 3;
/// Camera fault sub-bit: sensor I2C/SCCB error.
pub const CAM_FAULT_SENSOR_I2C: u16 = 1 << 4;
/// Camera fault sub-bit: frozen frame sequence.
pub const CAM_FAULT_STUCK_FRAME: u16 = 1 << 5;
/// Valid mask of `camera_fault_mask` bits in `"AL"`.
pub const CAM_FAULT_MASK: u16 = CAM_FAULT_CSI_TIMEOUT
    | CAM_FAULT_ISP_ERR
    | CAM_FAULT_BLANK_FRAME
    | CAM_FAULT_DMA_UNDERRUN
    | CAM_FAULT_SENSOR_I2C
    | CAM_FAULT_STUCK_FRAME;

/// No mitigation action required.
pub const DIAG_ACTION_NONE: u16 = 0;
/// Shed non-critical preview / bulk telemetry load.
pub const DIAG_ACTION_SHED_LOAD: u16 = 1 << 0;
/// Halt any active or pending OTA rollout immediately.
pub const DIAG_ACTION_HALT_OTA: u16 = 1 << 1;
/// Isolate the degraded/faulted peer from pose fusion & trigger groups.
pub const DIAG_ACTION_ISOLATE_PEER: u16 = 1 << 2;
/// Report rejected due to stale coordinator epoch.
pub const DIAG_ACTION_STALE_EPOCH: u16 = 1 << 3;
/// Report or ACK rejected due to conflicting coordinator identity.
pub const DIAG_ACTION_WRONG_COORDINATOR: u16 = 1 << 4;
/// Valid mask of `action_flags` in `"AA"`.
pub const DIAG_ACTION_FLAGS_MASK: u16 = DIAG_ACTION_SHED_LOAD
    | DIAG_ACTION_HALT_OTA
    | DIAG_ACTION_ISOLATE_PEER
    | DIAG_ACTION_STALE_EPOCH
    | DIAG_ACTION_WRONG_COORDINATOR;

/// Diagnostic alert severity ordered from healthy (`None`) to unrecoverable (`Fatal`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum AlertSeverity {
    /// No active alerts; peer is healthy.
    None = 0,
    /// Informational diagnostic event.
    Info = 1,
    /// Recoverable warning (e.g. thermal warning or link retry spike).
    Warning = 2,
    /// Critical hardware fault (e.g. CSI timeout or thermal critical); isolate & halt OTA.
    Critical = 3,
    /// Fatal event (e.g. WDT crash breadcrumb or hung task); isolate & halt OTA immediately.
    Fatal = 4,
}

impl AlertSeverity {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError::InvalidSeverity`].
    pub const fn from_u8(v: u8) -> Result<Self, DiagAlertError> {
        match v {
            0 => Ok(Self::None),
            1 => Ok(Self::Info),
            2 => Ok(Self::Warning),
            3 => Ok(Self::Critical),
            4 => Ok(Self::Fatal),
            other => Err(DiagAlertError::InvalidSeverity(other)),
        }
    }
}

/// NVRAM crash-breadcrumb classification carried in `"AL"` v1 [`DiagAlertReportFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum CrashKind {
    /// No crash breadcrumb recorded.
    None = 0,
    /// Hardware watchdog timer reset.
    WatchdogReset = 1,
    /// Firmware panic / abort trap.
    PanicAbort = 2,
    /// Supply rail brownout reset.
    BrownoutReset = 3,
    /// Task stack overflow trap.
    StackOverflow = 4,
    /// Bus / memory access fault.
    BusFault = 5,
    /// Illegal instruction exception.
    IllegalInstr = 6,
}

impl CrashKind {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError::InvalidCrashKind`].
    pub const fn from_u8(v: u8) -> Result<Self, DiagAlertError> {
        match v {
            0 => Ok(Self::None),
            1 => Ok(Self::WatchdogReset),
            2 => Ok(Self::PanicAbort),
            3 => Ok(Self::BrownoutReset),
            4 => Ok(Self::StackOverflow),
            5 => Ok(Self::BusFault),
            6 => Ok(Self::IllegalInstr),
            other => Err(DiagAlertError::InvalidCrashKind(other)),
        }
    }
}

/// Validation and codec errors for `"AL"` / `"AA"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagAlertError {
    /// Destination buffer too short for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact wire length.
    InvalidLength,
    /// Magic bytes did not match `"AL"` or `"AA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C mismatch (tampered or corrupted frame).
    BadCrc,
    /// Zero peer ID, coordinator ID, epoch, or sequence number.
    ZeroIdentifier,
    /// Unknown [`AlertSeverity`] discriminant.
    InvalidSeverity(u8),
    /// Unknown [`CrashKind`] discriminant.
    InvalidCrashKind(u8),
    /// Unknown bits set in `alert_bitmask`.
    UnknownAlertBits(u32),
    /// Unknown bits set in `camera_fault_mask`.
    UnknownCameraFaultBits(u16),
    /// Unknown bits set in `action_flags`.
    UnknownActionFlags(u16),
    /// `temp_c_x10` outside `-500..=1500` and not [`DIAG_TEMP_UNAVAILABLE`].
    TempOutOfRange(i16),
    /// Reserved header bytes were non-zero.
    NonZeroReserved,
    /// Inconsistent fields (e.g. `AlertSeverity::None` with active alert bits, or crash kind set
    /// with `last_crash_seq == 0`).
    InconsistentReport,
}

/// `"AL"` v1 peer diagnostic alert & NVRAM crash-breadcrumb report (`44 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagAlertReportFrame {
    /// Reporting peer ID (`!= 0`).
    pub peer_id: u32,
    /// Coordinator epoch (`!= 0`).
    pub epoch: u32,
    /// Monotonic per-peer report sequence (`!= 0`).
    pub seq: u32,
    /// Highest active severity on this peer.
    pub highest_severity: AlertSeverity,
    /// Active alert bitmask (`ALERT_*`).
    pub alert_bitmask: u32,
    /// Active camera fault sub-bitmask (`CAM_FAULT_*`).
    pub camera_fault_mask: u16,
    /// SoC / board temperature in tenths of a degree C (`-500..=1500` or [`DIAG_TEMP_UNAVAILABLE`]).
    pub temp_c_x10: i16,
    /// Monotonic NVRAM crash sequence (`!= 0` whenever `last_crash_kind != 0`).
    pub last_crash_seq: u32,
    /// NVRAM crash classification (`CrashKind as u8`).
    pub last_crash_kind: u8,
    /// Bitmask of tasks hung past watchdog window.
    pub hung_task_mask: u32,
    /// Peer monotonic uptime in milliseconds.
    pub uptime_ms: u32,
}

impl DiagAlertReportFrame {
    /// Validates all fields strictly fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub const fn validate(&self) -> Result<(), DiagAlertError> {
        if self.peer_id == 0 || self.epoch == 0 || self.seq == 0 {
            return Err(DiagAlertError::ZeroIdentifier);
        }
        if (self.alert_bitmask & !ALERT_BIT_MASK) != 0 {
            return Err(DiagAlertError::UnknownAlertBits(self.alert_bitmask));
        }
        if (self.camera_fault_mask & !CAM_FAULT_MASK) != 0 {
            return Err(DiagAlertError::UnknownCameraFaultBits(
                self.camera_fault_mask,
            ));
        }
        if self.temp_c_x10 != DIAG_TEMP_UNAVAILABLE
            && (self.temp_c_x10 < DIAG_TEMP_MIN_CX10 || self.temp_c_x10 > DIAG_TEMP_MAX_CX10)
        {
            return Err(DiagAlertError::TempOutOfRange(self.temp_c_x10));
        }
        if CrashKind::from_u8(self.last_crash_kind).is_err() {
            return Err(DiagAlertError::InvalidCrashKind(self.last_crash_kind));
        }
        if self.last_crash_kind != 0 && self.last_crash_seq == 0 {
            return Err(DiagAlertError::InconsistentReport);
        }
        if matches!(self.highest_severity, AlertSeverity::None)
            && (self.alert_bitmask != 0 || self.camera_fault_mask != 0 || self.hung_task_mask != 0)
        {
            return Err(DiagAlertError::InconsistentReport);
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 44 B`), returning `44`.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, DiagAlertError> {
        self.validate()?;
        if out.len() < DIAG_ALERT_LEN {
            return Err(DiagAlertError::BufferTooSmall);
        }
        let mut w = WireWriter::new(out);
        w.bytes(&DIAG_ALERT_MAGIC)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u8(DIAG_ALERT_VERSION)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u8(self.highest_severity as u8)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.peer_id).ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.epoch).ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.alert_bitmask)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u16(self.camera_fault_mask)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.i16(self.temp_c_x10)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.last_crash_seq)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u8(self.last_crash_kind)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.bytes(&[0_u8; 3]).ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.hung_task_mask)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.uptime_ms)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(DiagAlertError::BufferTooSmall)
    }

    /// Decodes a `44`-byte `"AL"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, DiagAlertError> {
        if bytes.len() != DIAG_ALERT_LEN {
            return Err(DiagAlertError::InvalidLength);
        }
        if !has_magic(bytes, DIAG_ALERT_MAGIC) {
            return Err(DiagAlertError::BadMagic);
        }
        let ver = rd_u8(bytes, 2).ok_or(DiagAlertError::InvalidLength)?;
        if ver != DIAG_ALERT_VERSION {
            return Err(DiagAlertError::UnsupportedVersion(ver));
        }
        if !verify_crc32c(bytes, 40) {
            return Err(DiagAlertError::BadCrc);
        }
        if rd_array::<3>(bytes, 29) != Some([0, 0, 0]) {
            return Err(DiagAlertError::NonZeroReserved);
        }
        let highest_severity =
            AlertSeverity::from_u8(rd_u8(bytes, 3).ok_or(DiagAlertError::InvalidLength)?)?;
        let frame = Self {
            peer_id: rd_u32(bytes, 4).ok_or(DiagAlertError::InvalidLength)?,
            epoch: rd_u32(bytes, 8).ok_or(DiagAlertError::InvalidLength)?,
            seq: rd_u32(bytes, 12).ok_or(DiagAlertError::InvalidLength)?,
            highest_severity,
            alert_bitmask: rd_u32(bytes, 16).ok_or(DiagAlertError::InvalidLength)?,
            camera_fault_mask: rd_u16(bytes, 20).ok_or(DiagAlertError::InvalidLength)?,
            temp_c_x10: rd_i16(bytes, 22).ok_or(DiagAlertError::InvalidLength)?,
            last_crash_seq: rd_u32(bytes, 24).ok_or(DiagAlertError::InvalidLength)?,
            last_crash_kind: rd_u8(bytes, 28).ok_or(DiagAlertError::InvalidLength)?,
            hung_task_mask: rd_u32(bytes, 32).ok_or(DiagAlertError::InvalidLength)?,
            uptime_ms: rd_u32(bytes, 36).ok_or(DiagAlertError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// `"AA"` v1 coordinator diagnostic acknowledgement & fleet-health summary (`28 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagAlertAckFrame {
    /// Active coordinator peer ID (`!= 0`).
    pub coordinator_peer_id: u32,
    /// Reporting peer ID being acknowledged (`!= 0`).
    pub target_peer_id: u32,
    /// Coordinator authority epoch (`!= 0`).
    pub epoch: u32,
    /// Sequence number of the `"AL"` report being acknowledged (`!= 0`).
    pub ack_seq: u32,
    /// Worst active severity across all registered fleet peers.
    pub fleet_worst_severity: AlertSeverity,
    /// Bitmask of registered peers currently at `Warning`, `Critical`, or `Fatal`.
    pub degraded_peer_mask: u16,
    /// Fleet/peer mitigation action bitmask (`DIAG_ACTION_*`).
    pub action_flags: u16,
}

impl DiagAlertAckFrame {
    /// Validates all fields fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub const fn validate(&self) -> Result<(), DiagAlertError> {
        if self.coordinator_peer_id == 0
            || self.target_peer_id == 0
            || self.epoch == 0
            || self.ack_seq == 0
        {
            return Err(DiagAlertError::ZeroIdentifier);
        }
        if (self.action_flags & !DIAG_ACTION_FLAGS_MASK) != 0 {
            return Err(DiagAlertError::UnknownActionFlags(self.action_flags));
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 28 B`), returning `28`.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, DiagAlertError> {
        self.validate()?;
        if out.len() < DIAG_ALERT_ACK_LEN {
            return Err(DiagAlertError::BufferTooSmall);
        }
        let mut w = WireWriter::new(out);
        w.bytes(&DIAG_ALERT_ACK_MAGIC)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u8(DIAG_ALERT_VERSION)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u8(self.fleet_worst_severity as u8)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.coordinator_peer_id)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.target_peer_id)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.epoch).ok_or(DiagAlertError::BufferTooSmall)?;
        w.u32(self.ack_seq).ok_or(DiagAlertError::BufferTooSmall)?;
        w.u16(self.degraded_peer_mask)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.u16(self.action_flags)
            .ok_or(DiagAlertError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(DiagAlertError::BufferTooSmall)
    }

    /// Decodes a `28`-byte `"AA"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagAlertError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, DiagAlertError> {
        if bytes.len() != DIAG_ALERT_ACK_LEN {
            return Err(DiagAlertError::InvalidLength);
        }
        if !has_magic(bytes, DIAG_ALERT_ACK_MAGIC) {
            return Err(DiagAlertError::BadMagic);
        }
        let ver = rd_u8(bytes, 2).ok_or(DiagAlertError::InvalidLength)?;
        if ver != DIAG_ALERT_VERSION {
            return Err(DiagAlertError::UnsupportedVersion(ver));
        }
        if !verify_crc32c(bytes, 24) {
            return Err(DiagAlertError::BadCrc);
        }
        let fleet_worst_severity =
            AlertSeverity::from_u8(rd_u8(bytes, 3).ok_or(DiagAlertError::InvalidLength)?)?;
        let frame = Self {
            coordinator_peer_id: rd_u32(bytes, 4).ok_or(DiagAlertError::InvalidLength)?,
            target_peer_id: rd_u32(bytes, 8).ok_or(DiagAlertError::InvalidLength)?,
            epoch: rd_u32(bytes, 12).ok_or(DiagAlertError::InvalidLength)?,
            ack_seq: rd_u32(bytes, 16).ok_or(DiagAlertError::InvalidLength)?,
            fleet_worst_severity,
            degraded_peer_mask: rd_u16(bytes, 20).ok_or(DiagAlertError::InvalidLength)?,
            action_flags: rd_u16(bytes, 22).ok_or(DiagAlertError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crc32c;

    #[test]
    fn diag_alert_report_and_ack_round_trip_and_reject_tamper_and_bad_bounds() {
        let rep = DiagAlertReportFrame {
            peer_id: 103,
            epoch: 2,
            seq: 19,
            highest_severity: AlertSeverity::Fatal,
            alert_bitmask: ALERT_CAMERA_FAULT | ALERT_WDT_CRASH | ALERT_TASK_HUNG,
            camera_fault_mask: CAM_FAULT_CSI_TIMEOUT,
            temp_c_x10: 685,
            last_crash_seq: 4,
            last_crash_kind: CrashKind::WatchdogReset as u8,
            hung_task_mask: 0x0000_0004,
            uptime_ms: 42_000,
        };
        let mut buf = [0_u8; DIAG_ALERT_LEN];
        assert_eq!(rep.encode(&mut buf), Ok(DIAG_ALERT_LEN));
        assert_eq!(DiagAlertReportFrame::decode(&buf), Ok(rep));

        // Tamper rejected fail-closed.
        let mut bad = buf;
        bad[22] ^= 0x08;
        assert_eq!(
            DiagAlertReportFrame::decode(&bad),
            Err(DiagAlertError::BadCrc)
        );

        // Non-zero reserved rejected even with valid CRC.
        let mut bad_res = buf;
        bad_res[30] = 1;
        let c = crc32c(&bad_res[..40]);
        bad_res[40..44].copy_from_slice(&c.to_le_bytes());
        assert_eq!(
            DiagAlertReportFrame::decode(&bad_res),
            Err(DiagAlertError::NonZeroReserved)
        );

        // Bounds & consistency rejections.
        let mut b = rep;
        b.temp_c_x10 = 2_000;
        assert_eq!(
            b.encode(&mut buf),
            Err(DiagAlertError::TempOutOfRange(2_000))
        );
        b = rep;
        b.last_crash_kind = 99;
        assert_eq!(
            b.encode(&mut buf),
            Err(DiagAlertError::InvalidCrashKind(99))
        );
        b = rep;
        b.last_crash_seq = 0;
        assert_eq!(b.encode(&mut buf), Err(DiagAlertError::InconsistentReport));
        b = rep;
        b.highest_severity = AlertSeverity::None;
        assert_eq!(b.encode(&mut buf), Err(DiagAlertError::InconsistentReport));

        // Ack round-trip & tamper rejection.
        let ack = DiagAlertAckFrame {
            coordinator_peer_id: 101,
            target_peer_id: 103,
            epoch: 2,
            ack_seq: 19,
            fleet_worst_severity: AlertSeverity::Fatal,
            degraded_peer_mask: 0b0010,
            action_flags: DIAG_ACTION_SHED_LOAD | DIAG_ACTION_HALT_OTA | DIAG_ACTION_ISOLATE_PEER,
        };
        let mut abuf = [0_u8; DIAG_ALERT_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf), Ok(DIAG_ALERT_ACK_LEN));
        assert_eq!(DiagAlertAckFrame::decode(&abuf), Ok(ack));
        abuf[15] ^= 0x01;
        assert_eq!(
            DiagAlertAckFrame::decode(&abuf),
            Err(DiagAlertError::BadCrc)
        );
    }
}
