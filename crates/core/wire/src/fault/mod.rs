//! Zero-alloc `#![no_std]` fleet fault & health event stream (`"FE"` v1 [`McuFaultFrame`]) and
//! [`FleetHealthAggregator`] with immediate primary camera-host failover integration into
//! [`McuPeerTable`](crate::mesh::McuPeerTable).
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `McuFaultFrame` wire layout (`"FE"` v1, 64 bytes LE + Castagnoli CRC-32C)
//! ```text
//! [0..2]   magic             = *b"FE"
//! [2]      version           = 1
//! [3]      fault_code        = u8 (`McuFaultCode`)
//! [4]      severity          = u8 (`FaultSeverity`)
//! [5]      detail_len        = u8 (0..=32; active bytes printable ASCII, tail zero-padded)
//! [6..8]   consecutive_count = u16 LE
//! [8..12]  node_id           = u32 LE (!= 0)
//! [12..16] hw_status_reg     = u32 LE (raw CSI/ISP/DMA/sensor hardware status register)
//! [16..24] timestamp_us      = u64 LE (fleet-aligned microsecond timestamp)
//! [24..56] detail            = [u8; 32] (short ASCII diagnostic detail)
//! [56..60] seq               = u32 LE (monotonic event sequence per node)
//! [60..64] crc32c            = u32 LE covering [0..60]
//! ```

use crate::codec_io::{
    WireWriter, has_magic, rd_array, rd_u8, rd_u16, rd_u32, rd_u64, verify_crc32c,
};

mod aggregator;

pub use aggregator::{FleetHealthAggregator, FleetHealthEvent, FleetHealthStats, PeerFaultRecord};

/// Magic bytes starting every encoded [`McuFaultFrame`]: `"FE"`.
pub const MCU_FAULT_MAGIC: [u8; 2] = *b"FE";

/// Current [`McuFaultFrame`] wire format version.
pub const MCU_FAULT_VERSION: u8 = 1;

/// Fixed byte length of an encoded [`McuFaultFrame`] including trailing CRC-32C.
pub const MCU_FAULT_LEN: usize = 64;

/// Maximum ASCII detail byte length carried in [`McuFaultFrame::detail`].
pub const MCU_FAULT_DETAIL_LEN: usize = 32;

/// Errors produced when validating, encoding, decoding, or aggregating [`McuFaultFrame`]s.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than 64 bytes.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"FE"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// Unrecognized [`McuFaultCode`] or [`FaultSeverity`] discriminant.
    InvalidKind,
    /// Zero `node_id`, non-zero fault invariants violated, or non-ASCII / non-zero-padded detail.
    InvalidFrame,
    /// [`FleetHealthAggregator`] has no free slots remaining.
    TableFull,
}

/// Hardware or vision-pipeline fault classification carried by [`McuFaultFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum McuFaultCode {
    /// No active fault (healthy / cleared).
    None = 0,
    /// MIPI-CSI receiver frame timeout or lane lock loss.
    CsiTimeout = 1,
    /// Image Signal Processor (ISP) pipeline or FIFO error.
    IspError = 2,
    /// Sensor delivered a blank, stuck, or zero-variance frame.
    BlankFrame = 3,
    /// DMA descriptor underrun or bus stall during capture.
    DmaUnderrun = 4,
    /// I2C/SCCB image sensor register or communication error.
    SensorError = 5,
    /// SoC thermal throttle warning or critical over-temperature.
    ThermalThrottle = 6,
}

impl McuFaultCode {
    /// Decodes a wire discriminant into [`McuFaultCode`].
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidKind`].
    pub const fn from_u8(raw: u8) -> Result<Self, FaultError> {
        match raw {
            0 => Ok(Self::None),
            1 => Ok(Self::CsiTimeout),
            2 => Ok(Self::IspError),
            3 => Ok(Self::BlankFrame),
            4 => Ok(Self::DmaUnderrun),
            5 => Ok(Self::SensorError),
            6 => Ok(Self::ThermalThrottle),
            _ => Err(FaultError::InvalidKind),
        }
    }

    /// Returns `true` for camera/vision capture faults that impair primary camera streaming.
    #[must_use]
    pub const fn is_camera_fault(self) -> bool {
        matches!(
            self,
            Self::CsiTimeout
                | Self::IspError
                | Self::BlankFrame
                | Self::DmaUnderrun
                | Self::SensorError
        )
    }
}

/// Severity level carried by [`McuFaultFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum FaultSeverity {
    /// Previous fault resolved; peer returned to nominal health.
    Cleared = 0,
    /// Non-fatal degradation (e.g. transient retry or thermal derate).
    Degraded = 1,
    /// Hard fault requiring immediate failover away from this peer when camera-related.
    Critical = 2,
}

impl FaultSeverity {
    /// Decodes a wire discriminant into [`FaultSeverity`].
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidKind`].
    pub const fn from_u8(raw: u8) -> Result<Self, FaultError> {
        match raw {
            0 => Ok(Self::Cleared),
            1 => Ok(Self::Degraded),
            2 => Ok(Self::Critical),
            _ => Err(FaultError::InvalidKind),
        }
    }
}

/// Returns `true` when `(fault_code, severity)` must trigger immediate primary camera-host
/// failover in [`McuPeerTable`](crate::mesh::McuPeerTable) without waiting for lease expiry.
#[must_use]
pub const fn fault_triggers_failover(code: McuFaultCode, severity: FaultSeverity) -> bool {
    matches!(severity, FaultSeverity::Critical) && code.is_camera_fault()
}

/// Compact 64-byte `"FE"` v1 MCU fault / recovery event frame with Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFaultFrame {
    /// Originating MCU `node_id` (`!= 0`).
    pub node_id: u32,
    /// Fault classification (`McuFaultCode`).
    pub fault_code: McuFaultCode,
    /// Event severity (`Cleared`, `Degraded`, `Critical`).
    pub severity: FaultSeverity,
    /// Raw hardware status register snapshot (CSI/ISP/DMA/sensor).
    pub hw_status_reg: u32,
    /// Consecutive occurrence count (`0` when `Cleared`).
    pub consecutive_count: u16,
    /// Fleet-aligned microsecond timestamp when the fault was sampled.
    pub timestamp_us: u64,
    /// Short printable-ASCII diagnostic detail (zero-padded after `detail_len`).
    pub detail: [u8; MCU_FAULT_DETAIL_LEN],
    /// Active byte length in `detail` (`0..=32`).
    pub detail_len: u8,
    /// Monotonic per-node fault event sequence number.
    pub seq: u32,
}

impl McuFaultFrame {
    /// Builds a validated [`McuFaultFrame`], truncating `detail_str` cleanly to 32 printable
    /// ASCII bytes (replacing any non-printable byte with `'?'`).
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        node_id: u32,
        fault_code: McuFaultCode,
        severity: FaultSeverity,
        hw_status_reg: u32,
        consecutive_count: u16,
        timestamp_us: u64,
        seq: u32,
        detail_str: &str,
    ) -> Self {
        let mut detail = [0_u8; MCU_FAULT_DETAIL_LEN];
        let raw = detail_str.as_bytes();
        let len = raw.len().min(MCU_FAULT_DETAIL_LEN);
        for (dst_b, &b) in detail.iter_mut().zip(raw.iter()) {
            *dst_b = if (0x20..=0x7E).contains(&b) { b } else { b'?' };
        }
        Self {
            node_id,
            fault_code,
            severity,
            hw_status_reg,
            consecutive_count: if matches!(severity, FaultSeverity::Cleared) {
                0
            } else {
                consecutive_count
            },
            timestamp_us,
            detail,
            detail_len: len as u8,
            seq,
        }
    }

    /// Convenience constructor for a [`FaultSeverity::Cleared`] recovery frame.
    #[must_use]
    pub fn cleared(
        node_id: u32,
        prev_code: McuFaultCode,
        timestamp_us: u64,
        seq: u32,
        detail_str: &str,
    ) -> Self {
        Self::new(
            node_id,
            prev_code,
            FaultSeverity::Cleared,
            0,
            0,
            timestamp_us,
            seq,
            detail_str,
        )
    }

    /// Borrowed ASCII detail string slice (always valid UTF-8 because printable ASCII is enforced).
    #[must_use]
    pub fn detail_str(&self) -> &str {
        let n = usize::from(self.detail_len).min(MCU_FAULT_DETAIL_LEN);
        core::str::from_utf8(self.detail.get(..n).unwrap_or(&self.detail)).unwrap_or("")
    }

    /// Returns `true` if this frame warrants immediate primary camera-host failover.
    #[must_use]
    pub const fn triggers_failover(&self) -> bool {
        fault_triggers_failover(self.fault_code, self.severity)
    }

    /// Validates all fail-closed invariants.
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidFrame`].
    pub const fn validate(&self) -> Result<(), FaultError> {
        if self.node_id == 0 || (self.detail_len as usize) > MCU_FAULT_DETAIL_LEN {
            return Err(FaultError::InvalidFrame);
        }
        match self.severity {
            FaultSeverity::Cleared => {
                if self.consecutive_count != 0 {
                    return Err(FaultError::InvalidFrame);
                }
            }
            FaultSeverity::Degraded | FaultSeverity::Critical => {
                if matches!(self.fault_code, McuFaultCode::None) {
                    return Err(FaultError::InvalidFrame);
                }
            }
        }
        let len = self.detail_len as usize;
        let mut rest: &[u8] = &self.detail;
        let mut i = 0;
        while let [b, tail @ ..] = rest {
            let b = *b;
            if i < len {
                if b < 0x20 || b > 0x7E {
                    return Err(FaultError::InvalidFrame);
                }
            } else if b != 0 {
                return Err(FaultError::InvalidFrame);
            }
            rest = tail;
            i += 1;
        }
        Ok(())
    }

    /// Encodes this frame as exactly 64 little-endian bytes with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidFrame`] or [`FaultError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, FaultError> {
        self.validate()?;
        if dst.len() < MCU_FAULT_LEN {
            return Err(FaultError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&MCU_FAULT_MAGIC)
            .ok_or(FaultError::BufferTooSmall)?;
        w.u8(MCU_FAULT_VERSION).ok_or(FaultError::BufferTooSmall)?;
        w.u8(self.fault_code as u8)
            .ok_or(FaultError::BufferTooSmall)?;
        w.u8(self.severity as u8)
            .ok_or(FaultError::BufferTooSmall)?;
        w.u8(self.detail_len).ok_or(FaultError::BufferTooSmall)?;
        w.u16(self.consecutive_count)
            .ok_or(FaultError::BufferTooSmall)?;
        w.u32(self.node_id).ok_or(FaultError::BufferTooSmall)?;
        w.u32(self.hw_status_reg)
            .ok_or(FaultError::BufferTooSmall)?;
        w.u64(self.timestamp_us).ok_or(FaultError::BufferTooSmall)?;
        w.bytes(&self.detail).ok_or(FaultError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(FaultError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(FaultError::BufferTooSmall)
    }

    /// Decodes and validates a 64-byte [`McuFaultFrame`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn decode(src: &[u8]) -> Result<Self, FaultError> {
        if src.len() < MCU_FAULT_LEN {
            return Err(FaultError::Truncated);
        }
        if src.len() > MCU_FAULT_LEN {
            return Err(FaultError::TrailingBytes);
        }
        if !has_magic(src, MCU_FAULT_MAGIC) {
            return Err(FaultError::BadMagic);
        }
        if rd_u8(src, 2) != Some(MCU_FAULT_VERSION) {
            return Err(FaultError::UnsupportedVersion);
        }
        if !verify_crc32c(src, 60) {
            return Err(FaultError::BadCrc);
        }
        let fault_code = McuFaultCode::from_u8(rd_u8(src, 3).ok_or(FaultError::Truncated)?)?;
        let severity = FaultSeverity::from_u8(rd_u8(src, 4).ok_or(FaultError::Truncated)?)?;
        let detail = rd_array::<MCU_FAULT_DETAIL_LEN>(src, 24).ok_or(FaultError::Truncated)?;
        let frame = Self {
            node_id: rd_u32(src, 8).ok_or(FaultError::Truncated)?,
            fault_code,
            severity,
            hw_status_reg: rd_u32(src, 12).ok_or(FaultError::Truncated)?,
            consecutive_count: rd_u16(src, 6).ok_or(FaultError::Truncated)?,
            timestamp_us: rd_u64(src, 16).ok_or(FaultError::Truncated)?,
            detail,
            detail_len: rd_u8(src, 5).ok_or(FaultError::Truncated)?,
            seq: rd_u32(src, 56).ok_or(FaultError::Truncated)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_frame_round_trips_and_rejects_corrupt_crc_or_invalid_invariants() {
        let frame = McuFaultFrame::new(
            101,
            McuFaultCode::CsiTimeout,
            FaultSeverity::Critical,
            0xDEAD_0104,
            3,
            12_345_678,
            7,
            "csi0 rx frame timeout",
        );
        let mut buf = [0_u8; MCU_FAULT_LEN];
        assert_eq!(frame.encode(&mut buf).unwrap(), MCU_FAULT_LEN);
        let dec = McuFaultFrame::decode(&buf).unwrap();
        assert_eq!(dec, frame);
        assert_eq!(dec.detail_str(), "csi0 rx frame timeout");
        assert!(dec.triggers_failover());

        let mut bad = buf;
        bad[30] ^= 0x02;
        assert_eq!(McuFaultFrame::decode(&bad), Err(FaultError::BadCrc));

        let bad_none = McuFaultFrame::new(
            101,
            McuFaultCode::None,
            FaultSeverity::Critical,
            0,
            1,
            1_000,
            1,
            "bad",
        );
        assert_eq!(bad_none.encode(&mut buf), Err(FaultError::InvalidFrame));
    }
}
