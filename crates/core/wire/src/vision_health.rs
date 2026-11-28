//! Zero-float `#![no_std]` fleet-wide vision health telemetry and rollup wire codecs
//! (`"VH"` v1 per-node vision health + `"VR"` v1 fleet vision health rollup).
//!
//! Carries per-node FPS, detection/loop `AVG / P99 / MAX` timing (intentionally omitting `min`),
//! CPU utilization, temperature, XIP bus mode & clock frequency, CRC error totals, and fault flags
//! with strict fail-closed validation and Castagnoli CRC-32C integrity.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::crc32c;

/// Magic bytes for `"VH"` v1 per-node vision health telemetry frames.
pub const VISION_HEALTH_MAGIC: [u8; 2] = *b"VH";
/// Magic bytes for `"VR"` v1 aggregator vision health rollup frames.
pub const VISION_HEALTH_ROLLUP_MAGIC: [u8; 2] = *b"VR";
/// Protocol version for `"VH"` / `"VR"` frames.
pub const VISION_HEALTH_VERSION: u8 = 1;

/// Exact wire length of a `"VH"` v1 [`VisionHealthFrame`] (`52 B` body + `4 B` CRC-32C).
pub const VISION_HEALTH_LEN: usize = 56;
/// Exact wire length of a `"VR"` v1 [`VisionHealthRollupFrame`] (`36 B` body + `4 B` CRC-32C).
pub const VISION_HEALTH_ROLLUP_LEN: usize = 40;

/// `"VH"` flag: node thermal sensor exceeded warning threshold.
pub const VH_FLAG_THERMAL_WARN: u8 = 1 << 0;
/// `"VH"` flag: node detected XIP flash/PSRAM bus-mode or clock mismatch.
pub const VH_FLAG_BUS_MISMATCH: u8 = 1 << 1;
/// `"VH"` flag: camera VSYNC/capture cadence slip detected.
pub const VH_FLAG_VSYNC_SLIP: u8 = 1 << 2;
/// Valid mask for `"VH"` `flags`.
pub const VH_FLAGS_MASK: u8 = VH_FLAG_THERMAL_WARN | VH_FLAG_BUS_MISMATCH | VH_FLAG_VSYNC_SLIP;

/// `"VR"` flag: at least one active node reported thermal warning or thermal fault.
pub const VR_FLAG_ANY_THERMAL_WARN: u8 = 1 << 0;
/// `"VR"` flag: at least one active node has XIP bus-mode or clock mismatch.
pub const VR_FLAG_ANY_BUS_MISMATCH: u8 = 1 << 1;
/// `"VR"` flag: at least one active node reported VSYNC slip.
pub const VR_FLAG_ANY_VSYNC_SLIP: u8 = 1 << 2;
/// `"VR"` flag: at least one active node breached the loop-max ceiling.
pub const VR_FLAG_ANY_LOOP_BREACH: u8 = 1 << 3;
/// `"VR"` flag: fleet CRC error total is non-zero.
pub const VR_FLAG_ANY_CRC_ERR: u8 = 1 << 4;
/// `"VR"` flag: at least one tracked node is currently stale.
pub const VR_FLAG_ANY_STALE: u8 = 1 << 5;
/// Valid mask for `"VR"` `flags`.
pub const VR_FLAGS_MASK: u8 = VR_FLAG_ANY_THERMAL_WARN
    | VR_FLAG_ANY_BUS_MISMATCH
    | VR_FLAG_ANY_VSYNC_SLIP
    | VR_FLAG_ANY_LOOP_BREACH
    | VR_FLAG_ANY_CRC_ERR
    | VR_FLAG_ANY_STALE;

/// Maximum allowed `fps_x10` (`1000.0 FPS`).
pub const VH_MAX_FPS_X10: u16 = 10_000;
/// Maximum allowed `det_*_us` / `loop_*_us` (`2_000_000 us` = 2 s).
pub const VH_MAX_LAT_US: u32 = 2_000_000;
/// Maximum allowed `cpu_permille` (`1000` = `100.0%`).
pub const VH_MAX_CPU_PERMILLE: u16 = 1_000;
/// Lower bound for valid `temp_dc` (`-50.0 C` in deci-Celsius).
pub const VH_TEMP_LO_DC: i16 = -500;
/// Upper bound for valid `temp_dc` (`150.0 C` in deci-Celsius).
pub const VH_TEMP_HI_DC: i16 = 1_500;
/// Sentinel `temp_dc` value when temperature sensing is unavailable.
pub const VH_TEMP_UNAVAILABLE: i16 = i16::MIN;
/// Maximum allowed `xip_mhz` (`400 MHz`).
pub const VH_MAX_XIP_MHZ: u16 = 400;
/// Maximum allowed `total_nodes` in `"VR"`.
pub const VR_MAX_NODES: u16 = 64;

/// Validation and codec errors for `"VH"` / `"VR"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionHealthError {
    /// Destination buffer too small for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact wire length.
    InvalidLength,
    /// Magic bytes did not match `"VH"` or `"VR"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C mismatch (corrupted or tampered frame).
    BadCrc,
    /// Unknown flag bits set.
    UnknownFlags(u8),
    /// Reserved bytes were non-zero.
    NonZeroReserved,
    /// Required identifier (`node_id`, `frame_seq`, or `aggregator_id`) was zero.
    ZeroIdentifier,
    /// `fps_x10` exceeded [`VH_MAX_FPS_X10`].
    FpsOutOfRange(u16),
    /// `cpu_permille` exceeded [`VH_MAX_CPU_PERMILLE`].
    CpuOutOfRange(u16),
    /// Latency exceeded [`VH_MAX_LAT_US`] or `avg`/`p99` exceeded `max`.
    LatencyOutOfRange,
    /// `temp_dc` outside `VH_TEMP_LO_DC..=VH_TEMP_HI_DC` and not [`VH_TEMP_UNAVAILABLE`].
    TempOutOfRange(i16),
    /// Unknown [`XipBusMode`] discriminant.
    InvalidBusMode(u8),
    /// `xip_mhz` was `0` or exceeded [`VH_MAX_XIP_MHZ`].
    XipClockOutOfRange(u16),
    /// Node count totals in `"VR"` were inconsistent or exceeded [`VR_MAX_NODES`].
    InvalidNodeCounts,
}

/// External flash / PSRAM XIP bus mode reported by a vision node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum XipBusMode {
    /// Standard 1-bit SPI.
    Spi = 0,
    /// Dual I/O (2-bit DIO / DOUT).
    Dual = 1,
    /// Quad I/O (4-bit QIO / QOUT).
    Quad = 2,
    /// Octal I/O (8-bit OPI).
    Octal = 3,
}

impl XipBusMode {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionHealthError::InvalidBusMode`].
    pub const fn from_u8(v: u8) -> Result<Self, VisionHealthError> {
        match v {
            0 => Ok(Self::Spi),
            1 => Ok(Self::Dual),
            2 => Ok(Self::Quad),
            3 => Ok(Self::Octal),
            other => Err(VisionHealthError::InvalidBusMode(other)),
        }
    }
}

/// `"VH"` v1 compact per-node vision health telemetry frame (`56 B`).
/// Intentionally omits `min` latency fields (`AVG / P99 / MAX` only).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionHealthFrame {
    /// Reporting camera node ID (`!= 0`).
    pub node_id: u32,
    /// Monotonic per-node sequence number (`!= 0`).
    pub frame_seq: u32,
    /// Frame rate in tenths of Hz (`0..=10_000`).
    pub fps_x10: u16,
    /// Detection pipeline average latency in microseconds (`<= det_max_us`).
    pub det_avg_us: u32,
    /// Detection pipeline P99 latency in microseconds (`<= det_max_us`).
    pub det_p99_us: u32,
    /// Detection pipeline MAX latency in microseconds (`<= 2_000_000`).
    pub det_max_us: u32,
    /// Main vision loop average latency in microseconds (`<= loop_max_us`).
    pub loop_avg_us: u32,
    /// Main vision loop P99 latency in microseconds (`<= loop_max_us`).
    pub loop_p99_us: u32,
    /// Main vision loop MAX latency in microseconds (`<= 2_000_000`).
    pub loop_max_us: u32,
    /// CPU load in permille (`0..=1_000`).
    pub cpu_permille: u16,
    /// SoC/sensor temperature in deci-Celsius (`-500..=1500` or [`VH_TEMP_UNAVAILABLE`]).
    pub temp_dc: i16,
    /// Active XIP bus mode (`Spi | Dual | Quad | Octal`).
    pub xip_bus_mode: XipBusMode,
    /// Active XIP bus clock in MHz (`1..=400`).
    pub xip_mhz: u16,
    /// Cumulative node-observed CRC error count.
    pub crc_err_count: u32,
    /// Bitmask of `VH_FLAG_*`.
    pub flags: u8,
}

impl VisionHealthFrame {
    /// Validates all fields fail-closed.
    ///
    /// # Errors
    ///
    /// Returns a [`VisionHealthError`] describing the first violated invariant.
    pub const fn validate(&self) -> Result<(), VisionHealthError> {
        if (self.flags & !VH_FLAGS_MASK) != 0 {
            return Err(VisionHealthError::UnknownFlags(self.flags));
        }
        if self.node_id == 0 || self.frame_seq == 0 {
            return Err(VisionHealthError::ZeroIdentifier);
        }
        if self.fps_x10 > VH_MAX_FPS_X10 {
            return Err(VisionHealthError::FpsOutOfRange(self.fps_x10));
        }
        if self.cpu_permille > VH_MAX_CPU_PERMILLE {
            return Err(VisionHealthError::CpuOutOfRange(self.cpu_permille));
        }
        if self.det_max_us > VH_MAX_LAT_US
            || self.det_avg_us > self.det_max_us
            || self.det_p99_us > self.det_max_us
            || self.loop_max_us > VH_MAX_LAT_US
            || self.loop_avg_us > self.loop_max_us
            || self.loop_p99_us > self.loop_max_us
        {
            return Err(VisionHealthError::LatencyOutOfRange);
        }
        if self.temp_dc != VH_TEMP_UNAVAILABLE
            && (self.temp_dc < VH_TEMP_LO_DC || self.temp_dc > VH_TEMP_HI_DC)
        {
            return Err(VisionHealthError::TempOutOfRange(self.temp_dc));
        }
        if self.xip_mhz == 0 || self.xip_mhz > VH_MAX_XIP_MHZ {
            return Err(VisionHealthError::XipClockOutOfRange(self.xip_mhz));
        }
        Ok(())
    }

    /// Encodes this `"VH"` v1 frame (`56 B`) into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] if validation fails or `dst.len() < VISION_HEALTH_LEN`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, VisionHealthError> {
        self.validate()?;
        if dst.len() < VISION_HEALTH_LEN {
            return Err(VisionHealthError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&VISION_HEALTH_MAGIC);
        dst[2] = VISION_HEALTH_VERSION;
        dst[3] = self.flags;
        dst[4..8].copy_from_slice(&self.node_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.frame_seq.to_le_bytes());
        dst[12..14].copy_from_slice(&self.fps_x10.to_le_bytes());
        dst[14..16].copy_from_slice(&self.cpu_permille.to_le_bytes());
        dst[16..20].copy_from_slice(&self.det_avg_us.to_le_bytes());
        dst[20..24].copy_from_slice(&self.det_p99_us.to_le_bytes());
        dst[24..28].copy_from_slice(&self.det_max_us.to_le_bytes());
        dst[28..32].copy_from_slice(&self.loop_avg_us.to_le_bytes());
        dst[32..36].copy_from_slice(&self.loop_p99_us.to_le_bytes());
        dst[36..40].copy_from_slice(&self.loop_max_us.to_le_bytes());
        dst[40..42].copy_from_slice(&self.temp_dc.to_le_bytes());
        dst[42] = self.xip_bus_mode as u8;
        dst[43] = 0;
        dst[44..46].copy_from_slice(&self.xip_mhz.to_le_bytes());
        dst[46..48].copy_from_slice(&0_u16.to_le_bytes());
        dst[48..52].copy_from_slice(&self.crc_err_count.to_le_bytes());
        let crc = crc32c(&dst[..52]);
        dst[52..56].copy_from_slice(&crc.to_le_bytes());
        Ok(VISION_HEALTH_LEN)
    }

    /// Decodes and validates a `"VH"` v1 frame (`56 B`) from `src`.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] on bad length, magic, version, CRC-32C, or invariant error.
    pub fn decode(src: &[u8]) -> Result<Self, VisionHealthError> {
        if src.len() != VISION_HEALTH_LEN {
            return Err(VisionHealthError::InvalidLength);
        }
        if src[0..2] != VISION_HEALTH_MAGIC {
            return Err(VisionHealthError::BadMagic);
        }
        if src[2] != VISION_HEALTH_VERSION {
            return Err(VisionHealthError::UnsupportedVersion(src[2]));
        }
        let want_crc = u32::from_le_bytes([src[52], src[53], src[54], src[55]]);
        if crc32c(&src[..52]) != want_crc {
            return Err(VisionHealthError::BadCrc);
        }
        if src[43] != 0 || src[46] != 0 || src[47] != 0 {
            return Err(VisionHealthError::NonZeroReserved);
        }
        let frame = Self {
            node_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            frame_seq: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            fps_x10: u16::from_le_bytes([src[12], src[13]]),
            cpu_permille: u16::from_le_bytes([src[14], src[15]]),
            det_avg_us: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
            det_p99_us: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
            det_max_us: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
            loop_avg_us: u32::from_le_bytes([src[28], src[29], src[30], src[31]]),
            loop_p99_us: u32::from_le_bytes([src[32], src[33], src[34], src[35]]),
            loop_max_us: u32::from_le_bytes([src[36], src[37], src[38], src[39]]),
            temp_dc: i16::from_le_bytes([src[40], src[41]]),
            xip_bus_mode: XipBusMode::from_u8(src[42])?,
            xip_mhz: u16::from_le_bytes([src[44], src[45]]),
            crc_err_count: u32::from_le_bytes([src[48], src[49], src[50], src[51]]),
            flags: src[3],
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// `"VR"` v1 compact fleet vision health rollup summary (`40 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionHealthRollupFrame {
    /// Aggregator node ID (`!= 0`).
    pub aggregator_id: u32,
    /// Total currently tracked nodes (`nominal + degraded + faulted + stale <= 64`).
    pub total_nodes: u16,
    /// Nodes classified as nominal.
    pub nominal_nodes: u16,
    /// Nodes classified as degraded.
    pub degraded_nodes: u16,
    /// Nodes classified as faulted.
    pub faulted_nodes: u16,
    /// Tracked nodes currently stale.
    pub stale_nodes: u16,
    /// Node ID exhibiting `worst_loop_max_us` (`0` when no active nodes).
    pub worst_node_id: u32,
    /// Highest `loop_max_us` across all active (non-stale) nodes.
    pub worst_loop_max_us: u32,
    /// Highest `det_max_us` across all active (non-stale) nodes.
    pub worst_det_max_us: u32,
    /// Total CRC errors observed across the fleet (node-reported + bad wire frames).
    pub fleet_crc_err_total: u32,
    /// Bitmask of `VR_FLAG_*`.
    pub flags: u8,
}

impl VisionHealthRollupFrame {
    /// Validates all rollup invariants fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] on bad counts, unknown flags, or out-of-range latencies.
    pub const fn validate(&self) -> Result<(), VisionHealthError> {
        if (self.flags & !VR_FLAGS_MASK) != 0 {
            return Err(VisionHealthError::UnknownFlags(self.flags));
        }
        if self.aggregator_id == 0 {
            return Err(VisionHealthError::ZeroIdentifier);
        }
        let active = (self.nominal_nodes as u32)
            + (self.degraded_nodes as u32)
            + (self.faulted_nodes as u32);
        let sum = active + (self.stale_nodes as u32);
        if self.total_nodes > VR_MAX_NODES || sum != (self.total_nodes as u32) {
            return Err(VisionHealthError::InvalidNodeCounts);
        }
        if self.worst_loop_max_us > VH_MAX_LAT_US || self.worst_det_max_us > VH_MAX_LAT_US {
            return Err(VisionHealthError::LatencyOutOfRange);
        }
        if active == 0
            && (self.worst_node_id != 0
                || self.worst_loop_max_us != 0
                || self.worst_det_max_us != 0)
        {
            return Err(VisionHealthError::InvalidNodeCounts);
        }
        if active > 0 && self.worst_node_id == 0 {
            return Err(VisionHealthError::ZeroIdentifier);
        }
        Ok(())
    }

    /// Encodes this `"VR"` v1 rollup frame (`40 B`) into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] if validation fails or `dst.len() < VISION_HEALTH_ROLLUP_LEN`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, VisionHealthError> {
        self.validate()?;
        if dst.len() < VISION_HEALTH_ROLLUP_LEN {
            return Err(VisionHealthError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&VISION_HEALTH_ROLLUP_MAGIC);
        dst[2] = VISION_HEALTH_VERSION;
        dst[3] = self.flags;
        dst[4..8].copy_from_slice(&self.aggregator_id.to_le_bytes());
        dst[8..10].copy_from_slice(&self.total_nodes.to_le_bytes());
        dst[10..12].copy_from_slice(&self.nominal_nodes.to_le_bytes());
        dst[12..14].copy_from_slice(&self.degraded_nodes.to_le_bytes());
        dst[14..16].copy_from_slice(&self.faulted_nodes.to_le_bytes());
        dst[16..18].copy_from_slice(&self.stale_nodes.to_le_bytes());
        dst[18..20].copy_from_slice(&0_u16.to_le_bytes());
        dst[20..24].copy_from_slice(&self.worst_node_id.to_le_bytes());
        dst[24..28].copy_from_slice(&self.worst_loop_max_us.to_le_bytes());
        dst[28..32].copy_from_slice(&self.worst_det_max_us.to_le_bytes());
        dst[32..36].copy_from_slice(&self.fleet_crc_err_total.to_le_bytes());
        let crc = crc32c(&dst[..36]);
        dst[36..40].copy_from_slice(&crc.to_le_bytes());
        Ok(VISION_HEALTH_ROLLUP_LEN)
    }

    /// Decodes and validates a `"VR"` v1 rollup frame (`40 B`) from `src`.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] on bad length, magic, version, CRC-32C, or invariant error.
    pub fn decode(src: &[u8]) -> Result<Self, VisionHealthError> {
        if src.len() != VISION_HEALTH_ROLLUP_LEN {
            return Err(VisionHealthError::InvalidLength);
        }
        if src[0..2] != VISION_HEALTH_ROLLUP_MAGIC {
            return Err(VisionHealthError::BadMagic);
        }
        if src[2] != VISION_HEALTH_VERSION {
            return Err(VisionHealthError::UnsupportedVersion(src[2]));
        }
        let want_crc = u32::from_le_bytes([src[36], src[37], src[38], src[39]]);
        if crc32c(&src[..36]) != want_crc {
            return Err(VisionHealthError::BadCrc);
        }
        if src[18] != 0 || src[19] != 0 {
            return Err(VisionHealthError::NonZeroReserved);
        }
        let frame = Self {
            aggregator_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            total_nodes: u16::from_le_bytes([src[8], src[9]]),
            nominal_nodes: u16::from_le_bytes([src[10], src[11]]),
            degraded_nodes: u16::from_le_bytes([src[12], src[13]]),
            faulted_nodes: u16::from_le_bytes([src[14], src[15]]),
            stale_nodes: u16::from_le_bytes([src[16], src[17]]),
            worst_node_id: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
            worst_loop_max_us: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
            worst_det_max_us: u32::from_le_bytes([src[28], src[29], src[30], src[31]]),
            fleet_crc_err_total: u32::from_le_bytes([src[32], src[33], src[34], src[35]]),
            flags: src[3],
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_health_and_rollup_round_trip_and_reject_tamper_and_bad_bounds() {
        let vh = VisionHealthFrame {
            node_id: 102,
            frame_seq: 17,
            fps_x10: 600,
            det_avg_us: 2_100,
            det_p99_us: 3_400,
            det_max_us: 4_200,
            loop_avg_us: 5_000,
            loop_p99_us: 7_200,
            loop_max_us: 8_500,
            cpu_permille: 420,
            temp_dc: 515,
            xip_bus_mode: XipBusMode::Quad,
            xip_mhz: 80,
            crc_err_count: 0,
            flags: VH_FLAG_VSYNC_SLIP,
        };
        let mut buf = [0_u8; VISION_HEALTH_LEN];
        assert_eq!(vh.encode(&mut buf), Ok(VISION_HEALTH_LEN));
        assert_eq!(VisionHealthFrame::decode(&buf), Ok(vh));

        // CRC tamper rejection
        let mut bad = buf;
        bad[16] ^= 0x01;
        assert_eq!(
            VisionHealthFrame::decode(&bad),
            Err(VisionHealthError::BadCrc)
        );

        // Reserved byte rejection (re-signed CRC)
        let mut res = buf;
        res[43] = 1;
        let crc = crc32c(&res[..52]);
        res[52..56].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            VisionHealthFrame::decode(&res),
            Err(VisionHealthError::NonZeroReserved)
        );

        // Latency, clock, CPU, temp bounds rejection
        assert_eq!(
            VisionHealthFrame {
                loop_p99_us: 9_000,
                ..vh
            }
            .validate(),
            Err(VisionHealthError::LatencyOutOfRange)
        );
        assert_eq!(
            VisionHealthFrame { xip_mhz: 0, ..vh }.validate(),
            Err(VisionHealthError::XipClockOutOfRange(0))
        );
        assert_eq!(
            VisionHealthFrame {
                cpu_permille: 1_001,
                ..vh
            }
            .validate(),
            Err(VisionHealthError::CpuOutOfRange(1_001))
        );
        assert_eq!(
            VisionHealthFrame {
                temp_dc: 1_501,
                ..vh
            }
            .validate(),
            Err(VisionHealthError::TempOutOfRange(1_501))
        );

        // VR v1 rollup round-trip
        let vr = VisionHealthRollupFrame {
            aggregator_id: 101,
            total_nodes: 4,
            nominal_nodes: 2,
            degraded_nodes: 1,
            faulted_nodes: 1,
            stale_nodes: 0,
            worst_node_id: 103,
            worst_loop_max_us: 28_500,
            worst_det_max_us: 6_200,
            fleet_crc_err_total: 4,
            flags: VR_FLAG_ANY_BUS_MISMATCH | VR_FLAG_ANY_THERMAL_WARN | VR_FLAG_ANY_CRC_ERR,
        };
        let mut rbuf = [0_u8; VISION_HEALTH_ROLLUP_LEN];
        assert_eq!(vr.encode(&mut rbuf), Ok(VISION_HEALTH_ROLLUP_LEN));
        assert_eq!(VisionHealthRollupFrame::decode(&rbuf), Ok(vr));

        // VR CRC tamper & count mismatch rejection
        let mut rbad = rbuf;
        rbad[20] ^= 0x80;
        assert_eq!(
            VisionHealthRollupFrame::decode(&rbad),
            Err(VisionHealthError::BadCrc)
        );
        assert_eq!(
            VisionHealthRollupFrame {
                total_nodes: 5,
                ..vr
            }
            .validate(),
            Err(VisionHealthError::InvalidNodeCounts)
        );
    }
}
