//! Zero-alloc `#![no_std]` pure-integer multi-MCU fused 3D pose observation wire codec (`"FP"` v1
//! [`FusedPoseObservationFrame`]), fail-closed validator ([`validate_pose_observation`]), and
//! division-free fixed-point integer math helpers ([`div_round_i64_u32`], [`isqrt_u64`]).
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `FusedPoseObservationFrame` wire layout (`"FP"` v1, 56 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic                 = *b"FP"
//! [2]      version               = 1
//! [3]      camera_id             = u8
//! [4..8]   peer_id               = u32 LE (!= 0)
//! [8..12]  frame_seq             = u32 LE (!= 0)
//! [12..20] capture_ts_us         = u64 LE (clock-synced capture timestamp)
//! [20..22] tag_count             = u16 LE (> 0)
//! [22..24] ambiguity_ratio_milli = u16 LE (0..=1000, lower is cleaner)
//! [24..28] avg_reproj_upx        = u32 LE (<= 50_000_000)
//! [28..32] x_um                  = i32 LE (world/chassis-frame X in micrometers)
//! [32..36] y_um                  = i32 LE
//! [36..40] z_um                  = i32 LE
//! [40..42] qx_q15                = i16 LE (unit quaternion in Q15: 1.0 = 32767)
//! [42..44] qy_q15                = i16 LE
//! [44..46] qz_q15                = i16 LE
//! [46..48] qw_q15                = i16 LE
//! [48..50] quality_weight        = u16 LE (> 0)
//! [50..52] flags                 = u16 LE (`FP_FLAG_*` bitmask)
//! [52..56] crc32c                = u32 LE covering [0..52]
//! ```

use crate::crc32c;

/// Magic bytes starting every encoded [`FusedPoseObservationFrame`]: `"FP"`.
pub const FUSED_POSE_MAGIC: [u8; 2] = *b"FP";

/// Current fused 3D pose observation wire format version.
pub const FUSED_POSE_VERSION: u8 = 1;

/// Exact encoded byte length of [`FusedPoseObservationFrame`] (`52 B` body + `4 B` CRC-32C).
pub const FUSED_POSE_LEN: usize = 56;

/// Q15 unity value (`1.0 = 32_767`).
pub const FUSED_POSE_Q15_ONE: i16 = 32_767;

/// Target squared norm for a unit Q15 quaternion (`32_767^2 = 1_073_676_289`).
pub const FUSED_POSE_Q15_NORM_SQ_TARGET: i64 =
    (FUSED_POSE_Q15_ONE as i64) * (FUSED_POSE_Q15_ONE as i64);

/// Strict pure-integer squared-norm tolerance for Q15 unit quaternions (~0.46% of `32767^2`).
pub const FUSED_POSE_Q15_NORM_SQ_TOL: i64 = 5_000_000;

/// Maximum valid ambiguity ratio in milli-units (`1000` = `1.0`).
pub const FUSED_POSE_MAX_AMBIGUITY_MILLI: u16 = 1_000;

/// Maximum accepted mean reprojection error in micro-pixels (`50.0 px`).
pub const FUSED_POSE_MAX_REPROJ_UPX: u32 = 50_000_000;

/// Maximum accepted absolute coordinate magnitude in micrometers (`±100.0 m`).
pub const FUSED_POSE_MAX_COORD_UM: i32 = 100_000_000;

/// Flag: observation passed coplanar multi-solution consensus.
pub const FLAG_COPLANAR_CONSENSUS: u16 = 1 << 0;
/// Flag: pose solved jointly from multiple fiducial markers.
pub const FLAG_MULTI_TAG: u16 = 1 << 1;
/// Flag: `capture_ts_us` was generated under a locked fleet clock.
pub const FLAG_CLOCK_LOCKED: u16 = 1 << 2;
/// Flag: camera-to-body extrinsics transform has been applied.
pub const FLAG_EXTRINSICS_APPLIED: u16 = 1 << 3;
/// Flag: low ambiguity ratio verified on camera host.
pub const FLAG_LOW_AMBIGUITY: u16 = 1 << 4;
/// Mask of all valid `FLAG_*` bits for [`FusedPoseObservationFrame`].
pub const FUSED_POSE_FLAGS_MASK: u16 = FLAG_COPLANAR_CONSENSUS
    | FLAG_MULTI_TAG
    | FLAG_CLOCK_LOCKED
    | FLAG_EXTRINSICS_APPLIED
    | FLAG_LOW_AMBIGUITY;

/// Errors produced when validating, encoding, or decoding [`FusedPoseObservationFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FusedPoseError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than `56` bytes.
    Truncated,
    /// Input slice is longer than `56` bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"FP"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// `peer_id == 0` or `frame_seq == 0`.
    InvalidHeader,
    /// `tag_count == 0`.
    ZeroTagCount,
    /// `quality_weight == 0`.
    ZeroQualityWeight,
    /// `ambiguity_ratio_milli > 1000`.
    AmbiguityOutOfRange,
    /// `avg_reproj_upx > FUSED_POSE_MAX_REPROJ_UPX`.
    ReprojErrOutOfRange,
    /// One or more position coordinates exceed `±FUSED_POSE_MAX_COORD_UM`.
    CoordOutOfRange,
    /// Q15 quaternion squared norm falls outside strict integer tolerance of `32767^2`.
    NonUnitQuaternion,
    /// Undefined bits set in `flags`.
    InvalidFlags,
}

/// Pure-integer fixed-point 3D pose observation streamed by a synchronized MCU camera (`"FP"` v1,
/// 56 B exact on the wire).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FusedPoseObservationFrame {
    /// Originating MCU `node_id` (`!= 0`).
    pub peer_id: u32,
    /// Camera sensor index on `peer_id`.
    pub camera_id: u8,
    /// Monotonic observation frame sequence (`!= 0`).
    pub frame_seq: u32,
    /// Clock-synced capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Number of fiducial markers contributing to this observation (`> 0`).
    pub tag_count: u16,
    /// Mean reprojection error in micro-pixels.
    pub avg_reproj_upx: u32,
    /// Pose-ambiguity ratio in milli-units (`0..=1000`, lower is cleaner).
    pub ambiguity_ratio_milli: u16,
    /// Chassis/world-frame X position in micrometers.
    pub x_um: i32,
    /// Chassis/world-frame Y position in micrometers.
    pub y_um: i32,
    /// Chassis/world-frame Z position in micrometers.
    pub z_um: i32,
    /// Unit orientation quaternion X in Q15 (`1.0 = 32767`).
    pub qx_q15: i16,
    /// Unit orientation quaternion Y in Q15.
    pub qy_q15: i16,
    /// Unit orientation quaternion Z in Q15.
    pub qz_q15: i16,
    /// Unit orientation quaternion W in Q15.
    pub qw_q15: i16,
    /// Non-zero fusion confidence weight (`> 0`).
    pub quality_weight: u16,
    /// Observation provenance / solver flags (`FLAG_*`).
    pub flags: u16,
}

/// Strict fail-closed pure-integer validator for [`FusedPoseObservationFrame`].
///
/// Rejects `peer_id == 0`, `frame_seq == 0`, `tag_count == 0`, `quality_weight == 0`,
/// out-of-range ambiguity / reprojection / coordinates, undefined flags, and non-unit Q15
/// quaternions — zero floating-point, zero integer division, zero `unsafe`.
///
/// # Errors
///
/// [`FusedPoseError`].
pub const fn validate_pose_observation(
    obs: &FusedPoseObservationFrame,
) -> Result<(), FusedPoseError> {
    if obs.peer_id == 0 || obs.frame_seq == 0 {
        return Err(FusedPoseError::InvalidHeader);
    }
    if obs.tag_count == 0 {
        return Err(FusedPoseError::ZeroTagCount);
    }
    if obs.quality_weight == 0 {
        return Err(FusedPoseError::ZeroQualityWeight);
    }
    if obs.ambiguity_ratio_milli > FUSED_POSE_MAX_AMBIGUITY_MILLI {
        return Err(FusedPoseError::AmbiguityOutOfRange);
    }
    if obs.avg_reproj_upx > FUSED_POSE_MAX_REPROJ_UPX {
        return Err(FusedPoseError::ReprojErrOutOfRange);
    }
    if coord_oob(obs.x_um) || coord_oob(obs.y_um) || coord_oob(obs.z_um) {
        return Err(FusedPoseError::CoordOutOfRange);
    }
    let qx = obs.qx_q15 as i64;
    let qy = obs.qy_q15 as i64;
    let qz = obs.qz_q15 as i64;
    let qw = obs.qw_q15 as i64;
    let norm_sq = qx * qx + qy * qy + qz * qz + qw * qw;
    let diff = norm_sq - FUSED_POSE_Q15_NORM_SQ_TARGET;
    let abs_diff = if diff < 0 { -diff } else { diff };
    if abs_diff > FUSED_POSE_Q15_NORM_SQ_TOL {
        return Err(FusedPoseError::NonUnitQuaternion);
    }
    if (obs.flags & !FUSED_POSE_FLAGS_MASK) != 0 {
        return Err(FusedPoseError::InvalidFlags);
    }
    Ok(())
}

#[inline]
const fn coord_oob(v: i32) -> bool {
    v < -FUSED_POSE_MAX_COORD_UM || v > FUSED_POSE_MAX_COORD_UM
}

impl FusedPoseObservationFrame {
    /// Validates this observation via [`validate_pose_observation`].
    ///
    /// # Errors
    ///
    /// [`FusedPoseError`].
    pub const fn validate(&self) -> Result<(), FusedPoseError> {
        validate_pose_observation(self)
    }

    /// Validates and encodes this `"FP"` v1 frame into `dst` (56 bytes exact with CRC-32C).
    ///
    /// # Errors
    ///
    /// [`FusedPoseError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, FusedPoseError> {
        validate_pose_observation(self)?;
        self.encode_unvalidated(dst)
    }

    /// Encodes this `"FP"` v1 frame into `dst` (56 bytes exact with valid CRC-32C) without running
    /// physical validation — useful for fault-injection testing of fail-closed rejection.
    ///
    /// # Errors
    ///
    /// [`FusedPoseError::BufferTooSmall`].
    pub fn encode_unvalidated(&self, dst: &mut [u8]) -> Result<usize, FusedPoseError> {
        if dst.len() < FUSED_POSE_LEN {
            return Err(FusedPoseError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&FUSED_POSE_MAGIC);
        dst[2] = FUSED_POSE_VERSION;
        dst[3] = self.camera_id;
        dst[4..8].copy_from_slice(&self.peer_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.frame_seq.to_le_bytes());
        dst[12..20].copy_from_slice(&self.capture_ts_us.to_le_bytes());
        dst[20..22].copy_from_slice(&self.tag_count.to_le_bytes());
        dst[22..24].copy_from_slice(&self.ambiguity_ratio_milli.to_le_bytes());
        dst[24..28].copy_from_slice(&self.avg_reproj_upx.to_le_bytes());
        dst[28..32].copy_from_slice(&self.x_um.to_le_bytes());
        dst[32..36].copy_from_slice(&self.y_um.to_le_bytes());
        dst[36..40].copy_from_slice(&self.z_um.to_le_bytes());
        dst[40..42].copy_from_slice(&self.qx_q15.to_le_bytes());
        dst[42..44].copy_from_slice(&self.qy_q15.to_le_bytes());
        dst[44..46].copy_from_slice(&self.qz_q15.to_le_bytes());
        dst[46..48].copy_from_slice(&self.qw_q15.to_le_bytes());
        dst[48..50].copy_from_slice(&self.quality_weight.to_le_bytes());
        dst[50..52].copy_from_slice(&self.flags.to_le_bytes());
        let crc = crc32c(&dst[..52]);
        dst[52..56].copy_from_slice(&crc.to_le_bytes());
        Ok(FUSED_POSE_LEN)
    }

    /// Decodes and validates one exact 56-byte `"FP"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`FusedPoseError`].
    pub fn decode(src: &[u8]) -> Result<Self, FusedPoseError> {
        if src.len() < FUSED_POSE_LEN {
            return Err(FusedPoseError::Truncated);
        }
        if src.len() > FUSED_POSE_LEN {
            return Err(FusedPoseError::TrailingBytes);
        }
        if src[0..2] != FUSED_POSE_MAGIC {
            return Err(FusedPoseError::BadMagic);
        }
        if src[2] != FUSED_POSE_VERSION {
            return Err(FusedPoseError::UnsupportedVersion);
        }
        let want_crc = u32::from_le_bytes([src[52], src[53], src[54], src[55]]);
        if crc32c(&src[..52]) != want_crc {
            return Err(FusedPoseError::BadCrc);
        }
        let obs = Self {
            camera_id: src[3],
            peer_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            frame_seq: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            capture_ts_us: u64::from_le_bytes([
                src[12], src[13], src[14], src[15], src[16], src[17], src[18], src[19],
            ]),
            tag_count: u16::from_le_bytes([src[20], src[21]]),
            ambiguity_ratio_milli: u16::from_le_bytes([src[22], src[23]]),
            avg_reproj_upx: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
            x_um: i32::from_le_bytes([src[28], src[29], src[30], src[31]]),
            y_um: i32::from_le_bytes([src[32], src[33], src[34], src[35]]),
            z_um: i32::from_le_bytes([src[36], src[37], src[38], src[39]]),
            qx_q15: i16::from_le_bytes([src[40], src[41]]),
            qy_q15: i16::from_le_bytes([src[42], src[43]]),
            qz_q15: i16::from_le_bytes([src[44], src[45]]),
            qw_q15: i16::from_le_bytes([src[46], src[47]]),
            quality_weight: u16::from_le_bytes([src[48], src[49]]),
            flags: u16::from_le_bytes([src[50], src[51]]),
        };
        validate_pose_observation(&obs)?;
        Ok(obs)
    }
}

/// Computes `floor(sqrt(n))` with zero integer division and zero floating-point (32-step binary
/// restoring square root).
#[must_use]
pub const fn isqrt_u64(n: u64) -> u32 {
    let mut rem = n;
    let mut res = 0_u64;
    let mut bit = 1_u64 << 62;
    while bit > rem {
        bit >>= 2;
    }
    while bit != 0 {
        let trial = res + bit;
        if rem >= trial {
            rem -= trial;
            res = (res >> 1) + bit;
        } else {
            res >>= 1;
        }
        bit >>= 2;
    }
    res as u32
}

/// Computes `round(num / den)` for `den > 0` using 4-step Q30 Newton-Raphson reciprocal and
/// split-16 `u64` multiplication — **zero integer division, zero floating-point, zero `i128`**.
///
/// Safe for `|num| <= (1 << 46)` and any `den: u32 > 0` (`<= 1 LSB` error).
#[must_use]
pub const fn div_round_i64_u32(num: i64, den: u32) -> i32 {
    if den == 0 || num == 0 {
        return 0;
    }
    let neg = num < 0;
    let abs_num = num.unsigned_abs();
    if den == 1 {
        return if neg {
            -(abs_num as i64) as i32
        } else {
            abs_num as i32
        };
    }

    // Normalize `den` to D = d / 2^32 in [0.5, 1.0).
    let lz = den.leading_zeros();
    let d = (den as u64) << lz;

    // Initial Q30 estimate: X0 = 48/17 - (32/17) * D.
    let mut x = 3_031_741_621_u64 - ((2_021_161_080_u64 * d) >> 32);

    // 4 Newton-Raphson iterations: X_{k+1} = X_k * (2 - D * X_k) in Q30.
    let mut step = 0_u8;
    while step < 4 {
        let dx_q30 = (d * x) >> 32;
        let two_minus = (2_u64 << 30).wrapping_sub(dx_q30);
        x = (x * two_minus) >> 30;
        step += 1;
    }

    // Split `abs_num` into (hi << 16) + lo so every product fits strictly inside `u64`.
    let hi = abs_num >> 16;
    let lo = abs_num & 0xFFFF;
    let scaled = hi * x + ((lo * x) >> 16);
    // Total right shift = (30 + 32 - lz) - 16 = 46 - lz (always in 15..=46).
    let shift = 46 - lz;
    let q = (scaled + (1_u64 << (shift - 1))) >> shift;
    if neg { -(q as i64) as i32 } else { q as i32 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_obs() -> FusedPoseObservationFrame {
        FusedPoseObservationFrame {
            peer_id: 102,
            camera_id: 0,
            frame_seq: 1,
            capture_ts_us: 1_000_000,
            tag_count: 3,
            avg_reproj_upx: 190_000,
            ambiguity_ratio_milli: 45,
            x_um: 2_350_000,
            y_um: -1_120_000,
            z_um: 450_000,
            qx_q15: 0,
            qy_q15: 0,
            qz_q15: 23_170,
            qw_q15: 23_170,
            quality_weight: 850,
            flags: FLAG_COPLANAR_CONSENSUS
                | FLAG_MULTI_TAG
                | FLAG_CLOCK_LOCKED
                | FLAG_EXTRINSICS_APPLIED
                | FLAG_LOW_AMBIGUITY,
        }
    }

    #[test]
    fn fused_pose_round_trip_validator_and_division_free_math() {
        let obs = sample_obs();
        let mut wire = [0_u8; FUSED_POSE_LEN];
        assert_eq!(obs.encode(&mut wire).unwrap(), FUSED_POSE_LEN);
        assert_eq!(FusedPoseObservationFrame::decode(&wire).unwrap(), obs);

        // Bad CRC rejected.
        let mut bad = wire;
        bad[30] ^= 0x08;
        assert_eq!(
            FusedPoseObservationFrame::decode(&bad),
            Err(FusedPoseError::BadCrc)
        );

        // Zero tag_count rejected.
        let mut zt = obs;
        zt.tag_count = 0;
        assert_eq!(
            validate_pose_observation(&zt),
            Err(FusedPoseError::ZeroTagCount)
        );

        // Zero quality_weight rejected.
        let mut zw = obs;
        zw.quality_weight = 0;
        assert_eq!(
            validate_pose_observation(&zw),
            Err(FusedPoseError::ZeroQualityWeight)
        );

        // Non-unit Q15 quaternion rejected.
        let mut bq = obs;
        bq.qw_q15 = 30_000;
        assert_eq!(
            validate_pose_observation(&bq),
            Err(FusedPoseError::NonUnitQuaternion)
        );

        // Ambiguity > 1000 rejected.
        let mut ba = obs;
        ba.ambiguity_ratio_milli = 1_001;
        assert_eq!(
            validate_pose_observation(&ba),
            Err(FusedPoseError::AmbiguityOutOfRange)
        );

        // Division-free `isqrt_u64` & `div_round_i64_u32` accuracy checks.
        assert_eq!(isqrt_u64(0), 0);
        assert_eq!(isqrt_u64(1), 1);
        assert_eq!(isqrt_u64(FUSED_POSE_Q15_NORM_SQ_TARGET as u64), 32_767);
        assert_eq!(isqrt_u64(1_000_000_000_000), 1_000_000);

        for &(num, den) in &[
            (2_350_000_i64 * 3_400, 3_400_u32),
            (-1_120_000_i64 * 4_250, 4_250_u32),
            (32_767_i64 * 32_767, 32_767_u32),
            (-23_170_i64 * 32_767, 32_767_u32),
            (123_456_789_000_i64, 65_535_u32),
            (-98_765_432_100_i64, 7_919_u32),
        ] {
            let got = div_round_i64_u32(num, den);
            let want = (num as f64 / den as f64).round() as i32;
            assert!(
                (got - want).abs() <= 1,
                "num={num} den={den} got={got} want={want}"
            );
        }
    }
}
