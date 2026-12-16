//! Zero-alloc `#![no_std]` fixed-point multi-MCU camera calibration wire codecs (`"CB"` v1
//! [`CameraCalibrationFrame`] and `"CA"` v1 [`CalibrationAckFrame`]) with strict pure-integer
//! fail-closed validation ([`validate_calibration_frame`]).
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `CameraCalibrationFrame` wire layout (`"CB"` v1, 92 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic          = *b"CB"
//! [2]      version        = 1
//! [3]      camera_id      = u8
//! [4..8]   target_peer_id = u32 LE (0 = broadcast, else unicast node_id)
//! [8..12]  calib_seq      = u32 LE (monotonic, != 0)
//! [12..14] width          = u16 LE (> 0)
//! [14..16] height         = u16 LE (> 0)
//! [16..20] fx_upx         = u32 LE (> 0, micro-pixels: 1 px = 1_000_000)
//! [20..24] fy_upx         = u32 LE (> 0, micro-pixels)
//! [24..28] cx_upx         = u32 LE (< width * 1_000_000)
//! [28..32] cy_upx         = u32 LE (< height * 1_000_000)
//! [32..36] k1_e6          = i32 LE (distortion scaled by 1e6)
//! [36..40] k2_e6          = i32 LE
//! [40..44] p1_e6          = i32 LE
//! [44..48] p2_e6          = i32 LE
//! [48..52] k3_e6          = i32 LE
//! [52..56] tx_um          = i32 LE (camera-to-body translation, micrometers)
//! [56..60] ty_um          = i32 LE
//! [60..64] tz_um          = i32 LE
//! [64..66] qx_q15         = i16 LE (camera-to-body unit quaternion, Q15: 1.0 = 32767)
//! [66..68] qy_q15         = i16 LE
//! [68..70] qz_q15         = i16 LE
//! [70..72] qw_q15         = i16 LE
//! [72..76] reproj_err_upx = u32 LE (reprojection error in micro-pixels)
//! [76..78] source_flags   = u16 LE (`CALIB_SRC_*` bitmask)
//! [78..80] reserved       = u16 LE (must be 0)
//! [80..88] timestamp_us   = u64 LE (sender timestamp in microseconds)
//! [88..92] crc32c         = u32 LE covering [0..88]
//! ```
//!
//! ## `CalibrationAckFrame` wire layout (`"CA"` v1, 32 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic          = *b"CA"
//! [2]      version        = 1
//! [3]      status         = u8 (`CalibrationAckStatus`)
//! [4..8]   node_id        = u32 LE (!= 0)
//! [8..12]  calib_seq      = u32 LE (incoming frame's calib_seq)
//! [12..16] active_seq     = u32 LE (peer's active calib_seq after handling)
//! [16..20] applied_crc32c = u32 LE (CRC-32C of peer's active calibration; 0 if none)
//! [20]     camera_id      = u8
//! [21]     reason_code    = u8 (`CalibrationError::code()` on failure, else 0)
//! [22..24] reserved       = u16 LE (must be 0)
//! [24..28] echo_ts_lo_us  = u32 LE (low 32 bits of sender timestamp_us)
//! [28..32] crc32c         = u32 LE covering [0..28]
//! ```

use crate::codec_io::{
    WireWriter, has_magic, rd_i16, rd_i32, rd_u8, rd_u16, rd_u32, rd_u64, verify_crc32c,
};
use crate::crc32c;

/// Magic bytes starting every encoded [`CameraCalibrationFrame`]: `"CB"`.
pub const CAMERA_CALIB_MAGIC: [u8; 2] = *b"CB";

/// Magic bytes starting every encoded [`CalibrationAckFrame`]: `"CA"`.
pub const CAMERA_CALIB_ACK_MAGIC: [u8; 2] = *b"CA";

/// Current camera calibration sync wire format version.
pub const CAMERA_CALIB_VERSION: u8 = 1;

/// Exact encoded byte length of [`CameraCalibrationFrame`] (`88 B` body + `4 B` CRC-32C).
pub const CAMERA_CALIB_LEN: usize = 92;

/// Exact encoded byte length of [`CalibrationAckFrame`] (`28 B` body + `4 B` CRC-32C).
pub const CAMERA_CALIB_ACK_LEN: usize = 32;

/// Micro-pixel scale factor (`1.0 px = 1_000_000 upx`).
pub const CALIB_UPX_PER_PX: u64 = 1_000_000;

/// Q15 unity value (`1.0 = 32_767`) for camera-to-body extrinsics quaternions.
pub const CALIB_Q15_ONE: i16 = 32_767;

/// Target squared norm for a unit Q15 quaternion (`32_767^2 = 1_073_676_289`).
pub const CALIB_Q15_NORM_SQ_TARGET: i64 = (CALIB_Q15_ONE as i64) * (CALIB_Q15_ONE as i64);

/// Strict pure-integer squared-norm tolerance for Q15 unit quaternions (~0.46% of `32767^2`).
pub const CALIB_Q15_NORM_SQ_TOL: i64 = 5_000_000;

/// Maximum absolute distortion coefficient magnitude in `1e6` units (`±100.0`).
pub const CALIB_MAX_DIST_E6: i32 = 100_000_000;

/// Maximum absolute camera-to-body translation component in micrometers (`±20.0 m`).
pub const CALIB_MAX_TRANS_UM: i32 = 20_000_000;

/// Maximum accepted reprojection error in micro-pixels (`50.0 px`).
pub const CALIB_MAX_REPROJ_ERR_UPX: u32 = 50_000_000;

/// Source flag: factory-calibrated baseline.
pub const CALIB_SRC_FACTORY: u16 = 1 << 0;
/// Source flag: on-chip self-calibrated focal length / intrinsics.
pub const CALIB_SRC_SELF_CAL: u16 = 1 << 1;
/// Source flag: board/target field calibration.
pub const CALIB_SRC_FIELD_BOARD: u16 = 1 << 2;
/// Source flag: camera-to-body extrinsics are populated and verified.
pub const CALIB_SRC_EXTRINSICS_VALID: u16 = 1 << 3;
/// Source flag: timestamp was `ClockSync`-locked.
pub const CALIB_SRC_CLOCK_LOCKED: u16 = 1 << 4;
/// Mask of all valid `CALIB_SRC_*` bits.
pub const CALIB_SRC_FLAGS_MASK: u16 = CALIB_SRC_FACTORY
    | CALIB_SRC_SELF_CAL
    | CALIB_SRC_FIELD_BOARD
    | CALIB_SRC_EXTRINSICS_VALID
    | CALIB_SRC_CLOCK_LOCKED;

/// Errors produced when validating, encoding, or decoding camera calibration frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CalibrationError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than the fixed frame size.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"CB"` or `b"CA"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Unrecognized [`CalibrationAckStatus`] discriminant.
    InvalidStatus,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// `calib_seq == 0`, `node_id == 0`, or non-zero reserved field.
    InvalidHeader,
    /// `width == 0` or `height == 0`.
    ZeroDimensions,
    /// `fx_upx == 0` or `fy_upx == 0`.
    ZeroFocalLength,
    /// `cx_upx` or `cy_upx` lies outside `[0, width/height * 1_000_000)`.
    PrincipalPointOutOfRange,
    /// One or more distortion coefficients exceed `±CALIB_MAX_DIST_E6`.
    DistortionOutOfRange,
    /// One or more translation components exceed `±CALIB_MAX_TRANS_UM`.
    TranslationOutOfRange,
    /// Q15 quaternion squared norm lies outside strict integer tolerance of `32767^2`.
    NonUnitQuaternion,
    /// Reprojection error exceeds `CALIB_MAX_REPROJ_ERR_UPX`.
    ReprojErrOutOfRange,
    /// Undefined bits set in `source_flags`.
    InvalidFlags,
}

impl CalibrationError {
    /// Stable compact code carried in [`CalibrationAckFrame::reason_code`].
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::BufferTooSmall => 1,
            Self::Truncated => 2,
            Self::TrailingBytes => 3,
            Self::BadMagic => 4,
            Self::UnsupportedVersion => 5,
            Self::InvalidStatus => 6,
            Self::BadCrc => 7,
            Self::InvalidHeader => 8,
            Self::ZeroDimensions => 9,
            Self::ZeroFocalLength => 10,
            Self::PrincipalPointOutOfRange => 11,
            Self::DistortionOutOfRange => 12,
            Self::TranslationOutOfRange => 13,
            Self::NonUnitQuaternion => 14,
            Self::ReprojErrOutOfRange => 15,
            Self::InvalidFlags => 16,
        }
    }
}

/// Pure-integer fixed-point camera intrinsics & camera-to-body extrinsics calibration frame
/// (`"CB"` v1, 92 B exact on the wire).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraCalibrationFrame {
    /// Target MCU `node_id` (`0` = broadcast to all peers).
    pub target_peer_id: u32,
    /// Camera sensor index (`0..MAX_CAMERAS`).
    pub camera_id: u8,
    /// Strictly monotonic calibration sequence number (`!= 0`).
    pub calib_seq: u32,
    /// Calibrated sensor width in pixels (`> 0`).
    pub width: u16,
    /// Calibrated sensor height in pixels (`> 0`).
    pub height: u16,
    /// Horizontal focal length in micro-pixels (`> 0`).
    pub fx_upx: u32,
    /// Vertical focal length in micro-pixels (`> 0`).
    pub fy_upx: u32,
    /// Principal point X coordinate in micro-pixels (`< width * 1_000_000`).
    pub cx_upx: u32,
    /// Principal point Y coordinate in micro-pixels (`< height * 1_000_000`).
    pub cy_upx: u32,
    /// Radial distortion `k1` scaled by `1e6`.
    pub k1_e6: i32,
    /// Radial distortion `k2` scaled by `1e6`.
    pub k2_e6: i32,
    /// Tangential distortion `p1` scaled by `1e6`.
    pub p1_e6: i32,
    /// Tangential distortion `p2` scaled by `1e6`.
    pub p2_e6: i32,
    /// Radial distortion `k3` scaled by `1e6`.
    pub k3_e6: i32,
    /// Camera-to-body X translation in micrometers.
    pub tx_um: i32,
    /// Camera-to-body Y translation in micrometers.
    pub ty_um: i32,
    /// Camera-to-body Z translation in micrometers.
    pub tz_um: i32,
    /// Camera-to-body unit quaternion X in Q15 (`1.0 = 32767`).
    pub qx_q15: i16,
    /// Camera-to-body unit quaternion Y in Q15.
    pub qy_q15: i16,
    /// Camera-to-body unit quaternion Z in Q15.
    pub qz_q15: i16,
    /// Camera-to-body unit quaternion W in Q15.
    pub qw_q15: i16,
    /// RMS reprojection error in micro-pixels.
    pub reproj_err_upx: u32,
    /// Calibration provenance flags (`CALIB_SRC_*`).
    pub source_flags: u16,
    /// Sender timestamp in microseconds.
    pub timestamp_us: u64,
}

/// Strict fail-closed pure-integer validator for [`CameraCalibrationFrame`].
///
/// Rejects `calib_seq == 0`, zero dimensions, `fx_upx == 0` / `fy_upx == 0`, out-of-range
/// principal point, out-of-range distortion/translation/reprojection error, undefined
/// `source_flags`, and non-unit Q15 quaternions whose `|q|^2` falls outside strict integer
/// tolerance of `32767^2` — zero floating-point, zero integer division, zero `unsafe`.
///
/// # Errors
///
/// [`CalibrationError`].
pub const fn validate_calibration_frame(
    f: &CameraCalibrationFrame,
) -> Result<(), CalibrationError> {
    if f.calib_seq == 0 {
        return Err(CalibrationError::InvalidHeader);
    }
    if f.width == 0 || f.height == 0 {
        return Err(CalibrationError::ZeroDimensions);
    }
    if f.fx_upx == 0 || f.fy_upx == 0 {
        return Err(CalibrationError::ZeroFocalLength);
    }
    let max_cx = (f.width as u64) * CALIB_UPX_PER_PX;
    let max_cy = (f.height as u64) * CALIB_UPX_PER_PX;
    if (f.cx_upx as u64) >= max_cx || (f.cy_upx as u64) >= max_cy {
        return Err(CalibrationError::PrincipalPointOutOfRange);
    }
    if dist_out_of_range(f.k1_e6)
        || dist_out_of_range(f.k2_e6)
        || dist_out_of_range(f.p1_e6)
        || dist_out_of_range(f.p2_e6)
        || dist_out_of_range(f.k3_e6)
    {
        return Err(CalibrationError::DistortionOutOfRange);
    }
    if trans_out_of_range(f.tx_um) || trans_out_of_range(f.ty_um) || trans_out_of_range(f.tz_um) {
        return Err(CalibrationError::TranslationOutOfRange);
    }
    let qx = f.qx_q15 as i64;
    let qy = f.qy_q15 as i64;
    let qz = f.qz_q15 as i64;
    let qw = f.qw_q15 as i64;
    let norm_sq = qx * qx + qy * qy + qz * qz + qw * qw;
    let diff = norm_sq - CALIB_Q15_NORM_SQ_TARGET;
    let abs_diff = if diff < 0 { -diff } else { diff };
    if abs_diff > CALIB_Q15_NORM_SQ_TOL {
        return Err(CalibrationError::NonUnitQuaternion);
    }
    if f.reproj_err_upx > CALIB_MAX_REPROJ_ERR_UPX {
        return Err(CalibrationError::ReprojErrOutOfRange);
    }
    if (f.source_flags & !CALIB_SRC_FLAGS_MASK) != 0 {
        return Err(CalibrationError::InvalidFlags);
    }
    Ok(())
}

#[inline]
const fn dist_out_of_range(v: i32) -> bool {
    v < -CALIB_MAX_DIST_E6 || v > CALIB_MAX_DIST_E6
}

#[inline]
const fn trans_out_of_range(v: i32) -> bool {
    v < -CALIB_MAX_TRANS_UM || v > CALIB_MAX_TRANS_UM
}

impl CameraCalibrationFrame {
    /// Validates this frame via [`validate_calibration_frame`].
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub const fn validate(&self) -> Result<(), CalibrationError> {
        validate_calibration_frame(self)
    }

    /// Validates and encodes this `"CB"` v1 frame into `dst` (92 bytes exact with CRC-32C).
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, CalibrationError> {
        validate_calibration_frame(self)?;
        self.encode_unvalidated(dst)
    }

    /// Encodes this `"CB"` v1 frame into `dst` (92 bytes exact with valid Castagnoli CRC-32C)
    /// without running physical bounds validation — intended for fault-injection testing of
    /// receiver fail-closed rejection (`RejectedInvalid`).
    ///
    /// # Errors
    ///
    /// [`CalibrationError::BufferTooSmall`].
    pub fn encode_unvalidated(&self, dst: &mut [u8]) -> Result<usize, CalibrationError> {
        if dst.len() < CAMERA_CALIB_LEN {
            return Err(CalibrationError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&CAMERA_CALIB_MAGIC)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u8(CAMERA_CALIB_VERSION)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u8(self.camera_id)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.target_peer_id)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.calib_seq)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u16(self.width).ok_or(CalibrationError::BufferTooSmall)?;
        w.u16(self.height).ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.fx_upx).ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.fy_upx).ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.cx_upx).ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.cy_upx).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.k1_e6).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.k2_e6).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.p1_e6).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.p2_e6).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.k3_e6).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.tx_um).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.ty_um).ok_or(CalibrationError::BufferTooSmall)?;
        w.i32(self.tz_um).ok_or(CalibrationError::BufferTooSmall)?;
        w.i16(self.qx_q15).ok_or(CalibrationError::BufferTooSmall)?;
        w.i16(self.qy_q15).ok_or(CalibrationError::BufferTooSmall)?;
        w.i16(self.qz_q15).ok_or(CalibrationError::BufferTooSmall)?;
        w.i16(self.qw_q15).ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.reproj_err_upx)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u16(self.source_flags)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u16(0).ok_or(CalibrationError::BufferTooSmall)?;
        w.u64(self.timestamp_us)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(CalibrationError::BufferTooSmall)
    }

    /// Computes the deterministic Castagnoli CRC-32C covering this calibration's canonical fields
    /// (excluding transport-only `target_peer_id` and `timestamp_us`), used in
    /// [`CalibrationAckFrame::applied_crc32c`] so broadcast and unicast retries produce the exact
    /// same applied digest.
    #[must_use]
    pub fn content_crc32c(&self) -> u32 {
        let mut buf = [0_u8; 76];
        let mut w = WireWriter::new(&mut buf);
        let _ = w.bytes(&CAMERA_CALIB_MAGIC);
        let _ = w.u8(CAMERA_CALIB_VERSION);
        let _ = w.u8(self.camera_id);
        let _ = w.u32(self.calib_seq);
        let _ = w.u16(self.width);
        let _ = w.u16(self.height);
        let _ = w.u32(self.fx_upx);
        let _ = w.u32(self.fy_upx);
        let _ = w.u32(self.cx_upx);
        let _ = w.u32(self.cy_upx);
        let _ = w.i32(self.k1_e6);
        let _ = w.i32(self.k2_e6);
        let _ = w.i32(self.p1_e6);
        let _ = w.i32(self.p2_e6);
        let _ = w.i32(self.k3_e6);
        let _ = w.i32(self.tx_um);
        let _ = w.i32(self.ty_um);
        let _ = w.i32(self.tz_um);
        let _ = w.i16(self.qx_q15);
        let _ = w.i16(self.qy_q15);
        let _ = w.i16(self.qz_q15);
        let _ = w.i16(self.qw_q15);
        let _ = w.u32(self.reproj_err_upx);
        let _ = w.u16(self.source_flags);
        let _ = w.u16(0);
        crc32c(&buf)
    }

    /// Decodes a `"CB"` v1 frame checking exact length, magic, version, reserved bytes, and
    /// trailing Castagnoli CRC-32C — WITHOUT running [`validate_calibration_frame`]. Useful for
    /// subscribers that must distinguish `CrcMismatch` from `RejectedInvalid` while echoing exact
    /// `calib_seq` and `camera_id`.
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn decode_crc_only(src: &[u8]) -> Result<Self, CalibrationError> {
        if src.len() < CAMERA_CALIB_LEN {
            return Err(CalibrationError::Truncated);
        }
        if src.len() > CAMERA_CALIB_LEN {
            return Err(CalibrationError::TrailingBytes);
        }
        if !has_magic(src, CAMERA_CALIB_MAGIC) {
            return Err(CalibrationError::BadMagic);
        }
        if rd_u8(src, 2) != Some(CAMERA_CALIB_VERSION) {
            return Err(CalibrationError::UnsupportedVersion);
        }
        if !verify_crc32c(src, 88) {
            return Err(CalibrationError::BadCrc);
        }
        if rd_u16(src, 78) != Some(0) {
            return Err(CalibrationError::InvalidHeader);
        }
        Ok(Self {
            camera_id: rd_u8(src, 3).ok_or(CalibrationError::Truncated)?,
            target_peer_id: rd_u32(src, 4).ok_or(CalibrationError::Truncated)?,
            calib_seq: rd_u32(src, 8).ok_or(CalibrationError::Truncated)?,
            width: rd_u16(src, 12).ok_or(CalibrationError::Truncated)?,
            height: rd_u16(src, 14).ok_or(CalibrationError::Truncated)?,
            fx_upx: rd_u32(src, 16).ok_or(CalibrationError::Truncated)?,
            fy_upx: rd_u32(src, 20).ok_or(CalibrationError::Truncated)?,
            cx_upx: rd_u32(src, 24).ok_or(CalibrationError::Truncated)?,
            cy_upx: rd_u32(src, 28).ok_or(CalibrationError::Truncated)?,
            k1_e6: rd_i32(src, 32).ok_or(CalibrationError::Truncated)?,
            k2_e6: rd_i32(src, 36).ok_or(CalibrationError::Truncated)?,
            p1_e6: rd_i32(src, 40).ok_or(CalibrationError::Truncated)?,
            p2_e6: rd_i32(src, 44).ok_or(CalibrationError::Truncated)?,
            k3_e6: rd_i32(src, 48).ok_or(CalibrationError::Truncated)?,
            tx_um: rd_i32(src, 52).ok_or(CalibrationError::Truncated)?,
            ty_um: rd_i32(src, 56).ok_or(CalibrationError::Truncated)?,
            tz_um: rd_i32(src, 60).ok_or(CalibrationError::Truncated)?,
            qx_q15: rd_i16(src, 64).ok_or(CalibrationError::Truncated)?,
            qy_q15: rd_i16(src, 66).ok_or(CalibrationError::Truncated)?,
            qz_q15: rd_i16(src, 68).ok_or(CalibrationError::Truncated)?,
            qw_q15: rd_i16(src, 70).ok_or(CalibrationError::Truncated)?,
            reproj_err_upx: rd_u32(src, 72).ok_or(CalibrationError::Truncated)?,
            source_flags: rd_u16(src, 76).ok_or(CalibrationError::Truncated)?,
            timestamp_us: rd_u64(src, 80).ok_or(CalibrationError::Truncated)?,
        })
    }

    /// Decodes AND validates one `"CB"` v1 [`CameraCalibrationFrame`] fail-closed.
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn decode(src: &[u8]) -> Result<Self, CalibrationError> {
        let frame = Self::decode_crc_only(src)?;
        validate_calibration_frame(&frame)?;
        Ok(frame)
    }
}

/// Acknowledgement status carried by `"CA"` v1 [`CalibrationAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum CalibrationAckStatus {
    /// Strictly newer calibration passed validation and was atomically applied.
    Applied = 1,
    /// Incoming `calib_seq <= active_seq`; active calibration preserved untouched.
    StaleIgnored = 2,
    /// Calibration failed pure-integer physical validation; active calibration preserved.
    RejectedInvalid = 3,
    /// Wire framing or Castagnoli CRC-32C check failed; active calibration preserved.
    CrcMismatch = 4,
}

impl CalibrationAckStatus {
    /// Decodes a wire discriminant into [`CalibrationAckStatus`].
    ///
    /// # Errors
    ///
    /// [`CalibrationError::InvalidStatus`].
    pub const fn from_u8(raw: u8) -> Result<Self, CalibrationError> {
        match raw {
            1 => Ok(Self::Applied),
            2 => Ok(Self::StaleIgnored),
            3 => Ok(Self::RejectedInvalid),
            4 => Ok(Self::CrcMismatch),
            _ => Err(CalibrationError::InvalidStatus),
        }
    }
}

/// Fixed 32-byte `"CA"` v1 calibration acknowledgement frame with trailing Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibrationAckFrame {
    /// Handling outcome (`Applied`, `StaleIgnored`, `RejectedInvalid`, `CrcMismatch`).
    pub status: CalibrationAckStatus,
    /// Acknowledging peer MCU `node_id` (`!= 0`).
    pub node_id: u32,
    /// Incoming frame's `calib_seq` (`0` if wire header could not be trusted).
    pub calib_seq: u32,
    /// Peer's active `calib_seq` for `camera_id` after handling (`0` if none applied yet).
    pub active_seq: u32,
    /// Canonical `content_crc32c()` of the peer's active calibration for `camera_id` (`0` if none).
    pub applied_crc32c: u32,
    /// Camera sensor index.
    pub camera_id: u8,
    /// [`CalibrationError::code`] on `RejectedInvalid` / `CrcMismatch`, else `0`.
    pub reason_code: u8,
    /// Low 32 bits of sender's `timestamp_us` echoed for round-trip latency tracking.
    pub echo_ts_lo_us: u32,
}

impl CalibrationAckFrame {
    /// Encodes this 32-byte `"CA"` v1 ACK into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`CalibrationError::InvalidHeader`] or [`CalibrationError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, CalibrationError> {
        if self.node_id == 0 {
            return Err(CalibrationError::InvalidHeader);
        }
        if dst.len() < CAMERA_CALIB_ACK_LEN {
            return Err(CalibrationError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&CAMERA_CALIB_ACK_MAGIC)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u8(CAMERA_CALIB_VERSION)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u8(self.status as u8)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.node_id)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.calib_seq)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.active_seq)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.applied_crc32c)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u8(self.camera_id)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u8(self.reason_code)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.u16(0).ok_or(CalibrationError::BufferTooSmall)?;
        w.u32(self.echo_ts_lo_us)
            .ok_or(CalibrationError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(CalibrationError::BufferTooSmall)
    }

    /// Decodes and validates an exact 32-byte `"CA"` v1 [`CalibrationAckFrame`] fail-closed.
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn decode(src: &[u8]) -> Result<Self, CalibrationError> {
        if src.len() < CAMERA_CALIB_ACK_LEN {
            return Err(CalibrationError::Truncated);
        }
        if src.len() > CAMERA_CALIB_ACK_LEN {
            return Err(CalibrationError::TrailingBytes);
        }
        if !has_magic(src, CAMERA_CALIB_ACK_MAGIC) {
            return Err(CalibrationError::BadMagic);
        }
        if rd_u8(src, 2) != Some(CAMERA_CALIB_VERSION) {
            return Err(CalibrationError::UnsupportedVersion);
        }
        if !verify_crc32c(src, 28) {
            return Err(CalibrationError::BadCrc);
        }
        let status =
            CalibrationAckStatus::from_u8(rd_u8(src, 3).ok_or(CalibrationError::Truncated)?)?;
        let node_id = rd_u32(src, 4).ok_or(CalibrationError::Truncated)?;
        let reserved = rd_u16(src, 22).ok_or(CalibrationError::Truncated)?;
        if node_id == 0 || reserved != 0 {
            return Err(CalibrationError::InvalidHeader);
        }
        Ok(Self {
            status,
            node_id,
            calib_seq: rd_u32(src, 8).ok_or(CalibrationError::Truncated)?,
            active_seq: rd_u32(src, 12).ok_or(CalibrationError::Truncated)?,
            applied_crc32c: rd_u32(src, 16).ok_or(CalibrationError::Truncated)?,
            camera_id: rd_u8(src, 20).ok_or(CalibrationError::Truncated)?,
            reason_code: rd_u8(src, 21).ok_or(CalibrationError::Truncated)?,
            echo_ts_lo_us: rd_u32(src, 24).ok_or(CalibrationError::Truncated)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_sample() -> CameraCalibrationFrame {
        CameraCalibrationFrame {
            target_peer_id: 0,
            camera_id: 0,
            calib_seq: 1,
            width: 1280,
            height: 800,
            fx_upx: 912_500_000,
            fy_upx: 911_800_000,
            cx_upx: 640_250_000,
            cy_upx: 400_125_000,
            k1_e6: -125_000,
            k2_e6: 48_000,
            p1_e6: -1_200,
            p2_e6: 900,
            k3_e6: -4_500,
            tx_um: 185_000,
            ty_um: -42_000,
            tz_um: 310_000,
            qx_q15: 0,
            qy_q15: 0,
            qz_q15: 23_170,
            qw_q15: 23_170, // 90 deg yaw, unit norm in Q15.
            reproj_err_upx: 180_000,
            source_flags: CALIB_SRC_SELF_CAL | CALIB_SRC_EXTRINSICS_VALID | CALIB_SRC_CLOCK_LOCKED,
            timestamp_us: 123_456_789,
        }
    }

    #[test]
    fn camera_calibration_frame_and_ack_round_trip_and_reject_invalid_physics_or_crc() {
        let valid = valid_sample();
        let mut wire = [0_u8; CAMERA_CALIB_LEN];
        let n = valid.encode(&mut wire).unwrap();
        assert_eq!(n, CAMERA_CALIB_LEN);
        assert_eq!(CameraCalibrationFrame::decode(&wire).unwrap(), valid);

        // Broadcast vs unicast produces identical canonical content_crc32c!
        let mut unicast = valid;
        unicast.target_peer_id = 104;
        unicast.timestamp_us = 999_999_999;
        assert_eq!(unicast.content_crc32c(), valid.content_crc32c());

        // Tampered CRC rejected.
        let mut bad_crc = wire;
        bad_crc[32] ^= 0x04;
        assert_eq!(
            CameraCalibrationFrame::decode(&bad_crc),
            Err(CalibrationError::BadCrc)
        );

        // Zero focal length rejected.
        let mut bad_fx = valid;
        bad_fx.fx_upx = 0;
        assert_eq!(
            validate_calibration_frame(&bad_fx),
            Err(CalibrationError::ZeroFocalLength)
        );
        bad_fx.encode_unvalidated(&mut wire).unwrap();
        assert_eq!(
            CameraCalibrationFrame::decode(&wire),
            Err(CalibrationError::ZeroFocalLength)
        );

        // Out-of-range principal point rejected.
        let mut bad_cx = valid;
        bad_cx.cx_upx = 1280 * 1_000_000;
        assert_eq!(
            validate_calibration_frame(&bad_cx),
            Err(CalibrationError::PrincipalPointOutOfRange)
        );

        // Zero dimensions rejected.
        let mut bad_dim = valid;
        bad_dim.height = 0;
        assert_eq!(
            validate_calibration_frame(&bad_dim),
            Err(CalibrationError::ZeroDimensions)
        );

        // Non-unit Q15 quaternion rejected (both zero and non-unit).
        let mut bad_q = valid;
        bad_q.qw_q15 = 30_000;
        assert_eq!(
            validate_calibration_frame(&bad_q),
            Err(CalibrationError::NonUnitQuaternion)
        );
        bad_q.qx_q15 = 0;
        bad_q.qy_q15 = 0;
        bad_q.qz_q15 = 0;
        bad_q.qw_q15 = 0;
        assert_eq!(
            validate_calibration_frame(&bad_q),
            Err(CalibrationError::NonUnitQuaternion)
        );

        // Undefined flags rejected.
        let mut bad_flags = valid;
        bad_flags.source_flags |= 1 << 12;
        assert_eq!(
            validate_calibration_frame(&bad_flags),
            Err(CalibrationError::InvalidFlags)
        );

        // ACK round-trip & tamper rejection.
        let ack = CalibrationAckFrame {
            status: CalibrationAckStatus::Applied,
            node_id: 102,
            calib_seq: 1,
            active_seq: 1,
            applied_crc32c: valid.content_crc32c(),
            camera_id: 0,
            reason_code: 0,
            echo_ts_lo_us: valid.timestamp_us as u32,
        };
        let mut abuf = [0_u8; CAMERA_CALIB_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf).unwrap(), CAMERA_CALIB_ACK_LEN);
        assert_eq!(CalibrationAckFrame::decode(&abuf).unwrap(), ack);
        abuf[10] ^= 0x20;
        assert_eq!(
            CalibrationAckFrame::decode(&abuf),
            Err(CalibrationError::BadCrc)
        );
    }
}
