//! Zero-alloc `#![no_std]` fixed-point sensor calibration wire codecs (`"SC"` v1, `"CA"` v1).
//!
//! Two compact little-endian wire formats protected by trailing Castagnoli CRC-32C:
//! - [`SensorCalibRecord`] (`"SC"` v1, exact 64 bytes — aligns with a single 64-byte EEPROM page
//!   or 64-byte CAN-FD frame): carries target node ID, monotonic `calib_rev`, sensor kind
//!   ([`CalibPayload::CameraIntrinsics`], [`CalibPayload::CameraExtrinsics`], or
//!   [`CalibPayload::ImuBias`]), and fixed-point Q16/Q12/Q14 coefficients.
//! - [`CalibAck`] (`"CA"` v1, 24 bytes): idempotent apply/refusal reply echoing active revision
//!   and failure reason without exposing partial state.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::crc::crc32c;

/// Wire magic bytes for [`SensorCalibRecord`].
pub const SENSOR_CALIB_MAGIC: [u8; 2] = *b"SC";
/// Wire format version for [`SensorCalibRecord`].
pub const SENSOR_CALIB_VERSION: u8 = 1;
/// Exact encoded byte length of [`SensorCalibRecord`] (20 B header + 40 B body + 4 B CRC-32C).
pub const SENSOR_CALIB_LEN: usize = 64;

/// Wire magic bytes for [`CalibAck`].
pub const CALIB_ACK_MAGIC: [u8; 2] = *b"CA";
/// Wire format version for [`CalibAck`].
pub const CALIB_ACK_VERSION: u8 = 1;
/// Exact encoded byte length of [`CalibAck`] (20 B body + 4 B CRC-32C).
pub const CALIB_ACK_LEN: usize = 24;

/// Q14 unity constant (`1.0` = `16_384`) for extrinsics quaternions and IMU scale factors.
pub const CALIB_Q14_ONE: u16 = 16_384;
/// Minimum allowed Q14 IMU scale factor (`0.75 * 16_384`).
pub const CALIB_IMU_SCALE_MIN_Q14: u16 = 12_288;
/// Maximum allowed Q14 IMU scale factor (`1.25 * 16_384`).
pub const CALIB_IMU_SCALE_MAX_Q14: u16 = 20_480;
/// Maximum allowed accelerometer bias magnitude (`±4.0 g` in millig).
pub const CALIB_ACCEL_BIAS_MAX_MG: i16 = 4_000;
/// Maximum allowed gyroscope bias magnitude (`±500 deg/s` in millideg/s).
pub const CALIB_GYRO_BIAS_MAX_MDPS: i32 = 500_000;
/// Unit quaternion squared-norm target (`16_384^2`).
const QUAT_NORM_SQ_TARGET: i64 = (CALIB_Q14_ONE as i64) * (CALIB_Q14_ONE as i64);
/// Unit quaternion squared-norm tolerance (~0.75% of `16_384^2`).
const QUAT_NORM_SQ_TOL: i64 = 2_000_000;

/// Sentinel `sensor_kind` byte in [`CalibAck`] when decode failed before kind was trusted.
pub const CALIB_KIND_UNKNOWN: u8 = 0xFF;

/// Calibration flag: factory-provisioned calibration.
pub const CALIB_FLAG_FACTORY: u16 = 1 << 0;
/// Calibration flag: field-updated calibration.
pub const CALIB_FLAG_FIELD: u16 = 1 << 1;
/// Calibration flag: explicitly permit applying a lower `calib_rev` (rollback).
pub const CALIB_FLAG_FORCE_APPLY: u16 = 1 << 2;
/// Calibration flag: associated timestamp/context was `ClockSync`-locked.
pub const CALIB_FLAG_CLOCK_LOCKED: u16 = 1 << 3;
/// Mask of all defined `CALIB_FLAG_*` bits.
pub const CALIB_FLAGS_MASK: u16 =
    CALIB_FLAG_FACTORY | CALIB_FLAG_FIELD | CALIB_FLAG_FORCE_APPLY | CALIB_FLAG_CLOCK_LOCKED;

/// Sensor calibration payload family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum CalibSensorKind {
    /// Pinhole camera intrinsics (Q16 focal length, principal point, 5-term distortion).
    CameraIntrinsics = 0,
    /// Camera-to-chassis rigid transform (Q12 mm translation + Q14 unit quaternion).
    CameraExtrinsics = 1,
    /// Inertial sensor accelerometer/gyroscope biases and Q14 axis scale factors.
    ImuBias = 2,
}

impl CalibSensorKind {
    /// Converts a raw wire kind byte into [`CalibSensorKind`].
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::CameraIntrinsics),
            1 => Some(Self::CameraExtrinsics),
            2 => Some(Self::ImuBias),
            _ => None,
        }
    }

    /// Stable wire byte value (`0..=2`).
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Apply/refusal status code carried by [`CalibAck`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum CalibAckStatus {
    /// New calibration revision was validated and atomically applied.
    Applied = 0,
    /// Idempotent reply: incoming `calib_rev` matched the already-active revision.
    AlreadyCurrent = 1,
    /// Packet failed magic, length, version, or Castagnoli CRC-32C check; active calib preserved.
    RejectedCrc = 2,
    /// Semantic or numerical bounds check failed; active calib preserved.
    RejectedBounds = 3,
    /// `calib_rev < active_rev` without `CALIB_FLAG_FORCE_APPLY`; active calib preserved.
    RejectedDowngrade = 4,
    /// `target_node_id` did not match this device's node ID.
    RejectedWrongNode = 5,
    /// Receiver has no free calibration slot for `(sensor_kind, sensor_index)`.
    RejectedSlotFull = 6,
}

impl CalibAckStatus {
    /// Converts a raw wire status byte into [`CalibAckStatus`].
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::Applied),
            1 => Some(Self::AlreadyCurrent),
            2 => Some(Self::RejectedCrc),
            3 => Some(Self::RejectedBounds),
            4 => Some(Self::RejectedDowngrade),
            5 => Some(Self::RejectedWrongNode),
            6 => Some(Self::RejectedSlotFull),
            _ => None,
        }
    }

    /// Stable wire byte value (`0..=6`).
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Returns `true` when the device holds the requested revision (`Applied` or `AlreadyCurrent`).
    #[must_use]
    pub const fn is_ok(self) -> bool {
        matches!(self, Self::Applied | Self::AlreadyCurrent)
    }
}

/// Errors produced when validating, encoding, or decoding calibration frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CalibError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `"SC"` or `"CA"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Unknown kind/status, reserved non-zero byte, or unknown flags.
    InvalidHeader,
    /// Fixed-point coefficient failed physical/numerical bounds check.
    InvalidBounds,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
}

/// Fixed-point pinhole camera intrinsics (40 bytes LE).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraIntrinsicsCalib {
    /// Focal length X in Q16 pixels (`> 0`).
    pub fx_q16: u32,
    /// Focal length Y in Q16 pixels (`> 0`).
    pub fy_q16: u32,
    /// Principal point X in Q16 pixels.
    pub cx_q16: u32,
    /// Principal point Y in Q16 pixels.
    pub cy_q16: u32,
    /// Distortion coefficients `[k1, k2, p1, p2, k3]` in Q16 fixed-point.
    pub dist_q16: [i32; 5],
    /// Calibrated image width in pixels (`> 0`).
    pub frame_w: u16,
    /// Calibrated image height in pixels (`> 0`).
    pub frame_h: u16,
}

/// Fixed-point rigid camera-to-chassis extrinsics (40 bytes LE incl. zero padding).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraExtrinsicsCalib {
    /// Translation `[tx, ty, tz]` in Q12 millimeters.
    pub translation_q12_mm: [i32; 3],
    /// Unit quaternion `[w, x, y, z]` in Q14 fixed-point (`16_384 = 1.0`).
    pub quat_q14: [i16; 4],
    /// Calibration RMS reprojection error in milli-pixels.
    pub reproj_rms_mpix: u16,
}

/// Fixed-point inertial sensor bias and scale calibration (40 bytes LE incl. zero padding).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImuBiasCalib {
    /// Accelerometer zero-g bias `[x, y, z]` in millig (`±4_000 mg`).
    pub accel_bias_mg: [i16; 3],
    /// Gyroscope zero-rate bias `[x, y, z]` in millideg/s (`±500_000 mdps`).
    pub gyro_bias_mdps: [i32; 3],
    /// Per-axis accelerometer Q14 scale factors (`[12_288..=20_480]`, unity = `16_384`).
    pub accel_scale_q14: [u16; 3],
    /// Reference calibration temperature in centidegrees C (`-4_000..=12_500`).
    pub temp_ref_cdeg: i16,
}

/// Typed calibration payload carried inside [`SensorCalibRecord`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CalibPayload {
    /// Pinhole camera intrinsics.
    CameraIntrinsics(CameraIntrinsicsCalib),
    /// Camera-to-chassis extrinsics.
    CameraExtrinsics(CameraExtrinsicsCalib),
    /// Inertial sensor biases and scale factors.
    ImuBias(ImuBiasCalib),
}

impl CalibPayload {
    /// Returns the matching [`CalibSensorKind`].
    #[must_use]
    pub const fn kind(&self) -> CalibSensorKind {
        match self {
            Self::CameraIntrinsics(_) => CalibSensorKind::CameraIntrinsics,
            Self::CameraExtrinsics(_) => CalibSensorKind::CameraExtrinsics,
            Self::ImuBias(_) => CalibSensorKind::ImuBias,
        }
    }

    /// Validates all physical and numerical fixed-point bounds (zero float, zero division).
    ///
    /// # Errors
    ///
    /// [`CalibError::InvalidBounds`].
    pub const fn validate(&self) -> Result<(), CalibError> {
        match self {
            Self::CameraIntrinsics(c) => {
                if c.fx_q16 == 0 || c.fy_q16 == 0 || c.frame_w == 0 || c.frame_h == 0 {
                    return Err(CalibError::InvalidBounds);
                }
                let max_cx = (c.frame_w as u32) << 16;
                let max_cy = (c.frame_h as u32) << 16;
                if c.cx_q16 > max_cx || c.cy_q16 > max_cy {
                    return Err(CalibError::InvalidBounds);
                }
                Ok(())
            }
            Self::CameraExtrinsics(e) => {
                let q0 = e.quat_q14[0] as i64;
                let q1 = e.quat_q14[1] as i64;
                let q2 = e.quat_q14[2] as i64;
                let q3 = e.quat_q14[3] as i64;
                let norm_sq = q0 * q0 + q1 * q1 + q2 * q2 + q3 * q3;
                let diff = if norm_sq >= QUAT_NORM_SQ_TARGET {
                    norm_sq - QUAT_NORM_SQ_TARGET
                } else {
                    QUAT_NORM_SQ_TARGET - norm_sq
                };
                if diff > QUAT_NORM_SQ_TOL {
                    return Err(CalibError::InvalidBounds);
                }
                Ok(())
            }
            Self::ImuBias(b) => {
                let mut i = 0;
                while i < 3 {
                    if b.accel_bias_mg[i] < -CALIB_ACCEL_BIAS_MAX_MG
                        || b.accel_bias_mg[i] > CALIB_ACCEL_BIAS_MAX_MG
                        || b.gyro_bias_mdps[i] < -CALIB_GYRO_BIAS_MAX_MDPS
                        || b.gyro_bias_mdps[i] > CALIB_GYRO_BIAS_MAX_MDPS
                        || b.accel_scale_q14[i] < CALIB_IMU_SCALE_MIN_Q14
                        || b.accel_scale_q14[i] > CALIB_IMU_SCALE_MAX_Q14
                    {
                        return Err(CalibError::InvalidBounds);
                    }
                    i += 1;
                }
                if b.temp_ref_cdeg < -4_000 || b.temp_ref_cdeg > 12_500 {
                    return Err(CalibError::InvalidBounds);
                }
                Ok(())
            }
        }
    }
}

#[inline]
fn put_u16(dst: &mut [u8], off: usize, v: u16) {
    dst[off..off + 2].copy_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_i16(dst: &mut [u8], off: usize, v: i16) {
    dst[off..off + 2].copy_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_u32(dst: &mut [u8], off: usize, v: u32) {
    dst[off..off + 4].copy_from_slice(&v.to_le_bytes());
}
#[inline]
fn put_i32(dst: &mut [u8], off: usize, v: i32) {
    dst[off..off + 4].copy_from_slice(&v.to_le_bytes());
}
#[inline]
fn get_u16(src: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([src[off], src[off + 1]])
}
#[inline]
fn get_i16(src: &[u8], off: usize) -> i16 {
    i16::from_le_bytes([src[off], src[off + 1]])
}
#[inline]
fn get_u32(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}
#[inline]
fn get_i32(src: &[u8], off: usize) -> i32 {
    i32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}

/// Exact 64-byte fixed-point sensor calibration record (`"SC"` v1, LE + trailing CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorCalibRecord {
    /// Target device logical node ID.
    pub target_node_id: u16,
    /// Logical sensor slot on the target device (e.g. camera index `0`/`1`, IMU `0`).
    pub sensor_index: u16,
    /// Monotonic calibration revision (`>= 1`).
    pub calib_rev: u32,
    /// Push sequence number echoed in [`CalibAck`] (`>= 1`).
    pub seq: u32,
    /// Calibration flags (`CALIB_FLAG_*`).
    pub flags: u16,
    /// Typed fixed-point calibration coefficients.
    pub payload: CalibPayload,
}

impl SensorCalibRecord {
    /// Validates header invariants and payload fixed-point bounds.
    ///
    /// # Errors
    ///
    /// [`CalibError::InvalidHeader`] or [`CalibError::InvalidBounds`].
    pub const fn validate(&self) -> Result<(), CalibError> {
        if self.calib_rev == 0 || self.seq == 0 || (self.flags & !CALIB_FLAGS_MASK) != 0 {
            return Err(CalibError::InvalidHeader);
        }
        self.payload.validate()
    }

    /// Encodes into `dst` (requires `dst.len() >= SENSOR_CALIB_LEN` = 64 B) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`CalibError::BufferTooSmall`], [`CalibError::InvalidHeader`], or [`CalibError::InvalidBounds`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, CalibError> {
        self.validate()?;
        if dst.len() < SENSOR_CALIB_LEN {
            return Err(CalibError::BufferTooSmall);
        }
        dst[..SENSOR_CALIB_LEN].fill(0);
        dst[0..2].copy_from_slice(&SENSOR_CALIB_MAGIC);
        dst[2] = SENSOR_CALIB_VERSION;
        dst[3] = self.payload.kind().as_u8();
        put_u16(dst, 4, self.target_node_id);
        put_u16(dst, 6, self.sensor_index);
        put_u32(dst, 8, self.calib_rev);
        put_u32(dst, 12, self.seq);
        put_u16(dst, 16, self.flags);
        put_u16(dst, 18, 0);
        match self.payload {
            CalibPayload::CameraIntrinsics(c) => {
                put_u32(dst, 20, c.fx_q16);
                put_u32(dst, 24, c.fy_q16);
                put_u32(dst, 28, c.cx_q16);
                put_u32(dst, 32, c.cy_q16);
                for i in 0..5 {
                    put_i32(dst, 36 + i * 4, c.dist_q16[i]);
                }
                put_u16(dst, 56, c.frame_w);
                put_u16(dst, 58, c.frame_h);
            }
            CalibPayload::CameraExtrinsics(e) => {
                for i in 0..3 {
                    put_i32(dst, 20 + i * 4, e.translation_q12_mm[i]);
                }
                for i in 0..4 {
                    put_i16(dst, 32 + i * 2, e.quat_q14[i]);
                }
                put_u16(dst, 40, e.reproj_rms_mpix);
            }
            CalibPayload::ImuBias(b) => {
                for i in 0..3 {
                    put_i16(dst, 20 + i * 2, b.accel_bias_mg[i]);
                }
                for i in 0..3 {
                    put_i32(dst, 26 + i * 4, b.gyro_bias_mdps[i]);
                }
                for i in 0..3 {
                    put_u16(dst, 38 + i * 2, b.accel_scale_q14[i]);
                }
                put_i16(dst, 44, b.temp_ref_cdeg);
            }
        }
        let crc = crc32c(&dst[..60]);
        put_u32(dst, 60, crc);
        Ok(SENSOR_CALIB_LEN)
    }

    /// Decodes and validates a 64-byte [`SensorCalibRecord`], verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`CalibError`].
    pub fn decode(src: &[u8]) -> Result<Self, CalibError> {
        if src.len() < SENSOR_CALIB_LEN {
            return Err(CalibError::Truncated);
        }
        if src.len() > SENSOR_CALIB_LEN {
            return Err(CalibError::TrailingBytes);
        }
        if src[0..2] != SENSOR_CALIB_MAGIC {
            return Err(CalibError::BadMagic);
        }
        if src[2] != SENSOR_CALIB_VERSION {
            return Err(CalibError::UnsupportedVersion);
        }
        if crc32c(&src[..60]) != get_u32(src, 60) {
            return Err(CalibError::BadCrc);
        }
        let kind = CalibSensorKind::from_u8(src[3]).ok_or(CalibError::InvalidHeader)?;
        if get_u16(src, 18) != 0 {
            return Err(CalibError::InvalidHeader);
        }
        let payload = match kind {
            CalibSensorKind::CameraIntrinsics => {
                CalibPayload::CameraIntrinsics(CameraIntrinsicsCalib {
                    fx_q16: get_u32(src, 20),
                    fy_q16: get_u32(src, 24),
                    cx_q16: get_u32(src, 28),
                    cy_q16: get_u32(src, 32),
                    dist_q16: [
                        get_i32(src, 36),
                        get_i32(src, 40),
                        get_i32(src, 44),
                        get_i32(src, 48),
                        get_i32(src, 52),
                    ],
                    frame_w: get_u16(src, 56),
                    frame_h: get_u16(src, 58),
                })
            }
            CalibSensorKind::CameraExtrinsics => {
                if src[42..60].iter().any(|&b| b != 0) {
                    return Err(CalibError::InvalidHeader);
                }
                CalibPayload::CameraExtrinsics(CameraExtrinsicsCalib {
                    translation_q12_mm: [get_i32(src, 20), get_i32(src, 24), get_i32(src, 28)],
                    quat_q14: [
                        get_i16(src, 32),
                        get_i16(src, 34),
                        get_i16(src, 36),
                        get_i16(src, 38),
                    ],
                    reproj_rms_mpix: get_u16(src, 40),
                })
            }
            CalibSensorKind::ImuBias => {
                if src[46..60].iter().any(|&b| b != 0) {
                    return Err(CalibError::InvalidHeader);
                }
                CalibPayload::ImuBias(ImuBiasCalib {
                    accel_bias_mg: [get_i16(src, 20), get_i16(src, 22), get_i16(src, 24)],
                    gyro_bias_mdps: [get_i32(src, 26), get_i32(src, 30), get_i32(src, 34)],
                    accel_scale_q14: [get_u16(src, 38), get_u16(src, 40), get_u16(src, 42)],
                    temp_ref_cdeg: get_i16(src, 44),
                })
            }
        };
        let rec = Self {
            target_node_id: get_u16(src, 4),
            sensor_index: get_u16(src, 6),
            calib_rev: get_u32(src, 8),
            seq: get_u32(src, 12),
            flags: get_u16(src, 16),
            payload,
        };
        rec.validate()?;
        Ok(rec)
    }
}

/// Idempotent 24-byte apply/refusal reply for [`SensorCalibRecord`] (`"CA"` v1, LE + CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibAck {
    /// Device logical node ID emitting this ACK.
    pub node_id: u16,
    /// Sensor index addressed by the calibration packet (or `0` on unparseable CRC packet).
    pub sensor_index: u16,
    /// Sensor kind byte (`0..=2` or [`CALIB_KIND_UNKNOWN`] on unparseable CRC packet).
    pub sensor_kind: u8,
    /// Apply or refusal outcome.
    pub status: CalibAckStatus,
    /// Flags (`0` or `CALIB_FLAG_CLOCK_LOCKED`).
    pub flags: u16,
    /// Active live calibration revision currently held on the device (`0` if uncalibrated).
    pub active_rev: u32,
    /// Sequence number echoed from the record (`0` if packet failed CRC).
    pub acked_seq: u32,
}

impl CalibAck {
    /// Validates ACK invariants.
    ///
    /// # Errors
    ///
    /// [`CalibError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), CalibError> {
        let kind_ok = CalibSensorKind::from_u8(self.sensor_kind).is_some()
            || self.sensor_kind == CALIB_KIND_UNKNOWN;
        if !kind_ok || (self.flags & !CALIB_FLAGS_MASK) != 0 {
            return Err(CalibError::InvalidHeader);
        }
        Ok(())
    }

    /// Encodes into `dst` (requires `dst.len() >= CALIB_ACK_LEN` = 24 B) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`CalibError::BufferTooSmall`] or [`CalibError::InvalidHeader`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, CalibError> {
        self.validate()?;
        if dst.len() < CALIB_ACK_LEN {
            return Err(CalibError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&CALIB_ACK_MAGIC);
        dst[2] = CALIB_ACK_VERSION;
        dst[3] = self.status.as_u8();
        put_u16(dst, 4, self.node_id);
        put_u16(dst, 6, self.sensor_index);
        dst[8] = self.sensor_kind;
        dst[9] = 0;
        put_u16(dst, 10, self.flags);
        put_u32(dst, 12, self.active_rev);
        put_u32(dst, 16, self.acked_seq);
        let crc = crc32c(&dst[..20]);
        put_u32(dst, 20, crc);
        Ok(CALIB_ACK_LEN)
    }

    /// Decodes and validates a 24-byte [`CalibAck`], verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`CalibError`].
    pub fn decode(src: &[u8]) -> Result<Self, CalibError> {
        if src.len() < CALIB_ACK_LEN {
            return Err(CalibError::Truncated);
        }
        if src.len() > CALIB_ACK_LEN {
            return Err(CalibError::TrailingBytes);
        }
        if src[0..2] != CALIB_ACK_MAGIC {
            return Err(CalibError::BadMagic);
        }
        if src[2] != CALIB_ACK_VERSION {
            return Err(CalibError::UnsupportedVersion);
        }
        if src[9] != 0 {
            return Err(CalibError::InvalidHeader);
        }
        if crc32c(&src[..20]) != get_u32(src, 20) {
            return Err(CalibError::BadCrc);
        }
        let status = CalibAckStatus::from_u8(src[3]).ok_or(CalibError::InvalidHeader)?;
        let ack = Self {
            node_id: get_u16(src, 4),
            sensor_index: get_u16(src, 6),
            sensor_kind: src[8],
            status,
            flags: get_u16(src, 10),
            active_rev: get_u32(src, 12),
            acked_seq: get_u32(src, 16),
        };
        ack.validate()?;
        Ok(ack)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sensor_calib_all_three_payloads_roundtrip_and_reject_tamper_or_bad_bounds() {
        let intrinsics = SensorCalibRecord {
            target_node_id: 2,
            sensor_index: 0,
            calib_rev: 3,
            seq: 10,
            flags: CALIB_FLAG_FIELD | CALIB_FLAG_CLOCK_LOCKED,
            payload: CalibPayload::CameraIntrinsics(CameraIntrinsicsCalib {
                fx_q16: 520 << 16,
                fy_q16: 521 << 16,
                cx_q16: 320 << 16,
                cy_q16: 240 << 16,
                dist_q16: [-12_000, 3_400, 110, -90, 500],
                frame_w: 640,
                frame_h: 480,
            }),
        };
        let extrinsics = SensorCalibRecord {
            target_node_id: 3,
            sensor_index: 1,
            calib_rev: 2,
            seq: 11,
            flags: CALIB_FLAG_FACTORY,
            payload: CalibPayload::CameraExtrinsics(CameraExtrinsicsCalib {
                translation_q12_mm: [240 << 12, -110 << 12, 350 << 12],
                quat_q14: [CALIB_Q14_ONE as i16, 0, 0, 0],
                reproj_rms_mpix: 185,
            }),
        };
        let imu = SensorCalibRecord {
            target_node_id: 4,
            sensor_index: 0,
            calib_rev: 5,
            seq: 12,
            flags: CALIB_FLAG_FIELD,
            payload: CalibPayload::ImuBias(ImuBiasCalib {
                accel_bias_mg: [18, -22, 9],
                gyro_bias_mdps: [420, -310, 180],
                accel_scale_q14: [CALIB_Q14_ONE, CALIB_Q14_ONE + 12, CALIB_Q14_ONE - 8],
                temp_ref_cdeg: 2_850,
            }),
        };

        let mut buf = [0_u8; SENSOR_CALIB_LEN + 4];
        for rec in [intrinsics, extrinsics, imu] {
            let n = rec.encode(&mut buf).unwrap();
            assert_eq!(n, SENSOR_CALIB_LEN);
            assert_eq!(SensorCalibRecord::decode(&buf[..n]), Ok(rec));
            let mut bad = buf;
            bad[25] ^= 0x08;
            assert_eq!(
                SensorCalibRecord::decode(&bad[..n]),
                Err(CalibError::BadCrc)
            );
        }

        // Bad bounds fail-closed.
        let mut bad_intr = intrinsics;
        bad_intr.payload = CalibPayload::CameraIntrinsics(CameraIntrinsicsCalib {
            fx_q16: 0,
            fy_q16: 500 << 16,
            cx_q16: 320 << 16,
            cy_q16: 240 << 16,
            dist_q16: [0; 5],
            frame_w: 640,
            frame_h: 480,
        });
        assert_eq!(bad_intr.encode(&mut buf), Err(CalibError::InvalidBounds));

        let mut bad_quat = extrinsics;
        bad_quat.payload = CalibPayload::CameraExtrinsics(CameraExtrinsicsCalib {
            translation_q12_mm: [0; 3],
            quat_q14: [1000, 0, 0, 0], // non-unit
            reproj_rms_mpix: 50,
        });
        assert_eq!(bad_quat.encode(&mut buf), Err(CalibError::InvalidBounds));

        let mut bad_imu = imu;
        bad_imu.payload = CalibPayload::ImuBias(ImuBiasCalib {
            accel_bias_mg: [5_000, 0, 0],
            gyro_bias_mdps: [0; 3],
            accel_scale_q14: [CALIB_Q14_ONE; 3],
            temp_ref_cdeg: 2_500,
        });
        assert_eq!(bad_imu.encode(&mut buf), Err(CalibError::InvalidBounds));
    }

    #[test]
    fn calib_ack_roundtrip_and_fail_closed() {
        let ack = CalibAck {
            node_id: 2,
            sensor_index: 0,
            sensor_kind: CalibSensorKind::CameraIntrinsics.as_u8(),
            status: CalibAckStatus::Applied,
            flags: CALIB_FLAG_CLOCK_LOCKED,
            active_rev: 3,
            acked_seq: 10,
        };
        let mut buf = [0_u8; CALIB_ACK_LEN + 2];
        let n = ack.encode(&mut buf).unwrap();
        assert_eq!(n, CALIB_ACK_LEN);
        assert_eq!(CalibAck::decode(&buf[..n]), Ok(ack));
        assert!(ack.status.is_ok());

        let mut bad = buf;
        bad[14] ^= 0x10;
        assert_eq!(CalibAck::decode(&bad[..n]), Err(CalibError::BadCrc));
        assert_eq!(CalibAck::decode(&buf[..n - 1]), Err(CalibError::Truncated));
        assert_eq!(
            CalibAck::decode(&buf[..n + 1]),
            Err(CalibError::TrailingBytes)
        );
    }
}
