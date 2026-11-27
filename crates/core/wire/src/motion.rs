//! Zero-alloc `#![no_std]` fixed-point motion wire codecs (`"IM"` v1, `"TW"` v1).
//!
//! Two compact little-endian wire formats protected by trailing Castagnoli CRC-32C:
//! - [`ImuOdometryFrame`] (`"IM"` v1, 50 bytes): `ClockSync`-aligned inertial acceleration,
//!   angular velocity, fused attitude, and sensor temperature.
//! - [`DriveTwistCommand`] (`"TW"` v1, 32 bytes): prioritized, TTL-bounded planar velocity
//!   command (`vx_mm_s`, `vy_mm_s`, `omega_cdeg_s`) for multi-source drive arbitration.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::crc::crc32c;

/// Wire magic bytes for [`ImuOdometryFrame`].
pub const IMU_ODOM_MAGIC: [u8; 2] = *b"IM";
/// Wire format version for [`ImuOdometryFrame`].
pub const IMU_ODOM_VERSION: u8 = 1;
/// Exact encoded byte length of [`ImuOdometryFrame`] (46 B body + 4 B CRC-32C).
pub const IMU_ODOM_LEN: usize = 50;

/// Wire magic bytes for [`DriveTwistCommand`].
pub const DRIVE_TWIST_MAGIC: [u8; 2] = *b"TW";
/// Wire format version for [`DriveTwistCommand`].
pub const DRIVE_TWIST_VERSION: u8 = 1;
/// Exact encoded byte length of [`DriveTwistCommand`] (28 B body + 4 B CRC-32C).
pub const DRIVE_TWIST_LEN: usize = 32;

/// Maximum valid attitude angle magnitude in centidegrees (`±180.00 deg`).
pub const MOTION_MAX_ANGLE_CDEG: i16 = 18_000;

/// Status flag: overall IMU sample is valid.
pub const IMU_FLAG_VALID: u16 = 1 << 0;
/// Status flag: `capture_ts_us` is `ClockSync`-locked.
pub const IMU_FLAG_CLOCK_LOCKED: u16 = 1 << 1;
/// Status flag: accelerometer axes (`accel_mg`) are valid.
pub const IMU_FLAG_ACCEL_VALID: u16 = 1 << 2;
/// Status flag: gyroscope axes (`gyro_mdps`) are valid.
pub const IMU_FLAG_GYRO_VALID: u16 = 1 << 3;
/// Status flag: attitude angles (`roll/pitch/yaw_cdeg`) are valid.
pub const IMU_FLAG_ATTITUDE_VALID: u16 = 1 << 4;
/// Status flag: die temperature (`temp_cdeg`) is valid.
pub const IMU_FLAG_TEMP_VALID: u16 = 1 << 5;
/// Status flag: sensor bias calibration is active.
pub const IMU_FLAG_CALIBRATED: u16 = 1 << 6;
/// Mask of all defined `IMU_FLAG_*` bits.
pub const IMU_FLAGS_MASK: u16 = IMU_FLAG_VALID
    | IMU_FLAG_CLOCK_LOCKED
    | IMU_FLAG_ACCEL_VALID
    | IMU_FLAG_GYRO_VALID
    | IMU_FLAG_ATTITUDE_VALID
    | IMU_FLAG_TEMP_VALID
    | IMU_FLAG_CALIBRATED;

/// Command flag: command is actively driving the chassis.
pub const TWIST_FLAG_ACTIVE: u16 = 1 << 0;
/// Command flag: request active braking / hold zero velocity.
pub const TWIST_FLAG_BRAKE: u16 = 1 << 1;
/// Command flag: `ts_us` is `ClockSync`-locked.
pub const TWIST_FLAG_CLOCK_LOCKED: u16 = 1 << 2;
/// Mask of all defined `TWIST_FLAG_*` bits.
pub const TWIST_FLAGS_MASK: u16 = TWIST_FLAG_ACTIVE | TWIST_FLAG_BRAKE | TWIST_FLAG_CLOCK_LOCKED;

/// Errors produced when validating, encoding, or decoding motion frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MotionError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than the fixed frame length.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `"IM"` or `"TW"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Semantic field constraint failed (seq == 0, ttl == 0, unknown flags, angle out of range).
    InvalidField,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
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
fn put_u64(dst: &mut [u8], off: usize, v: u64) {
    dst[off..off + 8].copy_from_slice(&v.to_le_bytes());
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
#[inline]
fn get_u64(src: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        src[off],
        src[off + 1],
        src[off + 2],
        src[off + 3],
        src[off + 4],
        src[off + 5],
        src[off + 6],
        src[off + 7],
    ])
}

#[inline]
const fn angle_ok(v: i16) -> bool {
    v >= -MOTION_MAX_ANGLE_CDEG && v <= MOTION_MAX_ANGLE_CDEG
}

/// Fixed-point 6-DOF IMU & attitude odometry sample (`"IM"` v1, 50 bytes LE + CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImuOdometryFrame {
    /// Monotonic sample sequence number (`>= 1`).
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Logical IMU sensor identifier.
    pub sensor_id: u16,
    /// Linear acceleration in millig (`[x, y, z]`).
    pub accel_mg: [i16; 3],
    /// Angular rate in millidegrees per second (`[x, y, z]`).
    pub gyro_mdps: [i32; 3],
    /// Roll angle in centidegrees (`-18_000..=18_000`).
    pub roll_cdeg: i16,
    /// Pitch angle in centidegrees (`-18_000..=18_000`).
    pub pitch_cdeg: i16,
    /// Yaw angle in centidegrees (`-18_000..=18_000`).
    pub yaw_cdeg: i16,
    /// Sensor temperature in centidegrees Celsius.
    pub temp_cdeg: i16,
    /// Status flag bitmask (`IMU_FLAG_*`).
    pub flags: u16,
}

impl ImuOdometryFrame {
    /// Returns `true` when `IMU_FLAG_VALID` is set.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        (self.flags & IMU_FLAG_VALID) != 0
    }

    /// Validates all semantic invariants of this IMU frame.
    ///
    /// # Errors
    ///
    /// [`MotionError::InvalidField`] if `seq == 0`, unknown flag bits are set, or any attitude
    /// angle exceeds `±18_000 cdeg`.
    pub const fn validate(&self) -> Result<(), MotionError> {
        if self.seq == 0
            || (self.flags & !IMU_FLAGS_MASK) != 0
            || !angle_ok(self.roll_cdeg)
            || !angle_ok(self.pitch_cdeg)
            || !angle_ok(self.yaw_cdeg)
        {
            return Err(MotionError::InvalidField);
        }
        Ok(())
    }

    /// Encodes the frame into `dst` (requires `dst.len() >= IMU_ODOM_LEN`) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MotionError::BufferTooSmall`] or [`MotionError::InvalidField`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, MotionError> {
        self.validate()?;
        if dst.len() < IMU_ODOM_LEN {
            return Err(MotionError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&IMU_ODOM_MAGIC);
        dst[2] = IMU_ODOM_VERSION;
        dst[3] = 0;
        put_u16(dst, 4, self.sensor_id);
        put_u16(dst, 6, self.flags);
        put_u32(dst, 8, self.seq);
        put_u64(dst, 12, self.capture_ts_us);
        put_i16(dst, 20, self.accel_mg[0]);
        put_i16(dst, 22, self.accel_mg[1]);
        put_i16(dst, 24, self.accel_mg[2]);
        put_i32(dst, 26, self.gyro_mdps[0]);
        put_i32(dst, 30, self.gyro_mdps[1]);
        put_i32(dst, 34, self.gyro_mdps[2]);
        put_i16(dst, 38, self.roll_cdeg);
        put_i16(dst, 40, self.pitch_cdeg);
        put_i16(dst, 42, self.yaw_cdeg);
        put_i16(dst, 44, self.temp_cdeg);
        let crc = crc32c(&dst[..46]);
        put_u32(dst, 46, crc);
        Ok(IMU_ODOM_LEN)
    }

    /// Decodes and validates an [`ImuOdometryFrame`] from `src`, verifying trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MotionError`].
    pub fn decode(src: &[u8]) -> Result<Self, MotionError> {
        if src.len() < IMU_ODOM_LEN {
            return Err(MotionError::Truncated);
        }
        if src.len() > IMU_ODOM_LEN {
            return Err(MotionError::TrailingBytes);
        }
        if src[0..2] != IMU_ODOM_MAGIC {
            return Err(MotionError::BadMagic);
        }
        if src[2] != IMU_ODOM_VERSION {
            return Err(MotionError::UnsupportedVersion);
        }
        if src[3] != 0 {
            return Err(MotionError::InvalidField);
        }
        if crc32c(&src[..46]) != get_u32(src, 46) {
            return Err(MotionError::BadCrc);
        }
        let frame = Self {
            seq: get_u32(src, 8),
            capture_ts_us: get_u64(src, 12),
            sensor_id: get_u16(src, 4),
            accel_mg: [get_i16(src, 20), get_i16(src, 22), get_i16(src, 24)],
            gyro_mdps: [get_i32(src, 26), get_i32(src, 30), get_i32(src, 34)],
            roll_cdeg: get_i16(src, 38),
            pitch_cdeg: get_i16(src, 40),
            yaw_cdeg: get_i16(src, 42),
            temp_cdeg: get_i16(src, 44),
            flags: get_u16(src, 6),
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Prioritized, TTL-bounded planar drive velocity command (`"TW"` v1, 32 bytes LE + CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriveTwistCommand {
    /// Monotonic command sequence number (`>= 1`).
    pub seq: u32,
    /// `ClockSync`-aligned command issue timestamp in microseconds.
    pub ts_us: u64,
    /// Logical command source identifier (e.g. autonomous planner vs teleop).
    pub source_id: u8,
    /// Arbitration priority (higher value preempts lower value while unexpired).
    pub priority: u8,
    /// Command time-to-live in milliseconds (`>= 1`).
    pub ttl_ms: u16,
    /// Forward/backward linear velocity command in mm/s.
    pub vx_mm_s: i16,
    /// Lateral linear velocity command in mm/s.
    pub vy_mm_s: i16,
    /// Yaw angular velocity command in centidegrees/s.
    pub omega_cdeg_s: i16,
    /// Command flag bitmask (`TWIST_FLAG_*`).
    pub flags: u16,
}

impl DriveTwistCommand {
    /// Returns a zeroed stop/brake command template for a given source and priority.
    #[must_use]
    pub const fn stop(seq: u32, ts_us: u64, source_id: u8, priority: u8, ttl_ms: u16) -> Self {
        Self {
            seq,
            ts_us,
            source_id,
            priority,
            ttl_ms,
            vx_mm_s: 0,
            vy_mm_s: 0,
            omega_cdeg_s: 0,
            flags: TWIST_FLAG_BRAKE,
        }
    }

    /// Returns `true` if `TWIST_FLAG_BRAKE` is set.
    #[must_use]
    pub const fn is_brake(&self) -> bool {
        (self.flags & TWIST_FLAG_BRAKE) != 0
    }

    /// Returns `ttl_ms` converted to microseconds (`u64::from(ttl_ms) * 1_000`).
    #[must_use]
    pub const fn ttl_us(&self) -> u64 {
        (self.ttl_ms as u64) * 1_000
    }

    /// Validates all semantic invariants of this drive command.
    ///
    /// # Errors
    ///
    /// [`MotionError::InvalidField`] if `seq == 0`, `ttl_ms == 0`, or unknown flag bits are set.
    pub const fn validate(&self) -> Result<(), MotionError> {
        if self.seq == 0 || self.ttl_ms == 0 || (self.flags & !TWIST_FLAGS_MASK) != 0 {
            return Err(MotionError::InvalidField);
        }
        Ok(())
    }

    /// Encodes the command into `dst` (requires `dst.len() >= DRIVE_TWIST_LEN`) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MotionError::BufferTooSmall`] or [`MotionError::InvalidField`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, MotionError> {
        self.validate()?;
        if dst.len() < DRIVE_TWIST_LEN {
            return Err(MotionError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&DRIVE_TWIST_MAGIC);
        dst[2] = DRIVE_TWIST_VERSION;
        dst[3] = self.source_id;
        dst[4] = self.priority;
        dst[5] = 0;
        put_u16(dst, 6, self.ttl_ms);
        put_u16(dst, 8, self.flags);
        put_i16(dst, 10, self.vx_mm_s);
        put_i16(dst, 12, self.vy_mm_s);
        put_i16(dst, 14, self.omega_cdeg_s);
        put_u32(dst, 16, self.seq);
        put_u64(dst, 20, self.ts_us);
        let crc = crc32c(&dst[..28]);
        put_u32(dst, 28, crc);
        Ok(DRIVE_TWIST_LEN)
    }

    /// Decodes and validates a [`DriveTwistCommand`] from `src`, verifying trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MotionError`].
    pub fn decode(src: &[u8]) -> Result<Self, MotionError> {
        if src.len() < DRIVE_TWIST_LEN {
            return Err(MotionError::Truncated);
        }
        if src.len() > DRIVE_TWIST_LEN {
            return Err(MotionError::TrailingBytes);
        }
        if src[0..2] != DRIVE_TWIST_MAGIC {
            return Err(MotionError::BadMagic);
        }
        if src[2] != DRIVE_TWIST_VERSION {
            return Err(MotionError::UnsupportedVersion);
        }
        if src[5] != 0 {
            return Err(MotionError::InvalidField);
        }
        if crc32c(&src[..28]) != get_u32(src, 28) {
            return Err(MotionError::BadCrc);
        }
        let cmd = Self {
            seq: get_u32(src, 16),
            ts_us: get_u64(src, 20),
            source_id: src[3],
            priority: src[4],
            ttl_ms: get_u16(src, 6),
            vx_mm_s: get_i16(src, 10),
            vy_mm_s: get_i16(src, 12),
            omega_cdeg_s: get_i16(src, 14),
            flags: get_u16(src, 8),
        };
        cmd.validate()?;
        Ok(cmd)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_imu() -> ImuOdometryFrame {
        ImuOdometryFrame {
            seq: 42,
            capture_ts_us: 1_700_000_123_456,
            sensor_id: 2,
            accel_mg: [12, -34, 1_002],
            gyro_mdps: [1_250, -840, 45_000],
            roll_cdeg: -125,
            pitch_cdeg: 310,
            yaw_cdeg: 9_045,
            temp_cdeg: 3_420,
            flags: IMU_FLAG_VALID
                | IMU_FLAG_CLOCK_LOCKED
                | IMU_FLAG_ACCEL_VALID
                | IMU_FLAG_GYRO_VALID
                | IMU_FLAG_ATTITUDE_VALID
                | IMU_FLAG_TEMP_VALID
                | IMU_FLAG_CALIBRATED,
        }
    }

    fn sample_twist() -> DriveTwistCommand {
        DriveTwistCommand {
            seq: 7,
            ts_us: 9_876_543_210,
            source_id: 2,
            priority: 2,
            ttl_ms: 150,
            vx_mm_s: 1_800,
            vy_mm_s: -450,
            omega_cdeg_s: 6_500,
            flags: TWIST_FLAG_ACTIVE | TWIST_FLAG_CLOCK_LOCKED,
        }
    }

    #[test]
    fn imu_odometry_roundtrip_and_fail_closed_validation() {
        let imu = sample_imu();
        let mut buf = [0_u8; IMU_ODOM_LEN + 4];
        assert_eq!(
            imu.encode(&mut buf[..IMU_ODOM_LEN - 1]),
            Err(MotionError::BufferTooSmall)
        );
        let n = imu.encode(&mut buf).expect("encode");
        assert_eq!(n, IMU_ODOM_LEN);
        assert_eq!(ImuOdometryFrame::decode(&buf[..n]), Ok(imu));

        assert_eq!(
            ImuOdometryFrame::decode(&buf[..n - 1]),
            Err(MotionError::Truncated)
        );
        assert_eq!(
            ImuOdometryFrame::decode(&buf[..n + 1]),
            Err(MotionError::TrailingBytes)
        );

        let mut bad = buf;
        bad[0] = b'X';
        assert_eq!(
            ImuOdometryFrame::decode(&bad[..n]),
            Err(MotionError::BadMagic)
        );
        let mut bad = buf;
        bad[2] = 9;
        assert_eq!(
            ImuOdometryFrame::decode(&bad[..n]),
            Err(MotionError::UnsupportedVersion)
        );
        let mut bad = buf;
        bad[28] ^= 0x80;
        assert_eq!(
            ImuOdometryFrame::decode(&bad[..n]),
            Err(MotionError::BadCrc)
        );

        let mut inv = imu;
        inv.seq = 0;
        assert_eq!(inv.encode(&mut buf), Err(MotionError::InvalidField));
        let mut inv = imu;
        inv.yaw_cdeg = 18_001;
        assert_eq!(inv.encode(&mut buf), Err(MotionError::InvalidField));
        let mut inv = imu;
        inv.flags = 1 << 15;
        assert_eq!(inv.encode(&mut buf), Err(MotionError::InvalidField));
    }

    #[test]
    fn drive_twist_roundtrip_and_fail_closed_validation() {
        let cmd = sample_twist();
        let mut buf = [0_u8; DRIVE_TWIST_LEN + 4];
        assert_eq!(
            cmd.encode(&mut buf[..DRIVE_TWIST_LEN - 1]),
            Err(MotionError::BufferTooSmall)
        );
        let n = cmd.encode(&mut buf).expect("encode");
        assert_eq!(n, DRIVE_TWIST_LEN);
        assert_eq!(DriveTwistCommand::decode(&buf[..n]), Ok(cmd));
        assert_eq!(cmd.ttl_us(), 150_000);
        assert!(!cmd.is_brake());

        assert_eq!(
            DriveTwistCommand::decode(&buf[..n - 1]),
            Err(MotionError::Truncated)
        );
        assert_eq!(
            DriveTwistCommand::decode(&buf[..n + 1]),
            Err(MotionError::TrailingBytes)
        );

        let mut bad = buf;
        bad[1] = b'Z';
        assert_eq!(
            DriveTwistCommand::decode(&bad[..n]),
            Err(MotionError::BadMagic)
        );
        let mut bad = buf;
        bad[2] = 2;
        assert_eq!(
            DriveTwistCommand::decode(&bad[..n]),
            Err(MotionError::UnsupportedVersion)
        );
        let mut bad = buf;
        bad[5] = 1;
        assert_eq!(
            DriveTwistCommand::decode(&bad[..n]),
            Err(MotionError::InvalidField)
        );
        let mut bad = buf;
        bad[12] ^= 0x01;
        assert_eq!(
            DriveTwistCommand::decode(&bad[..n]),
            Err(MotionError::BadCrc)
        );

        let mut inv = cmd;
        inv.ttl_ms = 0;
        assert_eq!(inv.encode(&mut buf), Err(MotionError::InvalidField));
        let mut inv = cmd;
        inv.seq = 0;
        assert_eq!(inv.encode(&mut buf), Err(MotionError::InvalidField));
        let mut inv = cmd;
        inv.flags = 1 << 9;
        assert_eq!(inv.encode(&mut buf), Err(MotionError::InvalidField));
    }
}
