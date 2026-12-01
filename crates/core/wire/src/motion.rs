//! Zero-alloc `#![no_std]` fixed-point motion wire codecs (`"IM"` v1, `"TW"` v1).
//!
//! Two compact little-endian wire formats protected by trailing Castagnoli CRC-32C:
//! - [`ImuOdometryFrame`] (`"IM"` v1, 50 bytes): `ClockSync`-aligned inertial acceleration,
//!   angular velocity, fused attitude, and sensor temperature.
//! - [`DriveTwistCommand`] (`"TW"` v1, 32 bytes): prioritized, TTL-bounded planar velocity
//!   command (`vx_mm_s`, `vy_mm_s`, `omega_cdeg_s`) for multi-source drive arbitration.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{
    WireWriter, has_magic, rd_i16, rd_i32, rd_u8, rd_u16, rd_u32, rd_u64, verify_crc32c,
};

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
        let [ax, ay, az] = self.accel_mg;
        let [gx, gy, gz] = self.gyro_mdps;
        let mut w = WireWriter::new(dst);
        w.bytes(&IMU_ODOM_MAGIC)
            .ok_or(MotionError::BufferTooSmall)?;
        w.u8(IMU_ODOM_VERSION).ok_or(MotionError::BufferTooSmall)?;
        w.u8(0).ok_or(MotionError::BufferTooSmall)?;
        w.u16(self.sensor_id).ok_or(MotionError::BufferTooSmall)?;
        w.u16(self.flags).ok_or(MotionError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(MotionError::BufferTooSmall)?;
        w.u64(self.capture_ts_us)
            .ok_or(MotionError::BufferTooSmall)?;
        w.i16(ax).ok_or(MotionError::BufferTooSmall)?;
        w.i16(ay).ok_or(MotionError::BufferTooSmall)?;
        w.i16(az).ok_or(MotionError::BufferTooSmall)?;
        w.i32(gx).ok_or(MotionError::BufferTooSmall)?;
        w.i32(gy).ok_or(MotionError::BufferTooSmall)?;
        w.i32(gz).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.roll_cdeg).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.pitch_cdeg).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.yaw_cdeg).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.temp_cdeg).ok_or(MotionError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(MotionError::BufferTooSmall)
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
        if !has_magic(src, IMU_ODOM_MAGIC) {
            return Err(MotionError::BadMagic);
        }
        if rd_u8(src, 2) != Some(IMU_ODOM_VERSION) {
            return Err(MotionError::UnsupportedVersion);
        }
        if rd_u8(src, 3) != Some(0) {
            return Err(MotionError::InvalidField);
        }
        if !verify_crc32c(src, 46) {
            return Err(MotionError::BadCrc);
        }
        let frame = Self {
            seq: rd_u32(src, 8).ok_or(MotionError::Truncated)?,
            capture_ts_us: rd_u64(src, 12).ok_or(MotionError::Truncated)?,
            sensor_id: rd_u16(src, 4).ok_or(MotionError::Truncated)?,
            accel_mg: [
                rd_i16(src, 20).ok_or(MotionError::Truncated)?,
                rd_i16(src, 22).ok_or(MotionError::Truncated)?,
                rd_i16(src, 24).ok_or(MotionError::Truncated)?,
            ],
            gyro_mdps: [
                rd_i32(src, 26).ok_or(MotionError::Truncated)?,
                rd_i32(src, 30).ok_or(MotionError::Truncated)?,
                rd_i32(src, 34).ok_or(MotionError::Truncated)?,
            ],
            roll_cdeg: rd_i16(src, 38).ok_or(MotionError::Truncated)?,
            pitch_cdeg: rd_i16(src, 40).ok_or(MotionError::Truncated)?,
            yaw_cdeg: rd_i16(src, 42).ok_or(MotionError::Truncated)?,
            temp_cdeg: rd_i16(src, 44).ok_or(MotionError::Truncated)?,
            flags: rd_u16(src, 6).ok_or(MotionError::Truncated)?,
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
        let mut w = WireWriter::new(dst);
        w.bytes(&DRIVE_TWIST_MAGIC)
            .ok_or(MotionError::BufferTooSmall)?;
        w.u8(DRIVE_TWIST_VERSION)
            .ok_or(MotionError::BufferTooSmall)?;
        w.u8(self.source_id).ok_or(MotionError::BufferTooSmall)?;
        w.u8(self.priority).ok_or(MotionError::BufferTooSmall)?;
        w.u8(0).ok_or(MotionError::BufferTooSmall)?;
        w.u16(self.ttl_ms).ok_or(MotionError::BufferTooSmall)?;
        w.u16(self.flags).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.vx_mm_s).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.vy_mm_s).ok_or(MotionError::BufferTooSmall)?;
        w.i16(self.omega_cdeg_s)
            .ok_or(MotionError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(MotionError::BufferTooSmall)?;
        w.u64(self.ts_us).ok_or(MotionError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(MotionError::BufferTooSmall)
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
        if !has_magic(src, DRIVE_TWIST_MAGIC) {
            return Err(MotionError::BadMagic);
        }
        if rd_u8(src, 2) != Some(DRIVE_TWIST_VERSION) {
            return Err(MotionError::UnsupportedVersion);
        }
        if rd_u8(src, 5) != Some(0) {
            return Err(MotionError::InvalidField);
        }
        if !verify_crc32c(src, 28) {
            return Err(MotionError::BadCrc);
        }
        let cmd = Self {
            seq: rd_u32(src, 16).ok_or(MotionError::Truncated)?,
            ts_us: rd_u64(src, 20).ok_or(MotionError::Truncated)?,
            source_id: rd_u8(src, 3).ok_or(MotionError::Truncated)?,
            priority: rd_u8(src, 4).ok_or(MotionError::Truncated)?,
            ttl_ms: rd_u16(src, 6).ok_or(MotionError::Truncated)?,
            vx_mm_s: rd_i16(src, 10).ok_or(MotionError::Truncated)?,
            vy_mm_s: rd_i16(src, 12).ok_or(MotionError::Truncated)?,
            omega_cdeg_s: rd_i16(src, 14).ok_or(MotionError::Truncated)?,
            flags: rd_u16(src, 8).ok_or(MotionError::Truncated)?,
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
