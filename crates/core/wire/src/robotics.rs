//! Zero-alloc `#![no_std]` fixed-point wire codecs for closed-loop autonomy and safety:
//! [`FieldPoseFrame`] (`"FP"` v1) and [`ObstacleRadarFrame`] (`"OR"` v1).
//!
//! Both formats carry `ClockSync`-aligned microsecond timestamps, zero floating-point values on
//! the wire, zero integer division, zero `unsafe`, and trailing Castagnoli CRC-32C validation.
//!
//! ## Wire formats (all little-endian, fail-closed)
//!
//! **[`FieldPoseFrame`] ([`FIELD_POSE_LEN`] = 52 bytes exact):**
//! - `[0..2]`   `magic`           = `b"FP"` ([`FIELD_POSE_MAGIC`])
//! - `[2]`      `version`         = `1` ([`FIELD_POSE_VERSION`])
//! - `[3]`      `tags_used`       = `u8`
//! - `[4]`      `cams_used`       = `u8`
//! - `[5]`      `reserved`        = `0`
//! - `[6..8]`   `flags`           = `u16` LE (`POSE_FLAG_*`, bits 4..15 must be 0)
//! - `[8..12]`  `seq`             = `u32` LE
//! - `[12..20]` `capture_ts_us`   = `u64` LE (`ClockSync` microseconds)
//! - `[20..24]` `x_mm`            = `i32` LE
//! - `[24..28]` `y_mm`            = `i32` LE
//! - `[28..32]` `z_mm`            = `i32` LE
//! - `[32..34]` `roll_cdeg`       = `i16` LE (`-18000..=18000`)
//! - `[34..36]` `pitch_cdeg`      = `i16` LE (`-18000..=18000`)
//! - `[36..38]` `yaw_cdeg`        = `i16` LE (`-18000..=18000`)
//! - `[38..40]` `vx_mm_s`         = `i16` LE
//! - `[40..42]` `vy_mm_s`         = `i16` LE
//! - `[42..44]` `omega_cdeg_s`    = `i16` LE
//! - `[44..46]` `reproj_err_mpix` = `u16` LE (millipixels)
//! - `[46..48]` `reserved2`       = `0` (`u16` LE)
//! - `[48..52]` `crc32c`          = `u32` LE covering `[0..48]`
//!
//! **[`ObstacleRadarFrame`] (`24 + sector_count * 2 + 4` bytes):**
//! - `[0..2]`   `magic`           = `b"OR"` ([`RADAR_MAGIC`])
//! - `[2]`      `version`         = `1` ([`RADAR_VERSION`])
//! - `[3]`      `sector_count`    = `u8` (`1..=32`)
//! - `[4..6]`   `sensor_id`       = `u16` LE
//! - `[6..8]`   `fov_cdeg`        = `u16` LE (`1..=36000`)
//! - `[8..12]`  `seq`             = `u32` LE
//! - `[12..20]` `capture_ts_us`   = `u64` LE (`ClockSync` microseconds)
//! - `[20..22]` `min_range_mm`    = `u16` LE (`< max_range_mm`)
//! - `[22..24]` `max_range_mm`    = `u16` LE (`< RADAR_NO_RETURN_MM`)
//! - `[24..24+2*N]` `sectors_mm`  = `[u16; N]` LE (`RADAR_NO_RETURN_MM = 0xFFFF` = open/no return)
//! - `[..+4]`   `crc32c`          = `u32` LE covering header + sectors

use crate::codec_io::{WireReader, WireWriter, has_magic, rd_u8, verify_crc32c};

/// Magic bytes starting every [`FieldPoseFrame`]: `"FP"`.
pub const FIELD_POSE_MAGIC: [u8; 2] = *b"FP";

/// Current [`FieldPoseFrame`] wire format version.
pub const FIELD_POSE_VERSION: u8 = 1;

/// Exact encoded byte length of one [`FieldPoseFrame`].
pub const FIELD_POSE_LEN: usize = 52;

/// Pose flag: pose estimate is valid and converged.
pub const POSE_FLAG_VALID: u16 = 0x0001;
/// Pose flag: `capture_ts_us` is locked via 2-way `ClockSync`.
pub const POSE_FLAG_CLOCK_LOCKED: u16 = 0x0002;
/// Pose flag: velocity fields (`vx_mm_s`, `vy_mm_s`, `omega_cdeg_s`) are populated.
pub const POSE_FLAG_VEL_VALID: u16 = 0x0004;
/// Pose flag: pose fused observations from two or more cameras.
pub const POSE_FLAG_MULTI_CAM: u16 = 0x0008;

const POSE_VALID_FLAGS_MASK: u16 =
    POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED | POSE_FLAG_VEL_VALID | POSE_FLAG_MULTI_CAM;

/// Maximum magnitude of Euler angles in centidegrees (`±180.00 deg`).
pub const MAX_ANGLE_CDEG: i16 = 18_000;

/// Magic bytes starting every [`ObstacleRadarFrame`]: `"OR"`.
pub const RADAR_MAGIC: [u8; 2] = *b"OR";

/// Current [`ObstacleRadarFrame`] wire format version.
pub const RADAR_VERSION: u8 = 1;

/// Fixed byte length of the [`ObstacleRadarFrame`] header preceding sectors.
pub const RADAR_HEADER_LEN: usize = 24;

/// Fixed byte length of the trailing Castagnoli CRC-32C.
pub const RADAR_CRC_LEN: usize = 4;

/// Maximum angular sectors carried in one [`ObstacleRadarFrame`].
pub const RADAR_MAX_SECTORS: usize = 32;

/// Sentinel sector range indicating no obstacle return (open space / beyond `max_range_mm`).
pub const RADAR_NO_RETURN_MM: u16 = u16::MAX;

/// Sentinel sector range indicating an invalid/blind measurement.
pub const RADAR_INVALID_MM: u16 = 0;

/// Maximum valid horizontal field of view in centidegrees (`360.00 deg`).
pub const RADAR_MAX_FOV_CDEG: u16 = 36_000;

/// Exact encoded byte length of an [`ObstacleRadarFrame`] with `sector_count` sectors.
#[must_use]
pub const fn radar_frame_len(sector_count: usize) -> usize {
    RADAR_HEADER_LEN + (sector_count * 2) + RADAR_CRC_LEN
}

/// Errors produced when validating, encoding, or decoding autonomy wire frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoboticsError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required.
    Truncated,
    /// Input slice contained unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"FP"` or `b"OR"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Invalid flags, reserved bytes, out-of-range angles, or bad sector/range bounds.
    InvalidHeader,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
}

/// Fixed-point 6-DOF field pose and twist estimate (`"FP"` v1, 52 bytes on wire, zero floats).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldPoseFrame {
    /// Monotonic frame sequence number.
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Field X position in millimeters.
    pub x_mm: i32,
    /// Field Y position in millimeters.
    pub y_mm: i32,
    /// Field Z height in millimeters.
    pub z_mm: i32,
    /// Roll angle in centidegrees (`-18000..=18000`).
    pub roll_cdeg: i16,
    /// Pitch angle in centidegrees (`-18000..=18000`).
    pub pitch_cdeg: i16,
    /// Yaw heading in centidegrees (`-18000..=18000`).
    pub yaw_cdeg: i16,
    /// Linear X velocity in millimeters per second.
    pub vx_mm_s: i16,
    /// Linear Y velocity in millimeters per second.
    pub vy_mm_s: i16,
    /// Angular yaw rate in centidegrees per second.
    pub omega_cdeg_s: i16,
    /// Mean reprojection error in millipixels (`0.001 px`).
    pub reproj_err_mpix: u16,
    /// Number of fiducial tags contributing to this solve.
    pub tags_used: u8,
    /// Number of cameras contributing to this solve.
    pub cams_used: u8,
    /// Status flag bitmask (`POSE_FLAG_*`).
    pub flags: u16,
}

impl FieldPoseFrame {
    /// Zeroed placeholder frame for `const` initialization.
    pub const EMPTY: Self = Self {
        seq: 0,
        capture_ts_us: 0,
        x_mm: 0,
        y_mm: 0,
        z_mm: 0,
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg: 0,
        vx_mm_s: 0,
        vy_mm_s: 0,
        omega_cdeg_s: 0,
        reproj_err_mpix: 0,
        tags_used: 0,
        cams_used: 0,
        flags: 0,
    };

    /// Whether [`POSE_FLAG_VALID`] is set.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        (self.flags & POSE_FLAG_VALID) != 0
    }

    /// Validates flags and angle bounds (fail-closed).
    ///
    /// # Errors
    ///
    /// [`RoboticsError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), RoboticsError> {
        if (self.flags & !POSE_VALID_FLAGS_MASK) != 0
            || self.roll_cdeg < -MAX_ANGLE_CDEG
            || self.roll_cdeg > MAX_ANGLE_CDEG
            || self.pitch_cdeg < -MAX_ANGLE_CDEG
            || self.pitch_cdeg > MAX_ANGLE_CDEG
            || self.yaw_cdeg < -MAX_ANGLE_CDEG
            || self.yaw_cdeg > MAX_ANGLE_CDEG
        {
            return Err(RoboticsError::InvalidHeader);
        }
        Ok(())
    }

    /// Encodes this frame as exactly 52 little-endian bytes (including trailing CRC-32C).
    ///
    /// # Errors
    ///
    /// [`RoboticsError::InvalidHeader`] or [`RoboticsError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, RoboticsError> {
        self.validate()?;
        if dst.len() < FIELD_POSE_LEN {
            return Err(RoboticsError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&FIELD_POSE_MAGIC)
            .and_then(|()| w.u8(FIELD_POSE_VERSION))
            .and_then(|()| w.u8(self.tags_used))
            .and_then(|()| w.u8(self.cams_used))
            .and_then(|()| w.u8(0))
            .and_then(|()| w.u16(self.flags))
            .and_then(|()| w.u32(self.seq))
            .and_then(|()| w.u64(self.capture_ts_us))
            .and_then(|()| w.i32(self.x_mm))
            .and_then(|()| w.i32(self.y_mm))
            .and_then(|()| w.i32(self.z_mm))
            .and_then(|()| w.i16(self.roll_cdeg))
            .and_then(|()| w.i16(self.pitch_cdeg))
            .and_then(|()| w.i16(self.yaw_cdeg))
            .and_then(|()| w.i16(self.vx_mm_s))
            .and_then(|()| w.i16(self.vy_mm_s))
            .and_then(|()| w.i16(self.omega_cdeg_s))
            .and_then(|()| w.u16(self.reproj_err_mpix))
            .and_then(|()| w.u16(0))
            .and_then(|()| w.finish_crc32c())
            .ok_or(RoboticsError::BufferTooSmall)
    }

    /// Decodes and validates an exact 52-byte [`FieldPoseFrame`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`RoboticsError`].
    pub fn decode(src: &[u8]) -> Result<Self, RoboticsError> {
        if src.len() < FIELD_POSE_LEN {
            return Err(RoboticsError::Truncated);
        }
        if src.len() > FIELD_POSE_LEN {
            return Err(RoboticsError::TrailingBytes);
        }
        if !has_magic(src, FIELD_POSE_MAGIC) {
            return Err(RoboticsError::BadMagic);
        }
        if rd_u8(src, 2) != Some(FIELD_POSE_VERSION) {
            return Err(RoboticsError::UnsupportedVersion);
        }
        if rd_u8(src, 5) != Some(0) || rd_u8(src, 46) != Some(0) || rd_u8(src, 47) != Some(0) {
            return Err(RoboticsError::InvalidHeader);
        }
        if !verify_crc32c(src, 48) {
            return Err(RoboticsError::BadCrc);
        }
        let mut r = WireReader::new(src);
        let _ = r.array::<3>();
        let tags_used = r.u8().ok_or(RoboticsError::Truncated)?;
        let cams_used = r.u8().ok_or(RoboticsError::Truncated)?;
        let _ = r.u8();
        let flags = r.u16().ok_or(RoboticsError::Truncated)?;
        let frame = Self {
            seq: r.u32().ok_or(RoboticsError::Truncated)?,
            capture_ts_us: r.u64().ok_or(RoboticsError::Truncated)?,
            x_mm: r.i32().ok_or(RoboticsError::Truncated)?,
            y_mm: r.i32().ok_or(RoboticsError::Truncated)?,
            z_mm: r.i32().ok_or(RoboticsError::Truncated)?,
            roll_cdeg: r.i16().ok_or(RoboticsError::Truncated)?,
            pitch_cdeg: r.i16().ok_or(RoboticsError::Truncated)?,
            yaw_cdeg: r.i16().ok_or(RoboticsError::Truncated)?,
            vx_mm_s: r.i16().ok_or(RoboticsError::Truncated)?,
            vy_mm_s: r.i16().ok_or(RoboticsError::Truncated)?,
            omega_cdeg_s: r.i16().ok_or(RoboticsError::Truncated)?,
            reproj_err_mpix: r.u16().ok_or(RoboticsError::Truncated)?,
            tags_used,
            cams_used,
            flags,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Fixed-capacity angular obstacle-range radar frame (`"OR"` v1, up to 32 sectors, zero floats).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObstacleRadarFrame {
    /// Monotonic frame sequence number.
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Logical depth/stereo sensor identifier.
    pub sensor_id: u16,
    /// Total horizontal field of view in centidegrees (`1..=36000`).
    pub fov_cdeg: u16,
    /// Minimum rated range of the sensor in millimeters (`< max_range_mm`).
    pub min_range_mm: u16,
    /// Maximum rated range of the sensor in millimeters (`< RADAR_NO_RETURN_MM`).
    pub max_range_mm: u16,
    /// Active number of angular sectors (`1..=32`).
    pub sector_count: u8,
    /// Per-sector nearest obstacle distance in millimeters (`RADAR_NO_RETURN_MM` = open).
    pub sectors_mm: [u16; RADAR_MAX_SECTORS],
}

impl ObstacleRadarFrame {
    /// Builds an [`ObstacleRadarFrame`] from a sector slice (`1..=32` entries).
    ///
    /// # Errors
    ///
    /// [`RoboticsError::InvalidHeader`] if `sectors` is empty, exceeds 32, or bounds are invalid.
    pub fn from_sectors(
        seq: u32,
        capture_ts_us: u64,
        sensor_id: u16,
        fov_cdeg: u16,
        min_range_mm: u16,
        max_range_mm: u16,
        sectors: &[u16],
    ) -> Result<Self, RoboticsError> {
        if sectors.is_empty() || sectors.len() > RADAR_MAX_SECTORS {
            return Err(RoboticsError::InvalidHeader);
        }
        let mut buf = [RADAR_NO_RETURN_MM; RADAR_MAX_SECTORS];
        if let Some(dst) = buf.get_mut(..sectors.len()) {
            dst.copy_from_slice(sectors);
        }
        let frame = Self {
            seq,
            capture_ts_us,
            sensor_id,
            fov_cdeg,
            min_range_mm,
            max_range_mm,
            sector_count: sectors.len() as u8,
            sectors_mm: buf,
        };
        frame.validate()?;
        Ok(frame)
    }

    /// Active sector distances slice (`len == sector_count`).
    #[must_use]
    pub fn sectors(&self) -> &[u16] {
        let n = usize::from(self.sector_count).min(RADAR_MAX_SECTORS);
        self.sectors_mm.get(..n).unwrap_or(&self.sectors_mm)
    }

    /// Returns `(sector_index, dist_mm)` for the closest valid obstacle return (`1..=max_range_mm`),
    /// or `None` if all sectors report [`RADAR_NO_RETURN_MM`] / [`RADAR_INVALID_MM`].
    #[must_use]
    pub fn nearest_valid_mm(&self) -> Option<(u8, u16)> {
        let mut best: Option<(u8, u16)> = None;
        for (idx, &d) in self.sectors().iter().enumerate() {
            if d == RADAR_INVALID_MM || d == RADAR_NO_RETURN_MM || d > self.max_range_mm {
                continue;
            }
            match best {
                None => best = Some((idx as u8, d)),
                Some((_, cur)) if d < cur => best = Some((idx as u8, d)),
                _ => {}
            }
        }
        best
    }

    /// Validates sector count, FOV, and range bounds (fail-closed).
    ///
    /// # Errors
    ///
    /// [`RoboticsError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), RoboticsError> {
        if self.sector_count == 0
            || (self.sector_count as usize) > RADAR_MAX_SECTORS
            || self.fov_cdeg == 0
            || self.fov_cdeg > RADAR_MAX_FOV_CDEG
            || self.min_range_mm == 0
            || self.max_range_mm <= self.min_range_mm
            || self.max_range_mm == RADAR_NO_RETURN_MM
        {
            return Err(RoboticsError::InvalidHeader);
        }
        Ok(())
    }

    /// Exact wire length of this frame in bytes.
    #[must_use]
    pub const fn encoded_len(&self) -> usize {
        radar_frame_len(self.sector_count as usize)
    }

    /// Encodes this frame into `dst` (header + `sector_count * 2` + trailing CRC-32C).
    ///
    /// # Errors
    ///
    /// [`RoboticsError::InvalidHeader`] or [`RoboticsError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, RoboticsError> {
        self.validate()?;
        let total = self.encoded_len();
        if dst.len() < total {
            return Err(RoboticsError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&RADAR_MAGIC)
            .and_then(|()| w.u8(RADAR_VERSION))
            .and_then(|()| w.u8(self.sector_count))
            .and_then(|()| w.u16(self.sensor_id))
            .and_then(|()| w.u16(self.fov_cdeg))
            .and_then(|()| w.u32(self.seq))
            .and_then(|()| w.u64(self.capture_ts_us))
            .and_then(|()| w.u16(self.min_range_mm))
            .and_then(|()| w.u16(self.max_range_mm))
            .ok_or(RoboticsError::BufferTooSmall)?;
        for &d in self.sectors() {
            w.u16(d).ok_or(RoboticsError::BufferTooSmall)?;
        }
        w.finish_crc32c().ok_or(RoboticsError::BufferTooSmall)
    }

    /// Decodes and validates an [`ObstacleRadarFrame`] fail-closed.
    ///
    /// # Errors
    ///
    /// [`RoboticsError`].
    pub fn decode(src: &[u8]) -> Result<Self, RoboticsError> {
        if src.len() < RADAR_HEADER_LEN + RADAR_CRC_LEN {
            return Err(RoboticsError::Truncated);
        }
        if !has_magic(src, RADAR_MAGIC) {
            return Err(RoboticsError::BadMagic);
        }
        if rd_u8(src, 2) != Some(RADAR_VERSION) {
            return Err(RoboticsError::UnsupportedVersion);
        }
        let sector_count = rd_u8(src, 3).ok_or(RoboticsError::Truncated)?;
        if sector_count == 0 || usize::from(sector_count) > RADAR_MAX_SECTORS {
            return Err(RoboticsError::InvalidHeader);
        }
        let expected = radar_frame_len(usize::from(sector_count));
        if src.len() < expected {
            return Err(RoboticsError::Truncated);
        }
        if src.len() > expected {
            return Err(RoboticsError::TrailingBytes);
        }
        let body_end = expected - RADAR_CRC_LEN;
        if !verify_crc32c(src, body_end) {
            return Err(RoboticsError::BadCrc);
        }
        let mut r = WireReader::new(src);
        let _ = r.array::<4>();
        let sensor_id = r.u16().ok_or(RoboticsError::Truncated)?;
        let fov_cdeg = r.u16().ok_or(RoboticsError::Truncated)?;
        let seq = r.u32().ok_or(RoboticsError::Truncated)?;
        let capture_ts_us = r.u64().ok_or(RoboticsError::Truncated)?;
        let min_range_mm = r.u16().ok_or(RoboticsError::Truncated)?;
        let max_range_mm = r.u16().ok_or(RoboticsError::Truncated)?;
        let mut sectors_mm = [RADAR_NO_RETURN_MM; RADAR_MAX_SECTORS];
        if let Some(active) = sectors_mm.get_mut(..usize::from(sector_count)) {
            for slot in active {
                *slot = r.u16().ok_or(RoboticsError::Truncated)?;
            }
        }
        let frame = Self {
            seq,
            capture_ts_us,
            sensor_id,
            fov_cdeg,
            min_range_mm,
            max_range_mm,
            sector_count,
            sectors_mm,
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_pose_round_trips_and_rejects_bad_crc_flags_or_angle() {
        let pose = FieldPoseFrame {
            seq: 55,
            capture_ts_us: 123_456_789,
            x_mm: 4_250,
            y_mm: -1_300,
            z_mm: 240,
            roll_cdeg: -120,
            pitch_cdeg: 85,
            yaw_cdeg: 9_050,
            vx_mm_s: 1_850,
            vy_mm_s: -220,
            omega_cdeg_s: 4_500,
            reproj_err_mpix: 420,
            tags_used: 4,
            cams_used: 2,
            flags: POSE_FLAG_VALID
                | POSE_FLAG_CLOCK_LOCKED
                | POSE_FLAG_VEL_VALID
                | POSE_FLAG_MULTI_CAM,
        };
        let mut buf = [0_u8; FIELD_POSE_LEN];
        assert_eq!(pose.encode(&mut buf), Ok(FIELD_POSE_LEN));
        assert_eq!(FieldPoseFrame::decode(&buf), Ok(pose));

        let mut bad_crc = buf;
        bad_crc[22] ^= 0x01;
        assert_eq!(FieldPoseFrame::decode(&bad_crc), Err(RoboticsError::BadCrc));

        let mut bad_angle = pose;
        bad_angle.yaw_cdeg = 18_001;
        assert_eq!(bad_angle.validate(), Err(RoboticsError::InvalidHeader));

        let mut bad_flags = pose;
        bad_flags.flags = 0x8000;
        assert_eq!(bad_flags.validate(), Err(RoboticsError::InvalidHeader));
    }

    #[test]
    fn obstacle_radar_round_trips_finds_nearest_and_rejects_tamper() {
        let sectors = [
            RADAR_NO_RETURN_MM,
            2_800,
            1_400,
            380,
            RADAR_INVALID_MM,
            2_100,
            RADAR_NO_RETURN_MM,
            3_500,
        ];
        let radar =
            ObstacleRadarFrame::from_sectors(99, 987_654_321, 3, 9_000, 150, 5_000, &sectors)
                .unwrap();
        assert_eq!(radar.nearest_valid_mm(), Some((3, 380)));

        let mut buf = [0_u8; 128];
        let n = radar.encode(&mut buf).unwrap();
        assert_eq!(n, radar_frame_len(8));
        assert_eq!(ObstacleRadarFrame::decode(&buf[..n]), Ok(radar));

        buf[RADAR_HEADER_LEN + 2] ^= 0x08;
        assert_eq!(
            ObstacleRadarFrame::decode(&buf[..n]),
            Err(RoboticsError::BadCrc)
        );
    }
}
