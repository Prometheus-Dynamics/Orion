//! Zero-alloc `#![no_std]` fixed-point binary vision observation frame (`"VF"` v1) wire codec.
//!
//! Carries `ClockSync`-timestamped fiducial tag detections and optional 6-DOF fixed-point poses
//! with zero floating-point values on the wire, zero integer division, zero `unsafe`, and
//! fail-closed Castagnoli CRC-32C + bounds validation.
//!
//! ## Wire format (all little-endian)
//!
//! **Header ([`VISION_HEADER_LEN`] = 28 bytes):**
//! - `[0..2]`   `magic`         = `b"VF"` ([`VISION_MAGIC`])
//! - `[2]`      `version`       = `1` ([`VISION_VERSION`])
//! - `[3]`      `flags`         = bitmask (`VISION_FLAG_*`, bits 3..7 must be 0)
//! - `[4..6]`   `sensor_id`     = `u16` LE
//! - `[6]`      `tag_count`     = `u8` (`0..=64`)
//! - `[7]`      `reserved`      = `0`
//! - `[8..12]`  `seq`           = `u32` LE (monotonic sequence)
//! - `[12..20]` `capture_ts_us` = `u64` LE (`ClockSync`-aligned capture timestamp in microseconds)
//! - `[20..24]` `detect_us`     = `u32` LE (on-device detection elapsed microseconds)
//! - `[24..26]` `frame_w`       = `u16` LE (`> 0`)
//! - `[26..28]` `frame_h`       = `u16` LE (`> 0`)
//!
//! **Each [`TagObservation`] ([`TAG_OBS_LEN`] = 44 bytes):**
//! - `[0..2]`   `tag_id`             = `u16` LE
//! - `[2]`      `hamming`            = `u8` (`<= 8`)
//! - `[3]`      `decision_margin`    = `u8` (`0..=255`)
//! - `[4..20]`  `corners_q4`         = `[i16; 8]` LE (4 `(x, y)` corners in Q12.4 subpixel units)
//! - `[20]`     `pose_valid`         = `u8` (`0` = 2D only, `1` = 3D pose valid)
//! - `[21..24]` `reserved`           = `[0, 0, 0]`
//! - `[24..36]` `translation_q12_mm` = `[i32; 3]` LE (Q12 fixed-point mm; `0` when `pose_valid=0`)
//! - `[36..44]` `quat_q14`           = `[i16; 4]` LE (Q2.14 unit `[w, x, y, z]`; `0` when `pose_valid=0`)
//!
//! **Trailer ([`VISION_CRC_LEN`] = 4 bytes):**
//! - Castagnoli CRC-32C (`u32` LE) covering `[0..28 + tag_count * 44]`.

use crate::codec_io::{
    WireReader, WireWriter, has_magic, rd_u8, verify_crc32c, wr_u8, write_crc32c,
};

/// Magic bytes starting every encoded vision frame: `"VF"`.
pub const VISION_MAGIC: [u8; 2] = *b"VF";

/// Current vision frame wire format version.
pub const VISION_VERSION: u8 = 1;

/// Fixed byte length of the vision frame header.
pub const VISION_HEADER_LEN: usize = 28;

/// Fixed byte length of one encoded [`TagObservation`].
pub const TAG_OBS_LEN: usize = 44;

/// Fixed byte length of the trailing Castagnoli CRC-32C.
pub const VISION_CRC_LEN: usize = 4;

/// Maximum number of tag observations carried in one frame.
pub const VISION_MAX_TAGS: usize = 64;

/// Header flag: sensor clock is locked via 2-way `ClockSync`.
pub const VISION_FLAG_CLOCK_LOCKED: u8 = 0x01;
/// Header flag: capture exposure timestamp is calibrated.
pub const VISION_FLAG_EXPOSURE_VALID: u8 = 0x02;
/// Header flag: sensor detected more tags than fit in this frame.
pub const VISION_FLAG_TRUNCATED: u8 = 0x04;

const VALID_FLAGS_MASK: u8 =
    VISION_FLAG_CLOCK_LOCKED | VISION_FLAG_EXPOSURE_VALID | VISION_FLAG_TRUNCATED;

/// Fixed-point scale for Q14 unit quaternions (`1.0 == 16384`).
pub const QUAT_Q14_ONE: i16 = 16_384;

/// Minimum accepted squared norm for a Q14 unit quaternion (`~0.945^2 * 16384^2`).
const QUAT_NORM_SQ_MIN: i64 = 240_000_000;
/// Maximum accepted squared norm for a Q14 unit quaternion (`~1.057^2 * 16384^2`).
const QUAT_NORM_SQ_MAX: i64 = 300_000_000;

/// Maximum valid Hamming error distance for a decoded fiducial tag.
pub const MAX_TAG_HAMMING: u8 = 8;

/// Exact encoded wire length in bytes for a frame carrying `tag_count` observations.
#[must_use]
pub const fn vision_frame_len(tag_count: usize) -> usize {
    VISION_HEADER_LEN + (tag_count * TAG_OBS_LEN) + VISION_CRC_LEN
}

/// Errors produced when validating, encoding, or decoding vision frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required by header, tag count, or CRC trailer.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"VF"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Reserved flags/bytes non-zero, zero dimensions, or `tag_count > VISION_MAX_TAGS`.
    InvalidHeader,
    /// Invalid Hamming distance, `pose_valid > 1`, non-zero padding, or non-unit quaternion.
    InvalidTag,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// Attempted to push more than [`VISION_MAX_TAGS`] observations into one frame.
    TooManyTags,
}

/// Header describing one captured and processed sensor frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionFrameHeader {
    /// Logical sensor or camera identifier.
    pub sensor_id: u16,
    /// Monotonic frame sequence number.
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// On-device detection latency in microseconds.
    pub detect_us: u32,
    /// Sensor frame width in pixels (`> 0`).
    pub frame_w: u16,
    /// Sensor frame height in pixels (`> 0`).
    pub frame_h: u16,
    /// Status flag bitmask (`VISION_FLAG_*`).
    pub flags: u8,
    /// Number of [`TagObservation`] entries carried (`0..=64`).
    pub tag_count: u8,
}

impl VisionFrameHeader {
    /// Zeroed placeholder header for `const` array initialization.
    pub const EMPTY: Self = Self {
        sensor_id: 0,
        seq: 0,
        capture_ts_us: 0,
        detect_us: 0,
        frame_w: 1,
        frame_h: 1,
        flags: 0,
        tag_count: 0,
    };

    /// Validates all header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`VisionError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), VisionError> {
        if (self.flags & !VALID_FLAGS_MASK) != 0
            || self.frame_w == 0
            || self.frame_h == 0
            || (self.tag_count as usize) > VISION_MAX_TAGS
        {
            return Err(VisionError::InvalidHeader);
        }
        Ok(())
    }
}

/// Fixed-point 2D + optional 6-DOF 3D fiducial tag observation (44 bytes on wire, zero floats).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TagObservation {
    /// Decoded marker identifier.
    pub tag_id: u16,
    /// Bit error count (`0..=8`).
    pub hamming: u8,
    /// Quantized decision margin (`0..=255`).
    pub decision_margin: u8,
    /// Four corners `[x0, y0, x1, y1, x2, y2, x3, y3]` in Q12.4 subpixel units (`1/16 px`).
    pub corners_q4: [i16; 8],
    /// Whether `translation_q12_mm` and `quat_q14` hold a valid 3D pose.
    pub pose_valid: bool,
    /// 3D translation `[tx, ty, tz]` in Q12 fixed-point millimeters (`1/4096 mm`).
    pub translation_q12_mm: [i32; 3],
    /// Unit orientation quaternion `[qw, qx, qy, qz]` in Q2.14 (`1.0 == 16384`).
    pub quat_q14: [i16; 4],
}

impl TagObservation {
    /// Zeroed 2D placeholder observation for `const` array initialization.
    pub const EMPTY: Self = Self {
        tag_id: 0,
        hamming: 0,
        decision_margin: 0,
        corners_q4: [0; 8],
        pose_valid: false,
        translation_q12_mm: [0; 3],
        quat_q14: [0; 4],
    };

    /// Builds a 2D-only observation (`pose_valid = false`, zeroed pose fields).
    #[must_use]
    pub const fn new_2d(
        tag_id: u16,
        hamming: u8,
        decision_margin: u8,
        corners_q4: [i16; 8],
    ) -> Self {
        Self {
            tag_id,
            hamming,
            decision_margin,
            corners_q4,
            pose_valid: false,
            translation_q12_mm: [0; 3],
            quat_q14: [0; 4],
        }
    }

    /// Attaches a fixed-point 3D pose (Q12 millimeters + Q14 unit quaternion).
    #[must_use]
    pub const fn with_pose(mut self, translation_q12_mm: [i32; 3], quat_q14: [i16; 4]) -> Self {
        self.pose_valid = true;
        self.translation_q12_mm = translation_q12_mm;
        self.quat_q14 = quat_q14;
        self
    }

    /// Validates Hamming range and fixed-point pose / quaternion unit-norm invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`VisionError::InvalidTag`].
    pub const fn validate(&self) -> Result<(), VisionError> {
        if self.hamming > MAX_TAG_HAMMING {
            return Err(VisionError::InvalidTag);
        }
        if self.pose_valid {
            let w = self.quat_q14[0] as i64;
            let x = self.quat_q14[1] as i64;
            let y = self.quat_q14[2] as i64;
            let z = self.quat_q14[3] as i64;
            let norm_sq = w * w + x * x + y * y + z * z;
            if norm_sq < QUAT_NORM_SQ_MIN || norm_sq > QUAT_NORM_SQ_MAX {
                return Err(VisionError::InvalidTag);
            }
        } else if self.translation_q12_mm[0] != 0
            || self.translation_q12_mm[1] != 0
            || self.translation_q12_mm[2] != 0
            || self.quat_q14[0] != 0
            || self.quat_q14[1] != 0
            || self.quat_q14[2] != 0
            || self.quat_q14[3] != 0
        {
            return Err(VisionError::InvalidTag);
        }
        Ok(())
    }

    /// Encodes this observation as exactly 44 little-endian bytes into `dst`.
    ///
    /// # Errors
    ///
    /// [`VisionError::InvalidTag`] or [`VisionError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, VisionError> {
        self.validate()?;
        if dst.len() < TAG_OBS_LEN {
            return Err(VisionError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.u16(self.tag_id)
            .and_then(|()| w.u8(self.hamming))
            .and_then(|()| w.u8(self.decision_margin))
            .ok_or(VisionError::BufferTooSmall)?;
        for &c in &self.corners_q4 {
            w.i16(c).ok_or(VisionError::BufferTooSmall)?;
        }
        w.u8(u8::from(self.pose_valid))
            .and_then(|()| w.bytes(&[0, 0, 0]))
            .ok_or(VisionError::BufferTooSmall)?;
        for &t in &self.translation_q12_mm {
            w.i32(t).ok_or(VisionError::BufferTooSmall)?;
        }
        for &q in &self.quat_q14 {
            w.i16(q).ok_or(VisionError::BufferTooSmall)?;
        }
        Ok(TAG_OBS_LEN)
    }

    /// Decodes one 44-byte [`TagObservation`] from the prefix of `src`.
    ///
    /// # Errors
    ///
    /// [`VisionError::Truncated`] or [`VisionError::InvalidTag`].
    pub fn decode_prefix(src: &[u8]) -> Result<Self, VisionError> {
        if src.len() < TAG_OBS_LEN {
            return Err(VisionError::Truncated);
        }
        let mut r = WireReader::new(src);
        let tag_id = r.u16().ok_or(VisionError::Truncated)?;
        let hamming = r.u8().ok_or(VisionError::Truncated)?;
        let decision_margin = r.u8().ok_or(VisionError::Truncated)?;
        let mut corners_q4 = [0_i16; 8];
        for slot in &mut corners_q4 {
            *slot = r.i16().ok_or(VisionError::Truncated)?;
        }
        let pose_byte = r.u8().ok_or(VisionError::Truncated)?;
        let reserved = r.array::<3>().ok_or(VisionError::Truncated)?;
        if pose_byte > 1 || reserved != [0, 0, 0] {
            return Err(VisionError::InvalidTag);
        }
        let mut translation_q12_mm = [0_i32; 3];
        for slot in &mut translation_q12_mm {
            *slot = r.i32().ok_or(VisionError::Truncated)?;
        }
        let mut quat_q14 = [0_i16; 4];
        for slot in &mut quat_q14 {
            *slot = r.i16().ok_or(VisionError::Truncated)?;
        }
        let obs = Self {
            tag_id,
            hamming,
            decision_margin,
            corners_q4,
            pose_valid: pose_byte == 1,
            translation_q12_mm,
            quat_q14,
        };
        obs.validate()?;
        Ok(obs)
    }
}

/// Zero-alloc writer encoding a `"VF"` v1 vision frame directly into a caller-supplied slice.
pub struct VisionFrameWriter<'a> {
    buf: &'a mut [u8],
    count: u8,
    pos: usize,
}

impl<'a> VisionFrameWriter<'a> {
    /// Starts a new vision frame in `buf` using `header` (`header.tag_count` is updated as tags
    /// are pushed).
    ///
    /// # Errors
    ///
    /// [`VisionError::InvalidHeader`] or [`VisionError::BufferTooSmall`].
    pub fn new(buf: &'a mut [u8], header: VisionFrameHeader) -> Result<Self, VisionError> {
        let mut hdr = header;
        hdr.tag_count = 0;
        hdr.validate()?;
        if buf.len() < VISION_HEADER_LEN + VISION_CRC_LEN {
            return Err(VisionError::BufferTooSmall);
        }
        let mut w = WireWriter::new(buf);
        w.bytes(&VISION_MAGIC)
            .and_then(|()| w.u8(VISION_VERSION))
            .and_then(|()| w.u8(hdr.flags))
            .and_then(|()| w.u16(hdr.sensor_id))
            .and_then(|()| w.u8(0))
            .and_then(|()| w.u8(0))
            .and_then(|()| w.u32(hdr.seq))
            .and_then(|()| w.u64(hdr.capture_ts_us))
            .and_then(|()| w.u32(hdr.detect_us))
            .and_then(|()| w.u16(hdr.frame_w))
            .and_then(|()| w.u16(hdr.frame_h))
            .ok_or(VisionError::BufferTooSmall)?;
        Ok(Self {
            buf,
            count: 0,
            pos: VISION_HEADER_LEN,
        })
    }

    /// Appends one validated [`TagObservation`].
    ///
    /// # Errors
    ///
    /// [`VisionError::TooManyTags`], [`VisionError::InvalidTag`], or [`VisionError::BufferTooSmall`].
    pub fn push(&mut self, obs: &TagObservation) -> Result<(), VisionError> {
        if usize::from(self.count) >= VISION_MAX_TAGS {
            return Err(VisionError::TooManyTags);
        }
        let end = self
            .pos
            .checked_add(TAG_OBS_LEN)
            .ok_or(VisionError::BufferTooSmall)?;
        if end.saturating_add(VISION_CRC_LEN) > self.buf.len() {
            return Err(VisionError::BufferTooSmall);
        }
        let dst = self
            .buf
            .get_mut(self.pos..end)
            .ok_or(VisionError::BufferTooSmall)?;
        obs.encode(dst)?;
        self.pos = end;
        self.count += 1;
        let _ = wr_u8(self.buf, 6, self.count);
        Ok(())
    }

    /// Number of observations written so far.
    #[must_use]
    pub const fn count(&self) -> u8 {
        self.count
    }

    /// Writes the trailing Castagnoli CRC-32C and returns the exact encoded frame slice.
    #[must_use]
    pub fn finish(self) -> &'a [u8] {
        let _ = write_crc32c(self.buf, self.pos);
        let end = self.pos.saturating_add(VISION_CRC_LEN);
        self.buf.get(..end).unwrap_or(self.buf)
    }
}

/// Zero-copy fail-closed decoded view of a `"VF"` v1 vision frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionFrameView<'a> {
    header: VisionFrameHeader,
    tags_bytes: &'a [u8],
}

impl<'a> VisionFrameView<'a> {
    /// Decodes and validates the header, exact length, trailing Castagnoli CRC-32C, and every
    /// [`TagObservation`] upfront (fail-closed).
    ///
    /// # Errors
    ///
    /// [`VisionError`].
    pub fn decode(bytes: &'a [u8]) -> Result<Self, VisionError> {
        if bytes.len() < VISION_HEADER_LEN + VISION_CRC_LEN {
            return Err(VisionError::Truncated);
        }
        if !has_magic(bytes, VISION_MAGIC) {
            return Err(VisionError::BadMagic);
        }
        if rd_u8(bytes, 2) != Some(VISION_VERSION) {
            return Err(VisionError::UnsupportedVersion);
        }
        let mut r = WireReader::new(bytes);
        let _ = r.array::<3>();
        let flags = r.u8().ok_or(VisionError::Truncated)?;
        let sensor_id = r.u16().ok_or(VisionError::Truncated)?;
        let tag_count = r.u8().ok_or(VisionError::Truncated)?;
        if r.u8().ok_or(VisionError::Truncated)? != 0 {
            return Err(VisionError::InvalidHeader);
        }
        let header = VisionFrameHeader {
            sensor_id,
            seq: r.u32().ok_or(VisionError::Truncated)?,
            capture_ts_us: r.u64().ok_or(VisionError::Truncated)?,
            detect_us: r.u32().ok_or(VisionError::Truncated)?,
            frame_w: r.u16().ok_or(VisionError::Truncated)?,
            frame_h: r.u16().ok_or(VisionError::Truncated)?,
            flags,
            tag_count,
        };
        header.validate()?;

        let expected = vision_frame_len(usize::from(header.tag_count));
        if bytes.len() < expected {
            return Err(VisionError::Truncated);
        }
        if bytes.len() > expected {
            return Err(VisionError::TrailingBytes);
        }

        let body_end = expected - VISION_CRC_LEN;
        if !verify_crc32c(bytes, body_end) {
            return Err(VisionError::BadCrc);
        }

        let tags_bytes = bytes
            .get(VISION_HEADER_LEN..body_end)
            .ok_or(VisionError::Truncated)?;
        let mut at = 0_usize;
        while at < tags_bytes.len() {
            let chunk = tags_bytes
                .get(at..at + TAG_OBS_LEN)
                .ok_or(VisionError::Truncated)?;
            let _ = TagObservation::decode_prefix(chunk)?;
            at += TAG_OBS_LEN;
        }
        Ok(Self { header, tags_bytes })
    }

    /// Validated frame header.
    #[must_use]
    pub const fn header(&self) -> VisionFrameHeader {
        self.header
    }

    /// Number of observations in this frame.
    #[must_use]
    pub const fn tag_count(&self) -> usize {
        self.header.tag_count as usize
    }

    /// Decodes the observation at `index`, or `None` if out of bounds.
    #[must_use]
    pub fn tag(&self, index: usize) -> Option<TagObservation> {
        let start = index.checked_mul(TAG_OBS_LEN)?;
        let end = start.checked_add(TAG_OBS_LEN)?;
        let slice = self.tags_bytes.get(start..end)?;
        TagObservation::decode_prefix(slice).ok()
    }

    /// Zero-alloc iterator over all decoded [`TagObservation`]s in this frame.
    #[must_use]
    pub const fn iter(&self) -> TagObservationIter<'a> {
        TagObservationIter {
            tags_bytes: self.tags_bytes,
            offset: 0,
        }
    }
}

/// Zero-alloc iterator yielding validated [`TagObservation`] entries from a [`VisionFrameView`].
#[derive(Clone, Copy, Debug)]
pub struct TagObservationIter<'a> {
    tags_bytes: &'a [u8],
    offset: usize,
}

impl Iterator for TagObservationIter<'_> {
    type Item = TagObservation;

    fn next(&mut self) -> Option<Self::Item> {
        let end = self.offset.checked_add(TAG_OBS_LEN)?;
        let slice = self.tags_bytes.get(self.offset..end)?;
        let obs = TagObservation::decode_prefix(slice).ok()?;
        self.offset = end;
        Some(obs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_frame_round_trips_2d_and_3d_poses_and_rejects_corrupt_or_bad_quat() {
        let hdr = VisionFrameHeader {
            sensor_id: 2,
            seq: 101,
            capture_ts_us: 987_654_321,
            detect_us: 1_450,
            frame_w: 640,
            frame_h: 480,
            flags: VISION_FLAG_CLOCK_LOCKED | VISION_FLAG_EXPOSURE_VALID,
            tag_count: 0,
        };
        let t0 = TagObservation::new_2d(7, 0, 190, [160, 240, 320, 240, 320, 400, 160, 400])
            .with_pose(
                [1_250 * 4096, -300 * 4096, 2_100 * 4096],
                [QUAT_Q14_ONE, 0, 0, 0],
            );
        let t1 = TagObservation::new_2d(14, 1, 140, [800, 120, 960, 120, 960, 280, 800, 280]);

        let mut buf = [0_u8; 256];
        let mut w = VisionFrameWriter::new(&mut buf, hdr).unwrap();
        w.push(&t0).unwrap();
        w.push(&t1).unwrap();
        let encoded = w.finish();
        assert_eq!(encoded.len(), vision_frame_len(2));

        let view = VisionFrameView::decode(encoded).unwrap();
        assert_eq!(view.header().sensor_id, 2);
        assert_eq!(view.header().seq, 101);
        assert_eq!(view.header().capture_ts_us, 987_654_321);
        assert_eq!(view.tag_count(), 2);
        assert_eq!(view.tag(0), Some(t0));
        assert_eq!(view.tag(1), Some(t1));
        assert_eq!(view.tag(2), None);
        let collected: [TagObservation; 2] = {
            let mut it = view.iter();
            [it.next().unwrap(), it.next().unwrap()]
        };
        assert_eq!(collected, [t0, t1]);

        // Flip 1 bit anywhere -> fail-closed BadCrc!
        let mut tampered = [0_u8; 256];
        let elen = encoded.len();
        tampered[..elen].copy_from_slice(encoded);
        tampered[VISION_HEADER_LEN + 5] ^= 0x02;
        assert_eq!(
            VisionFrameView::decode(&tampered[..elen]),
            Err(VisionError::BadCrc)
        );

        // Non-unit Q14 quaternion is rejected fail-closed!
        let bad_q = TagObservation::new_2d(1, 0, 100, [0; 8]).with_pose([0; 3], [1_000, 0, 0, 0]);
        assert_eq!(bad_q.validate(), Err(VisionError::InvalidTag));

        // 2D tag with non-zero pose field is rejected fail-closed!
        let mut bad_2d = TagObservation::new_2d(1, 0, 100, [0; 8]);
        bad_2d.translation_q12_mm[0] = 42;
        assert_eq!(bad_2d.validate(), Err(VisionError::InvalidTag));
    }
}
