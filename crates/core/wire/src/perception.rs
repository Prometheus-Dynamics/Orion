//! Zero-alloc `#![no_std]` fixed-point perception wire codecs (`"CB"` v1, `"VO"` v1).
//!
//! Two compact little-endian wire formats protected by trailing Castagnoli CRC-32C:
//! - [`ColorBlobHeader`] + [`BlobObservation`] via zero-copy [`ColorBlobWriter`] / [`ColorBlobView`]
//!   (`"CB"` v1, `28 + 20 * N + 4` bytes, up to [`COLOR_BLOB_MAX_BLOBS`] = 16 blobs): centroid,
//!   bounding box, pixel area, orientation angle, and Q8 elongation.
//! - [`VisualOdometryFrame`] (`"VO"` v1, 40 bytes): incremental fixed-point visual odometry
//!   delta (`dx_q4`, `dy_q4`, `yaw_cdeg`, `scale_q12`, `matches`, `inliers`, `vo_us`).
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{
    WireWriter, has_magic, rd_i16, rd_slice, rd_u8, rd_u16, rd_u32, rd_u64, verify_crc32c, wr_u8,
    write_crc32c,
};

/// Wire magic bytes for [`ColorBlobHeader`] frames.
pub const COLOR_BLOB_MAGIC: [u8; 2] = *b"CB";
/// Wire format version for `"CB"` frames.
pub const COLOR_BLOB_VERSION: u8 = 1;
/// Header length in bytes of a `"CB"` v1 frame.
pub const COLOR_BLOB_HEADER_LEN: usize = 28;
/// Encoded byte length of one [`BlobObservation`].
pub const BLOB_OBS_LEN: usize = 20;
/// Trailing Castagnoli CRC-32C length in bytes.
pub const PERCEPTION_CRC_LEN: usize = 4;
/// Maximum number of [`BlobObservation`] entries in one `"CB"` v1 frame.
pub const COLOR_BLOB_MAX_BLOBS: usize = 16;

/// Wire magic bytes for [`VisualOdometryFrame`].
pub const VISUAL_ODOM_MAGIC: [u8; 2] = *b"VO";
/// Wire format version for `"VO"` frames.
pub const VISUAL_ODOM_VERSION: u8 = 1;
/// Exact encoded byte length of [`VisualOdometryFrame`] (36 B body + 4 B CRC-32C).
pub const VISUAL_ODOM_LEN: usize = 40;
/// Q12 unity constant (`1.0 = 4_096`) for `VisualOdometryFrame::scale_q12`.
pub const VO_Q12_ONE: u16 = 4_096;
/// Maximum angle magnitude in centidegrees (`±180.00 deg`).
pub const PERCEPTION_MAX_ANGLE_CDEG: i16 = 18_000;

/// Blob flag: `capture_ts_us` is `ClockSync`-locked.
pub const BLOB_FLAG_CLOCK_LOCKED: u16 = 1 << 0;
/// Blob flag: detector found more than [`COLOR_BLOB_MAX_BLOBS`] blobs and kept the top N.
pub const BLOB_FLAG_TRUNCATED: u16 = 1 << 1;
/// Blob flag: sensor exposure metadata was valid.
pub const BLOB_FLAG_EXPOSURE_VALID: u16 = 1 << 2;
/// Mask of all defined `BLOB_FLAG_*` bits.
pub const BLOB_FLAGS_MASK: u16 =
    BLOB_FLAG_CLOCK_LOCKED | BLOB_FLAG_TRUNCATED | BLOB_FLAG_EXPOSURE_VALID;

/// VO flag: visual odometry delta estimate is valid (sufficient inliers).
pub const VO_FLAG_VALID: u16 = 1 << 0;
/// VO flag: `capture_ts_us` is `ClockSync`-locked.
pub const VO_FLAG_CLOCK_LOCKED: u16 = 1 << 1;
/// VO flag: frame initialized or reset the VO keyframe reference.
pub const VO_FLAG_KEYFRAME: u16 = 1 << 2;
/// VO flag: scene texture / corner count was low (higher drift expected).
pub const VO_FLAG_LOW_TEXTURE: u16 = 1 << 3;
/// VO flag: `scale_q12` contains a metric scale estimate.
pub const VO_FLAG_SCALE_VALID: u16 = 1 << 4;
/// Mask of all defined `VO_FLAG_*` bits.
pub const VO_FLAGS_MASK: u16 = VO_FLAG_VALID
    | VO_FLAG_CLOCK_LOCKED
    | VO_FLAG_KEYFRAME
    | VO_FLAG_LOW_TEXTURE
    | VO_FLAG_SCALE_VALID;

/// Exact encoded byte length of a `"CB"` v1 frame carrying `blob_count` observations.
#[must_use]
pub const fn color_blob_frame_len(blob_count: usize) -> usize {
    COLOR_BLOB_HEADER_LEN + blob_count * BLOB_OBS_LEN + PERCEPTION_CRC_LEN
}

/// Errors produced when validating, encoding, or decoding perception frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PerceptionError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required by header, count, or CRC trailer.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `"CB"` or `"VO"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Semantic header or field invariant failed.
    InvalidField,
    /// Attempted to push more than [`COLOR_BLOB_MAX_BLOBS`] blobs.
    TooManyBlobs,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
}

#[inline]
const fn angle_ok(v: i16) -> bool {
    v >= -PERCEPTION_MAX_ANGLE_CDEG && v <= PERCEPTION_MAX_ANGLE_CDEG
}

/// Header of a `"CB"` v1 color-blob detection frame (28 bytes LE).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColorBlobHeader {
    /// Monotonic frame sequence number (`>= 1`).
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Logical camera/sensor identifier.
    pub sensor_id: u16,
    /// Color threshold / pipeline gate identifier.
    pub gate_id: u16,
    /// Sensor frame width in pixels (`> 0`).
    pub frame_w: u16,
    /// Sensor frame height in pixels (`> 0`).
    pub frame_h: u16,
    /// Number of [`BlobObservation`] entries (`0..=16`).
    pub blob_count: u8,
    /// Status flag bitmask (`BLOB_FLAG_*`).
    pub flags: u16,
}

impl ColorBlobHeader {
    /// Validates header invariants.
    ///
    /// # Errors
    ///
    /// [`PerceptionError::InvalidField`].
    pub const fn validate(&self) -> Result<(), PerceptionError> {
        if self.seq == 0
            || self.frame_w == 0
            || self.frame_h == 0
            || (self.blob_count as usize) > COLOR_BLOB_MAX_BLOBS
            || (self.flags & !BLOB_FLAGS_MASK) != 0
        {
            return Err(PerceptionError::InvalidField);
        }
        Ok(())
    }
}

/// Compact 20-byte fixed-point color blob observation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobObservation {
    /// Centroid X in Q4 pixels (`16 = 1.0 px`).
    pub cx_q4: u16,
    /// Centroid Y in Q4 pixels (`16 = 1.0 px`).
    pub cy_q4: u16,
    /// Bounding box top-left X in pixels.
    pub bbox_x: u16,
    /// Bounding box top-left Y in pixels.
    pub bbox_y: u16,
    /// Bounding box width in pixels (`> 0`).
    pub bbox_w: u16,
    /// Bounding box height in pixels (`> 0`).
    pub bbox_h: u16,
    /// Filled blob area in pixels (`> 0`).
    pub area_px: u32,
    /// Principal-axis orientation angle in centidegrees (`-18_000..=18_000`).
    pub angle_cdeg: i16,
    /// Major/minor axis elongation ratio in Q8 (`256 = 1.0`, or `0` if uncomputed).
    pub elongation_q8: u16,
}

impl BlobObservation {
    /// Validates observation invariants.
    ///
    /// # Errors
    ///
    /// [`PerceptionError::InvalidField`].
    pub const fn validate(&self) -> Result<(), PerceptionError> {
        if self.bbox_w == 0 || self.bbox_h == 0 || self.area_px == 0 || !angle_ok(self.angle_cdeg) {
            return Err(PerceptionError::InvalidField);
        }
        Ok(())
    }

    fn write_to(&self, dst: &mut [u8]) -> Option<()> {
        let mut w = WireWriter::new(dst);
        w.u16(self.cx_q4)?;
        w.u16(self.cy_q4)?;
        w.u16(self.bbox_x)?;
        w.u16(self.bbox_y)?;
        w.u16(self.bbox_w)?;
        w.u16(self.bbox_h)?;
        w.u32(self.area_px)?;
        w.i16(self.angle_cdeg)?;
        w.u16(self.elongation_q8)?;
        Some(())
    }

    fn read_from(src: &[u8]) -> Result<Self, PerceptionError> {
        let obs = Self {
            cx_q4: rd_u16(src, 0).ok_or(PerceptionError::Truncated)?,
            cy_q4: rd_u16(src, 2).ok_or(PerceptionError::Truncated)?,
            bbox_x: rd_u16(src, 4).ok_or(PerceptionError::Truncated)?,
            bbox_y: rd_u16(src, 6).ok_or(PerceptionError::Truncated)?,
            bbox_w: rd_u16(src, 8).ok_or(PerceptionError::Truncated)?,
            bbox_h: rd_u16(src, 10).ok_or(PerceptionError::Truncated)?,
            area_px: rd_u32(src, 12).ok_or(PerceptionError::Truncated)?,
            angle_cdeg: rd_i16(src, 16).ok_or(PerceptionError::Truncated)?,
            elongation_q8: rd_u16(src, 18).ok_or(PerceptionError::Truncated)?,
        };
        obs.validate()?;
        Ok(obs)
    }
}

/// Zero-alloc streaming encoder for `"CB"` v1 color-blob frames.
pub struct ColorBlobWriter<'a> {
    dst: &'a mut [u8],
    count: usize,
}

impl<'a> ColorBlobWriter<'a> {
    /// Starts encoding a `"CB"` v1 frame into `dst`.
    ///
    /// # Errors
    ///
    /// [`PerceptionError::BufferTooSmall`] or [`PerceptionError::InvalidField`].
    pub fn new(dst: &'a mut [u8], mut hdr: ColorBlobHeader) -> Result<Self, PerceptionError> {
        hdr.blob_count = 0;
        hdr.validate()?;
        if dst.len() < color_blob_frame_len(0) {
            return Err(PerceptionError::BufferTooSmall);
        }
        {
            let mut w = WireWriter::new(dst);
            w.bytes(&COLOR_BLOB_MAGIC)
                .ok_or(PerceptionError::BufferTooSmall)?;
            w.u8(COLOR_BLOB_VERSION)
                .ok_or(PerceptionError::BufferTooSmall)?;
            w.u8(0).ok_or(PerceptionError::BufferTooSmall)?;
            w.u16(hdr.sensor_id)
                .ok_or(PerceptionError::BufferTooSmall)?;
            w.u16(hdr.gate_id).ok_or(PerceptionError::BufferTooSmall)?;
            w.u32(hdr.seq).ok_or(PerceptionError::BufferTooSmall)?;
            w.u64(hdr.capture_ts_us)
                .ok_or(PerceptionError::BufferTooSmall)?;
            w.u16(hdr.frame_w).ok_or(PerceptionError::BufferTooSmall)?;
            w.u16(hdr.frame_h).ok_or(PerceptionError::BufferTooSmall)?;
            w.u16(hdr.flags).ok_or(PerceptionError::BufferTooSmall)?;
            w.u16(0).ok_or(PerceptionError::BufferTooSmall)?;
        }
        Ok(Self { dst, count: 0 })
    }

    /// Appends one validated [`BlobObservation`].
    ///
    /// # Errors
    ///
    /// [`PerceptionError::TooManyBlobs`], [`PerceptionError::BufferTooSmall`], or
    /// [`PerceptionError::InvalidField`].
    pub fn push(&mut self, obs: &BlobObservation) -> Result<(), PerceptionError> {
        obs.validate()?;
        if self.count >= COLOR_BLOB_MAX_BLOBS {
            return Err(PerceptionError::TooManyBlobs);
        }
        let next = self.count + 1;
        if self.dst.len() < color_blob_frame_len(next) {
            return Err(PerceptionError::BufferTooSmall);
        }
        let off = COLOR_BLOB_HEADER_LEN + self.count * BLOB_OBS_LEN;
        let slot = self
            .dst
            .get_mut(off..off + BLOB_OBS_LEN)
            .ok_or(PerceptionError::BufferTooSmall)?;
        obs.write_to(slot).ok_or(PerceptionError::BufferTooSmall)?;
        self.count = next;
        Ok(())
    }

    /// Finalizes `blob_count`, appends Castagnoli CRC-32C, and returns the exact encoded slice.
    #[must_use]
    pub fn finish(self) -> &'a [u8] {
        let _ = wr_u8(self.dst, 3, self.count as u8);
        let body_len = COLOR_BLOB_HEADER_LEN + self.count * BLOB_OBS_LEN;
        let _ = write_crc32c(self.dst, body_len);
        self.dst.get(..body_len + PERCEPTION_CRC_LEN).unwrap_or(&[])
    }
}

/// Zero-copy validated view over a `"CB"` v1 color-blob frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColorBlobView<'a> {
    header: ColorBlobHeader,
    blobs_raw: &'a [u8],
}

impl<'a> ColorBlobView<'a> {
    /// Decodes and validates a `"CB"` v1 frame in place, verifying CRC-32C and every blob entry.
    ///
    /// # Errors
    ///
    /// [`PerceptionError`].
    pub fn decode(src: &'a [u8]) -> Result<Self, PerceptionError> {
        if src.len() < color_blob_frame_len(0) {
            return Err(PerceptionError::Truncated);
        }
        if !has_magic(src, COLOR_BLOB_MAGIC) {
            return Err(PerceptionError::BadMagic);
        }
        if rd_u8(src, 2) != Some(COLOR_BLOB_VERSION) {
            return Err(PerceptionError::UnsupportedVersion);
        }
        let count_u8 = rd_u8(src, 3).ok_or(PerceptionError::Truncated)?;
        let count = usize::from(count_u8);
        if count > COLOR_BLOB_MAX_BLOBS {
            return Err(PerceptionError::InvalidField);
        }
        let want = color_blob_frame_len(count);
        if src.len() < want {
            return Err(PerceptionError::Truncated);
        }
        if src.len() > want {
            return Err(PerceptionError::TrailingBytes);
        }
        let body_len = want - PERCEPTION_CRC_LEN;
        if !verify_crc32c(src, body_len) {
            return Err(PerceptionError::BadCrc);
        }
        if rd_u16(src, 26) != Some(0) {
            return Err(PerceptionError::InvalidField);
        }
        let header = ColorBlobHeader {
            seq: rd_u32(src, 8).ok_or(PerceptionError::Truncated)?,
            capture_ts_us: rd_u64(src, 12).ok_or(PerceptionError::Truncated)?,
            sensor_id: rd_u16(src, 4).ok_or(PerceptionError::Truncated)?,
            gate_id: rd_u16(src, 6).ok_or(PerceptionError::Truncated)?,
            frame_w: rd_u16(src, 20).ok_or(PerceptionError::Truncated)?,
            frame_h: rd_u16(src, 22).ok_or(PerceptionError::Truncated)?,
            blob_count: count_u8,
            flags: rd_u16(src, 24).ok_or(PerceptionError::Truncated)?,
        };
        header.validate()?;
        let blobs_raw =
            rd_slice(src, COLOR_BLOB_HEADER_LEN, body_len).ok_or(PerceptionError::Truncated)?;
        for chunk in blobs_raw.as_chunks::<BLOB_OBS_LEN>().0 {
            let _ = BlobObservation::read_from(chunk)?;
        }
        Ok(Self { header, blobs_raw })
    }

    /// Validated frame header.
    #[must_use]
    pub const fn header(&self) -> ColorBlobHeader {
        self.header
    }

    /// Number of blob observations in this frame.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.header.blob_count as usize
    }

    /// Returns `true` when zero blobs were detected.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.header.blob_count == 0
    }

    /// Decodes the `index`-th [`BlobObservation`] zero-alloc.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<BlobObservation> {
        if index >= self.len() {
            return None;
        }
        let off = index.checked_mul(BLOB_OBS_LEN)?;
        let slice = rd_slice(self.blobs_raw, off, off.checked_add(BLOB_OBS_LEN)?)?;
        BlobObservation::read_from(slice).ok()
    }

    /// Zero-alloc iterator over all [`BlobObservation`] entries in this frame.
    #[must_use]
    pub fn iter(&self) -> BlobObservationIter<'a> {
        BlobObservationIter {
            raw: self.blobs_raw,
            index: 0,
            len: self.len(),
        }
    }
}

/// Zero-alloc iterator over [`BlobObservation`] entries inside a [`ColorBlobView`].
#[derive(Clone, Copy, Debug)]
pub struct BlobObservationIter<'a> {
    raw: &'a [u8],
    index: usize,
    len: usize,
}

impl Iterator for BlobObservationIter<'_> {
    type Item = BlobObservation;

    fn next(&mut self) -> Option<Self::Item> {
        if self.index >= self.len {
            return None;
        }
        let off = self.index.checked_mul(BLOB_OBS_LEN)?;
        self.index += 1;
        let slice = rd_slice(self.raw, off, off.checked_add(BLOB_OBS_LEN)?)?;
        BlobObservation::read_from(slice).ok()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.len.saturating_sub(self.index);
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for BlobObservationIter<'_> {}

/// Fixed-point incremental visual odometry frame (`"VO"` v1, 40 B LE + CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisualOdometryFrame {
    /// Monotonic frame sequence number (`>= 1`).
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Logical camera/sensor identifier.
    pub sensor_id: u16,
    /// On-device feature-matching + RANSAC compute latency in microseconds.
    pub vo_us: u32,
    /// Total feature descriptor matches fed to RANSAC.
    pub matches: u16,
    /// RANSAC consensus inlier count (`<= matches`).
    pub inliers: u16,
    /// Incremental X displacement in Q4 millimeters (`16 = 1.0 mm`).
    pub dx_q4: i16,
    /// Incremental Y displacement in Q4 millimeters (`16 = 1.0 mm`).
    pub dy_q4: i16,
    /// Incremental yaw change in centidegrees (`-18_000..=18_000`).
    pub yaw_cdeg: i16,
    /// Scale factor in Q12 (`4_096 = 1.0`).
    pub scale_q12: u16,
    /// Status flag bitmask (`VO_FLAG_*`).
    pub flags: u16,
}

impl VisualOdometryFrame {
    /// Returns `true` when `VO_FLAG_VALID` is set.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        (self.flags & VO_FLAG_VALID) != 0
    }

    /// Validates all semantic invariants of this VO frame.
    ///
    /// # Errors
    ///
    /// [`PerceptionError::InvalidField`].
    pub const fn validate(&self) -> Result<(), PerceptionError> {
        if self.seq == 0
            || self.inliers > self.matches
            || !angle_ok(self.yaw_cdeg)
            || (self.flags & !VO_FLAGS_MASK) != 0
        {
            return Err(PerceptionError::InvalidField);
        }
        Ok(())
    }

    /// Encodes into `dst` (requires `dst.len() >= VISUAL_ODOM_LEN` = 40 B) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PerceptionError::BufferTooSmall`] or [`PerceptionError::InvalidField`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, PerceptionError> {
        self.validate()?;
        if dst.len() < VISUAL_ODOM_LEN {
            return Err(PerceptionError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&VISUAL_ODOM_MAGIC)
            .ok_or(PerceptionError::BufferTooSmall)?;
        w.u8(VISUAL_ODOM_VERSION)
            .ok_or(PerceptionError::BufferTooSmall)?;
        w.u8(0).ok_or(PerceptionError::BufferTooSmall)?;
        w.u16(self.sensor_id)
            .ok_or(PerceptionError::BufferTooSmall)?;
        w.u16(self.flags).ok_or(PerceptionError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(PerceptionError::BufferTooSmall)?;
        w.u64(self.capture_ts_us)
            .ok_or(PerceptionError::BufferTooSmall)?;
        w.u32(self.vo_us).ok_or(PerceptionError::BufferTooSmall)?;
        w.u16(self.matches).ok_or(PerceptionError::BufferTooSmall)?;
        w.u16(self.inliers).ok_or(PerceptionError::BufferTooSmall)?;
        w.i16(self.dx_q4).ok_or(PerceptionError::BufferTooSmall)?;
        w.i16(self.dy_q4).ok_or(PerceptionError::BufferTooSmall)?;
        w.i16(self.yaw_cdeg)
            .ok_or(PerceptionError::BufferTooSmall)?;
        w.u16(self.scale_q12)
            .ok_or(PerceptionError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(PerceptionError::BufferTooSmall)
    }

    /// Decodes and validates a [`VisualOdometryFrame`] from `src`, verifying trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PerceptionError`].
    pub fn decode(src: &[u8]) -> Result<Self, PerceptionError> {
        if src.len() < VISUAL_ODOM_LEN {
            return Err(PerceptionError::Truncated);
        }
        if src.len() > VISUAL_ODOM_LEN {
            return Err(PerceptionError::TrailingBytes);
        }
        if !has_magic(src, VISUAL_ODOM_MAGIC) {
            return Err(PerceptionError::BadMagic);
        }
        if rd_u8(src, 2) != Some(VISUAL_ODOM_VERSION) {
            return Err(PerceptionError::UnsupportedVersion);
        }
        if rd_u8(src, 3) != Some(0) {
            return Err(PerceptionError::InvalidField);
        }
        if !verify_crc32c(src, 36) {
            return Err(PerceptionError::BadCrc);
        }
        let frame = Self {
            seq: rd_u32(src, 8).ok_or(PerceptionError::Truncated)?,
            capture_ts_us: rd_u64(src, 12).ok_or(PerceptionError::Truncated)?,
            sensor_id: rd_u16(src, 4).ok_or(PerceptionError::Truncated)?,
            vo_us: rd_u32(src, 20).ok_or(PerceptionError::Truncated)?,
            matches: rd_u16(src, 24).ok_or(PerceptionError::Truncated)?,
            inliers: rd_u16(src, 26).ok_or(PerceptionError::Truncated)?,
            dx_q4: rd_i16(src, 28).ok_or(PerceptionError::Truncated)?,
            dy_q4: rd_i16(src, 30).ok_or(PerceptionError::Truncated)?,
            yaw_cdeg: rd_i16(src, 32).ok_or(PerceptionError::Truncated)?,
            scale_q12: rd_u16(src, 34).ok_or(PerceptionError::Truncated)?,
            flags: rd_u16(src, 6).ok_or(PerceptionError::Truncated)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn color_blob_frame_roundtrip_and_fail_closed() {
        let hdr = ColorBlobHeader {
            seq: 5,
            capture_ts_us: 1_700_000_222_000,
            sensor_id: 1,
            gate_id: 3,
            frame_w: 640,
            frame_h: 480,
            blob_count: 0,
            flags: BLOB_FLAG_CLOCK_LOCKED | BLOB_FLAG_EXPOSURE_VALID,
        };
        let b0 = BlobObservation {
            cx_q4: 320 << 4,
            cy_q4: 240 << 4,
            bbox_x: 300,
            bbox_y: 220,
            bbox_w: 40,
            bbox_h: 40,
            area_px: 1_240,
            angle_cdeg: 4_500,
            elongation_q8: 320,
        };
        let b1 = BlobObservation {
            cx_q4: 110 << 4,
            cy_q4: 95 << 4,
            bbox_x: 96,
            bbox_y: 80,
            bbox_w: 28,
            bbox_h: 30,
            area_px: 620,
            angle_cdeg: -2_100,
            elongation_q8: 290,
        };
        let mut buf = [0_u8; 128];
        let mut w = ColorBlobWriter::new(&mut buf, hdr).unwrap();
        w.push(&b0).unwrap();
        w.push(&b1).unwrap();
        let enc = w.finish();
        assert_eq!(enc.len(), color_blob_frame_len(2));

        let view = ColorBlobView::decode(enc).unwrap();
        assert_eq!(view.len(), 2);
        assert_eq!(view.get(0), Some(b0));
        assert_eq!(view.get(1), Some(b1));
        assert_eq!(view.iter().count(), 2);

        let mut bad = [0_u8; 128];
        bad[..enc.len()].copy_from_slice(enc);
        bad[35] ^= 0x20;
        assert_eq!(
            ColorBlobView::decode(&bad[..enc.len()]),
            Err(PerceptionError::BadCrc)
        );
        assert_eq!(
            ColorBlobView::decode(&enc[..enc.len() - 1]),
            Err(PerceptionError::Truncated)
        );
    }

    #[test]
    fn visual_odometry_roundtrip_and_fail_closed() {
        let vo = VisualOdometryFrame {
            seq: 19,
            capture_ts_us: 1_700_000_333_000,
            sensor_id: 2,
            vo_us: 1_420,
            matches: 96,
            inliers: 78,
            dx_q4: 320, // +20.0 mm
            dy_q4: -48, // -3.0 mm
            yaw_cdeg: 150,
            scale_q12: VO_Q12_ONE,
            flags: VO_FLAG_VALID | VO_FLAG_CLOCK_LOCKED | VO_FLAG_SCALE_VALID,
        };
        let mut buf = [0_u8; VISUAL_ODOM_LEN + 4];
        let n = vo.encode(&mut buf).unwrap();
        assert_eq!(n, VISUAL_ODOM_LEN);
        assert_eq!(VisualOdometryFrame::decode(&buf[..n]), Ok(vo));

        let mut bad = buf;
        bad[29] ^= 0x04;
        assert_eq!(
            VisualOdometryFrame::decode(&bad[..n]),
            Err(PerceptionError::BadCrc)
        );

        let mut inv = vo;
        inv.inliers = 97; // > matches
        assert_eq!(inv.encode(&mut buf), Err(PerceptionError::InvalidField));
        let mut inv = vo;
        inv.yaw_cdeg = 18_001;
        assert_eq!(inv.encode(&mut buf), Err(PerceptionError::InvalidField));
    }
}
