//! Zero-alloc `#![no_std]` dense 64-tag vision batch frame (`"DT"` v1) wire codec.
//!
//! Designed for low-latency MCU-to-MCU sharing of up to 64 fiducial detections and optional
//! fixed-point 6-DOF poses over USB-NCM, Ethernet, Wi-Fi, or USB-UART. A 64-bit `pose_mask`
//! in the header packs 6-DOF poses only for the detections that actually have one, keeping a
//! 64-tag 2D frame at `1,580` bytes and a full 64-tag + 64-pose frame at `3,116` bytes.
//!
//! ## Wire layout (all little-endian)
//!
//! **Header ([`DENSE_TAG_HEADER_LEN`] = 40 bytes):**
//! ```text
//! [0..2]   magic          = *b"DT"
//! [2]      version        = 1
//! [3]      flags          = u8 (DENSE_TAG_FLAG_*, upper bits 0)
//! [4..8]   source_node_id = u32 LE (!= 0)
//! [8..10]  sensor_id      = u16 LE
//! [10]     tag_count      = u8 (0..=64)
//! [11]     pose_count     = u8 (0..=64, == pose_mask.count_ones(), <= tag_count)
//! [12..16] seq            = u32 LE
//! [16..24] capture_ts_us  = u64 LE
//! [24..28] detect_us      = u32 LE
//! [28..30] frame_w        = u16 LE (> 0)
//! [30..32] frame_h        = u16 LE (> 0)
//! [32..40] pose_mask      = u64 LE (bit i == 1 iff tag i carries a 6-DOF pose)
//! ```
//!
//! **2D Detections (`tag_count` × [`DENSE_TAG_2D_LEN`] = 24 bytes each):**
//! ```text
//! [0..2]   tag_id             = u16 LE
//! [2]      family_id          = u8 (`tag_family::*`)
//! [3]      hamming            = u8 (0..=8)
//! [4..6]   decision_margin_q4 = u16 LE (Q12.4 margin)
//! [6..8]   reserved           = [0, 0]
//! [8..24]  corners_q4         = [i16; 8] LE (4 (x, y) corners in Q12.4 subpixel units)
//! ```
//!
//! **Optional 6-DOF Poses (`pose_count` × [`DENSE_TAG_POSE_LEN`] = 24 bytes each, ascending bit
//! order of `pose_mask`):**
//! ```text
//! [0..12]  translation_q12_mm = [i32; 3] LE (Q12 fixed-point mm)
//! [12..20] quat_q14           = [i16; 4] LE (Q2.14 unit [w, x, y, z])
//! [20..22] reproj_err_q8      = u16 LE (reprojection error in Q8.8 px)
//! [22..24] reserved           = [0, 0]
//! ```
//!
//! **Trailer ([`MESH_CRC_LEN`] = 4 bytes):**
//! Castagnoli CRC-32C (`u32` LE) covering `[0 .. end - 4]`.

use crate::crc32c;
use crate::vision::MAX_TAG_HAMMING;

use super::{MESH_CRC_LEN, MeshError};

/// Magic bytes starting every encoded dense tag batch frame: `"DT"`.
pub const DENSE_TAG_BATCH_MAGIC: [u8; 2] = *b"DT";

/// Current dense tag batch wire format version.
pub const DENSE_TAG_BATCH_VERSION: u8 = 1;

/// Fixed byte length of the dense tag batch header.
pub const DENSE_TAG_HEADER_LEN: usize = 40;

/// Fixed byte length of one encoded [`DenseTag2d`].
pub const DENSE_TAG_2D_LEN: usize = 24;

/// Fixed byte length of one encoded [`DenseTagPose`].
pub const DENSE_TAG_POSE_LEN: usize = 24;

/// Maximum number of fiducial detections carried in one [`DenseTagBatchFrame`].
pub const DENSE_TAG_MAX_DETECTIONS: usize = 64;

/// Maximum wire length in bytes (`64` detections + `64` 6-DOF poses + header + CRC = `3,116`).
pub const DENSE_TAG_BATCH_MAX_LEN: usize =
    dense_tag_batch_len(DENSE_TAG_MAX_DETECTIONS, DENSE_TAG_MAX_DETECTIONS);

/// Header flag: sensor clock is locked via 2-way `ClockSync`.
pub const DENSE_TAG_FLAG_CLOCK_LOCKED: u8 = 0x01;
/// Header flag: exposure midpoint timestamp is calibrated.
pub const DENSE_TAG_FLAG_EXPOSURE_VALID: u8 = 0x02;
/// Header flag: detector saw more than 64 tags and truncated this batch.
pub const DENSE_TAG_FLAG_TRUNCATED: u8 = 0x04;
/// Header flag: batch contains detections from multiple fiducial families.
pub const DENSE_TAG_FLAG_MULTI_FAMILY: u8 = 0x08;

/// Bitmask of all defined `DENSE_TAG_FLAG_*` bits.
pub const DENSE_TAG_FLAGS_MASK: u8 = DENSE_TAG_FLAG_CLOCK_LOCKED
    | DENSE_TAG_FLAG_EXPOSURE_VALID
    | DENSE_TAG_FLAG_TRUNCATED
    | DENSE_TAG_FLAG_MULTI_FAMILY;

/// Minimum accepted squared norm for a Q14 unit quaternion (`~0.945^2 * 16384^2`).
const QUAT_NORM_SQ_MIN: i64 = 240_000_000;
/// Maximum accepted squared norm for a Q14 unit quaternion (`~1.057^2 * 16384^2`).
const QUAT_NORM_SQ_MAX: i64 = 300_000_000;

/// Compact fiducial tag family identifiers for [`DenseTag2d::family_id`].
pub mod tag_family {
    /// Family unspecified or custom.
    pub const UNKNOWN: u8 = 0;
    /// 36h11 square fiducial family.
    pub const TAG_36H11: u8 = 1;
    /// 16h5 square fiducial family.
    pub const TAG_16H5: u8 = 2;
    /// 25h9 square fiducial family.
    pub const TAG_25H9: u8 = 3;
    /// Standard 41h12 fiducial family.
    pub const TAG_STANDARD_41H12: u8 = 4;
    /// Circle 21h7 fiducial family.
    pub const TAG_CIRCLE_21H7: u8 = 5;
}

/// Exact encoded wire length in bytes for `tag_count` detections and `pose_count` poses.
#[must_use]
pub const fn dense_tag_batch_len(tag_count: usize, pose_count: usize) -> usize {
    DENSE_TAG_HEADER_LEN
        + (tag_count * DENSE_TAG_2D_LEN)
        + (pose_count * DENSE_TAG_POSE_LEN)
        + MESH_CRC_LEN
}

/// Header describing one dense fiducial detection batch from a mesh camera host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DenseTagBatchHeader {
    /// Originating mesh peer `node_id` (`!= 0`).
    pub source_node_id: u32,
    /// Logical sensor index on the originating node.
    pub sensor_id: u16,
    /// Monotonic frame sequence number per source.
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// On-device detection + pose latency in microseconds.
    pub detect_us: u32,
    /// Sensor image width in pixels (`> 0`).
    pub frame_w: u16,
    /// Sensor image height in pixels (`> 0`).
    pub frame_h: u16,
    /// Status flag bitmask (`DENSE_TAG_FLAG_*`).
    pub flags: u8,
    /// Number of [`DenseTag2d`] entries (`0..=64`).
    pub tag_count: u8,
    /// Number of [`DenseTagPose`] entries (`0..=64`, must equal `pose_mask.count_ones()`).
    pub pose_count: u8,
    /// Bitmask where bit `i` is `1` iff detection `i` carries a 6-DOF [`DenseTagPose`].
    pub pose_mask: u64,
}

impl DenseTagBatchHeader {
    /// Validates all header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), MeshError> {
        if self.source_node_id == 0
            || (self.flags & !DENSE_TAG_FLAGS_MASK) != 0
            || self.frame_w == 0
            || self.frame_h == 0
            || (self.tag_count as usize) > DENSE_TAG_MAX_DETECTIONS
            || self.pose_count > self.tag_count
        {
            return Err(MeshError::InvalidHeader);
        }
        let allowed_mask = if self.tag_count == 64 {
            u64::MAX
        } else {
            (1_u64 << self.tag_count) - 1
        };
        if (self.pose_mask & !allowed_mask) != 0 {
            return Err(MeshError::InvalidHeader);
        }
        if self.pose_mask.count_ones() != self.pose_count as u32 {
            return Err(MeshError::InvalidHeader);
        }
        Ok(())
    }

    fn write_into(&self, dst: &mut [u8]) {
        dst[0..2].copy_from_slice(&DENSE_TAG_BATCH_MAGIC);
        dst[2] = DENSE_TAG_BATCH_VERSION;
        dst[3] = self.flags;
        dst[4..8].copy_from_slice(&self.source_node_id.to_le_bytes());
        dst[8..10].copy_from_slice(&self.sensor_id.to_le_bytes());
        dst[10] = self.tag_count;
        dst[11] = self.pose_count;
        dst[12..16].copy_from_slice(&self.seq.to_le_bytes());
        dst[16..24].copy_from_slice(&self.capture_ts_us.to_le_bytes());
        dst[24..28].copy_from_slice(&self.detect_us.to_le_bytes());
        dst[28..30].copy_from_slice(&self.frame_w.to_le_bytes());
        dst[30..32].copy_from_slice(&self.frame_h.to_le_bytes());
        dst[32..40].copy_from_slice(&self.pose_mask.to_le_bytes());
    }
}

/// Compact 24-byte 2D fiducial detection record (zero floats).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DenseTag2d {
    /// Decoded fiducial marker identifier.
    pub tag_id: u16,
    /// Fiducial family identifier (`tag_family::*`).
    pub family_id: u8,
    /// Bit error count (`0..=8`).
    pub hamming: u8,
    /// Decision margin in Q12.4 fixed-point units (`1/16`).
    pub decision_margin_q4: u16,
    /// Four corners `[x0, y0, x1, y1, x2, y2, x3, y3]` in Q12.4 subpixel units (`1/16 px`).
    pub corners_q4: [i16; 8],
}

impl DenseTag2d {
    /// Zeroed placeholder detection for `const` array initialization.
    pub const EMPTY: Self = Self {
        tag_id: 0,
        family_id: tag_family::UNKNOWN,
        hamming: 0,
        decision_margin_q4: 0,
        corners_q4: [0; 8],
    };

    /// Validates Hamming distance bounds.
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidTag`].
    pub const fn validate(&self) -> Result<(), MeshError> {
        if self.hamming > MAX_TAG_HAMMING {
            return Err(MeshError::InvalidTag);
        }
        Ok(())
    }

    /// Encodes this 2D detection into exactly 24 little-endian bytes.
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidTag`] or [`MeshError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, MeshError> {
        self.validate()?;
        if dst.len() < DENSE_TAG_2D_LEN {
            return Err(MeshError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&self.tag_id.to_le_bytes());
        dst[2] = self.family_id;
        dst[3] = self.hamming;
        dst[4..6].copy_from_slice(&self.decision_margin_q4.to_le_bytes());
        dst[6] = 0;
        dst[7] = 0;
        for (i, &c) in self.corners_q4.iter().enumerate() {
            let off = 8 + i * 2;
            dst[off..off + 2].copy_from_slice(&c.to_le_bytes());
        }
        Ok(DENSE_TAG_2D_LEN)
    }

    /// Decodes one 24-byte [`DenseTag2d`] from the prefix of `src`.
    ///
    /// # Errors
    ///
    /// [`MeshError::Truncated`] or [`MeshError::InvalidTag`].
    pub fn decode_prefix(src: &[u8]) -> Result<Self, MeshError> {
        if src.len() < DENSE_TAG_2D_LEN {
            return Err(MeshError::Truncated);
        }
        if src[6] != 0 || src[7] != 0 {
            return Err(MeshError::InvalidTag);
        }
        let mut corners_q4 = [0_i16; 8];
        for (i, slot) in corners_q4.iter_mut().enumerate() {
            let off = 8 + i * 2;
            *slot = i16::from_le_bytes([src[off], src[off + 1]]);
        }
        let tag = Self {
            tag_id: u16::from_le_bytes([src[0], src[1]]),
            family_id: src[2],
            hamming: src[3],
            decision_margin_q4: u16::from_le_bytes([src[4], src[5]]),
            corners_q4,
        };
        tag.validate()?;
        Ok(tag)
    }
}

/// Compact 24-byte fixed-point 6-DOF pose record attached to a [`DenseTag2d`] via `pose_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DenseTagPose {
    /// 3D translation `[tx, ty, tz]` in Q12 fixed-point millimeters (`1/4096 mm`).
    pub translation_q12_mm: [i32; 3],
    /// Unit orientation quaternion `[qw, qx, qy, qz]` in Q2.14 (`1.0 == 16384`).
    pub quat_q14: [i16; 4],
    /// Reprojection RMS error in Q8.8 pixels (`1/256 px`).
    pub reproj_err_q8: u16,
}

impl DenseTagPose {
    /// Identity zero-translation placeholder pose for `const` array initialization.
    pub const IDENTITY: Self = Self {
        translation_q12_mm: [0; 3],
        quat_q14: [16_384, 0, 0, 0],
        reproj_err_q8: 0,
    };

    /// Validates Q14 unit-quaternion norm invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidPose`].
    pub const fn validate(&self) -> Result<(), MeshError> {
        let w = self.quat_q14[0] as i64;
        let x = self.quat_q14[1] as i64;
        let y = self.quat_q14[2] as i64;
        let z = self.quat_q14[3] as i64;
        let norm_sq = w * w + x * x + y * y + z * z;
        if norm_sq < QUAT_NORM_SQ_MIN || norm_sq > QUAT_NORM_SQ_MAX {
            return Err(MeshError::InvalidPose);
        }
        Ok(())
    }

    /// Encodes this 6-DOF pose into exactly 24 little-endian bytes.
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidPose`] or [`MeshError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, MeshError> {
        self.validate()?;
        if dst.len() < DENSE_TAG_POSE_LEN {
            return Err(MeshError::BufferTooSmall);
        }
        for (i, &t) in self.translation_q12_mm.iter().enumerate() {
            let off = i * 4;
            dst[off..off + 4].copy_from_slice(&t.to_le_bytes());
        }
        for (i, &q) in self.quat_q14.iter().enumerate() {
            let off = 12 + i * 2;
            dst[off..off + 2].copy_from_slice(&q.to_le_bytes());
        }
        dst[20..22].copy_from_slice(&self.reproj_err_q8.to_le_bytes());
        dst[22] = 0;
        dst[23] = 0;
        Ok(DENSE_TAG_POSE_LEN)
    }

    /// Decodes one 24-byte [`DenseTagPose`] from the prefix of `src`.
    ///
    /// # Errors
    ///
    /// [`MeshError::Truncated`] or [`MeshError::InvalidPose`].
    pub fn decode_prefix(src: &[u8]) -> Result<Self, MeshError> {
        if src.len() < DENSE_TAG_POSE_LEN {
            return Err(MeshError::Truncated);
        }
        if src[22] != 0 || src[23] != 0 {
            return Err(MeshError::InvalidPose);
        }
        let mut translation_q12_mm = [0_i32; 3];
        for (i, slot) in translation_q12_mm.iter_mut().enumerate() {
            let off = i * 4;
            *slot = i32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]]);
        }
        let mut quat_q14 = [0_i16; 4];
        for (i, slot) in quat_q14.iter_mut().enumerate() {
            let off = 12 + i * 2;
            *slot = i16::from_le_bytes([src[off], src[off + 1]]);
        }
        let pose = Self {
            translation_q12_mm,
            quat_q14,
            reproj_err_q8: u16::from_le_bytes([src[20], src[21]]),
        };
        pose.validate()?;
        Ok(pose)
    }
}

/// Combined 2D detection plus optional 6-DOF pose entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DenseTagEntry {
    /// 2D fiducial detection record.
    pub tag: DenseTag2d,
    /// Optional 6-DOF pose for this detection.
    pub pose: Option<DenseTagPose>,
}

/// Zero-alloc fixed-capacity dense 64-tag vision frame builder and wire encoder/decoder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DenseTagBatchFrame {
    header: DenseTagBatchHeader,
    tags: [DenseTag2d; DENSE_TAG_MAX_DETECTIONS],
    poses: [DenseTagPose; DENSE_TAG_MAX_DETECTIONS],
}

impl DenseTagBatchFrame {
    /// Starts an empty batch frame using `header` (`tag_count`, `pose_count`, `pose_mask` reset
    /// to zero and updated automatically as detections are pushed).
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidHeader`].
    pub fn new(mut header: DenseTagBatchHeader) -> Result<Self, MeshError> {
        header.tag_count = 0;
        header.pose_count = 0;
        header.pose_mask = 0;
        header.validate()?;
        Ok(Self {
            header,
            tags: [DenseTag2d::EMPTY; DENSE_TAG_MAX_DETECTIONS],
            poses: [DenseTagPose::IDENTITY; DENSE_TAG_MAX_DETECTIONS],
        })
    }

    /// Validated header reflecting all pushed detections and poses.
    #[must_use]
    pub const fn header(&self) -> DenseTagBatchHeader {
        self.header
    }

    /// Active slice of pushed 2D detections (`0..=64`).
    #[must_use]
    pub fn tags(&self) -> &[DenseTag2d] {
        &self.tags[..usize::from(self.header.tag_count)]
    }

    /// Active slice of packed 6-DOF poses (`0..=64`, in ascending `pose_mask` bit order).
    #[must_use]
    pub fn poses(&self) -> &[DenseTagPose] {
        &self.poses[..usize::from(self.header.pose_count)]
    }

    /// Exact wire length in bytes required to encode this frame.
    #[must_use]
    pub const fn encoded_len(&self) -> usize {
        dense_tag_batch_len(
            self.header.tag_count as usize,
            self.header.pose_count as usize,
        )
    }

    /// Appends one validated detection and optional 6-DOF pose (up to 64 total).
    ///
    /// # Errors
    ///
    /// [`MeshError::TooManyTags`], [`MeshError::InvalidTag`], or [`MeshError::InvalidPose`].
    pub fn push(
        &mut self,
        tag: DenseTag2d,
        pose: Option<DenseTagPose>,
    ) -> Result<usize, MeshError> {
        let idx = usize::from(self.header.tag_count);
        if idx >= DENSE_TAG_MAX_DETECTIONS {
            return Err(MeshError::TooManyTags);
        }
        tag.validate()?;
        if let Some(p) = pose {
            p.validate()?;
        }
        self.tags[idx] = tag;
        if let Some(p) = pose {
            let pidx = usize::from(self.header.pose_count);
            self.poses[pidx] = p;
            self.header.pose_mask |= 1_u64 << idx;
            self.header.pose_count += 1;
        }
        self.header.tag_count += 1;
        Ok(idx)
    }

    /// Encodes this batch frame straight into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, MeshError> {
        Self::encode_split(
            dst,
            self.header,
            self.tags(),
            self.header.pose_mask,
            self.poses(),
        )
    }

    /// Encodes a slice of [`DenseTagEntry`] directly into `dst` in one zero-alloc pass with no
    /// intermediate staging array.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn encode_entries(
        dst: &mut [u8],
        mut header: DenseTagBatchHeader,
        entries: &[DenseTagEntry],
    ) -> Result<usize, MeshError> {
        if entries.len() > DENSE_TAG_MAX_DETECTIONS {
            return Err(MeshError::TooManyTags);
        }
        let mut pose_mask = 0_u64;
        let mut pose_count = 0_usize;
        for (i, entry) in entries.iter().enumerate() {
            if entry.pose.is_some() {
                pose_mask |= 1_u64 << i;
                pose_count += 1;
            }
        }
        header.tag_count = entries.len() as u8;
        header.pose_count = pose_count as u8;
        header.pose_mask = pose_mask;
        header.validate()?;

        let total = dense_tag_batch_len(entries.len(), pose_count);
        if dst.len() < total {
            return Err(MeshError::BufferTooSmall);
        }
        header.write_into(&mut dst[..DENSE_TAG_HEADER_LEN]);

        let mut pos = DENSE_TAG_HEADER_LEN;
        for entry in entries {
            entry.tag.encode(&mut dst[pos..pos + DENSE_TAG_2D_LEN])?;
            pos += DENSE_TAG_2D_LEN;
        }
        for entry in entries {
            if let Some(pose) = entry.pose {
                pose.encode(&mut dst[pos..pos + DENSE_TAG_POSE_LEN])?;
                pos += DENSE_TAG_POSE_LEN;
            }
        }
        let crc = crc32c(&dst[..pos]);
        dst[pos..pos + MESH_CRC_LEN].copy_from_slice(&crc.to_le_bytes());
        Ok(total)
    }

    /// Encodes separate 2D tag and packed 6-DOF pose slices directly into `dst` in one pass.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn encode_split(
        dst: &mut [u8],
        mut header: DenseTagBatchHeader,
        tags: &[DenseTag2d],
        pose_mask: u64,
        poses: &[DenseTagPose],
    ) -> Result<usize, MeshError> {
        if tags.len() > DENSE_TAG_MAX_DETECTIONS {
            return Err(MeshError::TooManyTags);
        }
        if poses.len() > tags.len() {
            return Err(MeshError::InvalidHeader);
        }
        header.tag_count = tags.len() as u8;
        header.pose_count = poses.len() as u8;
        header.pose_mask = pose_mask;
        header.validate()?;

        let total = dense_tag_batch_len(tags.len(), poses.len());
        if dst.len() < total {
            return Err(MeshError::BufferTooSmall);
        }
        header.write_into(&mut dst[..DENSE_TAG_HEADER_LEN]);

        let mut pos = DENSE_TAG_HEADER_LEN;
        for tag in tags {
            tag.encode(&mut dst[pos..pos + DENSE_TAG_2D_LEN])?;
            pos += DENSE_TAG_2D_LEN;
        }
        for pose in poses {
            pose.encode(&mut dst[pos..pos + DENSE_TAG_POSE_LEN])?;
            pos += DENSE_TAG_POSE_LEN;
        }
        let crc = crc32c(&dst[..pos]);
        dst[pos..pos + MESH_CRC_LEN].copy_from_slice(&crc.to_le_bytes());
        Ok(total)
    }

    /// Decodes a validated zero-copy [`DenseTagBatchView`] directly over `bytes`.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn decode_view(bytes: &[u8]) -> Result<DenseTagBatchView<'_>, MeshError> {
        DenseTagBatchView::decode(bytes)
    }

    /// Decodes `bytes` into an owned fixed-capacity [`DenseTagBatchFrame`].
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, MeshError> {
        let view = DenseTagBatchView::decode(bytes)?;
        let mut frame = Self::new(view.header())?;
        for entry in view.iter() {
            frame.push(entry.tag, entry.pose)?;
        }
        Ok(frame)
    }
}

/// Zero-copy fail-closed decoded view of a `"DT"` v1 dense 64-tag vision batch frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DenseTagBatchView<'a> {
    header: DenseTagBatchHeader,
    tags_bytes: &'a [u8],
    poses_bytes: &'a [u8],
}

impl<'a> DenseTagBatchView<'a> {
    /// Decodes and validates header, `pose_mask`, exact length, trailing Castagnoli CRC-32C,
    /// every [`DenseTag2d`], and every [`DenseTagPose`] upfront (fail-closed).
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn decode(bytes: &'a [u8]) -> Result<Self, MeshError> {
        if bytes.len() < DENSE_TAG_HEADER_LEN + MESH_CRC_LEN {
            return Err(MeshError::Truncated);
        }
        if bytes[0..2] != DENSE_TAG_BATCH_MAGIC {
            return Err(MeshError::BadMagic);
        }
        if bytes[2] != DENSE_TAG_BATCH_VERSION {
            return Err(MeshError::UnsupportedVersion);
        }
        let header = DenseTagBatchHeader {
            source_node_id: u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            sensor_id: u16::from_le_bytes([bytes[8], bytes[9]]),
            seq: u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            capture_ts_us: u64::from_le_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
            detect_us: u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]),
            frame_w: u16::from_le_bytes([bytes[28], bytes[29]]),
            frame_h: u16::from_le_bytes([bytes[30], bytes[31]]),
            flags: bytes[3],
            tag_count: bytes[10],
            pose_count: bytes[11],
            pose_mask: u64::from_le_bytes([
                bytes[32], bytes[33], bytes[34], bytes[35], bytes[36], bytes[37], bytes[38],
                bytes[39],
            ]),
        };
        header.validate()?;

        let expected = dense_tag_batch_len(
            usize::from(header.tag_count),
            usize::from(header.pose_count),
        );
        if bytes.len() < expected {
            return Err(MeshError::Truncated);
        }
        if bytes.len() > expected {
            return Err(MeshError::TrailingBytes);
        }

        let body_end = expected - MESH_CRC_LEN;
        let want_crc = u32::from_le_bytes([
            bytes[body_end],
            bytes[body_end + 1],
            bytes[body_end + 2],
            bytes[body_end + 3],
        ]);
        if crc32c(&bytes[..body_end]) != want_crc {
            return Err(MeshError::BadCrc);
        }

        let tags_end = DENSE_TAG_HEADER_LEN + usize::from(header.tag_count) * DENSE_TAG_2D_LEN;
        let tags_bytes = &bytes[DENSE_TAG_HEADER_LEN..tags_end];
        let poses_bytes = &bytes[tags_end..body_end];

        let mut at = 0_usize;
        while at < tags_bytes.len() {
            let _ = DenseTag2d::decode_prefix(&tags_bytes[at..at + DENSE_TAG_2D_LEN])?;
            at += DENSE_TAG_2D_LEN;
        }
        let mut pat = 0_usize;
        while pat < poses_bytes.len() {
            let _ = DenseTagPose::decode_prefix(&poses_bytes[pat..pat + DENSE_TAG_POSE_LEN])?;
            pat += DENSE_TAG_POSE_LEN;
        }

        Ok(Self {
            header,
            tags_bytes,
            poses_bytes,
        })
    }

    /// Validated frame header.
    #[must_use]
    pub const fn header(&self) -> DenseTagBatchHeader {
        self.header
    }

    /// Number of 2D fiducial detections (`0..=64`).
    #[must_use]
    pub const fn tag_count(&self) -> usize {
        self.header.tag_count as usize
    }

    /// Number of packed 6-DOF poses (`0..=64`).
    #[must_use]
    pub const fn pose_count(&self) -> usize {
        self.header.pose_count as usize
    }

    /// Decodes the 2D detection at `index`, or `None` if out of bounds.
    #[must_use]
    pub fn tag(&self, index: usize) -> Option<DenseTag2d> {
        if index >= self.tag_count() {
            return None;
        }
        let start = index * DENSE_TAG_2D_LEN;
        DenseTag2d::decode_prefix(&self.tags_bytes[start..start + DENSE_TAG_2D_LEN]).ok()
    }

    /// O(1) lookup of the optional 6-DOF pose attached to detection `index` via `pose_mask`.
    #[must_use]
    pub fn pose(&self, index: usize) -> Option<DenseTagPose> {
        if index >= self.tag_count() {
            return None;
        }
        let bit = 1_u64 << index;
        if (self.header.pose_mask & bit) == 0 {
            return None;
        }
        let pose_idx = (self.header.pose_mask & (bit - 1)).count_ones() as usize;
        let start = pose_idx * DENSE_TAG_POSE_LEN;
        DenseTagPose::decode_prefix(&self.poses_bytes[start..start + DENSE_TAG_POSE_LEN]).ok()
    }

    /// Combined `(DenseTag2d, Option<DenseTagPose>)` at `index`.
    #[must_use]
    pub fn entry(&self, index: usize) -> Option<DenseTagEntry> {
        Some(DenseTagEntry {
            tag: self.tag(index)?,
            pose: self.pose(index),
        })
    }

    /// Zero-alloc iterator over all detections and their optional 6-DOF poses.
    #[must_use]
    pub const fn iter(&self) -> DenseTagIter<'a> {
        DenseTagIter {
            view: *self,
            index: 0,
            pose_offset: 0,
        }
    }
}

/// Zero-alloc iterator yielding [`DenseTagEntry`] items from a [`DenseTagBatchView`].
#[derive(Clone, Copy, Debug)]
pub struct DenseTagIter<'a> {
    view: DenseTagBatchView<'a>,
    index: usize,
    pose_offset: usize,
}

impl Iterator for DenseTagIter<'_> {
    type Item = DenseTagEntry;

    fn next(&mut self) -> Option<Self::Item> {
        let idx = self.index;
        if idx >= self.view.tag_count() {
            return None;
        }
        let tag = self.view.tag(idx)?;
        let pose = if (self.view.header.pose_mask & (1_u64 << idx)) != 0 {
            let start = self.pose_offset;
            self.pose_offset += DENSE_TAG_POSE_LEN;
            DenseTagPose::decode_prefix(&self.view.poses_bytes[start..start + DENSE_TAG_POSE_LEN])
                .ok()
        } else {
            None
        };
        self.index = idx + 1;
        Some(DenseTagEntry { tag, pose })
    }
}
