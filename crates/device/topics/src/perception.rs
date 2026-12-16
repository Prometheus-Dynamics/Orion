//! Zero-alloc `#![no_std]` color-blob & visual-odometry pub-sub plus [`DeadReckoningIntegrator`].
//!
//! - [`ColorBlobPublisher`] / [`ColorBlobSubscriber`]: zero-copy direct-to-[`Link`] `"CB"` v1
//!   color-blob transport (zero `busy_drops`, fail-closed CRC-32C decoding).
//! - [`VisualOdometryPublisher`] / [`VisualOdometrySubscriber`]: zero-copy direct-to-[`Link`]
//!   `"VO"` v1 incremental visual-odometry transport (zero `busy_drops`).
//! - [`DeadReckoningIntegrator`]: pure-integer fixed-point pose integrator (Q14 quarter-wave sine
//!   LUT + Q4 mm accumulator, zero float, zero integer division) that seamlessly integrates
//!   [`VisualOdometryFrame`] deltas across fiducial [`FieldPoseFrame`] occlusion blackouts and
//!   snaps cleanly back onto fresh tag lock.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::perception::{
    BlobObservation, COLOR_BLOB_MAX_BLOBS, ColorBlobHeader, ColorBlobView, ColorBlobWriter,
    PerceptionError, VISUAL_ODOM_LEN, VO_FLAG_CLOCK_LOCKED, VO_FLAG_SCALE_VALID, VO_Q12_ONE,
    VisualOdometryFrame, color_blob_frame_len,
};
use orion_wire::robotics::{FieldPoseFrame, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID};

use crate::{PublishError, TopicState, Topics};

/// Quarter-wave Q14 sine lookup table (`round(16384 * sin(i * pi / 128))` for `i = 0..=64`).
const SIN_Q14_LUT: [u16; 65] = [
    0, 402, 804, 1205, 1606, 2006, 2404, 2801, 3196, 3590, 3981, 4370, 4756, 5139, 5520, 5897,
    6270, 6639, 7005, 7366, 7723, 8076, 8423, 8765, 9102, 9434, 9760, 10080, 10394, 10702, 11003,
    11297, 11585, 11866, 12140, 12406, 12665, 12916, 13160, 13395, 13623, 13842, 14053, 14256,
    14449, 14635, 14811, 14978, 15137, 15286, 15426, 15557, 15679, 15791, 15893, 15986, 16069,
    16143, 16207, 16261, 16305, 16340, 16364, 16379, 16384,
];

/// Fixed-point Q16 multiplier converting centidegrees (`0..36_000`) to 16-bit binary angle
/// (`0..65_536`): `round(65_536 * 65_536 / 36_000) = 119_305`.
const CDEG_TO_BAM_Q16: u64 = 119_305;

/// Cumulative counters kept by [`ColorBlobPublisher`] and [`VisualOdometryPublisher`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PerceptionPubStats {
    /// Total frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Total blob observations emitted (for [`ColorBlobPublisher`]).
    pub blobs_sent: u32,
    /// Frames skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Frames skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl PerceptionPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_sent: 0,
            blobs_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }

    fn check_ready<const N: usize, const TX: usize>(
        &mut self,
        topics: &Topics<N>,
        link: &Link<TX>,
        topic: usize,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.no_sub_skips = self.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.busy_skips = self.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        Ok(true)
    }
}

/// Cumulative counters kept by [`ColorBlobSubscriber`] and [`VisualOdometrySubscriber`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PerceptionSubStats {
    /// Total valid frames decoded.
    pub frames_ok: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
}

impl PerceptionSubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_ok: 0,
            malformed: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of `"CB"` v1 color-blob frames.
#[derive(Debug)]
pub struct ColorBlobPublisher {
    sensor_id: u16,
    gate_id: u16,
    frame_w: u16,
    frame_h: u16,
    next_seq: u32,
    stats: PerceptionPubStats,
}

impl ColorBlobPublisher {
    /// Creates a new color-blob publisher with fixed sensor/gate identity and image dimensions.
    #[must_use]
    pub const fn new(sensor_id: u16, gate_id: u16, frame_w: u16, frame_h: u16) -> Self {
        Self {
            sensor_id,
            gate_id,
            frame_w,
            frame_h,
            next_seq: 1,
            stats: PerceptionPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> PerceptionPubStats {
        self.stats
    }

    /// Publishes `blobs` (`0..=16`) only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        meta: (u64, u16),
        sample_time_ns: u64,
        blobs: &[BlobObservation],
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, meta, sample_time_ns, blobs, true)
    }

    /// Encodes and stages `blobs` directly into `link`'s send buffer (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        meta: (u64, u16),
        sample_time_ns: u64,
        blobs: &[BlobObservation],
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, meta, sample_time_ns, blobs, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        (capture_ts_us, flags): (u64, u16),
        sample_time_ns: u64,
        blobs: &[BlobObservation],
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if blobs.len() > COLOR_BLOB_MAX_BLOBS {
            return Err(PublishError::Link(orion_device_core::SendError::TooLarge));
        }
        if !self
            .stats
            .check_ready(topics, link, topic, require_subscriber)?
        {
            return Ok(false);
        }
        let seq = self.next_seq;
        let hdr = ColorBlobHeader {
            seq,
            capture_ts_us,
            sensor_id: self.sensor_id,
            gate_id: self.gate_id,
            frame_w: self.frame_w,
            frame_h: self.frame_h,
            blob_count: 0,
            flags,
        };
        let wire_len = color_blob_frame_len(blobs.len());
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            wire_len,
            |dst| {
                let mut w = ColorBlobWriter::new(dst, hdr).ok()?;
                for b in blobs {
                    w.push(b).ok()?;
                }
                let _ = w.finish();
                Some(())
            },
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        self.stats.blobs_sent = self.stats.blobs_sent.wrapping_add(blobs.len() as u32);
        Ok(true)
    }
}

/// Fail-closed `#![no_std]` decoder for `"CB"` v1 color-blob payloads.
#[derive(Debug, Default)]
pub struct ColorBlobSubscriber {
    stats: PerceptionSubStats,
}

impl ColorBlobSubscriber {
    /// Creates a new color-blob subscriber with zeroed stats.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: PerceptionSubStats::new(),
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> PerceptionSubStats {
        self.stats
    }

    /// Decodes and validates one `"CB"` v1 payload zero-copy.
    ///
    /// # Errors
    ///
    /// [`PerceptionError`].
    pub fn decode<'a>(&mut self, payload: &'a [u8]) -> Result<ColorBlobView<'a>, PerceptionError> {
        match ColorBlobView::decode(payload) {
            Ok(view) => {
                self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
                Ok(view)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of `"VO"` v1 [`VisualOdometryFrame`] samples.
#[derive(Debug)]
pub struct VisualOdometryPublisher {
    sensor_id: u16,
    next_seq: u32,
    stats: PerceptionPubStats,
}

impl VisualOdometryPublisher {
    /// Creates a new visual-odometry publisher for `sensor_id` starting at sequence `1`.
    #[must_use]
    pub const fn new(sensor_id: u16) -> Self {
        Self {
            sensor_id,
            next_seq: 1,
            stats: PerceptionPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> PerceptionPubStats {
        self.stats
    }

    /// Publishes `frame` only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        frame: VisualOdometryFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, frame, true)
    }

    /// Encodes and stages `frame` directly into `link`'s send buffer (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        frame: VisualOdometryFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, frame, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
        mut frame: VisualOdometryFrame,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if !self
            .stats
            .check_ready(topics, link, topic, require_subscriber)?
        {
            return Ok(false);
        }
        let seq = self.next_seq;
        frame.seq = seq;
        frame.sensor_id = self.sensor_id;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            VISUAL_ODOM_LEN,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Fail-closed `#![no_std]` decoder for `"VO"` v1 [`VisualOdometryFrame`] payloads.
#[derive(Debug, Default)]
pub struct VisualOdometrySubscriber {
    stats: PerceptionSubStats,
}

impl VisualOdometrySubscriber {
    /// Creates a new visual-odometry subscriber with zeroed stats.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: PerceptionSubStats::new(),
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> PerceptionSubStats {
        self.stats
    }

    /// Decodes and validates one `"VO"` v1 payload, verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PerceptionError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<VisualOdometryFrame, PerceptionError> {
        match VisualOdometryFrame::decode(payload) {
            Ok(frame) => {
                self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
                Ok(frame)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Active pose source mode of [`DeadReckoningIntegrator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadReckoningMode {
    /// Waiting for first valid fiducial [`FieldPoseFrame`] anchor.
    Uninitialized,
    /// Fresh fiducial [`FieldPoseFrame`] lock is active.
    TagLocked,
    /// Fiducial pose occluded; seamlessly integrating [`VisualOdometryFrame`] deltas.
    VoFallback,
    /// Both fiducial pose and visual odometry exceeded their freshness timeouts.
    Stale,
}

/// Configuration thresholds for [`DeadReckoningIntegrator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadReckoningConfig {
    /// Silence window after which tag pose is considered occluded and VO fallback engages, in us.
    pub tag_timeout_us: u32,
    /// Silence window after which VO fallback itself is considered stale, in us.
    pub vo_timeout_us: u32,
    /// Minimum RANSAC inlier count required to integrate a [`VisualOdometryFrame`].
    pub min_inliers: u16,
}

impl DeadReckoningConfig {
    /// Defaults: `tag_timeout_us = 40_000` (40 ms), `vo_timeout_us = 100_000` (100 ms),
    /// `min_inliers = 12`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            tag_timeout_us: 40_000,
            vo_timeout_us: 100_000,
            min_inliers: 12,
        }
    }
}

impl Default for DeadReckoningConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative statistics maintained by [`DeadReckoningIntegrator`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeadReckoningStats {
    /// Total valid fiducial [`FieldPoseFrame`] anchors observed.
    pub tag_poses: u32,
    /// Total [`VisualOdometryFrame`] samples observed.
    pub vo_frames: u32,
    /// VO deltas actually integrated during fiducial occlusion blackouts.
    pub vo_steps_integrated: u32,
    /// VO frames rejected due to `!is_valid()` or `inliers < min_inliers`.
    pub vo_rejected: u32,
    /// Transitions from `TagLocked` into `VoFallback` during occlusion blackouts.
    pub blackout_entries: u32,
    /// Clean re-locks from `VoFallback` / `Stale` back onto `TagLocked`.
    pub tag_relocks: u32,
    /// Most recent X+Y Manhattan snap error on tag re-lock, in millimeters.
    pub last_relock_err_mm: u32,
    /// Maximum X+Y Manhattan snap error observed on tag re-lock, in millimeters.
    pub max_relock_err_mm: u32,
}

impl DeadReckoningStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            tag_poses: 0,
            vo_frames: 0,
            vo_steps_integrated: 0,
            vo_rejected: 0,
            blackout_entries: 0,
            tag_relocks: 0,
            last_relock_err_mm: 0,
            max_relock_err_mm: 0,
        }
    }
}

/// Pure-integer Q14 `(cos, sin)` from centidegrees (`-18_000..=18_000`), zero float, zero div.
#[inline]
const fn cos_sin_q14_from_cdeg(yaw_cdeg: i16) -> (i32, i32) {
    let pos_cdeg = if yaw_cdeg < 0 {
        (yaw_cdeg as i32 + 36_000) as u64
    } else {
        yaw_cdeg as u64
    };
    let bam = ((pos_cdeg * CDEG_TO_BAM_Q16) >> 16) as u16;
    let sin = sin_q14_bam(bam);
    let cos = sin_q14_bam(bam.wrapping_add(16_384));
    (cos, sin)
}

#[inline]
const fn sin_q14_bam(bam: u16) -> i32 {
    let quad = bam >> 14;
    let q = (bam & 0x3FFF) as usize;
    let angle = match quad {
        0 | 2 => q,
        _ => 16_384 - q,
    };
    let idx = angle >> 8;
    let val = if idx >= 64 {
        16_384_i32
    } else {
        let frac = (angle & 0xFF) as i32;
        let s0 = SIN_Q14_LUT[idx] as i32;
        let s1 = SIN_Q14_LUT[idx + 1] as i32;
        s0 + (((s1 - s0) * frac) >> 8)
    };
    if quad >= 2 { -val } else { val }
}

#[inline]
const fn wrap_cdeg(mut v: i32) -> i16 {
    if v > 18_000 {
        v -= 36_000;
    } else if v < -18_000 {
        v += 36_000;
    }
    v as i16
}

/// Pure-integer `#![no_std]` fixed-point dead-reckoning pose integrator bridging fiducial
/// [`FieldPoseFrame`] occlusion blackouts with [`VisualOdometryFrame`] deltas.
#[derive(Debug)]
pub struct DeadReckoningIntegrator {
    cfg: DeadReckoningConfig,
    mode: DeadReckoningMode,
    x_q4_mm: i64,
    y_q4_mm: i64,
    z_mm: i32,
    roll_cdeg: i16,
    pitch_cdeg: i16,
    yaw_cdeg: i16,
    last_tag_rx_us: u64,
    last_vo_rx_us: u64,
    last_capture_ts_us: u64,
    clock_locked: bool,
    stats: DeadReckoningStats,
}

impl DeadReckoningIntegrator {
    /// Creates an uninitialized integrator with [`DeadReckoningConfig::new`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(DeadReckoningConfig::new())
    }

    /// Creates an uninitialized integrator with explicit thresholds.
    #[must_use]
    pub const fn with_config(cfg: DeadReckoningConfig) -> Self {
        Self {
            cfg,
            mode: DeadReckoningMode::Uninitialized,
            x_q4_mm: 0,
            y_q4_mm: 0,
            z_mm: 0,
            roll_cdeg: 0,
            pitch_cdeg: 0,
            yaw_cdeg: 0,
            last_tag_rx_us: 0,
            last_vo_rx_us: 0,
            last_capture_ts_us: 0,
            clock_locked: false,
            stats: DeadReckoningStats::new(),
        }
    }

    /// Current pose source mode.
    #[must_use]
    pub const fn mode(&self) -> DeadReckoningMode {
        self.mode
    }

    /// Cumulative integrator statistics.
    #[must_use]
    pub const fn stats(&self) -> DeadReckoningStats {
        self.stats
    }

    /// Builds a [`FieldPoseFrame`] snapshot of the current pose, or `None` while uninitialized.
    #[must_use]
    pub const fn current_pose(&self, seq: u32) -> Option<FieldPoseFrame> {
        if matches!(self.mode, DeadReckoningMode::Uninitialized) {
            return None;
        }
        let valid_flag = if matches!(self.mode, DeadReckoningMode::Stale) {
            0
        } else {
            POSE_FLAG_VALID
        };
        let clk_flag = if self.clock_locked {
            POSE_FLAG_CLOCK_LOCKED
        } else {
            0
        };
        Some(FieldPoseFrame {
            seq,
            capture_ts_us: self.last_capture_ts_us,
            x_mm: (self.x_q4_mm >> 4) as i32,
            y_mm: (self.y_q4_mm >> 4) as i32,
            z_mm: self.z_mm,
            roll_cdeg: self.roll_cdeg,
            pitch_cdeg: self.pitch_cdeg,
            yaw_cdeg: self.yaw_cdeg,
            vx_mm_s: 0,
            vy_mm_s: 0,
            omega_cdeg_s: 0,
            reproj_err_mpix: 0,
            tags_used: if matches!(self.mode, DeadReckoningMode::TagLocked) {
                1
            } else {
                0
            },
            cams_used: 1,
            flags: valid_flag | clk_flag,
        })
    }

    /// Anchors or re-locks the integrator onto a validated fiducial [`FieldPoseFrame`].
    /// Returns `Some(FieldPoseFrame)` if `pose.is_valid()`.
    pub fn observe_tag_pose(
        &mut self,
        now_us: u64,
        pose: &FieldPoseFrame,
    ) -> Option<FieldPoseFrame> {
        if !pose.is_valid() {
            return None;
        }
        self.stats.tag_poses = self.stats.tag_poses.wrapping_add(1);
        if matches!(
            self.mode,
            DeadReckoningMode::VoFallback | DeadReckoningMode::Stale
        ) {
            let cur_x = (self.x_q4_mm >> 4) as i32;
            let cur_y = (self.y_q4_mm >> 4) as i32;
            let err = cur_x
                .abs_diff(pose.x_mm)
                .saturating_add(cur_y.abs_diff(pose.y_mm));
            self.stats.last_relock_err_mm = err;
            if err > self.stats.max_relock_err_mm {
                self.stats.max_relock_err_mm = err;
            }
            self.stats.tag_relocks = self.stats.tag_relocks.wrapping_add(1);
        }
        self.mode = DeadReckoningMode::TagLocked;
        self.x_q4_mm = i64::from(pose.x_mm) << 4;
        self.y_q4_mm = i64::from(pose.y_mm) << 4;
        self.z_mm = pose.z_mm;
        self.roll_cdeg = pose.roll_cdeg;
        self.pitch_cdeg = pose.pitch_cdeg;
        self.yaw_cdeg = pose.yaw_cdeg;
        self.last_tag_rx_us = now_us;
        self.last_capture_ts_us = pose.capture_ts_us;
        self.clock_locked = (pose.flags & POSE_FLAG_CLOCK_LOCKED) != 0;
        Some(*pose)
    }

    /// Processes a [`VisualOdometryFrame`]. When fiducial pose is occluded (`> tag_timeout_us`),
    /// switches into [`DeadReckoningMode::VoFallback`], rotates `(dx_q4, dy_q4)` into the field
    /// frame using pure-integer Q14 trig, accumulates pose, and returns the updated
    /// [`FieldPoseFrame`].
    pub fn observe_vo(
        &mut self,
        now_us: u64,
        vo: &VisualOdometryFrame,
        out_seq: u32,
    ) -> Option<FieldPoseFrame> {
        self.stats.vo_frames = self.stats.vo_frames.wrapping_add(1);
        if !vo.is_valid() || vo.inliers < self.cfg.min_inliers {
            self.stats.vo_rejected = self.stats.vo_rejected.wrapping_add(1);
            return None;
        }
        if matches!(self.mode, DeadReckoningMode::Uninitialized) {
            return None;
        }
        self.last_vo_rx_us = now_us;

        let tag_stale =
            now_us.saturating_sub(self.last_tag_rx_us) > u64::from(self.cfg.tag_timeout_us);
        if !tag_stale {
            return None;
        }

        if matches!(self.mode, DeadReckoningMode::TagLocked) {
            self.stats.blackout_entries = self.stats.blackout_entries.wrapping_add(1);
        }
        self.mode = DeadReckoningMode::VoFallback;

        let scale = if (vo.flags & VO_FLAG_SCALE_VALID) != 0 && vo.scale_q12 != 0 {
            i64::from(vo.scale_q12)
        } else {
            i64::from(VO_Q12_ONE)
        };
        let dx_s = (i64::from(vo.dx_q4) * scale) >> 12;
        let dy_s = (i64::from(vo.dy_q4) * scale) >> 12;
        let (cos_q14, sin_q14) = cos_sin_q14_from_cdeg(self.yaw_cdeg);
        let wx_q4 = (dx_s * i64::from(cos_q14) - dy_s * i64::from(sin_q14)) >> 14;
        let wy_q4 = (dx_s * i64::from(sin_q14) + dy_s * i64::from(cos_q14)) >> 14;

        self.x_q4_mm = self.x_q4_mm.saturating_add(wx_q4);
        self.y_q4_mm = self.y_q4_mm.saturating_add(wy_q4);
        self.yaw_cdeg = wrap_cdeg(i32::from(self.yaw_cdeg) + i32::from(vo.yaw_cdeg));
        self.last_capture_ts_us = vo.capture_ts_us;
        self.clock_locked = (vo.flags & VO_FLAG_CLOCK_LOCKED) != 0;
        self.stats.vo_steps_integrated = self.stats.vo_steps_integrated.wrapping_add(1);
        self.current_pose(out_seq)
    }

    /// Evaluates stream freshness timeouts at local monotonic `now_us`.
    pub fn poll(&mut self, now_us: u64) -> DeadReckoningMode {
        if matches!(self.mode, DeadReckoningMode::Uninitialized) {
            return self.mode;
        }
        let tag_stale =
            now_us.saturating_sub(self.last_tag_rx_us) > u64::from(self.cfg.tag_timeout_us);
        let vo_stale = self.last_vo_rx_us == 0
            || now_us.saturating_sub(self.last_vo_rx_us) > u64::from(self.cfg.vo_timeout_us);
        if tag_stale && vo_stale {
            self.mode = DeadReckoningMode::Stale;
        }
        self.mode
    }
}

impl Default for DeadReckoningIntegrator {
    fn default() -> Self {
        Self::new()
    }
}
