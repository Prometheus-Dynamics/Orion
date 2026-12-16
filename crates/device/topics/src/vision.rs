//! Zero-alloc `#![no_std]` vision observation publisher, subscriber, and multi-camera temporal
//! fusion buffer.
//!
//! - [`VisionPublisher`]: encodes `"VF"` v1 [`VisionFrameView`] payloads directly into a [`Link`]
//!   send buffer via [`Topics::publish_bytes_flagged_with`] with zero scratch buffer and zero
//!   `busy_drops`.
//! - [`VisionSubscriber`]: fail-closed decoder tracking valid frames, tags, and malformed counts.
//! - [`MultiCamFusionBuffer`]: fixed-capacity temporal synchronizer that collects
//!   `ClockSync`-aligned vision frames from `N_CAMS` sensors, pairs frames within `max_skew_us`,
//!   rejects stale or out-of-order frames, and emits synchronized [`FusedSnapshot`]s with zero
//!   heap allocation, zero floating-point, and zero 64-bit division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::vision::{
    TagObservation, VisionError, VisionFrameHeader, VisionFrameView, VisionFrameWriter,
    vision_frame_len,
};

use crate::{PublishError, TopicState, Topics};

/// Cumulative counters kept by [`VisionPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionPubStats {
    /// Total `"VF"` v1 frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Total [`TagObservation`] entries published.
    pub tags_sent: u32,
    /// Frames skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Frames skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl VisionPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_sent: 0,
            tags_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of `"VF"` v1 [`VisionFrameHeader`] + [`TagObservation`] slices.
#[derive(Debug)]
pub struct VisionPublisher {
    sensor_id: u16,
    frame_w: u16,
    frame_h: u16,
    next_seq: u32,
    stats: VisionPubStats,
}

impl VisionPublisher {
    /// Creates a publisher for sensor `sensor_id` with fixed pixel geometry `(frame_w, frame_h)`.
    #[must_use]
    pub const fn new(sensor_id: u16, frame_w: u16, frame_h: u16) -> Self {
        Self {
            sensor_id,
            frame_w,
            frame_h,
            next_seq: 1,
            stats: VisionPubStats::new(),
        }
    }

    /// Configured sensor identifier.
    #[must_use]
    pub const fn sensor_id(&self) -> u16 {
        self.sensor_id
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> VisionPubStats {
        self.stats
    }

    /// Publishes one `"VF"` v1 frame onto `(topic, field)` only when at least one host subscriber
    /// is attached (`subscribers > 0`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        timing: (u64, u32, u8),
        host_time_ns: u64,
        tags: &[TagObservation],
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, timing, host_time_ns, tags, true)
    }

    /// Publishes one `"VF"` v1 frame directly into `link`'s send buffer when `topic` is open and
    /// `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        timing: (u64, u32, u8),
        host_time_ns: u64,
        tags: &[TagObservation],
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, timing, host_time_ns, tags, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        (capture_ts_us, detect_us, flags): (u64, u32, u8),
        host_time_ns: u64,
        tags: &[TagObservation],
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.stats.no_sub_skips = self.stats.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let seq = self.next_seq;
        let hdr = VisionFrameHeader {
            sensor_id: self.sensor_id,
            seq,
            capture_ts_us,
            detect_us,
            frame_w: self.frame_w,
            frame_h: self.frame_h,
            flags,
            tag_count: 0,
        };
        let payload_len = vision_frame_len(tags.len());
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            payload_len,
            |dst| {
                let mut w = VisionFrameWriter::new(dst, hdr).ok()?;
                for obs in tags {
                    w.push(obs).ok()?;
                }
                let out = w.finish();
                (out.len() == payload_len).then_some(())
            },
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        self.stats.tags_sent = self.stats.tags_sent.wrapping_add(tags.len() as u32);
        Ok(true)
    }
}

/// Cumulative counters kept by [`VisionSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionSubStats {
    /// Total valid `"VF"` v1 frames decoded.
    pub frames_ok: u32,
    /// Total [`TagObservation`]s observed across valid frames.
    pub tags_received: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
}

/// Fail-closed `"VF"` v1 subscriber decoder with running statistics.
#[derive(Clone, Copy, Debug, Default)]
pub struct VisionSubscriber {
    stats: VisionSubStats,
}

impl VisionSubscriber {
    /// Creates a zeroed subscriber decoder.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: VisionSubStats {
                frames_ok: 0,
                tags_received: 0,
                malformed: 0,
            },
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> VisionSubStats {
        self.stats
    }

    /// Decodes and validates a `"VF"` v1 payload fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionError`].
    pub fn decode<'a>(&mut self, payload: &'a [u8]) -> Result<VisionFrameView<'a>, VisionError> {
        match VisionFrameView::decode(payload) {
            Ok(view) => {
                self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
                self.stats.tags_received = self
                    .stats
                    .tags_received
                    .wrapping_add(view.tag_count() as u32);
                Ok(view)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Configuration for [`MultiCamFusionBuffer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FusionConfig {
    /// Maximum allowed inter-camera `capture_ts_us` spread (`max - min`) to emit a synchronized
    /// multi-camera snapshot.
    pub max_skew_us: u32,
    /// Reject incoming frames older than `latest_global_ts_us - stale_after_us`.
    pub stale_after_us: u32,
    /// Minimum cameras required in a synchronized snapshot (`0` or `>= N_CAMS` requires all
    /// `N_CAMS` cameras).
    pub min_cams: u8,
}

impl FusionConfig {
    /// Defaults: `max_skew_us = 4_000` (4 ms), `stale_after_us = 25_000` (25 ms), `min_cams = 0`
    /// (require all `N_CAMS` cameras).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_skew_us: 4_000,
            stale_after_us: 25_000,
            min_cams: 0,
        }
    }
}

impl Default for FusionConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Why [`MultiCamFusionBuffer::ingest`] rejected a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FusionReject {
    /// Wire decode or CRC-32C validation failed.
    Wire(VisionError),
    /// Camera slot index `>= N_CAMS` (or `N_CAMS > 32`).
    BadCamIndex,
    /// Frame `seq` was duplicate or older than the last accepted frame from this camera.
    OutOfOrderSeq,
    /// Frame `capture_ts_us` moved backward for this camera or trailed global time past
    /// `stale_after_us`.
    StaleFrame,
    /// Frame carried more tags than the buffer's `MAX_TAGS` capacity.
    TooManyTags,
}

/// Fixed-capacity stored vision frame for one camera slot inside [`MultiCamFusionBuffer`] or
/// [`FusedSnapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredCamFrame<const MAX_TAGS: usize> {
    /// Validated frame header.
    pub header: VisionFrameHeader,
    /// Number of valid entries in `tags[..tag_count]`.
    pub tag_count: u8,
    /// Stored fixed-point [`TagObservation`]s.
    pub tags: [TagObservation; MAX_TAGS],
}

impl<const MAX_TAGS: usize> StoredCamFrame<MAX_TAGS> {
    /// Empty placeholder frame for `const` initialization.
    pub const EMPTY: Self = Self {
        header: VisionFrameHeader::EMPTY,
        tag_count: 0,
        tags: [TagObservation::EMPTY; MAX_TAGS],
    };

    /// Valid tag observations slice.
    #[must_use]
    pub fn tags(&self) -> &[TagObservation] {
        &self.tags[..usize::from(self.tag_count)]
    }
}

/// Synchronized multi-camera observation snapshot emitted by [`MultiCamFusionBuffer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FusedSnapshot<const N_CAMS: usize, const MAX_TAGS: usize> {
    /// Monotonic fused snapshot sequence number.
    pub fusion_seq: u32,
    /// Midpoint `ClockSync` timestamp (`min_ts + ((max_ts - min_ts) >> 1)`) in microseconds.
    pub ref_ts_us: u64,
    /// Observed inter-camera spread (`max_ts - min_ts`) in microseconds (`<= max_skew_us`).
    pub skew_us: u32,
    /// Bitmask of participating camera indices.
    pub cam_mask: u32,
    /// Number of participating cameras.
    pub cam_count: u8,
    /// Total tag observations across all participating cameras.
    pub total_tags: u16,
    /// Per-camera synchronized frames.
    pub frames: [Option<StoredCamFrame<MAX_TAGS>>; N_CAMS],
}

/// Cumulative statistics maintained by [`MultiCamFusionBuffer`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FusionStats {
    /// Total individual camera frames accepted.
    pub frames_ingested: u32,
    /// Total synchronized multi-camera snapshots emitted.
    pub snapshots_emitted: u32,
    /// Older unconsumed frames overwritten by a newer frame from the same camera.
    pub superseded_frames: u32,
    /// Lagging slots evicted because inter-camera spread exceeded `max_skew_us`.
    pub stale_evicted: u32,
    /// Frames rejected due to duplicate or older `seq`.
    pub rejected_out_of_order: u32,
    /// Frames rejected due to backward or globally stale `capture_ts_us`.
    pub rejected_stale: u32,
    /// Frames rejected due to wire/CRC or tag-count errors.
    pub rejected_malformed: u32,
    /// Maximum inter-camera `skew_us` observed across emitted snapshots.
    pub max_skew_observed_us: u32,
}

impl FusionStats {
    /// Zeroed statistics, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_ingested: 0,
            snapshots_emitted: 0,
            superseded_frames: 0,
            stale_evicted: 0,
            rejected_out_of_order: 0,
            rejected_stale: 0,
            rejected_malformed: 0,
            max_skew_observed_us: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` temporal window synchronizer for `N_CAMS` vision streams.
#[derive(Debug)]
pub struct MultiCamFusionBuffer<const N_CAMS: usize, const MAX_TAGS: usize> {
    cfg: FusionConfig,
    slots: [Option<StoredCamFrame<MAX_TAGS>>; N_CAMS],
    last_seq: [Option<u32>; N_CAMS],
    last_ts_us: [u64; N_CAMS],
    latest_ts_us: u64,
    next_fusion_seq: u32,
    stats: FusionStats,
}

impl<const N_CAMS: usize, const MAX_TAGS: usize> MultiCamFusionBuffer<N_CAMS, MAX_TAGS> {
    /// Creates an empty fusion buffer with [`FusionConfig::new`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(FusionConfig::new())
    }

    /// Creates an empty fusion buffer with explicit [`FusionConfig`].
    #[must_use]
    pub const fn with_config(cfg: FusionConfig) -> Self {
        Self {
            cfg,
            slots: [None; N_CAMS],
            last_seq: [None; N_CAMS],
            last_ts_us: [0; N_CAMS],
            latest_ts_us: 0,
            next_fusion_seq: 1,
            stats: FusionStats::new(),
        }
    }

    /// Cumulative fusion statistics.
    #[must_use]
    pub const fn stats(&self) -> FusionStats {
        self.stats
    }

    /// Number of cameras currently holding an unconsumed frame in the window.
    #[must_use]
    pub fn buffered_cams(&self) -> usize {
        self.slots.iter().filter(|s| s.is_some()).count()
    }

    /// Decodes a raw `"VF"` v1 wire slice and ingests it for `cam_idx`.
    ///
    /// # Errors
    ///
    /// [`FusionReject`].
    pub fn ingest_bytes(
        &mut self,
        cam_idx: usize,
        payload: &[u8],
    ) -> Result<Option<FusedSnapshot<N_CAMS, MAX_TAGS>>, FusionReject> {
        let view = match VisionFrameView::decode(payload) {
            Ok(v) => v,
            Err(err) => {
                self.stats.rejected_malformed = self.stats.rejected_malformed.wrapping_add(1);
                return Err(FusionReject::Wire(err));
            }
        };
        self.ingest(cam_idx, view)
    }

    /// Ingests one validated [`VisionFrameView`] from camera `cam_idx`, returning
    /// `Ok(Some(FusedSnapshot))` when the temporal window synchronizes across participating
    /// cameras within `max_skew_us`.
    ///
    /// # Errors
    ///
    /// [`FusionReject`].
    pub fn ingest(
        &mut self,
        cam_idx: usize,
        view: VisionFrameView<'_>,
    ) -> Result<Option<FusedSnapshot<N_CAMS, MAX_TAGS>>, FusionReject> {
        if cam_idx >= N_CAMS || N_CAMS == 0 || N_CAMS > 32 {
            return Err(FusionReject::BadCamIndex);
        }
        let hdr = view.header();
        if let Some(prev) = self.last_seq[cam_idx]
            && (hdr.seq.wrapping_sub(prev) as i32) <= 0
        {
            self.stats.rejected_out_of_order = self.stats.rejected_out_of_order.wrapping_add(1);
            return Err(FusionReject::OutOfOrderSeq);
        }
        if self.last_seq[cam_idx].is_some() && hdr.capture_ts_us < self.last_ts_us[cam_idx] {
            self.stats.rejected_stale = self.stats.rejected_stale.wrapping_add(1);
            return Err(FusionReject::StaleFrame);
        }
        let stale_limit = self
            .latest_ts_us
            .saturating_sub(u64::from(self.cfg.stale_after_us));
        if self.latest_ts_us > 0 && hdr.capture_ts_us < stale_limit {
            self.stats.rejected_stale = self.stats.rejected_stale.wrapping_add(1);
            return Err(FusionReject::StaleFrame);
        }
        let n_tags = view.tag_count();
        if n_tags > MAX_TAGS {
            self.stats.rejected_malformed = self.stats.rejected_malformed.wrapping_add(1);
            return Err(FusionReject::TooManyTags);
        }

        let mut stored = StoredCamFrame {
            header: hdr,
            tag_count: n_tags as u8,
            tags: [TagObservation::EMPTY; MAX_TAGS],
        };
        for (dst, obs) in stored.tags.iter_mut().zip(view.iter()) {
            *dst = obs;
        }
        self.last_seq[cam_idx] = Some(hdr.seq);
        self.last_ts_us[cam_idx] = hdr.capture_ts_us;
        if hdr.capture_ts_us > self.latest_ts_us {
            self.latest_ts_us = hdr.capture_ts_us;
        }
        if self.slots[cam_idx].is_some() {
            self.stats.superseded_frames = self.stats.superseded_frames.wrapping_add(1);
        }
        self.slots[cam_idx] = Some(stored);
        self.stats.frames_ingested = self.stats.frames_ingested.wrapping_add(1);

        Ok(self.try_emit())
    }

    fn required_cams(&self) -> usize {
        if self.cfg.min_cams == 0 || usize::from(self.cfg.min_cams) >= N_CAMS {
            N_CAMS
        } else {
            usize::from(self.cfg.min_cams)
        }
    }

    fn try_emit(&mut self) -> Option<FusedSnapshot<N_CAMS, MAX_TAGS>> {
        let req = self.required_cams();
        let mut occupied = 0_usize;
        let mut anchor_ts = 0_u64;
        for f in self.slots.iter().flatten() {
            occupied += 1;
            if f.header.capture_ts_us > anchor_ts {
                anchor_ts = f.header.capture_ts_us;
            }
        }
        if occupied < req {
            return None;
        }

        let min_allowed = anchor_ts.saturating_sub(u64::from(self.cfg.max_skew_us));
        let mut in_window = 0_usize;
        let mut win_min = u64::MAX;
        let mut win_max = 0_u64;
        for f in self.slots.iter().flatten() {
            let ts = f.header.capture_ts_us;
            if ts >= min_allowed {
                in_window += 1;
                if ts < win_min {
                    win_min = ts;
                }
                if ts > win_max {
                    win_max = ts;
                }
            }
        }

        if in_window < req {
            // Evict lagging slots older than `anchor_ts - max_skew_us` so the window never wedges.
            for slot in &mut self.slots {
                if let Some(f) = slot
                    && f.header.capture_ts_us < min_allowed
                {
                    *slot = None;
                    self.stats.stale_evicted = self.stats.stale_evicted.wrapping_add(1);
                }
            }
            return None;
        }

        let mut frames = [None; N_CAMS];
        let mut cam_mask = 0_u32;
        let mut cam_count = 0_u8;
        let mut total_tags = 0_u16;
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if let Some(f) = *slot
                && f.header.capture_ts_us >= min_allowed
            {
                frames[i] = Some(f);
                *slot = None;
                cam_mask |= 1_u32 << i;
                cam_count += 1;
                total_tags = total_tags.saturating_add(u16::from(f.tag_count));
            }
        }
        let skew_u64 = win_max.saturating_sub(win_min);
        let skew_us = if skew_u64 > u64::from(u32::MAX) {
            u32::MAX
        } else {
            skew_u64 as u32
        };
        let ref_ts_us = win_min + (skew_u64 >> 1);
        let fusion_seq = self.next_fusion_seq;
        let next = fusion_seq.wrapping_add(1);
        self.next_fusion_seq = if next == 0 { 1 } else { next };
        self.stats.snapshots_emitted = self.stats.snapshots_emitted.wrapping_add(1);
        if skew_us > self.stats.max_skew_observed_us {
            self.stats.max_skew_observed_us = skew_us;
        }
        Some(FusedSnapshot {
            fusion_seq,
            ref_ts_us,
            skew_us,
            cam_mask,
            cam_count,
            total_tags,
            frames,
        })
    }
}

impl<const N_CAMS: usize, const MAX_TAGS: usize> Default
    for MultiCamFusionBuffer<N_CAMS, MAX_TAGS>
{
    fn default() -> Self {
        Self::new()
    }
}
