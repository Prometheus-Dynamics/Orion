//! Node-side zero-alloc `#![no_std]` `"VH"` v1 publisher & `"VR"` v1 rollup observer
//! ([`VisionHealthReporter`]).

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::vision_health::{
    VISION_HEALTH_LEN, VisionHealthError, VisionHealthFrame, VisionHealthRollupFrame, XipBusMode,
};

use crate::{PublishError, TopicState, Topics};

/// Local vision health sample submitted to [`VisionHealthReporter::stage`].
/// Intentionally omits `min` latency fields (`AVG / P99 / MAX` only).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionHealthSample {
    /// Frame rate in tenths of Hz (`0..=10_000`).
    pub fps_x10: u16,
    /// Detection average latency in microseconds (`<= det_max_us`).
    pub det_avg_us: u32,
    /// Detection P99 latency in microseconds (`<= det_max_us`).
    pub det_p99_us: u32,
    /// Detection MAX latency in microseconds (`<= 2_000_000`).
    pub det_max_us: u32,
    /// Vision loop average latency in microseconds (`<= loop_max_us`).
    pub loop_avg_us: u32,
    /// Vision loop P99 latency in microseconds (`<= loop_max_us`).
    pub loop_p99_us: u32,
    /// Vision loop MAX latency in microseconds (`<= 2_000_000`).
    pub loop_max_us: u32,
    /// CPU load in permille (`0..=1_000`).
    pub cpu_permille: u16,
    /// Temperature in deci-Celsius (`-500..=1500` or `VH_TEMP_UNAVAILABLE`).
    pub temp_dc: i16,
    /// Active XIP bus mode.
    pub xip_bus_mode: XipBusMode,
    /// Active XIP clock in MHz (`1..=400`).
    pub xip_mhz: u16,
    /// Cumulative node-observed CRC errors.
    pub crc_err_count: u32,
    /// Bitmask of `VH_FLAG_*`.
    pub flags: u8,
}

/// Cumulative counters kept by [`VisionHealthReporter`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionHealthReporterStats {
    /// Total `"VH"` v1 frames published onto a [`Link`].
    pub frames_sent: u32,
    /// Total staged samples overwritten before transmission (latest-wins coalescing).
    pub coalesced_overwrites: u32,
    /// Total valid `"VR"` v1 rollups observed.
    pub rollups_ok: u32,
    /// Total malformed or bad-CRC `"VR"` frames rejected fail-closed.
    pub rollups_bad: u32,
    /// Total publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` node-side `"VH"` v1 vision health reporter and `"VR"` v1 observer.
#[derive(Clone, Debug)]
pub struct VisionHealthReporter {
    node_id: u32,
    next_seq: u32,
    pending: Option<VisionHealthFrame>,
    last_rollup: Option<VisionHealthRollupFrame>,
    stats: VisionHealthReporterStats,
}

impl VisionHealthReporter {
    /// Creates a reporter for `node_id` (`!= 0`).
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            next_seq: 1,
            pending: None,
            last_rollup: None,
            stats: VisionHealthReporterStats {
                frames_sent: 0,
                coalesced_overwrites: 0,
                rollups_ok: 0,
                rollups_bad: 0,
                busy_skips: 0,
            },
        }
    }

    /// Node identifier.
    #[must_use]
    pub const fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Most recent valid `"VR"` v1 rollup received from the fleet aggregator, if any.
    #[must_use]
    pub const fn last_rollup(&self) -> Option<VisionHealthRollupFrame> {
        self.last_rollup
    }

    /// Cumulative reporter statistics.
    #[must_use]
    pub const fn stats(&self) -> VisionHealthReporterStats {
        self.stats
    }

    /// Stages a fresh [`VisionHealthSample`] for transmission (latest-wins if an older sample has
    /// not yet been flushed).
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] fail-closed if the sample violates wire bounds.
    pub fn stage(
        &mut self,
        sample: VisionHealthSample,
    ) -> Result<VisionHealthFrame, VisionHealthError> {
        let seq = self.next_seq;
        let frame = VisionHealthFrame {
            node_id: self.node_id,
            frame_seq: seq,
            fps_x10: sample.fps_x10,
            det_avg_us: sample.det_avg_us,
            det_p99_us: sample.det_p99_us,
            det_max_us: sample.det_max_us,
            loop_avg_us: sample.loop_avg_us,
            loop_p99_us: sample.loop_p99_us,
            loop_max_us: sample.loop_max_us,
            cpu_permille: sample.cpu_permille,
            temp_dc: sample.temp_dc,
            xip_bus_mode: sample.xip_bus_mode,
            xip_mhz: sample.xip_mhz,
            crc_err_count: sample.crc_err_count,
            flags: sample.flags,
        };
        frame.validate()?;
        if self.pending.is_some() {
            self.stats.coalesced_overwrites = self.stats.coalesced_overwrites.wrapping_add(1);
        }
        self.pending = Some(frame);
        self.next_seq = seq.wrapping_add(1).max(1);
        Ok(frame)
    }

    /// Publishes the staged `"VH"` v1 frame onto `topics` / `link` with zero heap allocations.
    /// Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        let Some(frame) = self.pending else {
            return Ok(false);
        };
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            VISION_HEALTH_LEN,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        self.pending = None;
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }

    /// Decodes and records a `"VR"` v1 rollup frame fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] on malformed wire bytes or bad CRC-32C.
    pub fn ingest_rollup_bytes(
        &mut self,
        raw: &[u8],
    ) -> Result<VisionHealthRollupFrame, VisionHealthError> {
        match VisionHealthRollupFrame::decode(raw) {
            Ok(vr) => {
                self.last_rollup = Some(vr);
                self.stats.rollups_ok = self.stats.rollups_ok.wrapping_add(1);
                Ok(vr)
            }
            Err(e) => {
                self.stats.rollups_bad = self.stats.rollups_bad.wrapping_add(1);
                Err(e)
            }
        }
    }
}
