//! Zero-alloc `#![no_std]` multi-MCU mesh discovery beacons (`"MB"` v1) and dense 64-tag
//! vision batch pub-sub (`"DT"` v1).
//!
//! - [`MeshBeaconPublisher`]: periodic direct-to-[`Link`] publisher of 32-byte `"MB"` v1
//!   [`McuPeerBeacon`] frames with zero scratch buffer and zero `busy_drops`.
//! - [`MeshBeaconSubscriber`]: wraps [`McuPeerTable`] (`default N = 16`) for fail-closed peer
//!   discovery, automatic lease expiry, reboot detection, and deterministic primary camera-host
//!   election.
//! - [`DenseTagPublisher`] / [`DenseTagSubscriber`]: direct-to-[`Link`] zero-copy transport for
//!   up to 64 fiducial detections + optional 6-DOF poses (`"DT"` v1) with clean primary-failover
//!   source-switch tracking.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::mesh::{
    DENSE_TAG_MAX_DETECTIONS, DenseTag2d, DenseTagBatchFrame, DenseTagBatchHeader,
    DenseTagBatchView, DenseTagEntry, DenseTagPose, MCU_PEER_BEACON_LEN, MESH_DEFAULT_PEERS,
    McuPeerBeacon, McuPeerEntry, McuPeerTable, McuPeerTableConfig, McuPeerTableStats,
    McuTransportKind, MeshError, PeerTableEvent, dense_tag_batch_len,
};

use crate::{PublishError, TopicState, Topics};

/// Periodic reporting settings for [`MeshBeaconPublisher`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MeshBeaconConfig {
    /// Minimum interval between periodic beacons in milliseconds (default `250`).
    pub period_ms: u32,
    /// When `true`, emit one beacon immediately upon opening a new session.
    pub immediate_on_open: bool,
}

impl MeshBeaconConfig {
    /// Defaults: `period_ms = 250`, `immediate_on_open = true`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            period_ms: 250,
            immediate_on_open: true,
        }
    }
}

impl Default for MeshBeaconConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters kept by [`MeshBeaconPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MeshBeaconPubStats {
    /// Total `"MB"` v1 beacons staged onto a [`Link`].
    pub beacons_sent: u32,
    /// Beacons deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Beacons skipped because `poll_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl MeshBeaconPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            beacons_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }
}

fn check_topic_ready<const N: usize, const TX: usize>(
    topics: &Topics<N>,
    link: &Link<TX>,
    topic: usize,
    require_subscriber: bool,
    busy_skips: &mut u32,
    no_sub_skips: &mut u32,
) -> Result<bool, PublishError> {
    match topics.state(topic) {
        None => return Err(PublishError::NoSuchTopic),
        Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
        Some(TopicState::Declaring(_)) => return Ok(false),
        Some(TopicState::Open { subscribers, .. }) => {
            if require_subscriber && subscribers == 0 {
                *no_sub_skips = no_sub_skips.wrapping_add(1);
                return Ok(false);
            }
        }
    }
    if !link.is_free() {
        *busy_skips = busy_skips.wrapping_add(1);
        return Ok(false);
    }
    Ok(true)
}

/// Zero-alloc `#![no_std]` periodic publisher of 32-byte `"MB"` v1 [`McuPeerBeacon`] frames.
#[derive(Clone, Copy, Debug)]
pub struct MeshBeaconPublisher {
    template: McuPeerBeacon,
    config: MeshBeaconConfig,
    last_sent_ms: Option<u32>,
    stats: MeshBeaconPubStats,
}

impl MeshBeaconPublisher {
    /// Creates a publisher using default [`MeshBeaconConfig`].
    #[must_use]
    pub const fn new(template: McuPeerBeacon) -> Self {
        Self::with_config(template, MeshBeaconConfig::new())
    }

    /// Creates a publisher with explicit [`MeshBeaconConfig`].
    #[must_use]
    pub const fn with_config(template: McuPeerBeacon, config: MeshBeaconConfig) -> Self {
        Self {
            template,
            config,
            last_sent_ms: None,
            stats: MeshBeaconPubStats::new(),
        }
    }

    /// Current beacon template (without runtime `uptime_s`).
    #[must_use]
    pub const fn template(&self) -> McuPeerBeacon {
        self.template
    }

    /// Updates advertised flags (for example `MESH_FLAG_PRIMARY_CLAIM` or `MESH_FLAG_STREAMING`).
    pub fn set_flags(&mut self, flags: u8) {
        self.template.flags = flags;
    }

    /// Updates advertised `MESH_CAP_*` capabilities bitmask.
    pub fn set_capabilities(&mut self, capabilities: u32) {
        self.template.capabilities = capabilities;
    }

    /// Updates the camera-host election priority hint.
    pub fn set_priority(&mut self, priority: u8) {
        self.template.priority = priority;
    }

    /// Updates the advertised transport and IPv4/port endpoint (for example after DHCP lease).
    pub fn set_endpoint(&mut self, transport: McuTransportKind, ipv4: [u8; 4], port: u16) {
        self.template.transport = transport;
        self.template.ipv4 = ipv4;
        self.template.port = port;
    }

    /// Resets periodic pacing so the next [`Self::poll`] emits a beacon immediately.
    pub fn reset_timer(&mut self) {
        self.last_sent_ms = None;
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> MeshBeaconPubStats {
        self.stats
    }

    /// Emits a beacon when due (`period_ms` elapsed, or immediately on first call if
    /// `immediate_on_open` is set) onto `(topic, field)`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        now_ms: u32,
        uptime_s: u32,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(topics, link, target, now_ms, uptime_s, host_time_ns, false)
    }

    /// As [`Self::poll`], but skips cleanly when zero subscribers are listening.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        now_ms: u32,
        uptime_s: u32,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(topics, link, target, now_ms, uptime_s, host_time_ns, true)
    }

    /// Immediately publishes a beacon regardless of `period_ms`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    #[allow(clippy::too_many_arguments)]
    pub fn publish_now<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        uptime_s: u32,
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if !check_topic_ready(
            topics,
            link,
            topic,
            require_subscriber,
            &mut self.stats.busy_skips,
            &mut self.stats.no_sub_skips,
        )? {
            return Ok(false);
        }
        let mut beacon = self.template;
        beacon.uptime_s = uptime_s;
        if beacon.validate().is_err() {
            return Err(PublishError::Link(SendError::TooLarge));
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            MCU_PEER_BEACON_LEN,
            |dst| beacon.encode(dst).ok().map(|_| ()),
        )?;
        self.last_sent_ms = Some(now_ms);
        self.stats.beacons_sent = self.stats.beacons_sent.wrapping_add(1);
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    fn poll_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        now_ms: u32,
        uptime_s: u32,
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        let due = match self.last_sent_ms {
            None => {
                if self.config.immediate_on_open {
                    true
                } else {
                    self.last_sent_ms = Some(now_ms);
                    false
                }
            }
            Some(prev) => now_ms.wrapping_sub(prev) >= self.config.period_ms,
        };
        if !due {
            return Ok(false);
        }
        self.publish_now(
            topics,
            link,
            target,
            now_ms,
            uptime_s,
            host_time_ns,
            require_subscriber,
        )
    }
}

/// Cumulative counters kept by [`MeshBeaconSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MeshBeaconSubStats {
    /// Total valid `"MB"` v1 beacons ingested.
    pub beacons_ok: u32,
    /// Total malformed or CRC-failed beacons rejected fail-closed.
    pub malformed: u32,
    /// Total valid beacons rejected because the peer table was full.
    pub table_full: u32,
}

/// Zero-alloc `#![no_std]` mesh discovery subscriber wrapping [`McuPeerTable`] (`default 16`).
#[derive(Clone, Debug)]
pub struct MeshBeaconSubscriber<const N: usize = MESH_DEFAULT_PEERS> {
    table: McuPeerTable<N>,
    stats: MeshBeaconSubStats,
}

impl<const N: usize> MeshBeaconSubscriber<N> {
    /// Creates a subscriber with default [`McuPeerTableConfig`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(McuPeerTableConfig::new())
    }

    /// Creates a subscriber with explicit [`McuPeerTableConfig`].
    #[must_use]
    pub const fn with_config(config: McuPeerTableConfig) -> Self {
        Self {
            table: McuPeerTable::with_config(config),
            stats: MeshBeaconSubStats {
                beacons_ok: 0,
                malformed: 0,
                table_full: 0,
            },
        }
    }

    /// Underlying [`McuPeerTable`].
    #[must_use]
    pub const fn table(&self) -> &McuPeerTable<N> {
        &self.table
    }

    /// Mutable reference to the underlying [`McuPeerTable`] for direct fault-failover integration.
    pub fn table_mut(&mut self) -> &mut McuPeerTable<N> {
        &mut self.table
    }

    /// Underlying [`McuPeerTableStats`].
    #[must_use]
    pub const fn table_stats(&self) -> McuPeerTableStats {
        self.table.stats()
    }

    /// Cumulative subscriber decode counters.
    #[must_use]
    pub const fn stats(&self) -> MeshBeaconSubStats {
        self.stats
    }

    /// Currently elected primary camera host entry, if any.
    #[must_use]
    pub fn primary_camera_host(&self) -> Option<&McuPeerEntry> {
        self.table.primary_camera_host()
    }

    /// Currently elected primary camera host `node_id`, if any.
    #[must_use]
    pub const fn primary_camera_node_id(&self) -> Option<u32> {
        self.table.primary_camera_node_id()
    }

    /// Returns `true` iff `node_id` is currently elected as primary camera host.
    #[must_use]
    pub fn is_primary(&self, node_id: u32) -> bool {
        self.table.is_primary_camera_host(node_id)
    }

    /// Fail-closed decode and observation of a raw `"MB"` v1 beacon payload.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn observe(
        &mut self,
        payload: &[u8],
        now_ms: u32,
        on_event: impl FnMut(PeerTableEvent),
    ) -> Result<usize, MeshError> {
        match self.table.observe_bytes(payload, now_ms, on_event) {
            Ok(slot) => {
                self.stats.beacons_ok = self.stats.beacons_ok.wrapping_add(1);
                Ok(slot)
            }
            Err(MeshError::TableFull) => {
                self.stats.table_full = self.stats.table_full.wrapping_add(1);
                Err(MeshError::TableFull)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }

    /// Runs automatic lease expiry and primary camera-host re-election at `now_ms`.
    pub fn poll(&mut self, now_ms: u32, on_event: impl FnMut(PeerTableEvent)) -> usize {
        self.table.expire(now_ms, on_event)
    }
}

impl<const N: usize> Default for MeshBeaconSubscriber<N> {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters kept by [`DenseTagPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DenseTagPubStats {
    /// Total `"DT"` v1 frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Total [`DenseTag2d`] detections emitted.
    pub tags_sent: u32,
    /// Total [`DenseTagPose`] 6-DOF poses emitted.
    pub poses_sent: u32,
    /// Frames skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Frames skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl DenseTagPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_sent: 0,
            tags_sent: 0,
            poses_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of `"DT"` v1 dense 64-tag vision batches directly into
/// a [`Link`] send buffer (zero scratch buffer, zero `busy_drops`).
#[derive(Clone, Copy, Debug)]
pub struct DenseTagPublisher {
    source_node_id: u32,
    sensor_id: u16,
    frame_w: u16,
    frame_h: u16,
    next_seq: u32,
    stats: DenseTagPubStats,
}

impl DenseTagPublisher {
    /// Creates a publisher for mesh peer `source_node_id` and sensor geometry `(frame_w, frame_h)`.
    #[must_use]
    pub const fn new(source_node_id: u32, sensor_id: u16, frame_w: u16, frame_h: u16) -> Self {
        Self {
            source_node_id,
            sensor_id,
            frame_w,
            frame_h,
            next_seq: 1,
            stats: DenseTagPubStats::new(),
        }
    }

    /// Configured mesh `source_node_id`.
    #[must_use]
    pub const fn source_node_id(&self) -> u32 {
        self.source_node_id
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> DenseTagPubStats {
        self.stats
    }

    /// Publishes one `"DT"` v1 batch from `entries` directly into `link` when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_entries<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        timing: (u64, u32, u8),
        host_time_ns: u64,
        entries: &[DenseTagEntry],
    ) -> Result<bool, PublishError> {
        self.publish_entries_inner(topics, link, target, timing, host_time_ns, entries, false)
    }

    /// As [`Self::publish_entries`], skipping cleanly when zero subscribers are attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_entries_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        timing: (u64, u32, u8),
        host_time_ns: u64,
        entries: &[DenseTagEntry],
    ) -> Result<bool, PublishError> {
        self.publish_entries_inner(topics, link, target, timing, host_time_ns, entries, true)
    }

    /// Publishes separate 2D tag and packed 6-DOF pose slices straight into `link` in one pass.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    #[allow(clippy::too_many_arguments)]
    pub fn publish_split<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        (capture_ts_us, detect_us, flags): (u64, u32, u8),
        host_time_ns: u64,
        tags: &[DenseTag2d],
        pose_mask: u64,
        poses: &[DenseTagPose],
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if tags.len() > DENSE_TAG_MAX_DETECTIONS || poses.len() > tags.len() {
            return Err(PublishError::Link(SendError::TooLarge));
        }
        if !check_topic_ready(
            topics,
            link,
            topic,
            require_subscriber,
            &mut self.stats.busy_skips,
            &mut self.stats.no_sub_skips,
        )? {
            return Ok(false);
        }
        let seq = self.next_seq;
        let hdr = DenseTagBatchHeader {
            source_node_id: self.source_node_id,
            sensor_id: self.sensor_id,
            seq,
            capture_ts_us,
            detect_us,
            frame_w: self.frame_w,
            frame_h: self.frame_h,
            flags,
            tag_count: tags.len() as u8,
            pose_count: poses.len() as u8,
            pose_mask,
        };
        let payload_len = dense_tag_batch_len(tags.len(), poses.len());
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            payload_len,
            |dst| {
                DenseTagBatchFrame::encode_split(dst, hdr, tags, pose_mask, poses)
                    .ok()
                    .filter(|&n| n == payload_len)
                    .map(|_| ())
            },
        )?;
        self.bump_sent(seq, tags.len() as u32, poses.len() as u32);
        Ok(true)
    }

    /// Publishes an already-assembled [`DenseTagBatchFrame`], assigning this publisher's
    /// monotonic sequence number and `source_node_id`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_frame<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
        frame: &DenseTagBatchFrame,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        let h = frame.header();
        self.publish_split(
            topics,
            link,
            target,
            (h.capture_ts_us, h.detect_us, h.flags),
            host_time_ns,
            frame.tags(),
            h.pose_mask,
            frame.poses(),
            require_subscriber,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_entries_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        (capture_ts_us, detect_us, flags): (u64, u32, u8),
        host_time_ns: u64,
        entries: &[DenseTagEntry],
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if entries.len() > DENSE_TAG_MAX_DETECTIONS {
            return Err(PublishError::Link(SendError::TooLarge));
        }
        if !check_topic_ready(
            topics,
            link,
            topic,
            require_subscriber,
            &mut self.stats.busy_skips,
            &mut self.stats.no_sub_skips,
        )? {
            return Ok(false);
        }
        let mut pose_count = 0_usize;
        for e in entries {
            if e.pose.is_some() {
                pose_count += 1;
            }
        }
        let seq = self.next_seq;
        let hdr = DenseTagBatchHeader {
            source_node_id: self.source_node_id,
            sensor_id: self.sensor_id,
            seq,
            capture_ts_us,
            detect_us,
            frame_w: self.frame_w,
            frame_h: self.frame_h,
            flags,
            tag_count: 0,
            pose_count: 0,
            pose_mask: 0,
        };
        let payload_len = dense_tag_batch_len(entries.len(), pose_count);
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            payload_len,
            |dst| {
                DenseTagBatchFrame::encode_entries(dst, hdr, entries)
                    .ok()
                    .filter(|&n| n == payload_len)
                    .map(|_| ())
            },
        )?;
        self.bump_sent(seq, entries.len() as u32, pose_count as u32);
        Ok(true)
    }

    fn bump_sent(&mut self, seq: u32, tags: u32, poses: u32) {
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        self.stats.tags_sent = self.stats.tags_sent.wrapping_add(tags);
        self.stats.poses_sent = self.stats.poses_sent.wrapping_add(poses);
    }
}

/// Cumulative counters kept by [`DenseTagSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DenseTagSubStats {
    /// Total valid `"DT"` v1 frames accepted.
    pub frames_ok: u32,
    /// Total [`DenseTag2d`] detections observed across accepted frames.
    pub tags_received: u32,
    /// Total [`DenseTagPose`] 6-DOF poses observed across accepted frames.
    pub poses_received: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
    /// Total per-source sequence gaps detected (excluding legitimate primary failovers).
    pub seq_gaps: u32,
    /// Total legitimate camera-host failovers (`source_node_id` changes).
    pub source_switches: u32,
    /// Total valid frames ignored because they did not match `expected_primary`.
    pub non_primary_ignored: u32,
}

/// Fail-closed `"DT"` v1 subscriber decoder with primary-failover sequence tracking.
#[derive(Clone, Copy, Debug, Default)]
pub struct DenseTagSubscriber {
    active_source: Option<u32>,
    last_seq: u32,
    stats: DenseTagSubStats,
}

impl DenseTagSubscriber {
    /// Creates a new subscriber with zeroed counters.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            active_source: None,
            last_seq: 0,
            stats: DenseTagSubStats {
                frames_ok: 0,
                tags_received: 0,
                poses_received: 0,
                malformed: 0,
                seq_gaps: 0,
                source_switches: 0,
                non_primary_ignored: 0,
            },
        }
    }

    /// Most recent accepted `source_node_id`, if any.
    #[must_use]
    pub const fn active_source(&self) -> Option<u32> {
        self.active_source
    }

    /// Cumulative subscriber counters.
    #[must_use]
    pub const fn stats(&self) -> DenseTagSubStats {
        self.stats
    }

    /// Decodes and validates one `"DT"` v1 payload fail-closed.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn decode<'a>(&mut self, payload: &'a [u8]) -> Result<DenseTagBatchView<'a>, MeshError> {
        let Some(view) = self.decode_from_primary(payload, None)? else {
            unreachable!("expected_primary is None");
        };
        Ok(view)
    }

    /// Decodes one `"DT"` v1 payload fail-closed and accepts it only when its `source_node_id`
    /// matches `expected_primary` (or accepts any source when `expected_primary` is `None`).
    ///
    /// # Errors
    ///
    /// [`MeshError`] if the frame is corrupt/malformed.
    pub fn decode_from_primary<'a>(
        &mut self,
        payload: &'a [u8],
        expected_primary: Option<u32>,
    ) -> Result<Option<DenseTagBatchView<'a>>, MeshError> {
        let view = match DenseTagBatchView::decode(payload) {
            Ok(v) => v,
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                return Err(err);
            }
        };
        if let Some(primary) = expected_primary
            && view.header().source_node_id != primary
        {
            self.stats.non_primary_ignored = self.stats.non_primary_ignored.wrapping_add(1);
            return Ok(None);
        }
        self.record_valid(&view);
        Ok(Some(view))
    }

    fn record_valid(&mut self, view: &DenseTagBatchView<'_>) {
        let hdr = view.header();
        match self.active_source {
            None => self.active_source = Some(hdr.source_node_id),
            Some(prev) if prev != hdr.source_node_id => {
                self.active_source = Some(hdr.source_node_id);
                self.stats.source_switches = self.stats.source_switches.wrapping_add(1);
            }
            Some(_) => {
                let expected = if self.last_seq == u32::MAX {
                    1
                } else {
                    self.last_seq + 1
                };
                if hdr.seq != expected {
                    self.stats.seq_gaps = self.stats.seq_gaps.wrapping_add(1);
                }
            }
        }
        self.last_seq = hdr.seq;
        self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
        self.stats.tags_received = self
            .stats
            .tags_received
            .wrapping_add(u32::from(hdr.tag_count));
        self.stats.poses_received = self
            .stats
            .poses_received
            .wrapping_add(u32::from(hdr.pose_count));
    }
}
