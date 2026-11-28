//! Zero-alloc `#![no_std]` fleet-wide real-time vision telemetry synchronization
//! ([`FleetVisionTracker`] coordinator tracker + [`FleetVisionSync`] peer reporter) over `"VS"` v1
//! [`VisionSyncAnnounceFrame`] and `"VA"` v1 [`VisionSyncAckFrame`].
//!
//! - [`FleetVisionTracker`]: tracks per-node FPS, detection & loop `AVG / P99 / MAX` timing (no
//!   `min` fields), fiducial tag union mask, reprojection error, and pose validity across active
//!   peers; computes worst-node `loop_max_us` and `det_max_us`, prunes stale silent nodes cleanly,
//!   and rejects duplicate, out-of-order, stale-epoch, and tampered frames fail-closed.
//! - [`FleetVisionSync`]: peer-side zero-alloc `"VS"` announcer & `"VA"` ACK consumer paired with
//!   [`FleetCoordinatorElector`] epoch authority.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod client;

pub use client::{FleetVisionSync, VisionSyncAckOutcome, VisionSyncClientStats, VisionTelemetry};
use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::vision_sync::{
    VISION_SYNC_ACK_LEN, VISION_SYNC_LEN, VisionSyncAckFrame, VisionSyncAckStatus,
    VisionSyncAnnounceFrame, VisionSyncError,
};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Per-node live vision telemetry snapshot held inside [`FleetVisionTracker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackedVisionNode {
    /// Camera node identifier (`!= 0`).
    pub node_id: u32,
    /// Last accepted epoch.
    pub last_epoch: u32,
    /// Last accepted sequence number.
    pub last_seq: u32,
    /// Host/coordinator monotonic timestamp (`ms`) when last valid `"VS"` arrived.
    pub last_seen_ms: u32,
    /// Node uptime in milliseconds.
    pub uptime_ms: u64,
    /// Frame rate in tenths of Hz.
    pub fps_x10: u16,
    /// Detection pipeline `AVG / P99 / MAX` in microseconds.
    pub det_avg_us: u32,
    /// Detection pipeline P99 in microseconds.
    pub det_p99_us: u32,
    /// Detection pipeline MAX in microseconds.
    pub det_max_us: u32,
    /// Main vision loop `AVG / P99 / MAX` in microseconds.
    pub loop_avg_us: u32,
    /// Main vision loop P99 in microseconds.
    pub loop_p99_us: u32,
    /// Main vision loop MAX in microseconds.
    pub loop_max_us: u32,
    /// Fiducial tag detection bitmask.
    pub detected_tag_mask: u32,
    /// Mean reprojection error in hundredths of a pixel.
    pub reproj_err_x100_px: u16,
    /// Whether this node's board/chassis pose solution is valid.
    pub board_pose_valid: bool,
}

/// Fleet-wide real-time vision health & worst-node summary computed by [`FleetVisionTracker`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetVisionSummary {
    /// Number of currently active (non-stale) vision nodes.
    pub active_nodes: u16,
    /// Number of active nodes reporting `board_pose_valid == true`.
    pub pose_valid_nodes: u16,
    /// Worst `loop_max_us` across all active nodes (`0` if empty).
    pub worst_loop_max_us: u32,
    /// Node ID exhibiting `worst_loop_max_us` (`0` if empty).
    pub worst_loop_node_id: u32,
    /// Worst `det_max_us` across all active nodes (`0` if empty).
    pub worst_det_max_us: u32,
    /// Node ID exhibiting `worst_det_max_us` (`0` if empty).
    pub worst_det_node_id: u32,
    /// Bitwise union of `detected_tag_mask` across all active nodes.
    pub union_tag_mask: u32,
}

/// Cumulative counters kept by [`FleetVisionTracker`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionTrackerStats {
    /// Total valid fresh `"VS"` announcements accepted.
    pub announces_ok: u32,
    /// Duplicate or out-of-order `"VS"` announcements rejected cleanly.
    pub rejected_ooo_dup: u32,
    /// Stale-epoch `"VS"` announcements rejected fail-closed.
    pub rejected_stale_epoch: u32,
    /// Malformed, out-of-bounds, or bad-CRC `"VS"` frames rejected fail-closed.
    pub bad_frames: u32,
    /// Stale silent nodes pruned via [`FleetVisionTracker::prune_stale`].
    pub stale_nodes_pruned: u32,
    /// Announcements dropped because `MAX_PEERS` table was full.
    pub table_full_drops: u32,
    /// `"VA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` coordinator-side multi-camera fleet vision telemetry tracker.
#[derive(Clone, Debug)]
pub struct FleetVisionTracker<const MAX_PEERS: usize> {
    coordinator_peer_id: u32,
    epoch: u32,
    stale_ttl_ms: u32,
    nodes: [Option<TrackedVisionNode>; MAX_PEERS],
    ack_ring: [Option<VisionSyncAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: VisionTrackerStats,
}

impl<const MAX_PEERS: usize> FleetVisionTracker<MAX_PEERS> {
    /// Creates a tracker authorized for `(coordinator_peer_id, epoch)` with stale node timeout
    /// `stale_ttl_ms` (default e.g. `1_000 ms`).
    #[must_use]
    pub const fn new(coordinator_peer_id: u32, epoch: u32, stale_ttl_ms: u32) -> Self {
        Self {
            coordinator_peer_id,
            epoch: if epoch == 0 { 1 } else { epoch },
            stale_ttl_ms: if stale_ttl_ms == 0 {
                1_000
            } else {
                stale_ttl_ms
            },
            nodes: [None; MAX_PEERS],
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: VisionTrackerStats {
                announces_ok: 0,
                rejected_ooo_dup: 0,
                rejected_stale_epoch: 0,
                bad_frames: 0,
                stale_nodes_pruned: 0,
                table_full_drops: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Updates coordinator authority `(coordinator_peer_id, epoch)`.
    pub fn set_authority(&mut self, coordinator_peer_id: u32, epoch: u32) {
        self.coordinator_peer_id = coordinator_peer_id;
        if epoch != 0 {
            self.epoch = epoch;
        }
    }

    /// Synchronizes coordinator authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        if elector.is_coordinator() {
            self.set_authority(elector.self_peer_id(), elector.current_term());
        }
    }

    /// Looks up the latest active telemetry snapshot for `node_id`.
    #[must_use]
    pub fn node(&self, node_id: u32) -> Option<TrackedVisionNode> {
        for slot in &self.nodes {
            if let Some(n) = *slot
                && n.node_id == node_id
            {
                return Some(n);
            }
        }
        None
    }

    /// Computes live fleet-wide worst-node `loop_max_us`, `det_max_us`, tag union mask, and
    /// active/pose-valid node counts across all non-stale nodes.
    #[must_use]
    pub fn summary(&self) -> FleetVisionSummary {
        let mut s = FleetVisionSummary::default();
        for n in self.nodes.iter().flatten() {
            s.active_nodes = s.active_nodes.saturating_add(1);
            if n.board_pose_valid {
                s.pose_valid_nodes = s.pose_valid_nodes.saturating_add(1);
            }
            s.union_tag_mask |= n.detected_tag_mask;
            if n.loop_max_us > s.worst_loop_max_us {
                s.worst_loop_max_us = n.loop_max_us;
                s.worst_loop_node_id = n.node_id;
            }
            if n.det_max_us > s.worst_det_max_us {
                s.worst_det_max_us = n.det_max_us;
                s.worst_det_node_id = n.node_id;
            }
        }
        s
    }

    /// Cumulative tracker statistics.
    #[must_use]
    pub const fn stats(&self) -> VisionTrackerStats {
        self.stats
    }

    /// Prunes any tracked node whose `now_ms.wrapping_sub(last_seen_ms) >= stale_ttl_ms`,
    /// returning the count of pruned nodes.
    pub fn prune_stale(&mut self, now_ms: u32) -> u32 {
        let mut pruned = 0_u32;
        for slot in &mut self.nodes {
            if let Some(n) = *slot
                && now_ms.wrapping_sub(n.last_seen_ms) >= self.stale_ttl_ms
            {
                *slot = None;
                pruned += 1;
                self.stats.stale_nodes_pruned = self.stats.stale_nodes_pruned.wrapping_add(1);
            }
        }
        pruned
    }

    /// Enqueues a raw `"VA"` ACK frame (useful for negative stale-epoch probes in tests).
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn enqueue_raw_ack(&mut self, ack: VisionSyncAckFrame) -> Result<(), VisionSyncError> {
        ack.validate()?;
        self.enqueue_ack(ack);
        Ok(())
    }

    /// Decodes a raw `64`-byte `"VS"` v1 announcement fail-closed, enforcing coordinator epoch
    /// authority and strict per-node monotonic sequence ordering, updating the fleet tracker, and
    /// queueing a `"VA"` v1 acknowledgement.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn ingest_announce(
        &mut self,
        payload: &[u8],
        now_ms: u32,
    ) -> Result<
        (
            VisionSyncAnnounceFrame,
            VisionSyncAckStatus,
            FleetVisionSummary,
        ),
        VisionSyncError,
    > {
        let vs = match VisionSyncAnnounceFrame::decode(payload) {
            Ok(f) => f,
            Err(err) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                return Err(err);
            }
        };

        // 1) Stale-epoch rejection fail-closed.
        if vs.epoch < self.epoch {
            self.stats.rejected_stale_epoch = self.stats.rejected_stale_epoch.wrapping_add(1);
            let sum = self.summary();
            self.enqueue_ack(self.make_ack(
                vs.node_id,
                vs.seq,
                VisionSyncAckStatus::StaleEpochRejected,
                sum,
            ));
            return Ok((vs, VisionSyncAckStatus::StaleEpochRejected, sum));
        }

        // 2) Find existing slot or allocate free slot; enforce strict monotonic sequence per node.
        let mut existing_idx = None;
        let mut free_idx = None;
        for (idx, slot) in self.nodes.iter().enumerate() {
            match slot {
                Some(n) if n.node_id == vs.node_id => {
                    existing_idx = Some(idx);
                    break;
                }
                None if free_idx.is_none() => free_idx = Some(idx),
                _ => {}
            }
        }

        if let Some(idx) = existing_idx
            && let Some(prev) = self.nodes[idx]
            && vs.epoch == prev.last_epoch
            && vs.seq <= prev.last_seq
        {
            self.stats.rejected_ooo_dup = self.stats.rejected_ooo_dup.wrapping_add(1);
            let sum = self.summary();
            self.enqueue_ack(self.make_ack(
                vs.node_id,
                vs.seq,
                VisionSyncAckStatus::DuplicateOrOutOfOrder,
                sum,
            ));
            return Ok((vs, VisionSyncAckStatus::DuplicateOrOutOfOrder, sum));
        }

        let target_idx = match existing_idx.or(free_idx) {
            Some(i) => i,
            None => {
                self.stats.table_full_drops = self.stats.table_full_drops.wrapping_add(1);
                let sum = self.summary();
                return Ok((vs, VisionSyncAckStatus::DuplicateOrOutOfOrder, sum));
            }
        };

        self.nodes[target_idx] = Some(TrackedVisionNode {
            node_id: vs.node_id,
            last_epoch: vs.epoch,
            last_seq: vs.seq,
            last_seen_ms: now_ms,
            uptime_ms: vs.uptime_ms,
            fps_x10: vs.fps_x10,
            det_avg_us: vs.det_avg_us,
            det_p99_us: vs.det_p99_us,
            det_max_us: vs.det_max_us,
            loop_avg_us: vs.loop_avg_us,
            loop_p99_us: vs.loop_p99_us,
            loop_max_us: vs.loop_max_us,
            detected_tag_mask: vs.detected_tag_mask,
            reproj_err_x100_px: vs.reproj_err_x100_px,
            board_pose_valid: vs.board_pose_valid,
        });
        self.stats.announces_ok = self.stats.announces_ok.wrapping_add(1);

        let sum = self.summary();
        self.enqueue_ack(self.make_ack(vs.node_id, vs.seq, VisionSyncAckStatus::Accepted, sum));
        Ok((vs, VisionSyncAckStatus::Accepted, sum))
    }

    /// Emits the next queued `36`-byte `"VA"` v1 ACK when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued `36`-byte `"VA"` v1 ACK when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, false)
    }

    const fn make_ack(
        &self,
        target_node_id: u32,
        ack_seq: u32,
        status: VisionSyncAckStatus,
        sum: FleetVisionSummary,
    ) -> VisionSyncAckFrame {
        VisionSyncAckFrame {
            coordinator_peer_id: self.coordinator_peer_id,
            target_node_id,
            epoch: self.epoch,
            ack_seq,
            status,
            worst_loop_max_us: sum.worst_loop_max_us,
            worst_det_max_us: sum.worst_det_max_us,
            active_nodes: sum.active_nodes,
            pose_valid_nodes: sum.pose_valid_nodes,
        }
    }

    fn poll_ack_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.ack_len == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let Some(ack) = self.ack_ring[self.ack_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            VISION_SYNC_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == VISION_SYNC_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ack_head] = None;
        self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
        self.ack_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: VisionSyncAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
            self.ack_len -= 1;
        }
        let tail = (self.ack_head + self.ack_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ack_len += 1;
    }
}
