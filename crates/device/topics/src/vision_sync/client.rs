//! Peer-side zero-alloc `#![no_std]` fleet vision telemetry announcer & ACK consumer
//! ([`FleetVisionSync`]).

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::vision_sync::{
    VISION_SYNC_LEN, VisionSyncAckFrame, VisionSyncAnnounceFrame, VisionSyncError,
};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const TX_RING_CAP: usize = 8;

/// Real-time local vision pipeline telemetry sample published by [`FleetVisionSync`].
/// Intentionally omits `min` fields (`AVG / P99 / MAX` only).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionTelemetry {
    /// Monotonic node uptime in milliseconds.
    pub uptime_ms: u64,
    /// Frame rate in tenths of Hz (`0..=10_000`).
    pub fps_x10: u16,
    /// Detection pipeline average latency in microseconds.
    pub det_avg_us: u32,
    /// Detection pipeline P99 latency in microseconds.
    pub det_p99_us: u32,
    /// Detection pipeline MAX latency in microseconds.
    pub det_max_us: u32,
    /// Main vision loop average latency in microseconds.
    pub loop_avg_us: u32,
    /// Main vision loop P99 latency in microseconds.
    pub loop_p99_us: u32,
    /// Main vision loop MAX latency in microseconds.
    pub loop_max_us: u32,
    /// Bitmask of detected fiducial tag IDs (0..31).
    pub detected_tag_mask: u32,
    /// Mean reprojection error in hundredths of a pixel.
    pub reproj_err_x100_px: u16,
    /// Whether this node's board/chassis pose solution is valid.
    pub board_pose_valid: bool,
}

/// Outcome returned by [`FleetVisionSync::ingest_ack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionSyncAckOutcome {
    /// Authorized `"VA"` ACK targeting this node applied cleanly.
    Accepted(VisionSyncAckFrame),
    /// Authorized `"VA"` ACK targeting another node (fleet-worst metrics updated).
    OtherNode(VisionSyncAckFrame),
    /// Rejected fail-closed due to stale coordinator epoch or conflicting coordinator identity.
    StaleEpochRejected {
        /// Coordinator's claimed epoch.
        claimed_epoch: u32,
        /// Node's active epoch.
        active_epoch: u32,
    },
}

/// Cumulative counters kept by [`FleetVisionSync`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionSyncClientStats {
    /// Total `"VS"` v1 announcements transmitted onto a [`Link`].
    pub announces_sent: u32,
    /// Authorized `"VA"` v1 ACKs accepted.
    pub acks_ok: u32,
    /// Stale-epoch or wrong-coordinator `"VA"` ACKs rejected fail-closed.
    pub acks_stale_epoch: u32,
    /// Malformed or bad-CRC `"VA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` peer-side fleet vision telemetry announcer & ACK consumer.
#[derive(Clone, Debug)]
pub struct FleetVisionSync {
    node_id: u32,
    active_epoch: u32,
    active_coordinator: Option<u32>,
    next_seq: u32,
    last_worst_loop_max_us: u32,
    last_worst_det_max_us: u32,
    last_active_nodes: u16,
    last_pose_valid_nodes: u16,
    last_ack_seq: u32,
    tx_ring: [Option<VisionSyncAnnounceFrame>; TX_RING_CAP],
    tx_head: usize,
    tx_len: usize,
    stats: VisionSyncClientStats,
}

impl FleetVisionSync {
    /// Creates a peer vision sync client for `node_id` (`!= 0`).
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            active_epoch: 1,
            active_coordinator: None,
            next_seq: 1,
            last_worst_loop_max_us: 0,
            last_worst_det_max_us: 0,
            last_active_nodes: 0,
            last_pose_valid_nodes: 0,
            last_ack_seq: 0,
            tx_ring: [None; TX_RING_CAP],
            tx_head: 0,
            tx_len: 0,
            stats: VisionSyncClientStats {
                announces_sent: 0,
                acks_ok: 0,
                acks_stale_epoch: 0,
                acks_bad: 0,
                busy_skips: 0,
            },
        }
    }

    /// Sets coordinator epoch authority monotonically.
    pub fn set_epoch_authority(&mut self, epoch: u32, coordinator_peer_id: Option<u32>) {
        if epoch >= self.active_epoch {
            self.active_epoch = epoch.max(1);
            self.active_coordinator = coordinator_peer_id;
        }
    }

    /// Synchronizes coordinator epoch authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        let term = elector.current_term().max(1);
        if term >= self.active_epoch {
            self.active_epoch = term;
            self.active_coordinator = elector.elected_peer_id();
        }
    }

    /// Latest coordinator-reported fleet worst `loop_max_us`.
    #[must_use]
    pub const fn fleet_worst_loop_max_us(&self) -> u32 {
        self.last_worst_loop_max_us
    }

    /// Latest coordinator-reported fleet worst `det_max_us`.
    #[must_use]
    pub const fn fleet_worst_det_max_us(&self) -> u32 {
        self.last_worst_det_max_us
    }

    /// Latest coordinator-reported `(active_nodes, pose_valid_nodes)`.
    #[must_use]
    pub const fn fleet_node_counts(&self) -> (u16, u16) {
        (self.last_active_nodes, self.last_pose_valid_nodes)
    }

    /// Last acknowledged `"VS"` sequence number.
    #[must_use]
    pub const fn last_ack_seq(&self) -> u32 {
        self.last_ack_seq
    }

    /// Cumulative client statistics.
    #[must_use]
    pub const fn stats(&self) -> VisionSyncClientStats {
        self.stats
    }

    /// Validates and enqueues a new `"VS"` v1 vision telemetry announcement.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`] if telemetry bounds are violated.
    pub fn announce(
        &mut self,
        telemetry: VisionTelemetry,
    ) -> Result<VisionSyncAnnounceFrame, VisionSyncError> {
        let seq = self.alloc_seq();
        let frame = VisionSyncAnnounceFrame {
            node_id: self.node_id,
            epoch: self.active_epoch.max(1),
            seq,
            uptime_ms: telemetry.uptime_ms,
            fps_x10: telemetry.fps_x10,
            det_avg_us: telemetry.det_avg_us,
            det_p99_us: telemetry.det_p99_us,
            det_max_us: telemetry.det_max_us,
            loop_avg_us: telemetry.loop_avg_us,
            loop_p99_us: telemetry.loop_p99_us,
            loop_max_us: telemetry.loop_max_us,
            detected_tag_mask: telemetry.detected_tag_mask,
            reproj_err_x100_px: telemetry.reproj_err_x100_px,
            board_pose_valid: telemetry.board_pose_valid,
        };
        frame.validate()?;
        self.enqueue_tx(frame);
        Ok(frame)
    }

    /// Enqueues a raw `"VS"` v1 frame (useful for injecting duplicate/out-of-order probes).
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn enqueue_raw_announce(
        &mut self,
        frame: VisionSyncAnnounceFrame,
    ) -> Result<(), VisionSyncError> {
        frame.validate()?;
        self.enqueue_tx(frame);
        Ok(())
    }

    /// Decodes a raw `36`-byte `"VA"` v1 coordinator ACK fail-closed, rejecting stale-epoch or
    /// conflicting-coordinator ACKs without corrupting cached fleet-worst telemetry.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn ingest_ack(&mut self, payload: &[u8]) -> Result<VisionSyncAckOutcome, VisionSyncError> {
        let ack = match VisionSyncAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };
        let stale = ack.epoch < self.active_epoch;
        let wrong_coord = ack.epoch == self.active_epoch
            && self
                .active_coordinator
                .is_some_and(|c| c != ack.coordinator_peer_id);
        if stale || wrong_coord {
            self.stats.acks_stale_epoch = self.stats.acks_stale_epoch.wrapping_add(1);
            return Ok(VisionSyncAckOutcome::StaleEpochRejected {
                claimed_epoch: ack.epoch,
                active_epoch: self.active_epoch,
            });
        }
        if ack.epoch > self.active_epoch {
            self.active_epoch = ack.epoch;
            self.active_coordinator = Some(ack.coordinator_peer_id);
        }
        self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);
        self.last_worst_loop_max_us = ack.worst_loop_max_us;
        self.last_worst_det_max_us = ack.worst_det_max_us;
        self.last_active_nodes = ack.active_nodes;
        self.last_pose_valid_nodes = ack.pose_valid_nodes;
        if ack.target_node_id == self.node_id {
            self.last_ack_seq = ack.ack_seq;
            Ok(VisionSyncAckOutcome::Accepted(ack))
        } else {
            Ok(VisionSyncAckOutcome::OtherNode(ack))
        }
    }

    /// Emits the next queued `64`-byte `"VS"` v1 announcement when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_announce_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_announce_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued `64`-byte `"VS"` v1 announcement when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_announce<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_announce_inner(topics, link, target, host_time_ns, false)
    }

    fn alloc_seq(&mut self) -> u32 {
        let s = self.next_seq;
        let next = s.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        s
    }

    fn poll_announce_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.tx_len == 0 {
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
        let Some(frame) = self.tx_ring[self.tx_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            VISION_SYNC_LEN,
            |dst| {
                frame
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == VISION_SYNC_LEN)
                    .map(|_| ())
            },
        )?;
        self.tx_ring[self.tx_head] = None;
        self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
        self.tx_len -= 1;
        self.stats.announces_sent = self.stats.announces_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_tx(&mut self, frame: VisionSyncAnnounceFrame) {
        if self.tx_len == TX_RING_CAP {
            self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
            self.tx_len -= 1;
        }
        let tail = (self.tx_head + self.tx_len) & (TX_RING_CAP - 1);
        self.tx_ring[tail] = Some(frame);
        self.tx_len += 1;
    }
}
