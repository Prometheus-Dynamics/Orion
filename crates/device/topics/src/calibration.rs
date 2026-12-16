//! Zero-alloc `#![no_std]` multi-MCU camera calibration publisher ([`CalibrationPublisher`]) and
//! subscriber ([`CalibrationSubscriber`]) over `"CB"` v1 [`CameraCalibrationFrame`] and `"CA"` v1
//! [`CalibrationAckFrame`].
//!
//! - [`CalibrationPublisher`]: broadcasts validated fixed-point camera intrinsics & camera-to-body
//!   extrinsics across a fleet, tracks per-peer convergence (`applied_crc32c`), and selectively
//!   retries only unacknowledged peers on loss — zero steady-state heap allocation.
//! - [`CalibrationSubscriber`]: enforces strict pure-integer physical validation and a monotonic
//!   `calib_seq` anti-rollback guard per `camera_id`, emitting `Applied`, `StaleIgnored`,
//!   `RejectedInvalid`, or `CrcMismatch` ACKs via a 16-slot ring buffer.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::calibration::{
    CAMERA_CALIB_ACK_LEN, CAMERA_CALIB_LEN, CalibrationAckFrame, CalibrationAckStatus,
    CalibrationError, CameraCalibrationFrame, validate_calibration_frame,
};

use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Cumulative counters kept by [`CalibrationPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibrationPubStats {
    /// Total `"CB"` v1 frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Selective unicast retries sent to individual unacked peers.
    pub selective_retries: u32,
    /// Broadcast retries sent when fewer than `expected_peers` have been heard from.
    pub broadcast_retries: u32,
    /// Valid `"CA"` v1 ACKs ingested.
    pub acks_ok: u32,
    /// Malformed or bad-CRC `"CA"` v1 ACKs rejected fail-closed.
    pub acks_bad: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Transmits skipped because `poll_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
    /// Simulated drops injected via [`CalibrationPublisher::inject_drop_once`].
    pub injected_drops: u32,
}

#[derive(Clone, Copy, Debug, Default)]
struct PeerConv {
    node_id: u32,
    acked_seq: u32,
    applied_crc32c: u32,
    last_status: Option<CalibrationAckStatus>,
    done: bool,
    retry_queued: bool,
}

/// Zero-alloc `#![no_std]` fleet camera calibration publisher with per-peer convergence tracking
/// and selective retry on missing/unacked peers.
#[derive(Clone, Debug)]
pub struct CalibrationPublisher<const MAX_PEERS: usize> {
    active: Option<CameraCalibrationFrame>,
    expected_crc32c: u32,
    raw_probe: bool,
    expected_peers: usize,
    peers: [PeerConv; MAX_PEERS],
    peer_count: usize,
    broadcast_pending: bool,
    last_tx_ms: u32,
    retry_timeout_ms: u32,
    drop_once: bool,
    stats: CalibrationPubStats,
}

impl<const MAX_PEERS: usize> CalibrationPublisher<MAX_PEERS> {
    /// Creates a publisher with `retry_timeout_ms` selective-retry cadence (clamped `>= 5 ms`).
    #[must_use]
    pub const fn new(retry_timeout_ms: u32) -> Self {
        Self {
            active: None,
            expected_crc32c: 0,
            raw_probe: false,
            expected_peers: 0,
            peers: [PeerConv {
                node_id: 0,
                acked_seq: 0,
                applied_crc32c: 0,
                last_status: None,
                done: false,
                retry_queued: false,
            }; MAX_PEERS],
            peer_count: 0,
            broadcast_pending: false,
            last_tx_ms: 0,
            retry_timeout_ms: if retry_timeout_ms < 5 {
                5
            } else {
                retry_timeout_ms
            },
            drop_once: false,
            stats: CalibrationPubStats {
                frames_sent: 0,
                selective_retries: 0,
                broadcast_retries: 0,
                acks_ok: 0,
                acks_bad: 0,
                busy_skips: 0,
                no_sub_skips: 0,
                injected_drops: 0,
            },
        }
    }

    /// Pre-registers known peer `node_id`s so selective unicast retry can target any silent peer
    /// immediately after the first timeout.
    pub fn register_peer(&mut self, node_id: u32) -> bool {
        if node_id == 0 {
            return false;
        }
        self.find_or_insert_peer(node_id).is_some()
    }

    /// Starts a validated fleet calibration rollout targeting `expected_peers`, returning the
    /// canonical `content_crc32c()` every peer must confirm.
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn begin_rollout(
        &mut self,
        frame: CameraCalibrationFrame,
        expected_peers: usize,
    ) -> Result<u32, CalibrationError> {
        validate_calibration_frame(&frame)?;
        if expected_peers == 0 || expected_peers > MAX_PEERS {
            return Err(CalibrationError::InvalidHeader);
        }
        let crc = frame.content_crc32c();
        self.reset_rollout(frame, crc, expected_peers, false);
        Ok(crc)
    }

    /// Stages an unvalidated or stale probe frame (valid wire CRC-32C) to verify peer
    /// `StaleIgnored` / `RejectedInvalid` fail-closed responses across `expected_peers`.
    ///
    /// # Errors
    ///
    /// [`CalibrationError::InvalidHeader`] if `expected_peers == 0 || expected_peers > MAX_PEERS`.
    pub fn begin_raw_probe(
        &mut self,
        frame: CameraCalibrationFrame,
        expected_peers: usize,
    ) -> Result<(), CalibrationError> {
        if expected_peers == 0 || expected_peers > MAX_PEERS {
            return Err(CalibrationError::InvalidHeader);
        }
        let crc = frame.content_crc32c();
        self.reset_rollout(frame, crc, expected_peers, true);
        Ok(())
    }

    /// Drops the next initial broadcast once (never triggers on retries) for loss-recovery tests.
    pub fn inject_drop_once(&mut self) {
        self.drop_once = true;
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> CalibrationPubStats {
        self.stats
    }

    /// Expected canonical `content_crc32c()` of the active rollout.
    #[must_use]
    pub const fn expected_crc32c(&self) -> u32 {
        self.expected_crc32c
    }

    /// Number of peers that have finished the current rollout / probe.
    #[must_use]
    pub fn done_peers(&self) -> usize {
        self.peers[..self.peer_count]
            .iter()
            .filter(|p| p.done)
            .count()
    }

    /// Number of peers whose latest ACK status for this rollout equals `status`.
    #[must_use]
    pub fn count_status(&self, status: CalibrationAckStatus) -> usize {
        self.peers[..self.peer_count]
            .iter()
            .filter(|p| p.done && p.last_status == Some(status))
            .count()
    }

    /// Returns `true` once all `expected_peers` have completed the active rollout or probe.
    #[must_use]
    pub fn all_done(&self) -> bool {
        self.active.is_some() && self.done_peers() >= self.expected_peers
    }

    /// Ingests one raw 32-byte `"CA"` v1 [`CalibrationAckFrame`] payload.
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn ingest_ack(&mut self, payload: &[u8]) -> Result<CalibrationAckFrame, CalibrationError> {
        let ack = match CalibrationAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };
        self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);

        let Some(active) = self.active else {
            return Ok(ack);
        };
        if ack.camera_id != active.camera_id || ack.calib_seq != active.calib_seq {
            if ack.status == CalibrationAckStatus::CrcMismatch
                && let Some(idx) = self.find_or_insert_peer(ack.node_id)
                && !self.peers[idx].done
            {
                self.peers[idx].retry_queued = true;
            }
            return Ok(ack);
        }

        if let Some(idx) = self.find_or_insert_peer(ack.node_id) {
            let p = &mut self.peers[idx];
            p.acked_seq = ack.active_seq;
            p.applied_crc32c = ack.applied_crc32c;
            p.last_status = Some(ack.status);
            if self.raw_probe {
                if matches!(
                    ack.status,
                    CalibrationAckStatus::Applied
                        | CalibrationAckStatus::StaleIgnored
                        | CalibrationAckStatus::RejectedInvalid
                ) {
                    p.done = true;
                    p.retry_queued = false;
                } else {
                    p.retry_queued = true;
                }
            } else {
                let converged = matches!(
                    ack.status,
                    CalibrationAckStatus::Applied | CalibrationAckStatus::StaleIgnored
                ) && ack.active_seq >= active.calib_seq
                    && (ack.active_seq > active.calib_seq
                        || ack.applied_crc32c == self.expected_crc32c);
                if converged {
                    p.done = true;
                    p.retry_queued = false;
                } else {
                    p.retry_queued = true;
                }
            }
        }
        Ok(ack)
    }

    /// Stages the next `"CB"` v1 broadcast or selective unicast retry when open, subscribed, and
    /// free.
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
        timestamp_us: u64,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(
            topics,
            link,
            target,
            now_ms,
            timestamp_us,
            host_time_ns,
            true,
        )
    }

    /// Stages the next `"CB"` v1 broadcast or selective unicast retry when open and free.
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
        timestamp_us: u64,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(
            topics,
            link,
            target,
            now_ms,
            timestamp_us,
            host_time_ns,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn poll_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        timestamp_us: u64,
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        let Some(base_frame) = self.active else {
            return Ok(false);
        };
        if self.all_done() {
            return Ok(false);
        }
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

        // Determine whether we send initial broadcast, queued selective unicast retry, or timeout
        // retry.
        let mut target_peer = None;
        let mut is_broadcast = false;
        if self.broadcast_pending {
            self.broadcast_pending = false;
            is_broadcast = true;
            self.last_tx_ms = now_ms;
            if self.drop_once {
                self.drop_once = false;
                self.stats.injected_drops = self.stats.injected_drops.wrapping_add(1);
                return Ok(false);
            }
        } else if let Some(p) = self.peers[..self.peer_count]
            .iter_mut()
            .find(|p| !p.done && p.retry_queued)
        {
            p.retry_queued = false;
            target_peer = Some(p.node_id);
            self.last_tx_ms = now_ms;
            self.stats.selective_retries = self.stats.selective_retries.wrapping_add(1);
        } else if now_ms.wrapping_sub(self.last_tx_ms) >= self.retry_timeout_ms {
            self.last_tx_ms = now_ms;
            if self.peer_count < self.expected_peers {
                is_broadcast = true;
                self.stats.broadcast_retries = self.stats.broadcast_retries.wrapping_add(1);
            } else {
                let mut first_target = None;
                for p in &mut self.peers[..self.peer_count] {
                    if !p.done {
                        if first_target.is_none() {
                            first_target = Some(p.node_id);
                        } else {
                            p.retry_queued = true;
                        }
                    }
                }
                if let Some(nid) = first_target {
                    target_peer = Some(nid);
                    self.stats.selective_retries = self.stats.selective_retries.wrapping_add(1);
                } else {
                    return Ok(false);
                }
            }
        } else {
            return Ok(false);
        }

        let mut frame = base_frame;
        frame.timestamp_us = timestamp_us;
        if let Some(nid) = target_peer {
            frame.target_peer_id = nid;
        } else if is_broadcast {
            frame.target_peer_id = base_frame.target_peer_id;
        }

        let raw_probe = self.raw_probe;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            CAMERA_CALIB_LEN,
            |dst| {
                let res = if raw_probe {
                    frame.encode_unvalidated(dst)
                } else {
                    frame.encode(dst)
                };
                res.ok().filter(|&n| n == CAMERA_CALIB_LEN).map(|_| ())
            },
        )?;
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }

    fn reset_rollout(
        &mut self,
        frame: CameraCalibrationFrame,
        expected_crc: u32,
        expected_peers: usize,
        raw_probe: bool,
    ) {
        self.active = Some(frame);
        self.expected_crc32c = expected_crc;
        self.raw_probe = raw_probe;
        self.expected_peers = expected_peers;
        self.broadcast_pending = true;
        for p in &mut self.peers[..self.peer_count] {
            p.done = false;
            p.retry_queued = false;
            p.last_status = None;
        }
    }

    fn find_or_insert_peer(&mut self, node_id: u32) -> Option<usize> {
        for (i, p) in self.peers[..self.peer_count].iter().enumerate() {
            if p.node_id == node_id {
                return Some(i);
            }
        }
        if self.peer_count >= MAX_PEERS {
            return None;
        }
        let idx = self.peer_count;
        self.peers[idx] = PeerConv {
            node_id,
            acked_seq: 0,
            applied_crc32c: 0,
            last_status: None,
            done: false,
            retry_queued: false,
        };
        self.peer_count += 1;
        Some(idx)
    }
}

/// Outcome returned by [`CalibrationSubscriber::ingest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CalibrationRxOutcome {
    /// Strictly newer calibration passed validation and was atomically applied.
    Applied {
        /// Camera sensor index.
        camera_id: u8,
        /// Newly active calibration sequence number.
        calib_seq: u32,
        /// Canonical `content_crc32c()` of the applied calibration.
        applied_crc32c: u32,
    },
    /// Incoming `calib_seq <= active_seq`; active calibration preserved untouched.
    StaleIgnored {
        /// Camera sensor index.
        camera_id: u8,
        /// Currently active (newer) sequence number preserved.
        active_seq: u32,
    },
    /// Unicast frame targeted a different `node_id`; ignored without emitting an ACK.
    IgnoredOtherTarget,
}

/// Cumulative counters kept by [`CalibrationSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibrationSubStats {
    /// Valid strictly newer calibrations applied.
    pub applied: u32,
    /// Stale or duplicate `calib_seq` attempts safely ignored.
    pub stale_ignored: u32,
    /// Physically invalid calibrations rejected fail-closed.
    pub rejected_invalid: u32,
    /// Wire/CRC-corrupted frames rejected fail-closed.
    pub bad_crc: u32,
    /// Unicast frames addressed to a different `node_id` ignored cleanly.
    pub other_target_ignored: u32,
    /// `"CA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// Oldest ACK overwritten because the 16-slot ACK ring filled.
    pub ack_ring_overwrites: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct ActiveCamCalib {
    camera_id: u8,
    frame: CameraCalibrationFrame,
    crc32c: u32,
}

/// Zero-alloc `#![no_std]` multi-camera calibration subscriber with monotonic `calib_seq`
/// anti-rollback guard, strict pure-integer validation, and a 16-slot `"CA"` v1 ACK ring.
#[derive(Clone, Debug)]
pub struct CalibrationSubscriber<const MAX_CAMERAS: usize = 4> {
    node_id: u32,
    cameras: [Option<ActiveCamCalib>; MAX_CAMERAS],
    ack_ring: [Option<CalibrationAckFrame>; ACK_RING_CAP],
    ring_head: usize,
    ring_len: usize,
    stats: CalibrationSubStats,
}

impl<const MAX_CAMERAS: usize> CalibrationSubscriber<MAX_CAMERAS> {
    /// Creates an idle calibration subscriber for `node_id` (`!= 0`).
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            cameras: [None; MAX_CAMERAS],
            ack_ring: [None; ACK_RING_CAP],
            ring_head: 0,
            ring_len: 0,
            stats: CalibrationSubStats {
                applied: 0,
                stale_ignored: 0,
                rejected_invalid: 0,
                bad_crc: 0,
                other_target_ignored: 0,
                acks_sent: 0,
                ack_ring_overwrites: 0,
                busy_skips: 0,
            },
        }
    }

    /// Configured MCU `node_id`.
    #[must_use]
    pub const fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Cumulative subscriber counters.
    #[must_use]
    pub const fn stats(&self) -> CalibrationSubStats {
        self.stats
    }

    /// Returns `(active_frame, content_crc32c)` for `camera_id`, if applied.
    #[must_use]
    pub fn active(&self, camera_id: u8) -> Option<(&CameraCalibrationFrame, u32)> {
        for slot in &self.cameras {
            if let Some(ref c) = *slot
                && c.camera_id == camera_id
            {
                return Some((&c.frame, c.crc32c));
            }
        }
        None
    }

    /// Number of ACKs currently queued for transmission.
    #[must_use]
    pub const fn queued_acks(&self) -> usize {
        self.ring_len
    }

    /// Decodes, validates, and applies (or rejects fail-closed) one raw `"CB"` v1 payload,
    /// queuing the exact `"CA"` v1 [`CalibrationAckFrame`] into the ACK ring.
    ///
    /// # Errors
    ///
    /// [`CalibrationError`].
    pub fn ingest(&mut self, payload: &[u8]) -> Result<CalibrationRxOutcome, CalibrationError> {
        let frame = match CameraCalibrationFrame::decode_crc_only(payload) {
            Ok(f) => f,
            Err(err) => {
                self.stats.bad_crc = self.stats.bad_crc.wrapping_add(1);
                self.enqueue_ack(CalibrationAckFrame {
                    status: CalibrationAckStatus::CrcMismatch,
                    node_id: self.node_id,
                    calib_seq: 0,
                    active_seq: 0,
                    applied_crc32c: 0,
                    camera_id: 0,
                    reason_code: err.code(),
                    echo_ts_lo_us: 0,
                });
                return Err(err);
            }
        };

        if frame.target_peer_id != 0 && frame.target_peer_id != self.node_id {
            self.stats.other_target_ignored = self.stats.other_target_ignored.wrapping_add(1);
            return Ok(CalibrationRxOutcome::IgnoredOtherTarget);
        }

        let (active_seq, active_crc) = self
            .active(frame.camera_id)
            .map_or((0, 0), |(f, crc)| (f.calib_seq, crc));

        if let Err(err) = validate_calibration_frame(&frame) {
            self.stats.rejected_invalid = self.stats.rejected_invalid.wrapping_add(1);
            self.enqueue_ack(CalibrationAckFrame {
                status: CalibrationAckStatus::RejectedInvalid,
                node_id: self.node_id,
                calib_seq: frame.calib_seq,
                active_seq,
                applied_crc32c: active_crc,
                camera_id: frame.camera_id,
                reason_code: err.code(),
                echo_ts_lo_us: frame.timestamp_us as u32,
            });
            return Err(err);
        }

        // Strict monotonic anti-rollback guard: accept only strictly newer calib_seq!
        if active_seq >= frame.calib_seq {
            self.stats.stale_ignored = self.stats.stale_ignored.wrapping_add(1);
            self.enqueue_ack(CalibrationAckFrame {
                status: CalibrationAckStatus::StaleIgnored,
                node_id: self.node_id,
                calib_seq: frame.calib_seq,
                active_seq,
                applied_crc32c: active_crc,
                camera_id: frame.camera_id,
                reason_code: 0,
                echo_ts_lo_us: frame.timestamp_us as u32,
            });
            return Ok(CalibrationRxOutcome::StaleIgnored {
                camera_id: frame.camera_id,
                active_seq,
            });
        }

        let crc = frame.content_crc32c();
        if !self.store_camera(frame, crc) {
            self.stats.rejected_invalid = self.stats.rejected_invalid.wrapping_add(1);
            self.enqueue_ack(CalibrationAckFrame {
                status: CalibrationAckStatus::RejectedInvalid,
                node_id: self.node_id,
                calib_seq: frame.calib_seq,
                active_seq,
                applied_crc32c: active_crc,
                camera_id: frame.camera_id,
                reason_code: CalibrationError::BufferTooSmall.code(),
                echo_ts_lo_us: frame.timestamp_us as u32,
            });
            return Err(CalibrationError::BufferTooSmall);
        }

        self.stats.applied = self.stats.applied.wrapping_add(1);
        self.enqueue_ack(CalibrationAckFrame {
            status: CalibrationAckStatus::Applied,
            node_id: self.node_id,
            calib_seq: frame.calib_seq,
            active_seq: frame.calib_seq,
            applied_crc32c: crc,
            camera_id: frame.camera_id,
            reason_code: 0,
            echo_ts_lo_us: frame.timestamp_us as u32,
        });
        Ok(CalibrationRxOutcome::Applied {
            camera_id: frame.camera_id,
            calib_seq: frame.calib_seq,
            applied_crc32c: crc,
        })
    }

    /// Emits the next queued 32-byte `"CA"` v1 ACK when open, subscribed, and free.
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

    /// Emits the next queued 32-byte `"CA"` v1 ACK when open and free.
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

    fn poll_ack_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.ring_len == 0 {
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

        let Some(ack) = self.ack_ring[self.ring_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            CAMERA_CALIB_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == CAMERA_CALIB_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ring_head] = None;
        self.ring_head = (self.ring_head + 1) & (ACK_RING_CAP - 1);
        self.ring_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn store_camera(&mut self, frame: CameraCalibrationFrame, crc32c: u32) -> bool {
        let mut free_idx = None;
        for (i, slot) in self.cameras.iter_mut().enumerate() {
            match slot {
                Some(existing) if existing.camera_id == frame.camera_id => {
                    existing.frame = frame;
                    existing.crc32c = crc32c;
                    return true;
                }
                None if free_idx.is_none() => free_idx = Some(i),
                _ => {}
            }
        }
        if let Some(i) = free_idx {
            self.cameras[i] = Some(ActiveCamCalib {
                camera_id: frame.camera_id,
                frame,
                crc32c,
            });
            true
        } else {
            false
        }
    }

    fn enqueue_ack(&mut self, ack: CalibrationAckFrame) {
        if self.ring_len == ACK_RING_CAP {
            self.ring_head = (self.ring_head + 1) & (ACK_RING_CAP - 1);
            self.ring_len -= 1;
            self.stats.ack_ring_overwrites = self.stats.ack_ring_overwrites.wrapping_add(1);
        }
        let tail = (self.ring_head + self.ring_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ring_len += 1;
    }
}
