//! Zero-alloc `#![no_std]` fleet-wide exposure/gain & AWB synchronization publisher
//! ([`ExposureSyncPublisher`]) and follower subscriber ([`ExposureSyncSubscriber`]) over `"EX"`
//! v1 [`ExposureSyncFrame`] and `"EA"` v1 [`ExposureAckFrame`].
//!
//! - [`ExposureSyncPublisher`]: coordinator-side exposure/gain/anti-flicker/AWB broadcaster paired
//!   with [`FleetCoordinatorElector`] epoch authority, tracking per-peer ACK convergence and clamp
//!   or fault flags across a rolling cycle window with zero steady-state heap allocations.
//! - [`ExposureSyncSubscriber`]: follower-side subscriber enforcing coordinator epoch authority
//!   fail-closed (ignoring stale-epoch or conflicting-coordinator broadcasts), gating on local
//!   [`McuFaultFrame`] sensor faults, clamping parameters to local [`SensorExposureCaps`], and
//!   emitting `"EA"` v1 ACKs with exact applied values and clamp/fault bitmasks.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod subscriber;

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::exposure_sync::{
    AWB_GAIN_MAX_Q8_8, AWB_GAIN_MIN_Q8_8, EXP_ACK_ANTI_FLICKER_UNSUPPORTED, EXP_ACK_CLAMP_AWB,
    EXP_ACK_CLAMP_EXPOSURE, EXP_ACK_CLAMP_GAIN, EXP_ACK_SENSOR_FAULT, EXP_ACK_STALE_EPOCH,
    EXP_ACK_WRONG_COORDINATOR, EXP_FLAG_FORCE_APPLY, EXP_LOCK_ANTI_FLICKER, EXP_LOCK_AWB,
    EXP_LOCK_EXPOSURE, EXP_LOCK_GAIN, EXPOSURE_ACK_LEN, EXPOSURE_GAIN_MAX_Q8_8,
    EXPOSURE_GAIN_MIN_Q8_8, EXPOSURE_MAX_US, EXPOSURE_MIN_US, EXPOSURE_Q8_8_ONE, EXPOSURE_SYNC_LEN,
    ExposureAckFrame, ExposureAckStatus, ExposureSyncError, ExposureSyncFrame,
};
pub use subscriber::{
    AppliedExposureState, ExposureRxOutcome, ExposureSubStats, ExposureSyncSubscriber,
    SensorExposureCaps,
};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const TX_RING_CAP: usize = 8;
const CYCLE_TRACK_CAP: usize = 8;

/// Target fleet-wide exposure/gain/AWB lock settings broadcast by [`ExposureSyncPublisher`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureSyncSettings {
    /// Target manual exposure duration in microseconds (`10..=1_000_000`).
    pub exposure_us: u32,
    /// Target Q8.8 sensor gain (`64..=16_384`; `256 = 1.0x`).
    pub gain_q8_8: u16,
    /// Anti-flicker mains frequency (`0` = off, `50` = 50 Hz, `60` = 60 Hz).
    pub anti_flicker_hz: u8,
    /// Target Q8.8 AWB red gain (`64..=2_048`; `256 = 1.0x`).
    pub awb_r_q8_8: u16,
    /// Target Q8.8 AWB green gain (`64..=2_048`; `256 = 1.0x`).
    pub awb_g_q8_8: u16,
    /// Target Q8.8 AWB blue gain (`64..=2_048`; `256 = 1.0x`).
    pub awb_b_q8_8: u16,
    /// Lock control bitmask (`EXP_LOCK_*`).
    pub lock_flags: u16,
}

impl ExposureSyncSettings {
    /// Default synchronized multi-camera exposure/AWB lock (`1_200 us`, `1.0x` gain, `60 Hz`
    /// anti-flicker, unity AWB gains, all locks enabled).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            exposure_us: 1_200,
            gain_q8_8: EXPOSURE_Q8_8_ONE,
            anti_flicker_hz: 60,
            awb_r_q8_8: EXPOSURE_Q8_8_ONE,
            awb_g_q8_8: EXPOSURE_Q8_8_ONE,
            awb_b_q8_8: EXPOSURE_Q8_8_ONE,
            lock_flags: EXP_LOCK_EXPOSURE | EXP_LOCK_GAIN | EXP_LOCK_AWB | EXP_LOCK_ANTI_FLICKER,
        }
    }
}

impl Default for ExposureSyncSettings {
    fn default() -> Self {
        Self::new()
    }
}

/// Convergence snapshot for one `"EX"` v1 exposure/AWB broadcast sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureCycleSummary {
    /// Broadcast epoch.
    pub epoch: u32,
    /// Broadcast sequence number.
    pub seq: u32,
    /// Number of distinct peers that reported [`ExposureAckStatus::Applied`].
    pub applied_peers: u8,
    /// Number of distinct peers that reported [`ExposureAckStatus::AppliedClamped`].
    pub clamped_peers: u8,
    /// Number of distinct peers that reported [`ExposureAckStatus::StaleEpochRejected`].
    pub stale_peers: u8,
    /// Number of distinct peers that reported [`ExposureAckStatus::FaultedSkipped`].
    pub faulted_peers: u8,
    /// Bitwise union of `clamp_fault_flags` reported across peers in this cycle.
    pub union_clamp_fault_flags: u16,
}

/// Cumulative counters kept by [`ExposureSyncPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExposurePubStats {
    /// Total `"EX"` v1 broadcasts transmitted onto a [`Link`].
    pub broadcasts_sent: u32,
    /// Total `"EA"` v1 `Applied` ACKs ingested.
    pub acks_applied: u32,
    /// Total `"EA"` v1 `AppliedClamped` ACKs ingested.
    pub acks_clamped: u32,
    /// Total `"EA"` v1 `StaleEpochRejected` ACKs ingested.
    pub acks_stale_epoch: u32,
    /// Total `"EA"` v1 `FaultedSkipped` ACKs ingested.
    pub acks_faulted: u32,
    /// Malformed or bad-CRC `"EA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct ExposureCycle<const MAX_PEERS: usize> {
    epoch: u32,
    seq: u32,
    peers: [u32; MAX_PEERS],
    peer_count: usize,
    applied_peers: u8,
    clamped_peers: u8,
    stale_peers: u8,
    faulted_peers: u8,
    union_clamp_fault_flags: u16,
}

impl<const MAX_PEERS: usize> ExposureCycle<MAX_PEERS> {
    const fn new(epoch: u32, seq: u32) -> Self {
        Self {
            epoch,
            seq,
            peers: [0; MAX_PEERS],
            peer_count: 0,
            applied_peers: 0,
            clamped_peers: 0,
            stale_peers: 0,
            faulted_peers: 0,
            union_clamp_fault_flags: 0,
        }
    }

    const fn summary(&self) -> ExposureCycleSummary {
        ExposureCycleSummary {
            epoch: self.epoch,
            seq: self.seq,
            applied_peers: self.applied_peers,
            clamped_peers: self.clamped_peers,
            stale_peers: self.stale_peers,
            faulted_peers: self.faulted_peers,
            union_clamp_fault_flags: self.union_clamp_fault_flags,
        }
    }
}

/// Zero-alloc `#![no_std]` coordinator-side exposure/gain & AWB synchronization publisher.
#[derive(Clone, Debug)]
pub struct ExposureSyncPublisher<const MAX_PEERS: usize> {
    coordinator_peer_id: u32,
    epoch: u32,
    next_seq: u32,
    tx_ring: [Option<ExposureSyncFrame>; TX_RING_CAP],
    tx_head: usize,
    tx_len: usize,
    cycles: [Option<ExposureCycle<MAX_PEERS>>; CYCLE_TRACK_CAP],
    cycle_write_idx: usize,
    stats: ExposurePubStats,
}

impl<const MAX_PEERS: usize> ExposureSyncPublisher<MAX_PEERS> {
    /// Creates a publisher authorized for `(coordinator_peer_id, epoch)`.
    #[must_use]
    pub const fn new(coordinator_peer_id: u32, epoch: u32) -> Self {
        Self {
            coordinator_peer_id,
            epoch: if epoch == 0 { 1 } else { epoch },
            next_seq: 1,
            tx_ring: [None; TX_RING_CAP],
            tx_head: 0,
            tx_len: 0,
            cycles: [None; CYCLE_TRACK_CAP],
            cycle_write_idx: 0,
            stats: ExposurePubStats {
                broadcasts_sent: 0,
                acks_applied: 0,
                acks_clamped: 0,
                acks_stale_epoch: 0,
                acks_faulted: 0,
                acks_bad: 0,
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

    /// Current active coordinator epoch.
    #[must_use]
    pub const fn epoch(&self) -> u32 {
        self.epoch
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> ExposurePubStats {
        self.stats
    }

    /// Validates and enqueues a new `"EX"` v1 exposure/gain/AWB broadcast.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`] if any setting is outside strict wire bounds.
    pub fn broadcast(
        &mut self,
        settings: ExposureSyncSettings,
    ) -> Result<ExposureSyncFrame, ExposureSyncError> {
        let seq = self.alloc_seq();
        let frame = ExposureSyncFrame {
            coordinator_peer_id: self.coordinator_peer_id,
            epoch: self.epoch,
            seq,
            exposure_us: settings.exposure_us,
            gain_q8_8: settings.gain_q8_8,
            anti_flicker_hz: settings.anti_flicker_hz,
            awb_r_q8_8: settings.awb_r_q8_8,
            awb_g_q8_8: settings.awb_g_q8_8,
            awb_b_q8_8: settings.awb_b_q8_8,
            lock_flags: settings.lock_flags,
        };
        frame.validate()?;
        self.enqueue_tx(frame);
        self.record_cycle(frame.epoch, frame.seq);
        Ok(frame)
    }

    /// Enqueues a custom `"EX"` v1 frame (for negative stale-epoch or wrong-coordinator probes).
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub fn broadcast_raw(&mut self, frame: ExposureSyncFrame) -> Result<(), ExposureSyncError> {
        frame.validate()?;
        self.enqueue_tx(frame);
        self.record_cycle(frame.epoch, frame.seq);
        Ok(())
    }

    /// Looks up the latest convergence summary for `seq` if still in the tracking window.
    #[must_use]
    pub fn cycle_summary(&self, seq: u32) -> Option<ExposureCycleSummary> {
        for slot in &self.cycles {
            if let Some(ref c) = *slot
                && c.seq == seq
            {
                return Some(c.summary());
            }
        }
        None
    }

    /// Decodes a raw `36`-byte `"EA"` v1 [`ExposureAckFrame`] fail-closed and updates per-cycle
    /// convergence and clamp/fault flag aggregation.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub fn ingest_ack(
        &mut self,
        payload: &[u8],
    ) -> Result<(ExposureAckFrame, Option<ExposureCycleSummary>), ExposureSyncError> {
        let ack = match ExposureAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };
        match ack.status {
            ExposureAckStatus::Applied => {
                self.stats.acks_applied = self.stats.acks_applied.wrapping_add(1);
            }
            ExposureAckStatus::AppliedClamped => {
                self.stats.acks_clamped = self.stats.acks_clamped.wrapping_add(1);
            }
            ExposureAckStatus::StaleEpochRejected => {
                self.stats.acks_stale_epoch = self.stats.acks_stale_epoch.wrapping_add(1);
            }
            ExposureAckStatus::FaultedSkipped => {
                self.stats.acks_faulted = self.stats.acks_faulted.wrapping_add(1);
            }
        }

        let mut updated = None;
        for slot in &mut self.cycles {
            if let Some(c) = slot.as_mut()
                && c.seq == ack.seq
            {
                let seen = c.peers[..c.peer_count].contains(&ack.peer_id);
                if !seen && c.peer_count < MAX_PEERS {
                    c.peers[c.peer_count] = ack.peer_id;
                    c.peer_count += 1;
                    c.union_clamp_fault_flags |= ack.clamp_fault_flags;
                    match ack.status {
                        ExposureAckStatus::Applied => {
                            c.applied_peers = c.applied_peers.saturating_add(1);
                        }
                        ExposureAckStatus::AppliedClamped => {
                            c.clamped_peers = c.clamped_peers.saturating_add(1);
                        }
                        ExposureAckStatus::StaleEpochRejected => {
                            c.stale_peers = c.stale_peers.saturating_add(1);
                        }
                        ExposureAckStatus::FaultedSkipped => {
                            c.faulted_peers = c.faulted_peers.saturating_add(1);
                        }
                    }
                    updated = Some(c.summary());
                }
                break;
            }
        }
        Ok((ack, updated))
    }

    /// Emits the next queued `36`-byte `"EX"` v1 broadcast when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_broadcast_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_broadcast_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued `36`-byte `"EX"` v1 broadcast when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_broadcast<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_broadcast_inner(topics, link, target, host_time_ns, false)
    }

    fn poll_broadcast_inner<const N: usize, const TX: usize>(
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
            EXPOSURE_SYNC_LEN,
            |dst| {
                frame
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == EXPOSURE_SYNC_LEN)
                    .map(|_| ())
            },
        )?;
        self.tx_ring[self.tx_head] = None;
        self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
        self.tx_len -= 1;
        self.stats.broadcasts_sent = self.stats.broadcasts_sent.wrapping_add(1);
        Ok(true)
    }

    fn alloc_seq(&mut self) -> u32 {
        let s = self.next_seq;
        let next = s.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        s
    }

    fn enqueue_tx(&mut self, frame: ExposureSyncFrame) {
        if self.tx_len == TX_RING_CAP {
            self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
            self.tx_len -= 1;
        }
        let tail = (self.tx_head + self.tx_len) & (TX_RING_CAP - 1);
        self.tx_ring[tail] = Some(frame);
        self.tx_len += 1;
    }

    fn record_cycle(&mut self, epoch: u32, seq: u32) {
        self.cycles[self.cycle_write_idx] = Some(ExposureCycle::new(epoch, seq));
        self.cycle_write_idx = (self.cycle_write_idx + 1) & (CYCLE_TRACK_CAP - 1);
    }
}
