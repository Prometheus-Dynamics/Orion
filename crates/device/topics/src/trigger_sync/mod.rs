//! Zero-alloc `#![no_std]` term-gated synchronized camera trigger scheduler
//! ([`FleetTriggerScheduler`]) and peer subscriber ([`TriggerSyncSubscriber`]) over `"TS"` v1
//! [`TriggerSyncFrame`] and `"TA"` v1 [`TriggerAckFrame`].
//!
//! - [`FleetTriggerScheduler`]: coordinator-side trigger scheduler emitting future
//!   `target_capture_ts_us = now + lead_time_us` pulses with unified exposure/gain locks, tracking
//!   per-peer ACK convergence and worst-case `MAX` inter-camera capture skew with zero steady-state
//!   heap allocations.
//! - [`TriggerSyncSubscriber`]: peer-side subscriber integrating with [`FleetCoordinatorElector`]
//!   term authority and [`McuFaultFrame`] fault flags, rejecting stale-term triggers
//!   (`StaleTermRejected`), late/expired target timestamps (`LateDropped`), and locally faulted
//!   peers (`FaultedSkipped`) fail-closed while firing synchronized captures on time.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod subscriber;

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::trigger_sync::{
    FLAG_HOLD_AWB, FLAG_LOCK_EXPOSURE, FLAG_LOCK_GAIN, FLAG_STROBE, TRIGGER_ACK_LEN,
    TRIGGER_GAIN_Q8_ONE, TRIGGER_SYNC_LEN, TriggerAckFrame, TriggerAckStatus, TriggerSyncError,
    TriggerSyncFrame,
};
pub use subscriber::{
    TriggerCaptureEvent, TriggerRxOutcome, TriggerSubStats, TriggerSyncSubscriber,
};

use crate::election::FleetCoordinatorElector;
use crate::{PublishError, TopicState, Topics};

const TX_RING_CAP: usize = 8;
const CYCLE_TRACK_CAP: usize = 8;

/// Configuration for [`FleetTriggerScheduler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TriggerScheduleConfig {
    /// Future scheduling lead time in microseconds (`target = now + lead_time_us`).
    pub lead_time_us: u64,
    /// Unified manual exposure duration in microseconds (`10..=1_000_000`).
    pub exposure_us: u32,
    /// Unified Q8 gain (`64..=16_384`; `256 = 1.0x`).
    pub gain_q8: u16,
    /// Trigger control flags (`FLAG_LOCK_EXPOSURE | FLAG_STROBE | ...`).
    pub flags: u16,
}

impl TriggerScheduleConfig {
    /// Default synchronized capture schedule (`12 ms` lead time, `1_200 us` exposure, `1.0x` gain,
    /// exposure lock + strobe).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            lead_time_us: 12_000,
            exposure_us: 1_200,
            gain_q8: TRIGGER_GAIN_Q8_ONE,
            flags: FLAG_LOCK_EXPOSURE | FLAG_STROBE | FLAG_LOCK_GAIN,
        }
    }
}

impl Default for TriggerScheduleConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Snapshot of one trigger cycle's multi-camera capture convergence and inter-camera skew.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TriggerCycleSummary {
    /// Trigger sequence number.
    pub trigger_seq: u32,
    /// Scheduled fleet target capture timestamp in microseconds.
    pub target_capture_ts_us: u64,
    /// Number of distinct peers that reported [`TriggerAckStatus::Captured`].
    pub captured_peers: u8,
    /// Number of peers that reported [`TriggerAckStatus::LateDropped`].
    pub late_peers: u8,
    /// Number of peers that reported [`TriggerAckStatus::StaleTermRejected`].
    pub stale_peers: u8,
    /// Number of peers that reported [`TriggerAckStatus::FaultedSkipped`].
    pub faulted_peers: u8,
    /// Inter-camera capture skew (`max_actual_ts_us - min_actual_ts_us`) in microseconds (`0` if
    /// fewer than 2 peers captured).
    pub inter_cam_skew_us: u32,
}

/// Cumulative counters kept by [`FleetTriggerScheduler`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TriggerSchedStats {
    /// Total `"TS"` v1 triggers transmitted onto a [`Link`].
    pub triggers_sent: u32,
    /// Total `"TA"` v1 `Captured` ACKs ingested.
    pub acks_captured: u32,
    /// Total `"TA"` v1 `LateDropped` ACKs ingested.
    pub acks_late: u32,
    /// Total `"TA"` v1 `StaleTermRejected` ACKs ingested.
    pub acks_stale_term: u32,
    /// Total `"TA"` v1 `FaultedSkipped` ACKs ingested.
    pub acks_faulted: u32,
    /// Malformed or bad-CRC `"TA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// Worst-case inter-camera capture spread (`max_actual - min_actual`) observed in us.
    pub worst_inter_cam_skew_us: u32,
    /// Worst-case absolute per-peer capture skew (`|actual - target|`) observed in us.
    pub worst_abs_skew_us: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct PeerAckSlot {
    peer_id: u32,
}

#[derive(Clone, Copy, Debug)]
struct TriggerCycle<const MAX_PEERS: usize> {
    trigger_seq: u32,
    target_capture_ts_us: u64,
    peers: [Option<PeerAckSlot>; MAX_PEERS],
    peer_count: usize,
    captured_peers: u8,
    late_peers: u8,
    stale_peers: u8,
    faulted_peers: u8,
    min_actual_ts_us: u64,
    max_actual_ts_us: u64,
}

impl<const MAX_PEERS: usize> TriggerCycle<MAX_PEERS> {
    const fn new(trigger_seq: u32, target_capture_ts_us: u64) -> Self {
        Self {
            trigger_seq,
            target_capture_ts_us,
            peers: [None; MAX_PEERS],
            peer_count: 0,
            captured_peers: 0,
            late_peers: 0,
            stale_peers: 0,
            faulted_peers: 0,
            min_actual_ts_us: u64::MAX,
            max_actual_ts_us: 0,
        }
    }

    fn summary(&self) -> TriggerCycleSummary {
        let inter_cam_skew_us = if self.captured_peers >= 2 {
            self.max_actual_ts_us
                .saturating_sub(self.min_actual_ts_us)
                .min(u32::MAX as u64) as u32
        } else {
            0
        };
        TriggerCycleSummary {
            trigger_seq: self.trigger_seq,
            target_capture_ts_us: self.target_capture_ts_us,
            captured_peers: self.captured_peers,
            late_peers: self.late_peers,
            stale_peers: self.stale_peers,
            faulted_peers: self.faulted_peers,
            inter_cam_skew_us,
        }
    }
}

/// Zero-alloc `#![no_std]` coordinator-side synchronized camera trigger scheduler.
#[derive(Clone, Debug)]
pub struct FleetTriggerScheduler<const MAX_PEERS: usize> {
    coordinator_peer_id: u32,
    term: u32,
    cfg: TriggerScheduleConfig,
    next_seq: u32,
    tx_ring: [Option<TriggerSyncFrame>; TX_RING_CAP],
    tx_head: usize,
    tx_len: usize,
    cycles: [Option<TriggerCycle<MAX_PEERS>>; CYCLE_TRACK_CAP],
    cycle_write_idx: usize,
    stats: TriggerSchedStats,
}

impl<const MAX_PEERS: usize> FleetTriggerScheduler<MAX_PEERS> {
    /// Creates a scheduler authorized for `(coordinator_peer_id, term)` with `cfg`.
    #[must_use]
    pub const fn new(coordinator_peer_id: u32, term: u32, cfg: TriggerScheduleConfig) -> Self {
        Self {
            coordinator_peer_id,
            term: if term == 0 { 1 } else { term },
            cfg,
            next_seq: 1,
            tx_ring: [None; TX_RING_CAP],
            tx_head: 0,
            tx_len: 0,
            cycles: [None; CYCLE_TRACK_CAP],
            cycle_write_idx: 0,
            stats: TriggerSchedStats {
                triggers_sent: 0,
                acks_captured: 0,
                acks_late: 0,
                acks_stale_term: 0,
                acks_faulted: 0,
                acks_bad: 0,
                worst_inter_cam_skew_us: 0,
                worst_abs_skew_us: 0,
                busy_skips: 0,
            },
        }
    }

    /// Updates the coordinator authority `(coordinator_peer_id, term)` (e.g. after election).
    pub fn set_authority(&mut self, coordinator_peer_id: u32, term: u32) {
        self.coordinator_peer_id = coordinator_peer_id;
        if term != 0 {
            self.term = term;
        }
    }

    /// Synchronizes coordinator authority directly from [`FleetCoordinatorElector`].
    pub fn sync_elector<const N: usize>(&mut self, elector: &FleetCoordinatorElector<N>) {
        if elector.is_coordinator() {
            self.set_authority(elector.self_peer_id(), elector.current_term());
        }
    }

    /// Updates exposure/gain lock parameters applied to subsequent triggers.
    pub fn set_exposure_lock(&mut self, exposure_us: u32, gain_q8: u16, flags: u16) {
        self.cfg.exposure_us = exposure_us;
        self.cfg.gain_q8 = gain_q8;
        self.cfg.flags = flags;
    }

    /// Cumulative scheduler statistics.
    #[must_use]
    pub const fn stats(&self) -> TriggerSchedStats {
        self.stats
    }

    /// Schedules the next future synchronized trigger (`target = now_fleet_us + lead_time_us`).
    pub fn schedule_next(&mut self, now_fleet_us: u64) -> TriggerSyncFrame {
        let seq = self.alloc_seq();
        let target = now_fleet_us.saturating_add(self.cfg.lead_time_us).max(1);
        let frame = TriggerSyncFrame {
            coordinator_peer_id: self.coordinator_peer_id,
            term: self.term,
            trigger_seq: seq,
            target_capture_ts_us: target,
            exposure_us: self.cfg.exposure_us,
            gain_q8: self.cfg.gain_q8,
            flags: self.cfg.flags,
        };
        self.enqueue_tx(frame);
        self.record_cycle(seq, target);
        frame
    }

    /// Schedules a custom [`TriggerSyncFrame`] (useful for injecting late/stale negative probes).
    pub fn schedule_raw(&mut self, frame: TriggerSyncFrame) {
        self.enqueue_tx(frame);
        self.record_cycle(frame.trigger_seq, frame.target_capture_ts_us);
    }

    /// Looks up the latest convergence summary for `trigger_seq` if still in the tracking window.
    #[must_use]
    pub fn cycle_summary(&self, trigger_seq: u32) -> Option<TriggerCycleSummary> {
        for slot in &self.cycles {
            if let Some(ref c) = *slot
                && c.trigger_seq == trigger_seq
            {
                return Some(c.summary());
            }
        }
        None
    }

    /// Decodes a raw 32-byte `"TA"` v1 [`TriggerAckFrame`] fail-closed, updating per-peer
    /// convergence and worst-case inter-camera skew.
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError`].
    pub fn ingest_ack(
        &mut self,
        payload: &[u8],
    ) -> Result<(TriggerAckFrame, Option<TriggerCycleSummary>), TriggerSyncError> {
        let ack = match TriggerAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };
        match ack.status {
            TriggerAckStatus::Captured => {
                self.stats.acks_captured = self.stats.acks_captured.wrapping_add(1);
                let abs_skew = ack.skew_us.unsigned_abs();
                if abs_skew > self.stats.worst_abs_skew_us {
                    self.stats.worst_abs_skew_us = abs_skew;
                }
            }
            TriggerAckStatus::LateDropped => {
                self.stats.acks_late = self.stats.acks_late.wrapping_add(1);
            }
            TriggerAckStatus::StaleTermRejected => {
                self.stats.acks_stale_term = self.stats.acks_stale_term.wrapping_add(1);
            }
            TriggerAckStatus::FaultedSkipped => {
                self.stats.acks_faulted = self.stats.acks_faulted.wrapping_add(1);
            }
        }

        let mut updated_summary = None;
        for slot in &mut self.cycles {
            if let Some(c) = slot.as_mut()
                && c.trigger_seq == ack.trigger_seq
            {
                let already = c.peers[..c.peer_count]
                    .iter()
                    .flatten()
                    .any(|p| p.peer_id == ack.peer_id);
                if !already && c.peer_count < MAX_PEERS {
                    c.peers[c.peer_count] = Some(PeerAckSlot {
                        peer_id: ack.peer_id,
                    });
                    c.peer_count += 1;
                    match ack.status {
                        TriggerAckStatus::Captured => {
                            c.captured_peers = c.captured_peers.saturating_add(1);
                            if ack.actual_capture_ts_us < c.min_actual_ts_us {
                                c.min_actual_ts_us = ack.actual_capture_ts_us;
                            }
                            if ack.actual_capture_ts_us > c.max_actual_ts_us {
                                c.max_actual_ts_us = ack.actual_capture_ts_us;
                            }
                        }
                        TriggerAckStatus::LateDropped => {
                            c.late_peers = c.late_peers.saturating_add(1);
                        }
                        TriggerAckStatus::StaleTermRejected => {
                            c.stale_peers = c.stale_peers.saturating_add(1);
                        }
                        TriggerAckStatus::FaultedSkipped => {
                            c.faulted_peers = c.faulted_peers.saturating_add(1);
                        }
                    }
                    let sum = c.summary();
                    if sum.inter_cam_skew_us > self.stats.worst_inter_cam_skew_us {
                        self.stats.worst_inter_cam_skew_us = sum.inter_cam_skew_us;
                    }
                    updated_summary = Some(sum);
                }
                break;
            }
        }
        Ok((ack, updated_summary))
    }

    /// Emits the next queued 36-byte `"TS"` v1 trigger when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_trigger_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_trigger_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued 36-byte `"TS"` v1 trigger when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_trigger<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_trigger_inner(topics, link, target, host_time_ns, false)
    }

    fn poll_trigger_inner<const N: usize, const TX: usize>(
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
            TRIGGER_SYNC_LEN,
            |dst| {
                frame
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == TRIGGER_SYNC_LEN)
                    .map(|_| ())
            },
        )?;
        self.tx_ring[self.tx_head] = None;
        self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
        self.tx_len -= 1;
        self.stats.triggers_sent = self.stats.triggers_sent.wrapping_add(1);
        Ok(true)
    }

    fn alloc_seq(&mut self) -> u32 {
        let s = self.next_seq;
        let next = s.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        s
    }

    fn enqueue_tx(&mut self, frame: TriggerSyncFrame) {
        if self.tx_len == TX_RING_CAP {
            self.tx_head = (self.tx_head + 1) & (TX_RING_CAP - 1);
            self.tx_len -= 1;
        }
        let tail = (self.tx_head + self.tx_len) & (TX_RING_CAP - 1);
        self.tx_ring[tail] = Some(frame);
        self.tx_len += 1;
    }

    fn record_cycle(&mut self, seq: u32, target_ts_us: u64) {
        self.cycles[self.cycle_write_idx] = Some(TriggerCycle::new(seq, target_ts_us));
        self.cycle_write_idx = (self.cycle_write_idx + 1) & (CYCLE_TRACK_CAP - 1);
    }
}
