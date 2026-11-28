//! Zero-alloc `#![no_std]` fleet fault publisher (`McuFaultPublisher`) and subscriber
//! (`FleetFaultSubscriber<16>`) wrapping [`FleetHealthAggregator`] with direct [`McuPeerTable`]
//! immediate-failover integration.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::fault::{
    FaultError, FaultSeverity, FleetHealthAggregator, FleetHealthEvent, FleetHealthStats,
    MCU_FAULT_LEN, McuFaultCode, McuFaultFrame, PeerFaultRecord,
};
use orion_wire::mesh::{MESH_DEFAULT_PEERS, McuPeerTable, PeerTableEvent};

use crate::{PublishError, TopicState, Topics};

const FAULT_QUEUE_CAP: usize = 4; // Power of two for shift/mask ring indexing.

/// Cumulative counters kept by [`McuFaultPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuFaultPubStats {
    /// Total `"FE"` v1 fault/recovery frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Total frames overwritten in the 4-slot pending ring under severe burst pressure.
    pub ring_overwrites: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` fail-loud MCU fault publisher with a 4-slot pending ring so burst
/// faults (`CsiTimeout` + `IspError`) are never lost when `link.is_free()` is transiently false.
#[derive(Clone, Debug)]
pub struct McuFaultPublisher {
    node_id: u32,
    next_seq: u32,
    queue: [Option<McuFaultFrame>; FAULT_QUEUE_CAP],
    head: usize,
    len: usize,
    stats: McuFaultPubStats,
}

impl McuFaultPublisher {
    /// Creates a publisher for `node_id`.
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            next_seq: 1,
            queue: [None; FAULT_QUEUE_CAP],
            head: 0,
            len: 0,
            stats: McuFaultPubStats {
                frames_sent: 0,
                ring_overwrites: 0,
                busy_skips: 0,
            },
        }
    }

    /// Number of queued fault/recovery frames waiting to transmit.
    #[must_use]
    pub const fn pending(&self) -> usize {
        self.len
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> McuFaultPubStats {
        self.stats
    }

    /// Queues one fail-loud `"FE"` v1 [`McuFaultFrame`] into the 4-slot ring.
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidFrame`].
    pub fn report(
        &mut self,
        fault_code: McuFaultCode,
        severity: FaultSeverity,
        hw_status_reg: u32,
        consecutive_count: u16,
        timestamp_us: u64,
        detail: &str,
    ) -> Result<McuFaultFrame, FaultError> {
        let seq = self.next_seq;
        let frame = McuFaultFrame::new(
            self.node_id,
            fault_code,
            severity,
            hw_status_reg,
            consecutive_count,
            timestamp_us,
            seq,
            detail,
        );
        frame.validate()?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.enqueue(frame);
        Ok(frame)
    }

    /// Queues a [`FaultSeverity::Cleared`] recovery frame into the 4-slot ring.
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidFrame`].
    pub fn report_cleared(
        &mut self,
        prev_code: McuFaultCode,
        timestamp_us: u64,
        detail: &str,
    ) -> Result<McuFaultFrame, FaultError> {
        self.report(
            prev_code,
            FaultSeverity::Cleared,
            0,
            0,
            timestamp_us,
            detail,
        )
    }

    fn enqueue(&mut self, frame: McuFaultFrame) {
        if self.len >= FAULT_QUEUE_CAP {
            self.head = (self.head + 1) & (FAULT_QUEUE_CAP - 1);
            self.len -= 1;
            self.stats.ring_overwrites = self.stats.ring_overwrites.wrapping_add(1);
        }
        let tail = (self.head + self.len) & (FAULT_QUEUE_CAP - 1);
        self.queue[tail] = Some(frame);
        self.len += 1;
    }

    /// Drains the oldest queued `"FE"` v1 frame straight into `link`'s send buffer when `topic`
    /// is open and `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        if self.len == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { .. }) => {}
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let Some(frame) = self.queue[self.head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            MCU_FAULT_LEN,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        self.queue[self.head] = None;
        self.head = (self.head + 1) & (FAULT_QUEUE_CAP - 1);
        self.len -= 1;
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Zero-alloc `#![no_std]` fleet fault subscriber wrapping [`FleetHealthAggregator`]
/// (`default N = 16`).
#[derive(Clone, Debug)]
pub struct FleetFaultSubscriber<const N: usize = MESH_DEFAULT_PEERS> {
    aggregator: FleetHealthAggregator<N>,
}

impl<const N: usize> FleetFaultSubscriber<N> {
    /// Creates an empty fault subscriber.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            aggregator: FleetHealthAggregator::new(),
        }
    }

    /// Underlying [`FleetHealthAggregator`].
    #[must_use]
    pub const fn aggregator(&self) -> &FleetHealthAggregator<N> {
        &self.aggregator
    }

    /// Cumulative aggregator counters.
    #[must_use]
    pub const fn stats(&self) -> FleetHealthStats {
        self.aggregator.stats()
    }

    /// Fault record for `node_id`, if any.
    #[must_use]
    pub fn peer(&self, node_id: u32) -> Option<&PeerFaultRecord> {
        self.aggregator.peer(node_id)
    }

    /// Returns `true` if `node_id` currently has an active failover-triggering camera fault.
    #[must_use]
    pub fn is_peer_faulted(&self, node_id: u32) -> bool {
        self.aggregator.is_peer_faulted(node_id)
    }

    /// Decodes a raw 64-byte `"FE"` v1 frame fail-closed and updates active fleet faults.
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn observe(
        &mut self,
        payload: &[u8],
        now_ms: u32,
        on_event: impl FnMut(FleetHealthEvent),
    ) -> Result<usize, FaultError> {
        self.aggregator.observe_bytes(payload, now_ms, on_event)
    }

    /// Decodes a raw 64-byte `"FE"` v1 frame fail-closed, updates active fleet faults, AND
    /// immediately triggers primary camera-host failover or clean recovery inside `peers`.
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn observe_with_peers(
        &mut self,
        payload: &[u8],
        now_ms: u32,
        peers: &mut McuPeerTable<N>,
        on_health: impl FnMut(FleetHealthEvent),
        on_peer: impl FnMut(PeerTableEvent),
    ) -> Result<usize, FaultError> {
        self.aggregator
            .observe_bytes_with_peers(payload, now_ms, peers, on_health, on_peer)
    }
}

impl<const N: usize> Default for FleetFaultSubscriber<N> {
    fn default() -> Self {
        Self::new()
    }
}
