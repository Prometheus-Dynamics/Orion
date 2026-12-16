//! Zero-alloc `#![no_std]` sink-side camera-relay receiver & ACK emitter ([`RelaySinkEndpoint`]).

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::relay_mux::{
    RELAY_ACK_LEN, RELAY_MAX_LAT_US, RELAY_SINK_BROADCAST, RelayAckFrame, RelayAckStatus,
    RelayFrameView, RelayMuxError, decode_relay_frame,
};

use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;
const ACK_RING_MASK: usize = ACK_RING_CAP - 1;

/// Cumulative counters kept by [`RelaySinkEndpoint`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelaySinkEndpointStats {
    /// Total valid `"RM"` frames accepted for this sink.
    pub frames_received: u32,
    /// Accepted frames carrying [`orion_wire::RELAY_FLAG_KEYFRAME`].
    pub keyframes_received: u32,
    /// Accepted frames carrying [`orion_wire::RELAY_FLAG_COALESCED`].
    pub frames_coalesced: u32,
    /// Incoming `"RM"` packets rejected fail-closed for CRC or framing errors.
    pub crc_err_count: u32,
    /// Incoming `"RM"` frames dropped as duplicate or out-of-order.
    pub late_drops: u32,
    /// Incoming `"RM"` frames rejected due to unexpected source node ID.
    pub wrong_source_drops: u32,
    /// Total `"RA"` v1 ACKs published onto a [`Link`].
    pub acks_sent: u32,
    /// Total ACK publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` camera-relay sink receiver and `"RA"` v1 ACK queue.
#[derive(Clone, Debug)]
pub struct RelaySinkEndpoint {
    sink_id: u32,
    expected_source_id: u32,
    last_frame_seq: u32,
    ack_ring: [Option<RelayAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: RelaySinkEndpointStats,
}

impl RelaySinkEndpoint {
    /// Creates a sink endpoint for `sink_id` expecting relay frames from `expected_source_id`.
    #[must_use]
    pub const fn new(sink_id: u32, expected_source_id: u32) -> Self {
        Self {
            sink_id,
            expected_source_id,
            last_frame_seq: 0,
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: RelaySinkEndpointStats {
                frames_received: 0,
                keyframes_received: 0,
                frames_coalesced: 0,
                crc_err_count: 0,
                late_drops: 0,
                wrong_source_drops: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Sink identifier.
    #[must_use]
    pub const fn sink_id(&self) -> u32 {
        self.sink_id
    }

    /// Expected source node identifier.
    #[must_use]
    pub const fn expected_source_id(&self) -> u32 {
        self.expected_source_id
    }

    /// Last accepted frame sequence (`0` before first frame or right after [`Self::notify_reconnected`]).
    #[must_use]
    pub const fn last_frame_seq(&self) -> u32 {
        self.last_frame_seq
    }

    /// Number of queued `"RA"` v1 ACKs awaiting transmission.
    #[must_use]
    pub const fn pending_acks(&self) -> usize {
        self.ack_len
    }

    /// Cumulative sink endpoint statistics.
    #[must_use]
    pub const fn stats(&self) -> RelaySinkEndpointStats {
        self.stats
    }

    /// Resets sequence tracking after a transport reconnect and enqueues an `"RA"` `Reconnected`
    /// notification so [`crate::FleetRelayMux`] immediately marks this sink `Active` and sends a
    /// fresh keyframe.
    pub fn notify_reconnected(&mut self) {
        self.last_frame_seq = 0;
        self.enqueue_ack(RelayAckFrame {
            sink_id: self.sink_id,
            source_node_id: self.expected_source_id,
            acked_frame_seq: 0,
            acked_chunk_idx: 0,
            status: RelayAckStatus::Reconnected,
            sink_crc_err_count: self.stats.crc_err_count,
            sink_proc_us: 0,
        });
    }

    /// Decodes and validates a raw `"RM"` v1 frame zero-copy, enqueueing the corresponding `"RA"`
    /// acknowledgement.
    ///
    /// - Returns `Ok(None)` if the frame is valid but addressed to a different sink ID.
    /// - Returns `Ok(Some(view))` if valid, addressed to this sink (or broadcast), and strictly newer.
    /// - Returns `Err(e)` fail-closed on CRC corruption, framing error, wrong source, or stale seq.
    ///   On CRC/framing corruption, increments `crc_err_count` and enqueues `RelayAckStatus::CrcError`.
    ///
    /// # Errors
    ///
    /// Returns [`RelayMuxError`] on corruption, wrong source, or stale/duplicate sequence.
    pub fn handle_frame_bytes<'a>(
        &mut self,
        raw: &'a [u8],
        proc_us: u32,
    ) -> Result<Option<RelayFrameView<'a>>, RelayMuxError> {
        let clamped_proc = if proc_us > RELAY_MAX_LAT_US {
            RELAY_MAX_LAT_US
        } else {
            proc_us
        };
        let view = match decode_relay_frame(raw) {
            Ok(v) => v,
            Err(e) => {
                self.stats.crc_err_count = self.stats.crc_err_count.wrapping_add(1);
                self.enqueue_ack(RelayAckFrame {
                    sink_id: self.sink_id,
                    source_node_id: self.expected_source_id,
                    acked_frame_seq: 0,
                    acked_chunk_idx: 0,
                    status: RelayAckStatus::CrcError,
                    sink_crc_err_count: self.stats.crc_err_count,
                    sink_proc_us: clamped_proc,
                });
                return Err(e);
            }
        };

        if view.header.target_sink_id != RELAY_SINK_BROADCAST
            && view.header.target_sink_id != self.sink_id
        {
            return Ok(None);
        }
        if view.header.source_node_id != self.expected_source_id {
            self.stats.wrong_source_drops = self.stats.wrong_source_drops.wrapping_add(1);
            return Err(RelayMuxError::WrongSource);
        }
        if view.header.frame_seq <= self.last_frame_seq {
            self.stats.late_drops = self.stats.late_drops.wrapping_add(1);
            self.enqueue_ack(RelayAckFrame {
                sink_id: self.sink_id,
                source_node_id: self.expected_source_id,
                acked_frame_seq: view.header.frame_seq,
                acked_chunk_idx: view.header.chunk_idx,
                status: RelayAckStatus::DroppedLate,
                sink_crc_err_count: self.stats.crc_err_count,
                sink_proc_us: clamped_proc,
            });
            return Err(RelayMuxError::StaleFrame);
        }

        self.last_frame_seq = view.header.frame_seq;
        self.stats.frames_received = self.stats.frames_received.wrapping_add(1);
        if view.header.is_keyframe() {
            self.stats.keyframes_received = self.stats.keyframes_received.wrapping_add(1);
        }
        if view.header.is_coalesced() {
            self.stats.frames_coalesced = self.stats.frames_coalesced.wrapping_add(1);
        }
        self.enqueue_ack(RelayAckFrame {
            sink_id: self.sink_id,
            source_node_id: self.expected_source_id,
            acked_frame_seq: view.header.frame_seq,
            acked_chunk_idx: view.header.chunk_idx,
            status: RelayAckStatus::Accepted,
            sink_crc_err_count: self.stats.crc_err_count,
            sink_proc_us: clamped_proc,
        });
        Ok(Some(view))
    }

    /// Pops the next queued `"RA"` v1 acknowledgement without publishing (useful for unit tests).
    pub fn pop_ack(&mut self) -> Option<RelayAckFrame> {
        if self.ack_len == 0 {
            return None;
        }
        let item = self.ack_ring[self.ack_head].take();
        self.ack_head = (self.ack_head + 1) & ACK_RING_MASK;
        self.ack_len -= 1;
        item
    }

    /// Publishes the next queued `"RA"` v1 ACK onto `topics` / `link` without heap allocation.
    /// Never increments `busy_drops` and never drops queued ACKs while the link is busy.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        if self.ack_len == 0 {
            return Ok(false);
        }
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
        let Some(ack) = self.ack_ring[self.ack_head] else {
            return Ok(false);
        };
        if ack.validate().is_err() {
            let _ = self.pop_ack();
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            RELAY_ACK_LEN,
            |dst| ack.encode(dst).ok().map(|_| ()),
        )?;
        let _ = self.pop_ack();
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: RelayAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_ring[self.ack_head] = Some(ack);
            self.ack_head = (self.ack_head + 1) & ACK_RING_MASK;
        } else {
            let tail = (self.ack_head + self.ack_len) & ACK_RING_MASK;
            self.ack_ring[tail] = Some(ack);
            self.ack_len += 1;
        }
    }
}
