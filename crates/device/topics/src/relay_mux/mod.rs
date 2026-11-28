//! Zero-alloc `#![no_std]` 1-source -> N-sink camera-relay fan-out multiplexer
//! ([`FleetRelayMux`]) and sink receiver ([`RelaySinkEndpoint`]).
//!
//! Delivers `"RM"` v1 camera-relay frames (e.g. `BTC4` / preview chunks or summaries) from one
//! source to up to `SINKS` independent sinks with per-sink latest-frame coalescing:
//! - A slow sink automatically coalesces/drops intermediate frames and always jumps straight to
//!   the freshest frame without ever stalling fast sinks or the source.
//! - Corrupted-CRC `"RM"` feedback (`"RA"` `CrcError`) increments per-sink `crc_err_count`,
//!   unblocks in-flight state, and triggers an immediate fresh keyframe.
//! - Silent/disconnected sinks transition deterministically to [`RelaySinkState::Stale`] and
//!   recover cleanly to [`RelaySinkState::Active`] on reconnect.
//! - Tracks per-sink `frames_sent`, `frames_acked`, `frames_dropped`, `crc_err_count`,
//!   `ack_p99_us`, and `ack_max_us` (intentionally omitting `min`).
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod sink;
mod types;

pub use sink::{RelaySinkEndpoint, RelaySinkEndpointStats};
pub use types::{
    RelayAckOutcome, RelayMuxConfig, RelayMuxStats, RelaySinkSnapshot, RelaySinkState,
};

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::relay_mux::{
    RELAY_FLAG_COALESCED, RELAY_FLAG_END_OF_FRAME, RELAY_FLAG_KEYFRAME, RELAY_MAX_LAT_US,
    RELAY_MAX_PAYLOAD, RelayAckFrame, RelayAckStatus, RelayCodec, RelayFrameHeader, RelayMuxError,
    encode_relay_frame, relay_frame_wire_len,
};

use crate::{PublishError, TopicState, Topics};
use types::SinkSlot;

#[derive(Clone, Copy, Debug)]
struct LatestFrameMeta {
    codec: RelayCodec,
    width: u16,
    height: u16,
    is_keyframe: bool,
    capture_ts_us: u64,
    payload_len: usize,
}

/// Zero-alloc `#![no_std]` 1-source -> `SINKS` low-latency camera-relay fan-out multiplexer.
#[derive(Clone, Debug)]
pub struct FleetRelayMux<const SINKS: usize, const PAYLOAD_CAP: usize = RELAY_MAX_PAYLOAD> {
    source_node_id: u32,
    cfg: RelayMuxConfig,
    sinks: [Option<SinkSlot>; SINKS],
    rr_cursor: usize,
    latest_seq: u32,
    latest_meta: Option<LatestFrameMeta>,
    latest_payload: [u8; PAYLOAD_CAP],
    stats: RelayMuxStats,
}

impl<const SINKS: usize, const PAYLOAD_CAP: usize> FleetRelayMux<SINKS, PAYLOAD_CAP> {
    /// Creates a new multiplexer for `source_node_id` (`!= 0`) with default [`RelayMuxConfig`].
    #[must_use]
    pub const fn new(source_node_id: u32) -> Self {
        Self::with_config(source_node_id, RelayMuxConfig::new())
    }

    /// Creates a new multiplexer with custom [`RelayMuxConfig`].
    #[must_use]
    pub const fn with_config(source_node_id: u32, cfg: RelayMuxConfig) -> Self {
        Self {
            source_node_id,
            cfg: cfg.normalized(),
            sinks: [None; SINKS],
            rr_cursor: 0,
            latest_seq: 0,
            latest_meta: None,
            latest_payload: [0; PAYLOAD_CAP],
            stats: RelayMuxStats {
                frames_submitted: 0,
                packets_sent: 0,
                acks_ok: 0,
                acks_crc_err: 0,
                acks_late_drop: 0,
                acks_reconnected: 0,
                acks_bad: 0,
                acks_unknown_sink: 0,
                stale_transitions: 0,
                recoveries: 0,
                busy_skips: 0,
            },
        }
    }

    /// Source node identifier.
    #[must_use]
    pub const fn source_node_id(&self) -> u32 {
        self.source_node_id
    }

    /// Latest frame sequence submitted by the source (`0` before first frame).
    #[must_use]
    pub const fn latest_seq(&self) -> u32 {
        self.latest_seq
    }

    /// Cumulative multiplexer statistics.
    #[must_use]
    pub const fn stats(&self) -> RelayMuxStats {
        self.stats
    }

    /// Number of currently registered sinks.
    #[must_use]
    pub fn sink_count(&self) -> usize {
        let mut n = 0;
        let mut i = 0;
        while i < SINKS {
            if self.sinks[i].is_some() {
                n += 1;
            }
            i += 1;
        }
        n
    }

    /// Number of registered sinks currently in [`RelaySinkState::Active`].
    #[must_use]
    pub fn active_sink_count(&self) -> usize {
        let mut n = 0;
        let mut i = 0;
        while i < SINKS {
            if let Some(s) = &self.sinks[i]
                && s.state == RelaySinkState::Active
            {
                n += 1;
            }
            i += 1;
        }
        n
    }

    /// Registers a sink ID (`!= 0`). Returns `false` if `sink_id == 0` or the sink table is full.
    /// Re-registering an already present sink ID is an idempotent no-op returning `true`.
    pub fn register_sink(&mut self, sink_id: u32, now_ms: u32) -> bool {
        if sink_id == 0 {
            return false;
        }
        let mut free_idx = None;
        let mut i = 0;
        while i < SINKS {
            match &self.sinks[i] {
                Some(s) if s.sink_id == sink_id => return true,
                None if free_idx.is_none() => free_idx = Some(i),
                _ => {}
            }
            i += 1;
        }
        if let Some(idx) = free_idx {
            self.sinks[idx] = Some(SinkSlot::new(sink_id, now_ms, self.latest_seq));
            true
        } else {
            false
        }
    }

    /// Unregisters a sink ID. Returns `true` if the sink was present and removed.
    pub fn unregister_sink(&mut self, sink_id: u32) -> bool {
        let mut i = 0;
        while i < SINKS {
            if let Some(s) = &self.sinks[i]
                && s.sink_id == sink_id
            {
                self.sinks[i] = None;
                return true;
            }
            i += 1;
        }
        false
    }

    /// Returns a read-only telemetry snapshot for `sink_id`, if registered.
    #[must_use]
    pub fn sink_snapshot(&self, sink_id: u32) -> Option<RelaySinkSnapshot> {
        let mut i = 0;
        while i < SINKS {
            if let Some(s) = &self.sinks[i]
                && s.sink_id == sink_id
            {
                return Some(s.snapshot());
            }
            i += 1;
        }
        None
    }

    /// Submits a new source frame into the latest-frame slot.
    ///
    /// Never blocks or stalls on slow, corrupted, or disconnected sinks: any sink that has not yet
    /// consumed the previous latest frame has its `frames_dropped` counter incremented and will
    /// jump straight to this fresher frame (`RELAY_FLAG_COALESCED`) as soon as it is ready.
    ///
    /// # Errors
    ///
    /// Returns [`RelayMuxError`] if `self.source_node_id == 0`, dimensions are invalid, or
    /// `payload.len()` exceeds `PAYLOAD_CAP` or [`RELAY_MAX_PAYLOAD`].
    pub fn submit_frame(
        &mut self,
        codec: RelayCodec,
        width: u16,
        height: u16,
        capture_ts_us: u64,
        is_keyframe: bool,
        payload: &[u8],
    ) -> Result<u32, RelayMuxError> {
        if self.source_node_id == 0 {
            return Err(RelayMuxError::ZeroIdentifier);
        }
        if payload.len() > PAYLOAD_CAP || payload.len() > RELAY_MAX_PAYLOAD {
            return Err(RelayMuxError::PayloadTooLarge(payload.len()));
        }
        let next_seq = self.latest_seq.wrapping_add(1).max(1);
        let probe_hdr = RelayFrameHeader {
            codec,
            flags: RELAY_FLAG_END_OF_FRAME | if is_keyframe { RELAY_FLAG_KEYFRAME } else { 0 },
            width,
            height,
            chunk_idx: 0,
            chunk_count: 1,
            payload_len: payload.len() as u16,
            source_node_id: self.source_node_id,
            target_sink_id: 0,
            frame_seq: next_seq,
            capture_ts_us,
        };
        probe_hdr.validate()?;

        // Account latest-frame coalescing drops for sinks that did not consume the previous frame.
        let prev_seq = self.latest_seq;
        if prev_seq != 0 {
            let mut i = 0;
            while i < SINKS {
                if let Some(slot) = self.sinks[i].as_mut()
                    && prev_seq > slot.registered_seq
                    && slot.last_sent_seq < prev_seq
                {
                    slot.frames_dropped = slot.frames_dropped.wrapping_add(1);
                    slot.coalesced_since_tx = true;
                }
                i += 1;
            }
        }

        self.latest_payload[..payload.len()].copy_from_slice(payload);
        self.latest_seq = next_seq;
        self.latest_meta = Some(LatestFrameMeta {
            codec,
            width,
            height,
            is_keyframe,
            capture_ts_us,
            payload_len: payload.len(),
        });
        self.stats.frames_submitted = self.stats.frames_submitted.wrapping_add(1);
        Ok(next_seq)
    }

    /// Scans all registered sinks for ACK silence exceeding `stale_timeout_ms` and transitions
    /// silent sinks `Active -> Stale`. Returns the number of sinks newly marked `Stale`.
    pub fn poll_stale(&mut self, now_ms: u32) -> usize {
        let mut newly_stale = 0;
        let mut i = 0;
        while i < SINKS {
            if let Some(slot) = self.sinks[i].as_mut()
                && slot.state == RelaySinkState::Active
                && slot.frames_sent > 0
                && now_ms.wrapping_sub(slot.last_ack_ms) >= self.cfg.stale_timeout_ms
            {
                slot.state = RelaySinkState::Stale;
                slot.in_flight_seq = None;
                slot.last_probe_ms = now_ms;
                slot.stale_transitions = slot.stale_transitions.wrapping_add(1);
                self.stats.stale_transitions = self.stats.stale_transitions.wrapping_add(1);
                newly_stale += 1;
            }
            i += 1;
        }
        newly_stale
    }

    /// Consumes a raw `"RA"` v1 acknowledgement from a sink, updating per-sink RTT (`ack_p99_us`,
    /// `ack_max_us`), `frames_acked`, `crc_err_count`, and stale/reconnect recovery state.
    ///
    /// # Errors
    ///
    /// Returns [`RelayMuxError`] fail-closed if the wire frame is malformed or fails CRC-32C.
    pub fn handle_ack_bytes(
        &mut self,
        now_ms: u32,
        now_us: u64,
        raw: &[u8],
    ) -> Result<RelayAckOutcome, RelayMuxError> {
        let ack = match RelayAckFrame::decode(raw) {
            Ok(a) => a,
            Err(e) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(e);
            }
        };
        if ack.source_node_id != self.source_node_id {
            return Ok(RelayAckOutcome::WrongSource {
                acked_source_id: ack.source_node_id,
            });
        }
        let mut idx = None;
        let mut i = 0;
        while i < SINKS {
            if let Some(s) = &self.sinks[i]
                && s.sink_id == ack.sink_id
            {
                idx = Some(i);
                break;
            }
            i += 1;
        }
        let Some(slot_idx) = idx else {
            self.stats.acks_unknown_sink = self.stats.acks_unknown_sink.wrapping_add(1);
            return Ok(RelayAckOutcome::UnknownSink {
                sink_id: ack.sink_id,
            });
        };

        let Some(slot) = self.sinks[slot_idx].as_mut() else {
            return Ok(RelayAckOutcome::UnknownSink {
                sink_id: ack.sink_id,
            });
        };
        slot.last_ack_ms = now_ms;
        let was_stale = slot.state == RelaySinkState::Stale;
        let mut recovered = false;
        if was_stale {
            slot.state = RelaySinkState::Active;
            slot.force_keyframe_next = true;
            slot.recoveries = slot.recoveries.wrapping_add(1);
            self.stats.recoveries = self.stats.recoveries.wrapping_add(1);
            recovered = true;
        }

        let mut rtt_us = None;
        match ack.status {
            RelayAckStatus::Accepted => {
                slot.frames_acked = slot.frames_acked.wrapping_add(1);
                self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);
                if ack.acked_frame_seq > slot.last_acked_seq {
                    slot.last_acked_seq = ack.acked_frame_seq;
                }
                if slot.in_flight_seq == Some(ack.acked_frame_seq) {
                    let delta = now_us.saturating_sub(slot.in_flight_tx_us);
                    let capped = if delta > u64::from(RELAY_MAX_LAT_US) {
                        RELAY_MAX_LAT_US
                    } else {
                        delta as u32
                    };
                    slot.ack_lat.record(capped);
                    slot.in_flight_seq = None;
                    rtt_us = Some(capped);
                }
            }
            RelayAckStatus::CrcError => {
                slot.crc_err_count = slot.crc_err_count.wrapping_add(1);
                self.stats.acks_crc_err = self.stats.acks_crc_err.wrapping_add(1);
                slot.in_flight_seq = None;
                slot.force_keyframe_next = true;
            }
            RelayAckStatus::DroppedLate => {
                self.stats.acks_late_drop = self.stats.acks_late_drop.wrapping_add(1);
                if slot.in_flight_seq == Some(ack.acked_frame_seq) {
                    slot.in_flight_seq = None;
                }
            }
            RelayAckStatus::Reconnected => {
                self.stats.acks_reconnected = self.stats.acks_reconnected.wrapping_add(1);
                slot.in_flight_seq = None;
                slot.last_sent_seq = 0;
                slot.force_keyframe_next = true;
                if !was_stale {
                    slot.recoveries = slot.recoveries.wrapping_add(1);
                    self.stats.recoveries = self.stats.recoveries.wrapping_add(1);
                    recovered = true;
                }
            }
        }

        Ok(RelayAckOutcome::Applied {
            sink_id: ack.sink_id,
            status: ack.status,
            rtt_us,
            recovered,
        })
    }

    /// Selects the next eligible sink in round-robin order and encodes the latest `"RM"` v1 frame
    /// directly into `dst`, returning `Some((sink_id, encoded_len))` if a packet was produced.
    ///
    /// Useful for unit tests and non-`Topics` transports; [`Self::poll_publish`] uses this same
    /// zero-alloc scheduling logic over an Orion [`Topics`] link.
    pub fn next_packet_into(
        &mut self,
        now_ms: u32,
        now_us: u64,
        dst: &mut [u8],
    ) -> Result<Option<(u32, usize)>, RelayMuxError> {
        let Some((slot_idx, header, payload_len)) = self.pick_next_sink(now_ms) else {
            return Ok(None);
        };
        let n = encode_relay_frame(&header, &self.latest_payload[..payload_len], dst)?;
        self.commit_sent(slot_idx, now_ms, now_us);
        Ok(Some((header.target_sink_id, n)))
    }

    /// Publishes at most one `"RM"` v1 packet for the next eligible sink in round-robin order onto
    /// `topics` / `link` without heap allocation. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or the link TX buffer is too small.
    pub fn poll_publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        now_us: u64,
        host_time_ns: u64,
    ) -> Result<Option<u32>, PublishError> {
        self.poll_stale(now_ms);
        if self.latest_meta.is_none() || SINKS == 0 {
            return Ok(None);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(None),
            Some(TopicState::Open { subscribers, .. }) => {
                if self.cfg.require_subscriber && subscribers == 0 {
                    return Ok(None);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(None);
        }
        let Some((slot_idx, header, payload_len)) = self.pick_next_sink(now_ms) else {
            return Ok(None);
        };

        let wire_len = relay_frame_wire_len(payload_len);
        let payload = &self.latest_payload[..payload_len];

        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            wire_len,
            |dst| encode_relay_frame(&header, payload, dst).ok().map(|_| ()),
        )?;
        self.commit_sent(slot_idx, now_ms, now_us);
        Ok(Some(header.target_sink_id))
    }

    fn pick_next_sink(&mut self, now_ms: u32) -> Option<(usize, RelayFrameHeader, usize)> {
        let meta = self.latest_meta?;
        if SINKS == 0 {
            return None;
        }
        let mut checked = 0;
        while checked < SINKS {
            let raw_idx = self.rr_cursor + checked;
            let idx = if raw_idx >= SINKS {
                raw_idx - SINKS
            } else {
                raw_idx
            };
            checked += 1;
            let Some(slot) = self.sinks[idx].as_mut() else {
                continue;
            };
            if slot.last_sent_seq == self.latest_seq {
                continue;
            }
            match slot.state {
                RelaySinkState::Active => {
                    if slot.in_flight_seq.is_some()
                        && now_ms.wrapping_sub(slot.in_flight_tx_ms) < self.cfg.in_flight_timeout_ms
                    {
                        continue;
                    }
                }
                RelaySinkState::Stale => {
                    if self.cfg.stale_probe_ms == 0
                        || now_ms.wrapping_sub(slot.last_probe_ms) < self.cfg.stale_probe_ms
                    {
                        continue;
                    }
                }
            }

            let mut flags = RELAY_FLAG_END_OF_FRAME;
            if meta.is_keyframe || slot.force_keyframe_next || slot.state == RelaySinkState::Stale {
                flags |= RELAY_FLAG_KEYFRAME;
            }
            if slot.coalesced_since_tx {
                flags |= RELAY_FLAG_COALESCED;
            }
            let header = RelayFrameHeader {
                codec: meta.codec,
                flags,
                width: meta.width,
                height: meta.height,
                chunk_idx: 0,
                chunk_count: 1,
                payload_len: meta.payload_len as u16,
                source_node_id: self.source_node_id,
                target_sink_id: slot.sink_id,
                frame_seq: self.latest_seq,
                capture_ts_us: meta.capture_ts_us,
            };
            return Some((idx, header, meta.payload_len));
        }
        None
    }

    fn commit_sent(&mut self, slot_idx: usize, now_ms: u32, now_us: u64) {
        if let Some(slot) = self.sinks[slot_idx].as_mut() {
            slot.last_sent_seq = self.latest_seq;
            slot.coalesced_since_tx = false;
            slot.force_keyframe_next = false;
            slot.frames_sent = slot.frames_sent.wrapping_add(1);
            if slot.state == RelaySinkState::Active {
                slot.in_flight_seq = Some(self.latest_seq);
                slot.in_flight_tx_ms = now_ms;
                slot.in_flight_tx_us = now_us;
            } else {
                slot.last_probe_ms = now_ms;
            }
        }
        self.rr_cursor = if slot_idx + 1 >= SINKS {
            0
        } else {
            slot_idx + 1
        };
        self.stats.packets_sent = self.stats.packets_sent.wrapping_add(1);
    }
}
