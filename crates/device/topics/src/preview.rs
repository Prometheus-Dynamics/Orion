//! Zero-alloc `#![no_std]` chunked camera preview publisher (`PreviewPublisher`) and subscriber
//! (`PreviewSubscriber`) over `"PC"` v1 [`PreviewChunkFrame`] payloads.
//!
//! - [`PreviewPublisher`]: fixed-capacity latest-wins chunked transmitter that slices frames into
//!   `<= 1024 B` `"PC"` v1 chunks straight into a [`Link`] send buffer with zero scratch buffer
//!   and zero `busy_drops`, cleanly preempting any half-sent stale frame when a fresh capture
//!   arrives.
//! - [`PreviewSubscriber`]: wraps [`PreviewReassembler`] with a `u64` received-chunk bitmask,
//!   immediate stale-frame eviction on newer `frame_seq`, and whole-frame Castagnoli CRC-32C
//!   verification.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::crc32c;
use orion_wire::preview::{
    PREVIEW_CHUNK_MAX_PAYLOAD, PreviewChunkFrame, PreviewChunkHeader, PreviewCodec, PreviewError,
    PreviewFrame, PreviewReassembler, PreviewRxStats, compute_preview_chunk_count,
    preview_chunk_wire_len,
};

use crate::{PublishError, TopicState, Topics};

/// Cumulative counters kept by [`PreviewPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PreviewPubStats {
    /// Total frames submitted for chunked transmission.
    pub frames_submitted: u32,
    /// Total frames whose final chunk was transmitted.
    pub frames_completed: u32,
    /// Half-sent frames cleanly preempted when a newer frame was submitted.
    pub frames_preempted: u32,
    /// Total `"PC"` v1 chunks staged onto a [`Link`].
    pub chunks_sent: u32,
    /// Chunk transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Chunk transmits skipped because `poll_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct ActiveTx {
    frame_seq: u32,
    timestamp_us: u64,
    codec: PreviewCodec,
    width: u16,
    height: u16,
    total_bytes: u16,
    chunk_count: u8,
    frame_crc32c: u32,
    next_idx: u8,
    next_offset: usize,
}

/// Zero-alloc `#![no_std]` latest-wins chunked camera preview publisher (`MAX_BYTES` staging).
#[derive(Clone, Debug)]
pub struct PreviewPublisher<const MAX_BYTES: usize> {
    node_id: u32,
    max_chunk_bytes: usize,
    next_seq: u32,
    buf: [u8; MAX_BYTES],
    active: Option<ActiveTx>,
    stats: PreviewPubStats,
}

impl<const MAX_BYTES: usize> PreviewPublisher<MAX_BYTES> {
    /// Creates a publisher for `node_id` emitting chunks of at most `max_chunk_bytes`
    /// (clamped to `1..=1024`).
    #[must_use]
    pub const fn new(node_id: u32, max_chunk_bytes: usize) -> Self {
        let clamped = if max_chunk_bytes == 0 {
            1
        } else if max_chunk_bytes > PREVIEW_CHUNK_MAX_PAYLOAD {
            PREVIEW_CHUNK_MAX_PAYLOAD
        } else {
            max_chunk_bytes
        };
        Self {
            node_id,
            max_chunk_bytes: clamped,
            next_seq: 1,
            buf: [0_u8; MAX_BYTES],
            active: None,
            stats: PreviewPubStats {
                frames_submitted: 0,
                frames_completed: 0,
                frames_preempted: 0,
                chunks_sent: 0,
                busy_skips: 0,
                no_sub_skips: 0,
            },
        }
    }

    /// Returns `true` when no frame chunks are currently queued for transmission.
    #[must_use]
    pub const fn is_idle(&self) -> bool {
        self.active.is_none()
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> PreviewPubStats {
        self.stats
    }

    /// Stages a fresh preview frame for chunked transmission, returning its assigned `frame_seq`.
    /// Preempts any unfinished prior frame so preview latency stays bounded.
    ///
    /// # Errors
    ///
    /// [`PreviewError::InvalidHeader`] or [`PreviewError::FrameTooLarge`].
    pub fn submit(
        &mut self,
        codec: PreviewCodec,
        width: u16,
        height: u16,
        timestamp_us: u64,
        payload: &[u8],
    ) -> Result<u32, PreviewError> {
        if self.node_id == 0 || width == 0 || height == 0 || payload.is_empty() {
            return Err(PreviewError::InvalidHeader);
        }
        if payload.len() > MAX_BYTES || payload.len() > usize::from(u16::MAX) {
            return Err(PreviewError::FrameTooLarge);
        }
        let Some(chunk_count) = compute_preview_chunk_count(payload.len(), self.max_chunk_bytes)
        else {
            return Err(PreviewError::FrameTooLarge);
        };
        if self.active.is_some() {
            self.stats.frames_preempted = self.stats.frames_preempted.wrapping_add(1);
        }
        self.buf[..payload.len()].copy_from_slice(payload);
        let frame_crc32c = crc32c(&self.buf[..payload.len()]);
        let seq = self.next_seq;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.active = Some(ActiveTx {
            frame_seq: seq,
            timestamp_us,
            codec,
            width,
            height,
            total_bytes: payload.len() as u16,
            chunk_count,
            frame_crc32c,
            next_idx: 0,
            next_offset: 0,
        });
        self.stats.frames_submitted = self.stats.frames_submitted.wrapping_add(1);
        Ok(seq)
    }

    /// Drops the currently queued next chunk (advancing the cursor) — useful for fault/loss
    /// injection tests without altering production code paths.
    pub fn skip_next_chunk(&mut self) -> bool {
        let Some(mut act) = self.active else {
            return false;
        };
        let total = usize::from(act.total_bytes);
        let rem = total - act.next_offset;
        let len = if rem < self.max_chunk_bytes {
            rem
        } else {
            self.max_chunk_bytes
        };
        act.next_idx += 1;
        act.next_offset += len;
        if act.next_idx >= act.chunk_count {
            self.active = None;
        } else {
            self.active = Some(act);
        }
        true
    }

    /// Current active `(frame_seq, next_chunk_idx)` if a frame is being transmitted.
    #[must_use]
    pub const fn active_cursor(&self) -> Option<(u32, u8)> {
        match self.active {
            Some(act) => Some((act.frame_seq, act.next_idx)),
            None => None,
        }
    }

    /// Emits the next `"PC"` v1 chunk directly into `link` when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next `"PC"` v1 chunk directly into `link` when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(topics, link, target, host_time_ns, false)
    }

    fn poll_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        let Some(mut act) = self.active else {
            return Ok(false);
        };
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

        let total = usize::from(act.total_bytes);
        let rem = total - act.next_offset;
        let len = if rem < self.max_chunk_bytes {
            rem
        } else {
            self.max_chunk_bytes
        };
        let chunk = PreviewChunkFrame {
            header: PreviewChunkHeader {
                node_id: self.node_id,
                frame_seq: act.frame_seq,
                timestamp_us: act.timestamp_us,
                codec: act.codec,
                width: act.width,
                height: act.height,
                total_bytes: act.total_bytes,
                chunk_offset: act.next_offset as u16,
                chunk_len: len as u16,
                chunk_idx: act.next_idx,
                chunk_count: act.chunk_count,
                frame_crc32c: act.frame_crc32c,
            },
            payload: &self.buf[act.next_offset..act.next_offset + len],
        };
        let wire_len = preview_chunk_wire_len(len);
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            wire_len,
            |dst| {
                chunk
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == wire_len)
                    .map(|_| ())
            },
        )?;

        self.stats.chunks_sent = self.stats.chunks_sent.wrapping_add(1);
        act.next_idx += 1;
        act.next_offset += len;
        if act.next_idx >= act.chunk_count {
            self.active = None;
            self.stats.frames_completed = self.stats.frames_completed.wrapping_add(1);
        } else {
            self.active = Some(act);
        }
        Ok(true)
    }
}

/// Zero-alloc `#![no_std]` preview subscriber wrapping [`PreviewReassembler`].
#[derive(Clone, Debug)]
pub struct PreviewSubscriber<const MAX_BYTES: usize> {
    reassembler: PreviewReassembler<MAX_BYTES>,
}

impl<const MAX_BYTES: usize> PreviewSubscriber<MAX_BYTES> {
    /// Creates a new subscriber with `MAX_BYTES` reassembly capacity.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            reassembler: PreviewReassembler::new(),
        }
    }

    /// Cumulative reassembly counters.
    #[must_use]
    pub const fn stats(&self) -> PreviewRxStats {
        self.reassembler.stats()
    }

    /// Resets any partial frame state (preserving cumulative stats).
    pub fn reset(&mut self) {
        self.reassembler.reset();
    }

    /// Decodes a raw `"PC"` v1 chunk payload fail-closed and feeds it to [`PreviewReassembler`].
    ///
    /// # Errors
    ///
    /// [`PreviewError`].
    pub fn ingest(&mut self, payload: &[u8]) -> Result<Option<PreviewFrame<'_>>, PreviewError> {
        self.reassembler.push_bytes(payload)
    }
}

impl<const MAX_BYTES: usize> Default for PreviewSubscriber<MAX_BYTES> {
    fn default() -> Self {
        Self::new()
    }
}
