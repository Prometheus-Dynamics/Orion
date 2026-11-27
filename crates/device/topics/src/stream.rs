//! Zero-alloc `#![no_std]` chunked media frame publisher and reassembler for microcontrollers.
//!
//! [`FrameStreamTx`] splits binary frames into bounded topic-sample chunks and stages them onto a
//! [`Link`] without ever building a latency queue: submitting a newer frame while an older one is
//! still draining immediately preempts the stale frame. Chunk 0 of every keyframe is flagged with
//! [`SampleFlags::OTHERS_DEPEND`] so the host outbound relay can shed dependent delta chunks for
//! any stalled subscriber before they hit a slow link.
//!
//! [`FrameStreamRx`] reassembles chunks straight into a fixed `[u8; CAP]` buffer, drops stale
//! frames on preemption, resets cleanly on session changes, and automatically skips delta frames
//! until the next keyframe after any gap.

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::media::{
    MediaError, MediaFrameHeader, MediaReassembler, MediaRxEvent, MediaRxStats,
    chunk_slice_and_wire_len, compute_chunk_count, encode_chunk_into,
};

use crate::{PublishError, Sample, TopicState, Topics};

/// Cumulative counters kept by [`FrameStreamTx`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameStreamTxStats {
    /// Total frames accepted by [`FrameStreamTx::submit`] / [`FrameStreamTx::submit_with`].
    pub frames_submitted: u32,
    /// Total complete frames staged onto a [`Link`] across all chunks.
    pub frames_sent: u32,
    /// Complete keyframes staged.
    pub keyframes_sent: u32,
    /// Complete delta frames staged.
    pub deltas_sent: u32,
    /// Total chunks staged onto a [`Link`].
    pub chunks_sent: u32,
    /// In-progress frames preempted by a newer submission (latest-frame drop-stale).
    pub stale_preempted: u32,
    /// Frames discarded by [`FrameStreamTx::poll_wanted`] when zero subscribers listened.
    pub dropped_no_subs: u32,
}

impl FrameStreamTxStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_submitted: 0,
            frames_sent: 0,
            keyframes_sent: 0,
            deltas_sent: 0,
            chunks_sent: 0,
            stale_preempted: 0,
            dropped_no_subs: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct TxActive {
    header: MediaFrameHeader,
    time_ns: u64,
    chunk_count: u16,
    next_chunk: u16,
    offset: usize,
}

/// Fixed-capacity `#![no_std]` chunked frame publisher with latest-frame drop-stale semantics.
///
/// Choose `CAP` to hold your largest encoded frame (for example `20_480` for `19.2 KiB` keyframes)
/// and `max_chunk_bytes` to fit comfortably inside `Link<TX>` (for example `4096` with
/// `Link<4200>`).
#[derive(Debug)]
pub struct FrameStreamTx<const CAP: usize> {
    buf: [u8; CAP],
    max_chunk_bytes: usize,
    active: Option<TxActive>,
    session: Option<u32>,
    stats: FrameStreamTxStats,
}

impl<const CAP: usize> FrameStreamTx<CAP> {
    /// Creates an idle publisher splitting frames into chunks of at most `max_chunk_bytes`.
    #[must_use]
    pub const fn new(max_chunk_bytes: usize) -> Self {
        Self {
            buf: [0; CAP],
            max_chunk_bytes,
            active: None,
            session: None,
            stats: FrameStreamTxStats::new(),
        }
    }

    /// Maximum payload buffer capacity (`CAP`).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        CAP
    }

    /// Configured maximum wire byte length per emitted chunk.
    #[must_use]
    pub const fn max_chunk_bytes(&self) -> usize {
        self.max_chunk_bytes
    }

    /// Whether no frame is currently draining.
    #[must_use]
    pub const fn is_idle(&self) -> bool {
        self.active.is_none()
    }

    /// Cumulative transmit counters.
    #[must_use]
    pub const fn stats(&self) -> FrameStreamTxStats {
        self.stats
    }

    /// Clears any in-progress frame without touching counters.
    pub fn reset(&mut self) {
        self.active = None;
    }

    /// Resets cumulative counters to zero.
    pub fn reset_stats(&mut self) {
        self.stats = FrameStreamTxStats::new();
    }

    /// Submits a new frame payload, immediately preempting any stale in-progress frame so a
    /// slow link never builds a latency queue.
    ///
    /// # Errors
    ///
    /// [`MediaError`] if `header` is invalid, `payload.len() != header.payload_len`,
    /// `payload.len() > CAP`, or `max_chunk_bytes` is too small.
    pub fn submit(
        &mut self,
        header: MediaFrameHeader,
        time_ns: u64,
        payload: &[u8],
    ) -> Result<(), MediaError> {
        if payload.len() != header.payload_len as usize {
            return Err(MediaError::PayloadLenMismatch);
        }
        self.submit_with(header, time_ns, |dst| {
            // Same length by construction; zip avoids slice_len_mismatch panic formatting.
            for (to, from) in dst.iter_mut().zip(payload) {
                *to = *from;
            }
            Some(())
        })
    }

    /// Submits a new frame by writing its `header.payload_len` bytes directly into the internal
    /// buffer (zero bounce copy), immediately preempting any stale in-progress frame.
    ///
    /// Return `Some(())` once the slice has been filled, or `None` to abort.
    ///
    /// # Errors
    ///
    /// [`MediaError`] if `header` is invalid, `header.payload_len > CAP`, `max_chunk_bytes` is
    /// invalid, or `write` returns `None`.
    pub fn submit_with(
        &mut self,
        header: MediaFrameHeader,
        time_ns: u64,
        write: impl FnOnce(&mut [u8]) -> Option<()>,
    ) -> Result<(), MediaError> {
        header.validate()?;
        let len = header.payload_len as usize;
        if len > CAP {
            return Err(MediaError::TooLarge);
        }
        let chunk_count = compute_chunk_count(len, self.max_chunk_bytes)?;
        if self.active.take().is_some() {
            self.stats.stale_preempted = self.stats.stale_preempted.wrapping_add(1);
        }
        let dst = self.buf.get_mut(..len).ok_or(MediaError::TooLarge)?;
        write(dst).ok_or(MediaError::PayloadLenMismatch)?;
        self.active = Some(TxActive {
            header,
            time_ns,
            chunk_count,
            next_chunk: 0,
            offset: 0,
        });
        self.stats.frames_submitted = self.stats.frames_submitted.wrapping_add(1);
        Ok(())
    }

    /// Stages the next chunk onto `link` if a frame is active, `topic` is open, and
    /// `link.is_free()`. Never increments `link` `busy_drops`.
    ///
    /// Returns `Ok(true)` when a chunk was staged, `Ok(false)` when idle, declaring, or busy.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is invalid, refused, or `max_chunk_bytes` exceeds `link`'s MTU.
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
    ) -> Result<bool, PublishError> {
        self.poll_inner(topics, link, topic, field, false)
    }

    /// Demand-aware poll: stages chunks only when `topic` has at least one subscriber. When
    /// open with zero subscribers, drops the active frame cleanly (`stats.dropped_no_subs`).
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is invalid, refused, or `max_chunk_bytes` exceeds `link`'s MTU.
    pub fn poll_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
    ) -> Result<bool, PublishError> {
        self.poll_inner(topics, link, topic, field, true)
    }

    fn poll_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        only_wanted: bool,
    ) -> Result<bool, PublishError> {
        let cur_session = link.session();
        if cur_session != self.session {
            let had_session = self.session.is_some();
            self.session = cur_session;
            if had_session {
                self.active = None;
            }
        }
        let Some(mut act) = self.active else {
            return Ok(false);
        };
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if only_wanted && subscribers == 0 {
                    self.active = None;
                    self.stats.dropped_no_subs = self.stats.dropped_no_subs.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            return Ok(false);
        }
        let declared = act.header.payload_len as usize;
        let payload = self
            .buf
            .get(..declared)
            .ok_or(PublishError::Link(SendError::TooLarge))?;
        let (take, wire_len) =
            chunk_slice_and_wire_len(declared, act.offset, act.next_chunk, self.max_chunk_bytes);
        // Flag chunk 0 of every keyframe so host outbound relays can shed dependent delta chunks
        // for slow subscribers before they consume link bandwidth.
        let flags = if act.next_chunk == 0 && act.header.is_keyframe() {
            SampleFlags::OTHERS_DEPEND
        } else {
            SampleFlags::NONE
        };
        let res = topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (act.time_ns, flags),
            wire_len,
            |dst| {
                encode_chunk_into(
                    &act.header,
                    payload,
                    act.next_chunk,
                    act.chunk_count,
                    act.offset,
                    take,
                    dst,
                )
                .map(|_| ())
            },
        );
        match res {
            Ok(_) => {
                self.stats.chunks_sent = self.stats.chunks_sent.wrapping_add(1);
                act.next_chunk += 1;
                act.offset += take;
                if act.next_chunk >= act.chunk_count {
                    self.active = None;
                    self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
                    if act.header.is_keyframe() {
                        self.stats.keyframes_sent = self.stats.keyframes_sent.wrapping_add(1);
                    } else {
                        self.stats.deltas_sent = self.stats.deltas_sent.wrapping_add(1);
                    }
                } else {
                    self.active = Some(act);
                }
                Ok(true)
            }
            Err(err @ PublishError::Link(SendError::TooLarge)) => {
                // Drop permanently unsendable frame so it cannot wedge the caller.
                self.active = None;
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}

/// Fixed-capacity `#![no_std]` chunked frame receiver integrating [`MediaReassembler`] with
/// [`crate::Subscriptions`] and [`Link::session`] reconnect detection.
#[derive(Debug)]
pub struct FrameStreamRx<const CAP: usize> {
    reassembler: MediaReassembler<CAP>,
    session: Option<u32>,
}

impl<const CAP: usize> Default for FrameStreamRx<CAP> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CAP: usize> FrameStreamRx<CAP> {
    /// Creates an empty receiver awaiting its initial keyframe.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            reassembler: MediaReassembler::new(),
            session: None,
        }
    }

    /// Resets reassembly state automatically whenever `link.session()` changes (for example after
    /// a disconnect and reconnect), ensuring partial pre-disconnect frames are discarded and the
    /// receiver waits for a clean keyframe.
    pub fn sync_session(&mut self, session: Option<u32>) {
        if session != self.session {
            let had_session = self.session.is_some();
            self.session = session;
            if had_session {
                self.reassembler.reset();
            }
        }
    }

    /// Feeds an incoming subscription [`Sample`] if `sample.topic == expected_topic`.
    pub fn handle_sample(
        &mut self,
        sample: Sample<'_>,
        expected_topic: usize,
    ) -> Option<MediaRxEvent<'_>> {
        if sample.topic != expected_topic {
            return None;
        }
        Some(self.reassembler.push_chunk(sample.payload))
    }

    /// Feeds raw chunk bytes directly into the underlying [`MediaReassembler`].
    pub fn push_chunk(&mut self, bytes: &[u8]) -> MediaRxEvent<'_> {
        self.reassembler.push_chunk(bytes)
    }

    /// Whether the receiver is skipping deltas while waiting for the next keyframe.
    #[must_use]
    pub const fn need_keyframe(&self) -> bool {
        self.reassembler.need_keyframe()
    }

    /// Whether a partial multi-chunk frame is currently being assembled.
    #[must_use]
    pub const fn is_in_progress(&self) -> bool {
        self.reassembler.is_in_progress()
    }

    /// `frame_id` of the most recently delivered keyframe, if any.
    #[must_use]
    pub const fn last_keyframe_id(&self) -> Option<u32> {
        self.reassembler.last_keyframe_id()
    }

    /// `frame_id` of the most recently delivered frame, if any.
    #[must_use]
    pub const fn last_delivered_frame_id(&self) -> Option<u32> {
        self.reassembler.last_delivered_frame_id()
    }

    /// Cumulative reassembly counters.
    #[must_use]
    pub const fn stats(&self) -> MediaRxStats {
        self.reassembler.stats()
    }

    /// Resets active reassembly state and waits for a fresh keyframe (preserving counters).
    pub fn reset(&mut self) {
        self.reassembler.reset();
    }

    /// Resets cumulative counters to zero.
    pub fn reset_stats(&mut self) {
        self.reassembler.reset_stats();
    }

    /// Borrows the underlying [`MediaReassembler`].
    #[must_use]
    pub const fn reassembler(&self) -> &MediaReassembler<CAP> {
        &self.reassembler
    }

    /// Mutably borrows the underlying [`MediaReassembler`].
    pub fn reassembler_mut(&mut self) -> &mut MediaReassembler<CAP> {
        &mut self.reassembler
    }
}
