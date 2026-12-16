//! Fixed-capacity `#![no_std]` media frame reassembler with latest-frame drop-stale semantics
//! and automatic keyframe resync after any gap.

use super::{MediaChunkView, MediaFrameHeader, copy_bytes, decode_chunk, frame_id_newer};

/// Why a received chunk was discarded by [`MediaReassembler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaDropReason {
    /// Failed magic, version, header, or payload-length validation.
    Malformed,
    /// Belonged to a frame older than or equal to the latest delivered/active frame.
    StaleFrame,
    /// Delta frame skipped while waiting for the next keyframe (or `keyframe_id` mismatch).
    AwaitingKeyframe,
    /// Missing or out-of-order chunk inside an in-progress frame; triggered keyframe resync.
    ChunkGap,
    /// Continuation chunk arrived without chunk 0; triggered keyframe resync.
    MissedStart,
    /// Frame `payload_len` exceeded the reassembler's fixed buffer capacity.
    Oversized,
}

/// Outcome of feeding one chunk into [`MediaReassembler::push_chunk`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaRxEvent<'a> {
    /// Chunk accepted; waiting for remaining chunks of this frame.
    Pending,
    /// Complete frame assembled. `payload` borrows the reassembler buffer until the next push.
    Frame {
        /// Validated frame metadata header.
        header: MediaFrameHeader,
        /// Reassembled frame payload bytes (`payload.len() == header.payload_len as usize`).
        payload: &'a [u8],
    },
    /// Chunk discarded (never queued).
    Dropped(MediaDropReason),
}

/// Cumulative counters kept by [`MediaReassembler`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MediaRxStats {
    /// Total complete frames delivered (keyframes + deltas).
    pub frames_delivered: u32,
    /// Total complete keyframes delivered.
    pub keyframes_delivered: u32,
    /// Total complete delta frames delivered.
    pub deltas_delivered: u32,
    /// Total syntactically valid chunks processed.
    pub chunks_received: u32,
    /// Stale or preempted frames dropped to keep latest-frame latency bounded.
    pub stale_frames_dropped: u32,
    /// Distinct delta frames skipped while awaiting a resync keyframe.
    pub deltas_skipped_awaiting_keyframe: u32,
    /// Transitions into `need_keyframe` caused by chunk/frame gaps or truncation.
    pub gap_resyncs: u32,
    /// Chunks rejected for malformed framing or inconsistent lengths.
    pub malformed_chunks: u32,
    /// Frames rejected because `payload_len > CAP`.
    pub oversized_frames: u32,
}

impl MediaRxStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_delivered: 0,
            keyframes_delivered: 0,
            deltas_delivered: 0,
            chunks_received: 0,
            stale_frames_dropped: 0,
            deltas_skipped_awaiting_keyframe: 0,
            gap_resyncs: 0,
            malformed_chunks: 0,
            oversized_frames: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveRx {
    header: MediaFrameHeader,
    chunk_count: u16,
    next_chunk: u16,
    bytes_written: usize,
}

/// Fixed-capacity `#![no_std]` media frame reassembler with latest-frame drop-stale semantics
/// and automatic keyframe resync after any gap.
#[derive(Debug)]
pub struct MediaReassembler<const CAP: usize> {
    buf: [u8; CAP],
    active: Option<ActiveRx>,
    need_keyframe: bool,
    last_keyframe_id: Option<u32>,
    last_delivered_frame_id: Option<u32>,
    last_skipped_delta_id: Option<u32>,
    stats: MediaRxStats,
}

impl<const CAP: usize> Default for MediaReassembler<CAP> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CAP: usize> MediaReassembler<CAP> {
    /// Creates an empty reassembler waiting for its initial keyframe.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            buf: [0; CAP],
            active: None,
            need_keyframe: true,
            last_keyframe_id: None,
            last_delivered_frame_id: None,
            last_skipped_delta_id: None,
            stats: MediaRxStats::new(),
        }
    }

    /// Fixed payload buffer capacity (`CAP`).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        CAP
    }

    /// Whether the reassembler is currently skipping delta frames until the next keyframe.
    #[must_use]
    pub const fn need_keyframe(&self) -> bool {
        self.need_keyframe
    }

    /// Whether a partial multi-chunk frame is currently being assembled.
    #[must_use]
    pub const fn is_in_progress(&self) -> bool {
        self.active.is_some()
    }

    /// `frame_id` of the most recently delivered keyframe, if any.
    #[must_use]
    pub const fn last_keyframe_id(&self) -> Option<u32> {
        self.last_keyframe_id
    }

    /// `frame_id` of the most recently delivered frame, if any.
    #[must_use]
    pub const fn last_delivered_frame_id(&self) -> Option<u32> {
        self.last_delivered_frame_id
    }

    /// Cumulative reassembly counters.
    #[must_use]
    pub const fn stats(&self) -> MediaRxStats {
        self.stats
    }

    /// Clears partial state and requires a fresh keyframe (for example after a link reconnect),
    /// preserving cumulative stats.
    pub fn reset(&mut self) {
        self.active = None;
        self.need_keyframe = true;
        self.last_keyframe_id = None;
        self.last_delivered_frame_id = None;
        self.last_skipped_delta_id = None;
    }

    /// Resets cumulative stats to zero without changing active stream state.
    pub fn reset_stats(&mut self) {
        self.stats = MediaRxStats::new();
    }

    fn trigger_resync(&mut self) {
        if !self.need_keyframe {
            self.stats.gap_resyncs = self.stats.gap_resyncs.wrapping_add(1);
        }
        self.need_keyframe = true;
    }

    fn note_skipped_delta(&mut self, frame_id: u32) {
        if self.last_skipped_delta_id != Some(frame_id) {
            self.last_skipped_delta_id = Some(frame_id);
            self.stats.deltas_skipped_awaiting_keyframe =
                self.stats.deltas_skipped_awaiting_keyframe.wrapping_add(1);
        }
    }

    fn finish_frame(&mut self, header: MediaFrameHeader, len: usize) -> MediaRxEvent<'_> {
        self.active = None;
        self.last_delivered_frame_id = Some(header.frame_id);
        self.last_skipped_delta_id = None;
        if header.is_keyframe() {
            self.need_keyframe = false;
            self.last_keyframe_id = Some(header.frame_id);
            self.stats.keyframes_delivered = self.stats.keyframes_delivered.wrapping_add(1);
        } else {
            self.stats.deltas_delivered = self.stats.deltas_delivered.wrapping_add(1);
        }
        self.stats.frames_delivered = self.stats.frames_delivered.wrapping_add(1);
        let payload = self.buf.get(..len).unwrap_or_default();
        MediaRxEvent::Frame { header, payload }
    }

    /// Feeds one encoded chunk into the reassembler.
    ///
    /// - If a newer `frame_id` arrives while an older frame is incomplete, the stale frame is
    ///   immediately dropped (never queued).
    /// - After any chunk gap, missed frame, or truncation, all delta frames are skipped until
    ///   a complete keyframe arrives.
    pub fn push_chunk(&mut self, bytes: &[u8]) -> MediaRxEvent<'_> {
        let Ok(chunk) = decode_chunk(bytes) else {
            self.stats.malformed_chunks = self.stats.malformed_chunks.wrapping_add(1);
            return MediaRxEvent::Dropped(MediaDropReason::Malformed);
        };
        self.stats.chunks_received = self.stats.chunks_received.wrapping_add(1);

        if let Some(last) = self.last_delivered_frame_id
            && !frame_id_newer(chunk.frame_id, last)
        {
            self.stats.stale_frames_dropped = self.stats.stale_frames_dropped.wrapping_add(1);
            return MediaRxEvent::Dropped(MediaDropReason::StaleFrame);
        }

        if let Some(mut act) = self.active {
            if chunk.frame_id == act.header.frame_id {
                return self.continue_active(&mut act, &chunk);
            }
            if frame_id_newer(chunk.frame_id, act.header.frame_id) {
                // Preempt stale partial frame immediately to avoid latency build-up.
                self.active = None;
                self.stats.stale_frames_dropped = self.stats.stale_frames_dropped.wrapping_add(1);
                if !chunk.is_keyframe() {
                    self.trigger_resync();
                }
            } else {
                self.stats.stale_frames_dropped = self.stats.stale_frames_dropped.wrapping_add(1);
                return MediaRxEvent::Dropped(MediaDropReason::StaleFrame);
            }
        }

        self.start_frame(&chunk)
    }

    fn continue_active(
        &mut self,
        act: &mut ActiveRx,
        chunk: &MediaChunkView<'_>,
    ) -> MediaRxEvent<'_> {
        if chunk.chunk_idx != act.next_chunk
            || chunk.chunk_count != act.chunk_count
            || chunk.offset as usize != act.bytes_written
            || chunk.flags != act.header.flags
        {
            self.active = None;
            self.stats.stale_frames_dropped = self.stats.stale_frames_dropped.wrapping_add(1);
            self.trigger_resync();
            return MediaRxEvent::Dropped(MediaDropReason::ChunkGap);
        }
        let declared = act.header.payload_len as usize;
        let Some(end) = act.bytes_written.checked_add(chunk.data.len()) else {
            self.active = None;
            self.stats.malformed_chunks = self.stats.malformed_chunks.wrapping_add(1);
            self.trigger_resync();
            return MediaRxEvent::Dropped(MediaDropReason::Malformed);
        };
        if end > declared || end > CAP {
            self.active = None;
            self.stats.malformed_chunks = self.stats.malformed_chunks.wrapping_add(1);
            self.trigger_resync();
            return MediaRxEvent::Dropped(MediaDropReason::Malformed);
        }
        if let Some(dst) = self.buf.get_mut(act.bytes_written..end) {
            copy_bytes(dst, chunk.data);
        }
        act.next_chunk += 1;
        act.bytes_written = end;
        if act.next_chunk == act.chunk_count {
            if act.bytes_written != declared {
                self.active = None;
                self.stats.malformed_chunks = self.stats.malformed_chunks.wrapping_add(1);
                self.trigger_resync();
                return MediaRxEvent::Dropped(MediaDropReason::Malformed);
            }
            return self.finish_frame(act.header, declared);
        }
        self.active = Some(*act);
        MediaRxEvent::Pending
    }

    fn start_frame(&mut self, chunk: &MediaChunkView<'_>) -> MediaRxEvent<'_> {
        if let Some(prev) = self.last_delivered_frame_id
            && chunk.frame_id != prev.wrapping_add(1)
            && !chunk.is_keyframe()
        {
            self.trigger_resync();
        }
        if self.need_keyframe && !chunk.is_keyframe() {
            self.note_skipped_delta(chunk.frame_id);
            return MediaRxEvent::Dropped(MediaDropReason::AwaitingKeyframe);
        }
        let Some(header) = chunk.frame_header else {
            self.trigger_resync();
            return MediaRxEvent::Dropped(MediaDropReason::MissedStart);
        };
        if !header.is_keyframe() && self.last_keyframe_id != Some(header.keyframe_id) {
            self.trigger_resync();
            self.note_skipped_delta(header.frame_id);
            return MediaRxEvent::Dropped(MediaDropReason::AwaitingKeyframe);
        }
        let declared = header.payload_len as usize;
        if declared > CAP {
            self.stats.oversized_frames = self.stats.oversized_frames.wrapping_add(1);
            self.trigger_resync();
            return MediaRxEvent::Dropped(MediaDropReason::Oversized);
        }
        let len = chunk.data.len();
        if let Some(dst) = self.buf.get_mut(..len) {
            copy_bytes(dst, chunk.data);
        }
        if chunk.chunk_count == 1 {
            return self.finish_frame(header, declared);
        }
        self.active = Some(ActiveRx {
            header,
            chunk_count: chunk.chunk_count,
            next_chunk: 1,
            bytes_written: len,
        });
        MediaRxEvent::Pending
    }
}
