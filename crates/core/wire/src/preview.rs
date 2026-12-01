//! Zero-alloc `#![no_std]` chunked camera preview stream (`"PC"` v1 [`PreviewChunkFrame`]) and
//! [`PreviewReassembler`] with `u64` received-chunk bitmask, stale-frame drop on newer
//! `frame_seq` (zero head-of-line blocking), and whole-frame Castagnoli CRC-32C verification.
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `PreviewChunkFrame` wire layout (`"PC"` v1, 36 B header + payload <= 1024 B + 4 B CRC)
//! ```text
//! [0..2]   magic        = *b"PC"
//! [2]      version      = 1
//! [3]      codec        = u8 (`PreviewCodec`: 1=Btc4, 2=JpegGray, 3=JpegYcbcr420, 4=R8)
//! [4..8]   node_id      = u32 LE (!= 0)
//! [8..12]  frame_seq    = u32 LE (!= 0)
//! [12..20] timestamp_us = u64 LE
//! [20..22] width        = u16 LE (> 0)
//! [22..24] height       = u16 LE (> 0)
//! [24..26] total_bytes  = u16 LE (> 0)
//! [26..28] chunk_offset = u16 LE (chunk_offset + chunk_len <= total_bytes)
//! [28..30] chunk_len    = u16 LE (1..=1024)
//! [30]     chunk_idx    = u8     (< chunk_count)
//! [31]     chunk_count  = u8     (1..=64)
//! [32..36] frame_crc32c = u32 LE (Castagnoli CRC-32C over the whole reassembled frame)
//! [36..36+chunk_len]     chunk payload bytes
//! [end-4..end]           chunk_crc32c = u32 LE covering [0..end-4]
//! ```

use crate::codec_io::{WireReader, WireWriter, has_magic, rd_u8, verify_crc32c};
use crate::crc32c;

/// Magic bytes starting every encoded [`PreviewChunkFrame`]: `"PC"`.
pub const PREVIEW_CHUNK_MAGIC: [u8; 2] = *b"PC";

/// Current preview chunk wire format version.
pub const PREVIEW_CHUNK_VERSION: u8 = 1;

/// Fixed byte length of the preview chunk header.
pub const PREVIEW_CHUNK_HEADER_LEN: usize = 36;

/// Fixed byte length of the trailing per-chunk Castagnoli CRC-32C.
pub const PREVIEW_CHUNK_CRC_LEN: usize = 4;

/// Maximum payload bytes carried in a single [`PreviewChunkFrame`] (`1024 B`).
pub const PREVIEW_CHUNK_MAX_PAYLOAD: usize = 1_024;

/// Maximum wire length of one encoded [`PreviewChunkFrame`] (`36 + 1024 + 4 = 1064 B`).
pub const PREVIEW_CHUNK_MAX_WIRE_LEN: usize =
    PREVIEW_CHUNK_HEADER_LEN + PREVIEW_CHUNK_MAX_PAYLOAD + PREVIEW_CHUNK_CRC_LEN;

/// Maximum number of chunks in one preview frame (matching the `u64` received-chunk bitmask).
pub const PREVIEW_MAX_CHUNKS: usize = 64;

/// Exact encoded wire length for a chunk carrying `payload_len` bytes.
#[must_use]
pub const fn preview_chunk_wire_len(payload_len: usize) -> usize {
    PREVIEW_CHUNK_HEADER_LEN + payload_len + PREVIEW_CHUNK_CRC_LEN
}

/// Computes `ceil(total_bytes / max_chunk_bytes)` with zero integer division (`<= 64` steps).
/// Returns `None` if `total_bytes == 0`, `max_chunk_bytes == 0`, `max_chunk_bytes > 1024`,
/// or the frame requires more than `64` chunks.
#[must_use]
pub const fn compute_preview_chunk_count(total_bytes: usize, max_chunk_bytes: usize) -> Option<u8> {
    if total_bytes == 0 || max_chunk_bytes == 0 || max_chunk_bytes > PREVIEW_CHUNK_MAX_PAYLOAD {
        return None;
    }
    let mut rem = total_bytes;
    let mut count = 0_usize;
    while rem > 0 {
        count += 1;
        if count > PREVIEW_MAX_CHUNKS {
            return None;
        }
        if rem <= max_chunk_bytes {
            break;
        }
        rem -= max_chunk_bytes;
    }
    Some(count as u8)
}

/// Wrapping sequence comparison (`a` is strictly newer than `b` in 32-bit sequence space).
#[must_use]
pub const fn preview_seq_newer(a: u32, b: u32) -> bool {
    a != b && (a.wrapping_sub(b) as i32) > 0
}

#[inline]
const fn full_chunk_mask(chunk_count: u8) -> u64 {
    if chunk_count >= 64 {
        u64::MAX
    } else {
        (1_u64 << chunk_count) - 1
    }
}

/// Errors produced when validating, chunking, encoding, decoding, or reassembling preview frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreviewError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required by header, payload, or CRC trailer.
    Truncated,
    /// Input slice contains unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"PC"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Unrecognized [`PreviewCodec`] discriminant.
    InvalidCodec,
    /// Invalid header bounds (`node_id==0`, `frame_seq==0`, zero dimensions/bytes, bad offset/idx).
    InvalidHeader,
    /// Per-chunk trailing Castagnoli CRC-32C failed.
    BadChunkCrc,
    /// Whole-frame Castagnoli CRC-32C or exact `total_bytes` check failed after all chunks arrived.
    BadFrameCrc,
    /// Frame exceeds `u16::MAX`, `64` chunks, or `PreviewReassembler`'s `MAX_BYTES` capacity.
    FrameTooLarge,
}

/// Image compression / pixel codec carried by [`PreviewChunkFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PreviewCodec {
    /// 4×4 Block Truncation Coding (BTC4) compact MCU preview format.
    Btc4 = 1,
    /// 8-bit grayscale baseline JPEG.
    JpegGray = 2,
    /// YCbCr 4:2:0 baseline JPEG.
    JpegYcbcr420 = 3,
    /// Uncompressed 8-bit luminance (`R8`).
    R8 = 4,
}

impl PreviewCodec {
    /// Decodes a wire discriminant into [`PreviewCodec`].
    ///
    /// # Errors
    ///
    /// [`PreviewError::InvalidCodec`].
    pub const fn from_u8(raw: u8) -> Result<Self, PreviewError> {
        match raw {
            1 => Ok(Self::Btc4),
            2 => Ok(Self::JpegGray),
            3 => Ok(Self::JpegYcbcr420),
            4 => Ok(Self::R8),
            _ => Err(PreviewError::InvalidCodec),
        }
    }
}

/// Header metadata carried in every `"PC"` v1 [`PreviewChunkFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreviewChunkHeader {
    /// Originating camera MCU `node_id` (`!= 0`).
    pub node_id: u32,
    /// Monotonic preview frame sequence number (`!= 0`).
    pub frame_seq: u32,
    /// Fleet-aligned capture timestamp in microseconds.
    pub timestamp_us: u64,
    /// Encoded image codec (`Btc4`, `JpegGray`, `JpegYcbcr420`, `R8`).
    pub codec: PreviewCodec,
    /// Frame width in pixels (`> 0`).
    pub width: u16,
    /// Frame height in pixels (`> 0`).
    pub height: u16,
    /// Exact byte length of the whole reassembled preview frame (`1..=65535`).
    pub total_bytes: u16,
    /// Byte offset of this chunk inside the reassembled frame.
    pub chunk_offset: u16,
    /// Byte length of this chunk's payload (`1..=1024`).
    pub chunk_len: u16,
    /// Zero-based chunk index (`0..chunk_count`).
    pub chunk_idx: u8,
    /// Total number of chunks in this frame (`1..=64`).
    pub chunk_count: u8,
    /// Castagnoli CRC-32C covering the entire reassembled frame (`0..total_bytes`).
    pub frame_crc32c: u32,
}

impl PreviewChunkHeader {
    /// Validates all header bounds and invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`PreviewError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), PreviewError> {
        if self.node_id == 0
            || self.frame_seq == 0
            || self.width == 0
            || self.height == 0
            || self.total_bytes == 0
            || self.chunk_len == 0
            || (self.chunk_len as usize) > PREVIEW_CHUNK_MAX_PAYLOAD
            || self.chunk_count == 0
            || (self.chunk_count as usize) > PREVIEW_MAX_CHUNKS
            || self.chunk_idx >= self.chunk_count
        {
            return Err(PreviewError::InvalidHeader);
        }
        let end = (self.chunk_offset as usize) + (self.chunk_len as usize);
        if end > (self.total_bytes as usize) {
            return Err(PreviewError::InvalidHeader);
        }
        Ok(())
    }
}

/// Zero-copy view of one `"PC"` v1 preview chunk (header + borrowed payload slice).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreviewChunkFrame<'a> {
    /// Validated chunk header.
    pub header: PreviewChunkHeader,
    /// Chunk payload slice (`payload.len() == header.chunk_len as usize`).
    pub payload: &'a [u8],
}

impl<'a> PreviewChunkFrame<'a> {
    /// Encodes this chunk into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PreviewError::InvalidHeader`] or [`PreviewError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, PreviewError> {
        self.header.validate()?;
        if self.payload.len() != usize::from(self.header.chunk_len) {
            return Err(PreviewError::InvalidHeader);
        }
        let total = preview_chunk_wire_len(self.payload.len());
        if dst.len() < total {
            return Err(PreviewError::BufferTooSmall);
        }
        let h = &self.header;
        let mut w = WireWriter::new(dst);
        w.bytes(&PREVIEW_CHUNK_MAGIC)
            .and_then(|()| w.u8(PREVIEW_CHUNK_VERSION))
            .and_then(|()| w.u8(h.codec as u8))
            .and_then(|()| w.u32(h.node_id))
            .and_then(|()| w.u32(h.frame_seq))
            .and_then(|()| w.u64(h.timestamp_us))
            .and_then(|()| w.u16(h.width))
            .and_then(|()| w.u16(h.height))
            .and_then(|()| w.u16(h.total_bytes))
            .and_then(|()| w.u16(h.chunk_offset))
            .and_then(|()| w.u16(h.chunk_len))
            .and_then(|()| w.u8(h.chunk_idx))
            .and_then(|()| w.u8(h.chunk_count))
            .and_then(|()| w.u32(h.frame_crc32c))
            .and_then(|()| w.bytes(self.payload))
            .and_then(|()| w.finish_crc32c())
            .ok_or(PreviewError::BufferTooSmall)
    }

    /// Decodes and validates one `"PC"` v1 chunk from `src` (fail-closed).
    ///
    /// # Errors
    ///
    /// [`PreviewError`].
    pub fn decode(src: &'a [u8]) -> Result<Self, PreviewError> {
        if src.len() < PREVIEW_CHUNK_HEADER_LEN + PREVIEW_CHUNK_CRC_LEN + 1 {
            return Err(PreviewError::Truncated);
        }
        if !has_magic(src, PREVIEW_CHUNK_MAGIC) {
            return Err(PreviewError::BadMagic);
        }
        if rd_u8(src, 2) != Some(PREVIEW_CHUNK_VERSION) {
            return Err(PreviewError::UnsupportedVersion);
        }
        let mut r = WireReader::new(src);
        let _ = r.array::<3>();
        let codec = PreviewCodec::from_u8(r.u8().ok_or(PreviewError::Truncated)?)?;
        let header = PreviewChunkHeader {
            node_id: r.u32().ok_or(PreviewError::Truncated)?,
            frame_seq: r.u32().ok_or(PreviewError::Truncated)?,
            timestamp_us: r.u64().ok_or(PreviewError::Truncated)?,
            codec,
            width: r.u16().ok_or(PreviewError::Truncated)?,
            height: r.u16().ok_or(PreviewError::Truncated)?,
            total_bytes: r.u16().ok_or(PreviewError::Truncated)?,
            chunk_offset: r.u16().ok_or(PreviewError::Truncated)?,
            chunk_len: r.u16().ok_or(PreviewError::Truncated)?,
            chunk_idx: r.u8().ok_or(PreviewError::Truncated)?,
            chunk_count: r.u8().ok_or(PreviewError::Truncated)?,
            frame_crc32c: r.u32().ok_or(PreviewError::Truncated)?,
        };
        header.validate()?;

        let expected = preview_chunk_wire_len(usize::from(header.chunk_len));
        if src.len() < expected {
            return Err(PreviewError::Truncated);
        }
        if src.len() > expected {
            return Err(PreviewError::TrailingBytes);
        }
        let body_end = expected - PREVIEW_CHUNK_CRC_LEN;
        if !verify_crc32c(src, body_end) {
            return Err(PreviewError::BadChunkCrc);
        }
        let payload = src
            .get(PREVIEW_CHUNK_HEADER_LEN..body_end)
            .ok_or(PreviewError::Truncated)?;
        Ok(Self { header, payload })
    }
}

/// Zero-alloc iterator slicing a whole preview frame into `<= 64` [`PreviewChunkFrame`] chunks.
#[derive(Clone, Copy, Debug)]
pub struct PreviewChunker<'a> {
    node_id: u32,
    frame_seq: u32,
    timestamp_us: u64,
    codec: PreviewCodec,
    width: u16,
    height: u16,
    frame_crc32c: u32,
    chunk_count: u8,
    max_chunk_bytes: usize,
    data: &'a [u8],
    next_idx: u8,
    next_offset: usize,
}

impl<'a> PreviewChunker<'a> {
    /// Creates a chunker for `data` using chunks of at most `max_chunk_bytes` (`1..=1024`).
    ///
    /// # Errors
    ///
    /// [`PreviewError::InvalidHeader`] or [`PreviewError::FrameTooLarge`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: u32,
        frame_seq: u32,
        timestamp_us: u64,
        codec: PreviewCodec,
        width: u16,
        height: u16,
        max_chunk_bytes: usize,
        data: &'a [u8],
    ) -> Result<Self, PreviewError> {
        if node_id == 0 || frame_seq == 0 || width == 0 || height == 0 || data.is_empty() {
            return Err(PreviewError::InvalidHeader);
        }
        if data.len() > usize::from(u16::MAX) {
            return Err(PreviewError::FrameTooLarge);
        }
        let Some(chunk_count) = compute_preview_chunk_count(data.len(), max_chunk_bytes) else {
            return Err(PreviewError::FrameTooLarge);
        };
        Ok(Self {
            node_id,
            frame_seq,
            timestamp_us,
            codec,
            width,
            height,
            frame_crc32c: crc32c(data),
            chunk_count,
            max_chunk_bytes,
            data,
            next_idx: 0,
            next_offset: 0,
        })
    }

    /// Total number of chunks this frame spans (`1..=64`).
    #[must_use]
    pub const fn chunk_count(&self) -> u8 {
        self.chunk_count
    }

    /// Precomputed Castagnoli CRC-32C of the entire frame.
    #[must_use]
    pub const fn frame_crc32c(&self) -> u32 {
        self.frame_crc32c
    }
}

impl<'a> Iterator for PreviewChunker<'a> {
    type Item = PreviewChunkFrame<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next_idx >= self.chunk_count {
            return None;
        }
        let rem = self.data.len() - self.next_offset;
        let len = if rem < self.max_chunk_bytes {
            rem
        } else {
            self.max_chunk_bytes
        };
        let payload = self.data.get(self.next_offset..self.next_offset + len)?;
        let chunk = PreviewChunkFrame {
            header: PreviewChunkHeader {
                node_id: self.node_id,
                frame_seq: self.frame_seq,
                timestamp_us: self.timestamp_us,
                codec: self.codec,
                width: self.width,
                height: self.height,
                total_bytes: self.data.len() as u16,
                chunk_offset: self.next_offset as u16,
                chunk_len: len as u16,
                chunk_idx: self.next_idx,
                chunk_count: self.chunk_count,
                frame_crc32c: self.frame_crc32c,
            },
            payload,
        };
        self.next_idx += 1;
        self.next_offset += len;
        Some(chunk)
    }
}

/// Completed, whole-frame CRC-32C verified preview image borrowed from [`PreviewReassembler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreviewFrame<'a> {
    /// Originating camera MCU `node_id`.
    pub node_id: u32,
    /// Monotonic frame sequence number.
    pub frame_seq: u32,
    /// Fleet-aligned capture timestamp in microseconds.
    pub timestamp_us: u64,
    /// Codec (`Btc4`, `JpegGray`, `JpegYcbcr420`, `R8`).
    pub codec: PreviewCodec,
    /// Image width in pixels.
    pub width: u16,
    /// Image height in pixels.
    pub height: u16,
    /// Whole-frame Castagnoli CRC-32C.
    pub frame_crc32c: u32,
    /// Exact reassembled image payload (`bytes.len() == total_bytes`).
    pub bytes: &'a [u8],
}

/// Cumulative counters kept by [`PreviewReassembler`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PreviewRxStats {
    /// Total valid `"PC"` v1 chunks accepted.
    pub chunks_ok: u32,
    /// Total complete frames verified (exact length + whole-frame CRC-32C) and yielded.
    pub frames_completed: u32,
    /// Partial frames cleanly dropped because a newer `frame_seq` arrived.
    pub stale_frames_dropped: u32,
    /// Outdated chunks ignored because their `frame_seq` was older than active/completed.
    pub stale_chunks_ignored: u32,
    /// Duplicate chunks ignored cleanly.
    pub dup_chunks: u32,
    /// Completed frames rejected due to whole-frame CRC-32C or total byte mismatch.
    pub bad_crc_frames: u32,
    /// Malformed or bad-chunk-CRC frames rejected fail-closed.
    pub malformed_chunks: u32,
    /// Frames rejected because `total_bytes > MAX_BYTES`.
    pub oversize_dropped: u32,
}

impl PreviewRxStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            chunks_ok: 0,
            frames_completed: 0,
            stale_frames_dropped: 0,
            stale_chunks_ignored: 0,
            dup_chunks: 0,
            bad_crc_frames: 0,
            malformed_chunks: 0,
            oversize_dropped: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActivePreview {
    node_id: u32,
    frame_seq: u32,
    timestamp_us: u64,
    codec: PreviewCodec,
    width: u16,
    height: u16,
    total_bytes: u16,
    chunk_count: u8,
    frame_crc32c: u32,
    rx_mask: u64,
    bytes_written: usize,
}

/// Zero-alloc `#![no_std]` preview reassembler using a `u64` received-chunk bitmask.
///
/// Drops incomplete stale frames immediately when a newer `frame_seq` arrives (zero head-of-line
/// blocking) and verifies exact `total_bytes` + whole-frame Castagnoli CRC-32C before yielding
/// the complete buffer.
#[derive(Clone, Debug)]
pub struct PreviewReassembler<const MAX_BYTES: usize> {
    buf: [u8; MAX_BYTES],
    active: Option<ActivePreview>,
    last_completed: Option<(u32, u32)>,
    stats: PreviewRxStats,
}

impl<const MAX_BYTES: usize> PreviewReassembler<MAX_BYTES> {
    /// Creates an empty reassembler with fixed `MAX_BYTES` staging buffer.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            buf: [0_u8; MAX_BYTES],
            active: None,
            last_completed: None,
            stats: PreviewRxStats::new(),
        }
    }

    /// Fixed maximum reassembled frame capacity in bytes (`MAX_BYTES`).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        MAX_BYTES
    }

    /// Cumulative reassembler statistics.
    #[must_use]
    pub const fn stats(&self) -> PreviewRxStats {
        self.stats
    }

    /// Resets any in-flight partial frame and completed sequence state (preserving stats).
    pub fn reset(&mut self) {
        self.active = None;
        self.last_completed = None;
    }

    /// Decodes a raw `"PC"` v1 chunk fail-closed and feeds it into the reassembler.
    ///
    /// # Errors
    ///
    /// [`PreviewError`].
    pub fn push_bytes(&mut self, bytes: &[u8]) -> Result<Option<PreviewFrame<'_>>, PreviewError> {
        let chunk = match PreviewChunkFrame::decode(bytes) {
            Ok(c) => c,
            Err(err) => {
                self.stats.malformed_chunks = self.stats.malformed_chunks.wrapping_add(1);
                return Err(err);
            }
        };
        self.push(chunk)
    }

    /// Feeds one validated [`PreviewChunkFrame`] into the reassembler, returning
    /// `Ok(Some(PreviewFrame))` when all chunks have arrived and passed whole-frame CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PreviewError::FrameTooLarge`], [`PreviewError::InvalidHeader`], or
    /// [`PreviewError::BadFrameCrc`].
    pub fn push(
        &mut self,
        chunk: PreviewChunkFrame<'_>,
    ) -> Result<Option<PreviewFrame<'_>>, PreviewError> {
        let h = chunk.header;
        if usize::from(h.total_bytes) > MAX_BYTES {
            self.stats.oversize_dropped = self.stats.oversize_dropped.wrapping_add(1);
            return Err(PreviewError::FrameTooLarge);
        }

        // Ignore chunks from frames already completed or older for the same source node.
        if let Some((done_node, done_seq)) = self.last_completed
            && done_node == h.node_id
            && !preview_seq_newer(h.frame_seq, done_seq)
        {
            self.stats.stale_chunks_ignored = self.stats.stale_chunks_ignored.wrapping_add(1);
            return Ok(None);
        }

        // Check active partial frame state: drop stale partial immediately on newer frame_seq!
        let start_new = match self.active {
            None => true,
            Some(act) if act.node_id != h.node_id => {
                self.stats.stale_frames_dropped = self.stats.stale_frames_dropped.wrapping_add(1);
                true
            }
            Some(act) if act.frame_seq == h.frame_seq => {
                // Header metadata must stay consistent across all chunks of the same frame.
                if act.codec != h.codec
                    || act.width != h.width
                    || act.height != h.height
                    || act.total_bytes != h.total_bytes
                    || act.chunk_count != h.chunk_count
                    || act.frame_crc32c != h.frame_crc32c
                {
                    self.stats.malformed_chunks = self.stats.malformed_chunks.wrapping_add(1);
                    return Err(PreviewError::InvalidHeader);
                }
                false
            }
            Some(act) if preview_seq_newer(h.frame_seq, act.frame_seq) => {
                self.stats.stale_frames_dropped = self.stats.stale_frames_dropped.wrapping_add(1);
                true
            }
            Some(_) => {
                self.stats.stale_chunks_ignored = self.stats.stale_chunks_ignored.wrapping_add(1);
                return Ok(None);
            }
        };

        if start_new {
            self.active = Some(ActivePreview {
                node_id: h.node_id,
                frame_seq: h.frame_seq,
                timestamp_us: h.timestamp_us,
                codec: h.codec,
                width: h.width,
                height: h.height,
                total_bytes: h.total_bytes,
                chunk_count: h.chunk_count,
                frame_crc32c: h.frame_crc32c,
                rx_mask: 0,
                bytes_written: 0,
            });
        }

        let Some(act) = self.active.as_mut() else {
            return Err(PreviewError::InvalidHeader);
        };
        let bit = 1_u64 << h.chunk_idx;
        if (act.rx_mask & bit) != 0 {
            self.stats.dup_chunks = self.stats.dup_chunks.wrapping_add(1);
            return Ok(None);
        }

        let start = usize::from(h.chunk_offset);
        let end = start.saturating_add(chunk.payload.len());
        let Some(dst) = self.buf.get_mut(start..end) else {
            return Err(PreviewError::FrameTooLarge);
        };
        dst.copy_from_slice(chunk.payload);
        act.rx_mask |= bit;
        act.bytes_written += chunk.payload.len();
        self.stats.chunks_ok = self.stats.chunks_ok.wrapping_add(1);

        if act.rx_mask != full_chunk_mask(act.chunk_count) {
            return Ok(None);
        }

        let completed = *act;
        self.active = None;
        let total = usize::from(completed.total_bytes);
        let Some(whole) = self.buf.get(..total) else {
            return Err(PreviewError::FrameTooLarge);
        };
        if completed.bytes_written != total || crc32c(whole) != completed.frame_crc32c {
            self.stats.bad_crc_frames = self.stats.bad_crc_frames.wrapping_add(1);
            return Err(PreviewError::BadFrameCrc);
        }

        self.last_completed = Some((completed.node_id, completed.frame_seq));
        self.stats.frames_completed = self.stats.frames_completed.wrapping_add(1);
        Ok(Some(PreviewFrame {
            node_id: completed.node_id,
            frame_seq: completed.frame_seq,
            timestamp_us: completed.timestamp_us,
            codec: completed.codec,
            width: completed.width,
            height: completed.height,
            frame_crc32c: completed.frame_crc32c,
            bytes: whole,
        }))
    }
}

impl<const MAX_BYTES: usize> Default for PreviewReassembler<MAX_BYTES> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_chunker_and_reassembler_round_trip_jpeg_and_btc4_and_drop_stale_on_loss() {
        let mut rx = PreviewReassembler::<16_384>::new();
        let mut wire = [0_u8; PREVIEW_CHUNK_MAX_WIRE_LEN];

        // 1) 12 KiB BTC4 frame (12 x 1024 B chunks) reassembled out-of-order + duplicate chunk!
        let mut btc4 = [0_u8; 12_288];
        for (i, b) in btc4.iter_mut().enumerate() {
            *b = ((i * 73 + 19) & 0xFF) as u8;
        }
        let chunks: [PreviewChunkFrame<'_>; 12] = {
            let mut it =
                PreviewChunker::new(101, 1, 100_000, PreviewCodec::Btc4, 320, 240, 1_024, &btc4)
                    .unwrap();
            assert_eq!(it.chunk_count(), 12);
            core::array::from_fn(|_| it.next().unwrap())
        };
        // Feed chunks in reverse order with a duplicate of chunk 5!
        for idx in (1..12).rev() {
            let n = chunks[idx].encode(&mut wire).unwrap();
            assert!(rx.push_bytes(&wire[..n]).unwrap().is_none());
        }
        let dup_n = chunks[5].encode(&mut wire).unwrap();
        assert!(rx.push_bytes(&wire[..dup_n]).unwrap().is_none());
        assert_eq!(rx.stats().dup_chunks, 1);

        let n0 = chunks[0].encode(&mut wire).unwrap();
        let done = rx.push_bytes(&wire[..n0]).unwrap().expect("frame 1 done");
        assert_eq!(done.codec, PreviewCodec::Btc4);
        assert_eq!(done.frame_seq, 1);
        assert_eq!(done.bytes, &btc4[..]);

        // 2) Simulated chunk loss on frame 2 (drop chunk 2 of 4 KiB JPEG), then frame 3 arrives:
        // stale partial frame 2 must drop cleanly and frame 3 completes immediately!
        let jpeg2 = [0xAB_u8; 4_096];
        let jpeg3 = [0xCD_u8; 4_096];
        for c in PreviewChunker::new(
            101,
            2,
            133_333,
            PreviewCodec::JpegGray,
            320,
            240,
            1_024,
            &jpeg2,
        )
        .unwrap()
        {
            if c.header.chunk_idx == 2 {
                continue; // Drop chunk 2!
            }
            let n = c.encode(&mut wire).unwrap();
            assert!(rx.push_bytes(&wire[..n]).unwrap().is_none());
        }
        let mut got_f3 = false;
        for c in PreviewChunker::new(
            101,
            3,
            166_666,
            PreviewCodec::JpegGray,
            320,
            240,
            1_024,
            &jpeg3,
        )
        .unwrap()
        {
            let n = c.encode(&mut wire).unwrap();
            if let Some(done3) = rx.push_bytes(&wire[..n]).unwrap() {
                assert_eq!(done3.frame_seq, 3);
                assert_eq!(done3.bytes, &jpeg3[..]);
                got_f3 = true;
            }
        }
        assert!(got_f3);
        assert_eq!(rx.stats().stale_frames_dropped, 1);
        assert_eq!(rx.stats().frames_completed, 2);

        // 3) Tampered chunk CRC rejected fail-closed.
        let mut c4 = PreviewChunker::new(101, 4, 200_000, PreviewCodec::R8, 16, 16, 256, &[7; 256])
            .unwrap()
            .next()
            .unwrap();
        let n4 = c4.encode(&mut wire).unwrap();
        wire[40] ^= 0x10;
        assert_eq!(rx.push_bytes(&wire[..n4]), Err(PreviewError::BadChunkCrc));
        assert_eq!(rx.stats().malformed_chunks, 1);

        // 4) Corrupted whole-frame CRC (with valid chunk CRC!) rejected fail-closed!
        c4.header.frame_crc32c ^= 0xFFFF;
        let n4_bad = c4.encode(&mut wire).unwrap();
        assert_eq!(
            rx.push_bytes(&wire[..n4_bad]),
            Err(PreviewError::BadFrameCrc)
        );
        assert_eq!(rx.stats().bad_crc_frames, 1);
    }
}
