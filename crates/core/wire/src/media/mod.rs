//! Zero-alloc `#![no_std]` chunked media frame framing, segmentation, and reassembly.
//!
//! Splits variable-size binary frames (for example compressed keyframes and delta frames) across
//! bounded topic-sample chunks, then reassembles them in a fixed `[u8; CAP]` buffer with
//! latest-frame drop-stale semantics and automatic keyframe resync after any gap.
//!
//! Wire layouts (little-endian, fixed header sizes, fail-closed):
//! ```text
//! MediaFrameHeader (32 bytes, carried at the start of chunk 0):
//!   [0..2]   magic       = *b"OM"
//!   [2]      version     = 1
//!   [3]      flags       = bit 0: KEYFRAME, bit 1: DELTA (mutually exclusive; bits 2..7 = 0)
//!   [4..8]   frame_id    = u32 LE
//!   [8..12]  keyframe_id = u32 LE
//!   [12..14] width       = u16 LE
//!   [14..16] height      = u16 LE
//!   [16..20] fourcc      = [u8; 4]
//!   [20..28] ts_us       = u64 LE
//!   [28..32] payload_len = u32 LE
//!
//! MediaChunkHeader (16 bytes, prefix of every chunk):
//!   [0..2]   magic       = *b"OC"
//!   [2]      version     = 1
//!   [3]      flags       = frame flags (allows skipping deltas without parsing chunk 0)
//!   [4..8]   frame_id    = u32 LE
//!   [8..10]  chunk_idx   = u16 LE (0..chunk_count)
//!   [10..12] chunk_count = u16 LE (>= 1)
//!   [12..16] offset      = u32 LE (byte offset into payload; 0 for chunk 0)
//! ```
//!
//! Chunk 0 carries `[MediaChunkHeader (16 B)][MediaFrameHeader (32 B)][payload slice]`.
//! Subsequent chunks (`chunk_idx > 0`) carry `[MediaChunkHeader (16 B)][payload slice]`.

/// Magic bytes starting every [`MediaFrameHeader`]: `"OM"`.
pub const MEDIA_MAGIC: [u8; 2] = *b"OM";

/// Magic bytes starting every encoded chunk: `"OC"`.
pub const MEDIA_CHUNK_MAGIC: [u8; 2] = *b"OC";

/// Current chunked media format version.
pub const MEDIA_VERSION: u8 = 1;

/// Frame flag: independent keyframe (resets delta dependency chain).
pub const MEDIA_FLAG_KEYFRAME: u8 = 0x01;

/// Frame flag: delta frame depending on `keyframe_id` and the preceding frame chain.
pub const MEDIA_FLAG_DELTA: u8 = 0x02;

/// Mask of all defined frame flag bits.
const MEDIA_FLAGS_MASK: u8 = MEDIA_FLAG_KEYFRAME | MEDIA_FLAG_DELTA;

/// Fixed byte length of [`MediaFrameHeader`].
pub const MEDIA_HEADER_LEN: usize = 32;

/// Fixed byte length of a chunk prefix header.
pub const MEDIA_CHUNK_HEADER_LEN: usize = 16;

/// Smallest valid `max_chunk_bytes` (chunk header + frame header + at least 1 payload byte).
pub const MEDIA_MIN_CHUNK_BYTES: usize = MEDIA_CHUNK_HEADER_LEN + MEDIA_HEADER_LEN + 1;

/// Compact fixed-size metadata header for one media frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MediaFrameHeader {
    /// Monotonically wrapping frame sequence number.
    pub frame_id: u32,
    /// `frame_id` of the keyframe this frame is (if keyframe) or depends on (if delta).
    pub keyframe_id: u32,
    /// Frame width in caller-defined units (typically pixels).
    pub width: u16,
    /// Frame height in caller-defined units (typically pixels).
    pub height: u16,
    /// Opaque 4-byte format code (FourCC), unread by Orion.
    pub fourcc: [u8; 4],
    /// Bit flags: [`MEDIA_FLAG_KEYFRAME`] or [`MEDIA_FLAG_DELTA`].
    pub flags: u8,
    /// Frame timestamp in microseconds on the agreed clock (for example host monotonic time).
    pub ts_us: u64,
    /// Total byte length of the frame payload across all chunks.
    pub payload_len: u32,
}

impl MediaFrameHeader {
    /// Builds a keyframe header (`keyframe_id = frame_id`, `flags = MEDIA_FLAG_KEYFRAME`).
    #[must_use]
    pub const fn keyframe(
        frame_id: u32,
        width: u16,
        height: u16,
        fourcc: [u8; 4],
        ts_us: u64,
        payload_len: u32,
    ) -> Self {
        Self {
            frame_id,
            keyframe_id: frame_id,
            width,
            height,
            fourcc,
            flags: MEDIA_FLAG_KEYFRAME,
            ts_us,
            payload_len,
        }
    }

    /// Builds a delta frame header (`flags = MEDIA_FLAG_DELTA`).
    #[must_use]
    pub const fn delta(
        frame_id: u32,
        keyframe_id: u32,
        width: u16,
        height: u16,
        fourcc: [u8; 4],
        ts_us: u64,
        payload_len: u32,
    ) -> Self {
        Self {
            frame_id,
            keyframe_id,
            width,
            height,
            fourcc,
            flags: MEDIA_FLAG_DELTA,
            ts_us,
            payload_len,
        }
    }

    /// Whether [`MEDIA_FLAG_KEYFRAME`] is set.
    #[must_use]
    pub const fn is_keyframe(&self) -> bool {
        (self.flags & MEDIA_FLAG_KEYFRAME) != 0
    }

    /// Whether [`MEDIA_FLAG_DELTA`] is set.
    #[must_use]
    pub const fn is_delta(&self) -> bool {
        (self.flags & MEDIA_FLAG_DELTA) != 0
    }

    /// Checks header flag invariants (`KEYFRAME` and `DELTA` are mutually exclusive; reserved bits
    /// are zero; keyframes reference themselves).
    ///
    /// # Errors
    ///
    /// [`MediaError::Malformed`] if any invariant is violated.
    pub const fn validate(&self) -> Result<(), MediaError> {
        if !valid_flags(self.flags) {
            return Err(MediaError::Malformed);
        }
        if self.is_keyframe() && self.keyframe_id != self.frame_id {
            return Err(MediaError::Malformed);
        }
        Ok(())
    }

    /// Encodes the 32-byte little-endian header into `out`, returning [`MEDIA_HEADER_LEN`].
    ///
    /// Returns `None` if `out.len() < MEDIA_HEADER_LEN` or [`Self::validate`] fails.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if self.validate().is_err() {
            return None;
        }
        let dst = out.get_mut(..MEDIA_HEADER_LEN)?;
        dst[0] = MEDIA_MAGIC[0];
        dst[1] = MEDIA_MAGIC[1];
        dst[2] = MEDIA_VERSION;
        dst[3] = self.flags;
        write_u32_le(dst, 4, self.frame_id)?;
        write_u32_le(dst, 8, self.keyframe_id)?;
        write_u16_le(dst, 12, self.width)?;
        write_u16_le(dst, 14, self.height)?;
        dst[16] = self.fourcc[0];
        dst[17] = self.fourcc[1];
        dst[18] = self.fourcc[2];
        dst[19] = self.fourcc[3];
        write_u64_le(dst, 20, self.ts_us)?;
        write_u32_le(dst, 28, self.payload_len)?;
        Some(MEDIA_HEADER_LEN)
    }

    /// Decodes a 32-byte little-endian header from the start of `input`.
    ///
    /// # Errors
    ///
    /// [`MediaError::Malformed`] if magic, version, flags, or length are invalid.
    pub fn decode(input: &[u8]) -> Result<Self, MediaError> {
        let src = input.get(..MEDIA_HEADER_LEN).ok_or(MediaError::Malformed)?;
        if src[0] != MEDIA_MAGIC[0] || src[1] != MEDIA_MAGIC[1] || src[2] != MEDIA_VERSION {
            return Err(MediaError::Malformed);
        }
        let flags = src[3];
        let header = Self {
            frame_id: read_u32_le(src, 4).ok_or(MediaError::Malformed)?,
            keyframe_id: read_u32_le(src, 8).ok_or(MediaError::Malformed)?,
            width: read_u16_le(src, 12).ok_or(MediaError::Malformed)?,
            height: read_u16_le(src, 14).ok_or(MediaError::Malformed)?,
            fourcc: [src[16], src[17], src[18], src[19]],
            flags,
            ts_us: read_u64_le(src, 20).ok_or(MediaError::Malformed)?,
            payload_len: read_u32_le(src, 28).ok_or(MediaError::Malformed)?,
        };
        header.validate()?;
        Ok(header)
    }
}

/// Why media frame segmentation or chunk decoding failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaError {
    /// Output slice cannot hold the encoded chunk.
    BufferTooSmall,
    /// Frame exceeds the buffer capacity or the 16-bit chunk count limit.
    TooLarge,
    /// `max_chunk_bytes` is smaller than [`MEDIA_MIN_CHUNK_BYTES`].
    InvalidChunkSize,
    /// Provided payload slice length differs from `header.payload_len`.
    PayloadLenMismatch,
    /// Invalid magic, version, flags, header invariants, or truncated chunk bytes.
    Malformed,
}

/// Zero-copy view of one decoded chunk borrowing straight from the receive buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaChunkView<'a> {
    /// Frame sequence number this chunk belongs to.
    pub frame_id: u32,
    /// Zero-based index of this chunk (`0..chunk_count`).
    pub chunk_idx: u16,
    /// Total number of chunks in this frame (`>= 1`).
    pub chunk_count: u16,
    /// Byte offset of `data` inside the frame's payload.
    pub offset: u32,
    /// Frame flags mirrored from [`MediaFrameHeader::flags`].
    pub flags: u8,
    /// Present (`Some`) iff `chunk_idx == 0`.
    pub frame_header: Option<MediaFrameHeader>,
    /// Payload slice carried by this chunk.
    pub data: &'a [u8],
}

impl MediaChunkView<'_> {
    /// Whether this chunk belongs to a keyframe.
    #[must_use]
    pub const fn is_keyframe(&self) -> bool {
        (self.flags & MEDIA_FLAG_KEYFRAME) != 0
    }

    /// Whether this chunk belongs to a delta frame.
    #[must_use]
    pub const fn is_delta(&self) -> bool {
        (self.flags & MEDIA_FLAG_DELTA) != 0
    }
}

/// Whether `candidate` is strictly newer than `reference` in wrapping 32-bit sequence space.
#[must_use]
#[inline]
pub const fn frame_id_newer(candidate: u32, reference: u32) -> bool {
    (candidate.wrapping_sub(reference) as i32) > 0
}

#[inline]
const fn valid_flags(flags: u8) -> bool {
    (flags & !MEDIA_FLAGS_MASK) == 0 && (flags & MEDIA_FLAGS_MASK) != MEDIA_FLAGS_MASK
}

#[inline]
fn write_u16_le(dst: &mut [u8], at: usize, value: u16) -> Option<()> {
    let [b0, b1] = value.to_le_bytes();
    let slot = dst.get_mut(at..at + 2)?;
    slot[0] = b0;
    slot[1] = b1;
    Some(())
}

#[inline]
fn write_u32_le(dst: &mut [u8], at: usize, value: u32) -> Option<()> {
    let [b0, b1, b2, b3] = value.to_le_bytes();
    let slot = dst.get_mut(at..at + 4)?;
    slot[0] = b0;
    slot[1] = b1;
    slot[2] = b2;
    slot[3] = b3;
    Some(())
}

#[inline]
fn write_u64_le(dst: &mut [u8], at: usize, value: u64) -> Option<()> {
    let bytes = value.to_le_bytes();
    let slot = dst.get_mut(at..at + 8)?;
    for (to, from) in slot.iter_mut().zip(bytes) {
        *to = from;
    }
    Some(())
}

#[inline]
fn read_u16_le(src: &[u8], at: usize) -> Option<u16> {
    let s = src.get(at..at + 2)?;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn read_u32_le(src: &[u8], at: usize) -> Option<u32> {
    let s = src.get(at..at + 4)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_u64_le(src: &[u8], at: usize) -> Option<u64> {
    let s = src.get(at..at + 8)?;
    Some(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

#[inline]
fn copy_bytes(dst: &mut [u8], src: &[u8]) {
    // Same length by construction; zip avoids slice_len_mismatch panic formatting on RV32.
    for (to, from) in dst.iter_mut().zip(src) {
        *to = *from;
    }
}

/// Computes the exact chunk count required for `payload_len` bytes under `max_chunk_bytes`.
///
/// Uses pure 32-bit/pointer-width arithmetic (zero 64-bit division on 32-bit MCUs).
///
/// # Errors
///
/// [`MediaError::InvalidChunkSize`] if `max_chunk_bytes < MEDIA_MIN_CHUNK_BYTES`, or
/// [`MediaError::TooLarge`] if more than `u16::MAX` chunks would be needed.
pub const fn compute_chunk_count(
    payload_len: usize,
    max_chunk_bytes: usize,
) -> Result<u16, MediaError> {
    if max_chunk_bytes < MEDIA_MIN_CHUNK_BYTES {
        return Err(MediaError::InvalidChunkSize);
    }
    let first_cap = max_chunk_bytes - MEDIA_CHUNK_HEADER_LEN - MEDIA_HEADER_LEN;
    if payload_len <= first_cap {
        return Ok(1);
    }
    let cont_cap = max_chunk_bytes - MEDIA_CHUNK_HEADER_LEN;
    let rem = payload_len - first_cap;
    let extra = (rem - 1) / cont_cap + 1;
    let total = match 1_usize.checked_add(extra) {
        Some(n) => n,
        None => return Err(MediaError::TooLarge),
    };
    if total > u16::MAX as usize {
        return Err(MediaError::TooLarge);
    }
    Ok(total as u16)
}

/// Computes the payload slice length and encoded chunk byte length for chunk `chunk_idx`.
#[must_use]
pub const fn chunk_slice_and_wire_len(
    payload_len: usize,
    offset: usize,
    chunk_idx: u16,
    max_chunk_bytes: usize,
) -> (usize, usize) {
    let rem = payload_len.saturating_sub(offset);
    let prefix = if chunk_idx == 0 {
        MEDIA_CHUNK_HEADER_LEN + MEDIA_HEADER_LEN
    } else {
        MEDIA_CHUNK_HEADER_LEN
    };
    let cap = max_chunk_bytes.saturating_sub(prefix);
    let take = if rem < cap { rem } else { cap };
    (take, prefix + take)
}

/// Encodes one chunk directly into `out`, returning the encoded byte length or `None` if `out`
/// is too small or the inputs are inconsistent.
pub fn encode_chunk_into(
    header: &MediaFrameHeader,
    payload: &[u8],
    chunk_idx: u16,
    chunk_count: u16,
    offset: usize,
    slice_len: usize,
    out: &mut [u8],
) -> Option<usize> {
    let offset_u32 = u32::try_from(offset).ok()?;
    let end = offset.checked_add(slice_len)?;
    let slice = payload.get(offset..end)?;
    let prefix = if chunk_idx == 0 {
        MEDIA_CHUNK_HEADER_LEN + MEDIA_HEADER_LEN
    } else {
        MEDIA_CHUNK_HEADER_LEN
    };
    let total = prefix.checked_add(slice_len)?;
    if out.len() < total {
        return None;
    }
    let hdr = out.get_mut(..MEDIA_CHUNK_HEADER_LEN)?;
    hdr[0] = MEDIA_CHUNK_MAGIC[0];
    hdr[1] = MEDIA_CHUNK_MAGIC[1];
    hdr[2] = MEDIA_VERSION;
    hdr[3] = header.flags;
    write_u32_le(hdr, 4, header.frame_id)?;
    write_u16_le(hdr, 8, chunk_idx)?;
    write_u16_le(hdr, 10, chunk_count)?;
    write_u32_le(hdr, 12, offset_u32)?;
    if chunk_idx == 0 {
        header.encode(out.get_mut(MEDIA_CHUNK_HEADER_LEN..prefix)?)?;
    }
    copy_bytes(out.get_mut(prefix..total)?, slice);
    Some(total)
}

/// Decodes and validates one chunk zero-copy from `bytes`.
///
/// # Errors
///
/// [`MediaError::Malformed`] if magic, version, flags, chunk indices, or embedded frame header
/// fail validation.
pub fn decode_chunk(bytes: &[u8]) -> Result<MediaChunkView<'_>, MediaError> {
    let hdr = bytes
        .get(..MEDIA_CHUNK_HEADER_LEN)
        .ok_or(MediaError::Malformed)?;
    if hdr[0] != MEDIA_CHUNK_MAGIC[0] || hdr[1] != MEDIA_CHUNK_MAGIC[1] || hdr[2] != MEDIA_VERSION {
        return Err(MediaError::Malformed);
    }
    let flags = hdr[3];
    if !valid_flags(flags) {
        return Err(MediaError::Malformed);
    }
    let frame_id = read_u32_le(hdr, 4).ok_or(MediaError::Malformed)?;
    let chunk_idx = read_u16_le(hdr, 8).ok_or(MediaError::Malformed)?;
    let chunk_count = read_u16_le(hdr, 10).ok_or(MediaError::Malformed)?;
    let offset = read_u32_le(hdr, 12).ok_or(MediaError::Malformed)?;
    if chunk_count == 0 || chunk_idx >= chunk_count {
        return Err(MediaError::Malformed);
    }
    let rest = bytes
        .get(MEDIA_CHUNK_HEADER_LEN..)
        .ok_or(MediaError::Malformed)?;
    if chunk_idx == 0 {
        if offset != 0 {
            return Err(MediaError::Malformed);
        }
        let frame_header = MediaFrameHeader::decode(rest)?;
        if frame_header.frame_id != frame_id || frame_header.flags != flags {
            return Err(MediaError::Malformed);
        }
        let data = rest.get(MEDIA_HEADER_LEN..).ok_or(MediaError::Malformed)?;
        let declared = frame_header.payload_len as usize;
        if data.len() > declared || (chunk_count == 1 && data.len() != declared) {
            return Err(MediaError::Malformed);
        }
        Ok(MediaChunkView {
            frame_id,
            chunk_idx,
            chunk_count,
            offset,
            flags,
            frame_header: Some(frame_header),
            data,
        })
    } else {
        Ok(MediaChunkView {
            frame_id,
            chunk_idx,
            chunk_count,
            offset,
            flags,
            frame_header: None,
            data: rest,
        })
    }
}

/// Zero-alloc chunker over a borrowed frame payload.
#[derive(Clone, Copy, Debug)]
pub struct MediaSegmenter<'a> {
    header: MediaFrameHeader,
    payload: &'a [u8],
    max_chunk_bytes: usize,
    chunk_count: u16,
    next_idx: u16,
    offset: usize,
}

impl<'a> MediaSegmenter<'a> {
    /// Creates a segmenter splitting `payload` into chunks of at most `max_chunk_bytes`.
    ///
    /// # Errors
    ///
    /// [`MediaError`] if `header` is invalid, `payload.len() != header.payload_len`,
    /// `max_chunk_bytes < MEDIA_MIN_CHUNK_BYTES`, or the frame requires more than `u16::MAX`
    /// chunks.
    pub fn new(
        header: MediaFrameHeader,
        payload: &'a [u8],
        max_chunk_bytes: usize,
    ) -> Result<Self, MediaError> {
        header.validate()?;
        if payload.len() != header.payload_len as usize {
            return Err(MediaError::PayloadLenMismatch);
        }
        let chunk_count = compute_chunk_count(payload.len(), max_chunk_bytes)?;
        Ok(Self {
            header,
            payload,
            max_chunk_bytes,
            chunk_count,
            next_idx: 0,
            offset: 0,
        })
    }

    /// The frame header being segmented.
    #[must_use]
    pub const fn header(&self) -> MediaFrameHeader {
        self.header
    }

    /// Total number of chunks in this frame.
    #[must_use]
    pub const fn chunk_count(&self) -> u16 {
        self.chunk_count
    }

    /// Index of the next chunk to emit.
    #[must_use]
    pub const fn next_index(&self) -> u16 {
        self.next_idx
    }

    /// Number of chunks remaining.
    #[must_use]
    pub const fn remaining(&self) -> u16 {
        self.chunk_count.saturating_sub(self.next_idx)
    }

    /// Whether all chunks have been emitted.
    #[must_use]
    pub const fn is_done(&self) -> bool {
        self.next_idx >= self.chunk_count
    }

    /// Whether the next chunk to emit is chunk 0 of a keyframe.
    #[must_use]
    pub const fn is_next_keyframe_start(&self) -> bool {
        self.next_idx == 0 && self.header.is_keyframe()
    }

    /// Exact encoded byte length of the next chunk, or `None` once done.
    #[must_use]
    pub const fn next_chunk_len(&self) -> Option<usize> {
        if self.next_idx >= self.chunk_count {
            return None;
        }
        let (_, wire_len) = chunk_slice_and_wire_len(
            self.payload.len(),
            self.offset,
            self.next_idx,
            self.max_chunk_bytes,
        );
        Some(wire_len)
    }

    /// Writes the next chunk straight into `out` and advances on success.
    ///
    /// Returns `None` if all chunks are already emitted or `out` is smaller than
    /// [`Self::next_chunk_len`] (without advancing).
    pub fn write_next_into(&mut self, out: &mut [u8]) -> Option<usize> {
        if self.next_idx >= self.chunk_count {
            return None;
        }
        let (take, _) = chunk_slice_and_wire_len(
            self.payload.len(),
            self.offset,
            self.next_idx,
            self.max_chunk_bytes,
        );
        let written = encode_chunk_into(
            &self.header,
            self.payload,
            self.next_idx,
            self.chunk_count,
            self.offset,
            take,
            out,
        )?;
        self.next_idx += 1;
        self.offset += take;
        Some(written)
    }
}

mod reassemble;

pub use reassemble::{MediaDropReason, MediaReassembler, MediaRxEvent, MediaRxStats};
