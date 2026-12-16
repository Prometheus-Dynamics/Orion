//! Message frames: `[version u8][kind u8][seq u16 LE][payload][crc32c u32 LE]`.
//!
//! The CRC covers `version..payload`. Frames are encoded into caller-provided buffers and decoded
//! into borrowed [`FrameView`]s; nothing here allocates.

use core::fmt;

use crate::crc::{Crc32c, crc32c};

/// Version of the wire format carried in every frame header. Additions use revisions instead, so
/// a change here is reserved for a framing change.
pub const PROTOCOL_VERSION: u8 = 1;

/// The wire revision this build speaks, announced in `Hello` and `Welcome`. Both sides must speak
/// the same one: a comm core turns a `Hello` of another revision away with
/// `Reject { RevisionMismatch }`, and a client turns away a `Welcome` of another. It goes up only for
/// a change an older side would misread; an addition it can ignore or refuse leaves it alone.
pub const INTERFACE_REVISION: u16 = 1;

/// The additive level this build speaks, announced after the revision in `Hello` and `Welcome`; a
/// side that says none is at 0. It goes up by one for every addition whose meaning an older side
/// would change by ignoring it, and a client asks for such a thing only of a node at its level or
/// above. Additions an older side may safely ignore need no level. See `docs/wire.md`.
pub const INTERFACE_LEVEL: u16 = 13;

/// How many bytes may wait to be sent to one session unless the comm core's settings say
/// otherwise (`comm.outbox_bytes`). A frame that must be sent and doesn't fit ends the session,
/// so whatever keeps frames on their way to a session unanswered keeps them well under this.
pub const OUTBOX_BYTES: u32 = 256 * 1024;

/// Header length: version, kind, and the little-endian sequence number.
pub const HEADER_LEN: usize = 4;

/// Trailer length: the little-endian CRC-32C.
pub const CRC_LEN: usize = 4;

/// Bytes a frame adds around its payload. This is also the minimum frame length.
pub const FRAME_OVERHEAD: usize = HEADER_LEN + CRC_LEN;

/// Encoded frame length for a payload of `payload_len` bytes (saturating).
#[must_use]
pub const fn frame_len(payload_len: usize) -> usize {
    payload_len.saturating_add(FRAME_OVERHEAD)
}

/// The fixed frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FrameHeader {
    /// Wire-format version, normally [`PROTOCOL_VERSION`].
    pub version: u8,
    /// Message kind. Unknown kinds are ignored by receivers.
    pub kind: u8,
    /// Sender sequence number.
    pub seq: u16,
}

impl FrameHeader {
    /// Header for the current [`PROTOCOL_VERSION`].
    #[must_use]
    pub const fn new(kind: u8, seq: u16) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            kind,
            seq,
        }
    }

    /// Wire representation.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; HEADER_LEN] {
        let seq = self.seq.to_le_bytes();
        [self.version, self.kind, seq[0], seq[1]]
    }

    /// Parses the wire representation.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; HEADER_LEN]) -> Self {
        Self {
            version: bytes[0],
            kind: bytes[1],
            seq: u16::from_le_bytes([bytes[2], bytes[3]]),
        }
    }

    /// Whether this header carries the version this crate speaks.
    #[must_use]
    pub const fn is_current_version(&self) -> bool {
        self.version == PROTOCOL_VERSION
    }
}

/// A validated frame borrowed from a receive buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameView<'a> {
    header: FrameHeader,
    payload: &'a [u8],
}

impl<'a> FrameView<'a> {
    /// The decoded header.
    #[must_use]
    pub const fn header(&self) -> FrameHeader {
        self.header
    }

    /// Wire-format version. Not checked by [`decode`]; see [`FrameHeader::is_current_version`].
    #[must_use]
    pub const fn version(&self) -> u8 {
        self.header.version
    }

    /// Message kind.
    #[must_use]
    pub const fn kind(&self) -> u8 {
        self.header.kind
    }

    /// Sender sequence number.
    #[must_use]
    pub const fn seq(&self) -> u16 {
        self.header.seq
    }

    /// Message body.
    #[must_use]
    pub const fn payload(&self) -> &'a [u8] {
        self.payload
    }
}

/// Frame encode/decode failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FrameError {
    /// The output buffer cannot hold the encoded frame.
    BufferTooSmall {
        /// Bytes required.
        needed: usize,
        /// Bytes available.
        available: usize,
    },
    /// Fewer than [`FRAME_OVERHEAD`] bytes, so there is no header and CRC.
    TooShort {
        /// Length received.
        len: usize,
    },
    /// The trailer does not match the CRC-32C of the frame body.
    CrcMismatch {
        /// CRC carried in the frame.
        received: u32,
        /// CRC computed over the received bytes.
        computed: u32,
    },
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BufferTooSmall { needed, available } => {
                write!(
                    f,
                    "frame buffer too small: need {needed} bytes, have {available}"
                )
            }
            Self::TooShort { len } => write!(f, "frame too short: {len} bytes"),
            Self::CrcMismatch { received, computed } => write!(
                f,
                "frame crc mismatch: received {received:#010x}, computed {computed:#010x}"
            ),
        }
    }
}

impl core::error::Error for FrameError {}

/// Encodes a frame for `header` and `payload` into `out`, returning the frame length.
///
/// # Errors
///
/// [`FrameError::BufferTooSmall`] if `out` is shorter than [`frame_len`]`(payload.len())`.
pub fn encode(header: FrameHeader, payload: &[u8], out: &mut [u8]) -> Result<usize, FrameError> {
    let len = frame_len(payload.len());
    let available = out.len();
    let body =
        out.get_mut(HEADER_LEN..len.saturating_sub(CRC_LEN))
            .ok_or(FrameError::BufferTooSmall {
                needed: len,
                available,
            })?;
    copy_prefix(body, payload);
    encode_in_place(header, payload.len(), out)
}

/// Finishes a frame whose payload the caller already wrote into
/// [`payload_area`]`(buf)[..payload_len]`: writes the header and CRC trailer and returns the frame
/// length. This lets a serializer write straight into the transmit buffer.
///
/// # Errors
///
/// [`FrameError::BufferTooSmall`] if `buf` cannot hold a frame with `payload_len` payload bytes.
pub fn encode_in_place(
    header: FrameHeader,
    payload_len: usize,
    buf: &mut [u8],
) -> Result<usize, FrameError> {
    let len = frame_len(payload_len);
    let available = buf.len();
    let too_small = FrameError::BufferTooSmall {
        needed: len,
        available,
    };
    if payload_len > usize::MAX - FRAME_OVERHEAD {
        return Err(too_small);
    }
    // Checked splits and prefix copies only: no panic path (and so no formatting code) is linked.
    let (body, trailer) = buf
        .get_mut(..len)
        .and_then(|frame| frame.split_at_mut_checked(HEADER_LEN + payload_len))
        .ok_or(too_small)?;
    copy_prefix(body, &header.to_bytes());
    copy_prefix(trailer, &crc32c(body).to_le_bytes());
    Ok(len)
}

/// Computes the CRC-32C trailer for a frame with `header` and `payload` without requiring them
/// to be contiguous in memory.
#[must_use]
pub fn crc32c_frame(header: FrameHeader, payload: &[u8]) -> u32 {
    let mut crc = Crc32c::new();
    crc.update(&header.to_bytes());
    crc.update(payload);
    crc.finish()
}

/// Computes the CRC-32C trailer for a frame whose payload is split across `prefix` and `tail`
/// without requiring them to be contiguous in memory.
#[must_use]
pub fn crc32c_frame_parts(header: FrameHeader, prefix: &[u8], tail: &[u8]) -> u32 {
    let mut crc = Crc32c::new();
    crc.update(&header.to_bytes());
    crc.update(prefix);
    crc.update(tail);
    crc.finish()
}

/// Precomputed payload CRC-32C state for zero-rehash multi-subscriber fan-out.
///
/// Computing a [`BodyCrc`] once over a large payload (e.g., a 64 KiB camera frame) lets a broker
/// derive each subscriber's per-sequence frame trailer via [`crc32c_frame_with_body_crc`] in
/// O(log N) GF(2) shifts (~15 ns) instead of rehashing the payload for every subscriber.
#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyCrc {
    raw: u32,
    len: usize,
}

#[cfg(feature = "std")]
impl BodyCrc {
    /// Length in bytes of the payload covered by this checksum.
    #[must_use]
    pub const fn len(self) -> usize {
        self.len
    }

    /// Whether the covered payload is empty.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.len == 0
    }
}

/// Precomputes the [`BodyCrc`] of `payload` for reuse across multiple frame headers.
#[cfg(feature = "std")]
#[must_use]
pub fn body_crc(payload: &[u8]) -> BodyCrc {
    BodyCrc {
        raw: crate::crc::update_raw(0, payload),
        len: payload.len(),
    }
}

/// Precomputes the [`BodyCrc`] of a payload split across `prefix` and `tail`.
#[cfg(feature = "std")]
#[must_use]
pub fn body_crc_parts(prefix: &[u8], tail: &[u8]) -> BodyCrc {
    let raw = crate::crc::update_raw(crate::crc::update_raw(0, prefix), tail);
    BodyCrc {
        raw,
        len: prefix.len().saturating_add(tail.len()),
    }
}

/// Derives the CRC-32C trailer for `header` followed by the payload described by `body`, in
/// O(log `body.len()`) time without rereading the payload bytes.
#[cfg(feature = "std")]
#[must_use]
pub fn crc32c_frame_with_body_crc(header: FrameHeader, body: BodyCrc) -> u32 {
    crate::crc::combine_header_and_body(&header.to_bytes(), body.raw, body.len)
}

/// Copies `src` into the start of `dst`, up to the shorter length. On `std` builds this uses
/// `copy_from_slice` so `opt-level = "z"` still lowers to `memcpy`; on `no_std` firmware it
/// avoids length-assertion formatting paths.
pub(crate) fn copy_prefix(dst: &mut [u8], src: &[u8]) {
    #[cfg(feature = "std")]
    {
        let n = dst.len().min(src.len());
        if let (Some(d), Some(s)) = (dst.get_mut(..n), src.get(..n)) {
            d.copy_from_slice(s);
        }
    }
    #[cfg(not(feature = "std"))]
    {
        for (d, s) in dst.iter_mut().zip(src) {
            *d = *s;
        }
    }
}

/// The region of `buf` where a payload goes before [`encode_in_place`]: everything after the
/// header, minus room for the CRC. Empty if `buf` is shorter than [`FRAME_OVERHEAD`].
pub fn payload_area(buf: &mut [u8]) -> &mut [u8] {
    let end = buf.len().saturating_sub(CRC_LEN);
    buf.get_mut(HEADER_LEN..end).unwrap_or_default()
}

/// [`payload_area`], read only.
pub fn payload_area_ref(buf: &[u8]) -> &[u8] {
    let end = buf.len().saturating_sub(CRC_LEN);
    buf.get(HEADER_LEN..end).unwrap_or_default()
}

/// Validates the length and CRC of `bytes` and returns a borrowed view.
///
/// The version byte is reported, not checked, so the caller can answer a mismatch (for example
/// with `Reject { VersionMismatch }`) instead of silently dropping the frame.
///
/// # Errors
///
/// [`FrameError::TooShort`] or [`FrameError::CrcMismatch`].
pub fn decode(bytes: &[u8]) -> Result<FrameView<'_>, FrameError> {
    let len = bytes.len();
    if len < FRAME_OVERHEAD {
        return Err(FrameError::TooShort { len });
    }
    let (body, trailer) = bytes
        .split_at_checked(len - CRC_LEN)
        .ok_or(FrameError::TooShort { len })?;
    let received = u32::from_le_bytes(take_array(trailer).ok_or(FrameError::TooShort { len })?);
    let mut crc = Crc32c::new();
    crc.update(body);
    let computed = crc.finish();
    if received != computed {
        return Err(FrameError::CrcMismatch { received, computed });
    }
    view_unchecked(bytes).ok_or(FrameError::TooShort { len })
}

/// Splits an already-validated frame into a view without recomputing the CRC.
#[must_use]
pub fn view_unchecked(bytes: &[u8]) -> Option<FrameView<'_>> {
    let header = FrameHeader::from_bytes(take_array(bytes)?);
    let payload = bytes.get(HEADER_LEN..bytes.len().checked_sub(CRC_LEN)?)?;
    Some(FrameView { header, payload })
}

fn take_array<const K: usize>(bytes: &[u8]) -> Option<[u8; K]> {
    bytes.get(..K)?.try_into().ok()
}

/// Whether `seq` is newer than `last` in wrapping sequence order (within half the space). Frames
/// that are not newer are duplicates or stale.
#[must_use]
pub const fn seq_newer(seq: u16, last: u16) -> bool {
    let diff = seq.wrapping_sub(last);
    diff != 0 && diff < 0x8000
}
