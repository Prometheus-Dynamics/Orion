//! Zero-float `#![no_std]` 1-source -> N-sink camera-relay fan-out wire codecs
//! (`"RM"` v1 relay-frame chunk/summary + `"RA"` v1 relay-ack).
//!
//! Designed for low-latency `BTC4` / preview frame fan-out with per-sink latest-frame coalescing,
//! CRC-32C fail-closed integrity, and reconnect resync signaling.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::crc32c;

/// Magic bytes for `"RM"` v1 relay-frame chunk/summary packets.
pub const RELAY_FRAME_MAGIC: [u8; 2] = *b"RM";
/// Magic bytes for `"RA"` v1 sink relay acknowledgements.
pub const RELAY_ACK_MAGIC: [u8; 2] = *b"RA";
/// Protocol version for `"RM"` / `"RA"` frames.
pub const RELAY_MUX_VERSION: u8 = 1;

/// Fixed header length in bytes of an `"RM"` v1 packet (before payload and trailing CRC-32C).
pub const RELAY_FRAME_HEADER_LEN: usize = 36;
/// Trailing Castagnoli CRC-32C length in bytes.
pub const RELAY_CRC_LEN: usize = 4;
/// Total framing overhead (`36 B` header + `4 B` CRC-32C) of an `"RM"` v1 packet.
pub const RELAY_FRAME_OVERHEAD: usize = RELAY_FRAME_HEADER_LEN + RELAY_CRC_LEN;
/// Maximum payload bytes carried in one `"RM"` v1 packet (`1024 B`).
pub const RELAY_MAX_PAYLOAD: usize = 1024;
/// Maximum wire length of one `"RM"` v1 packet (`1064 B`).
pub const RELAY_FRAME_MAX_WIRE_LEN: usize = RELAY_FRAME_OVERHEAD + RELAY_MAX_PAYLOAD;

/// Exact wire length of an `"RA"` v1 [`RelayAckFrame`] (`28 B` body + `4 B` CRC-32C).
pub const RELAY_ACK_LEN: usize = 32;

/// Wildcard `target_sink_id` meaning broadcast to all listening sinks.
pub const RELAY_SINK_BROADCAST: u32 = 0;

/// Maximum chunk count per frame (`1..=64`).
pub const RELAY_MAX_CHUNKS: u16 = 64;
/// Maximum frame width or height in pixels (`1..=4096`).
pub const RELAY_MAX_DIM: u16 = 4096;
/// Maximum sink processing or ACK latency in microseconds (`5 s`).
pub const RELAY_MAX_LAT_US: u32 = 5_000_000;

/// Flag bit: this frame is an independently decodable keyframe (e.g. BTC4 I-frame / full preview).
pub const RELAY_FLAG_KEYFRAME: u8 = 1 << 0;
/// Flag bit: one or more older frames were coalesced/dropped for this sink before this frame.
pub const RELAY_FLAG_COALESCED: u8 = 1 << 1;
/// Flag bit: this packet is the final chunk of the frame (`chunk_idx + 1 == chunk_count`).
pub const RELAY_FLAG_END_OF_FRAME: u8 = 1 << 2;
/// Valid mask for `"RM"` `flags`.
pub const RELAY_FLAGS_MASK: u8 =
    RELAY_FLAG_KEYFRAME | RELAY_FLAG_COALESCED | RELAY_FLAG_END_OF_FRAME;

/// Validation and codec errors for `"RM"` / `"RA"` v1 packets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayMuxError {
    /// Destination buffer is too small for the encoded packet.
    BufferTooSmall,
    /// Input slice length does not match expected wire length.
    InvalidLength,
    /// Magic bytes did not match `"RM"` or `"RA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C verification failed (corrupted or tampered packet).
    BadCrc,
    /// Unknown [`RelayCodec`] discriminant.
    InvalidCodec(u8),
    /// Unknown flag bits set.
    UnknownFlags(u8),
    /// Reserved byte(s) were non-zero.
    NonZeroReserved,
    /// Required identifier (`source_node_id`, `sink_id`, or `frame_seq`) was zero.
    ZeroIdentifier,
    /// Frame dimensions out of `1..=4096`.
    InvalidDimensions,
    /// Chunk index/count out of bounds or `RELAY_FLAG_END_OF_FRAME` mismatch.
    InvalidChunking,
    /// Payload length exceeds [`RELAY_MAX_PAYLOAD`] or mismatches wire slice.
    PayloadTooLarge(usize),
    /// Unknown [`RelayAckStatus`] discriminant.
    InvalidAckStatus(u8),
    /// Latency exceeded [`RELAY_MAX_LAT_US`].
    LatencyOutOfRange(u32),
    /// Frame sequence was older than or equal to the last accepted sequence.
    StaleFrame,
    /// Frame originated from an unexpected source node.
    WrongSource,
}

/// Payload format carried by an `"RM"` v1 relay frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RelayCodec {
    /// 4-bit block-truncated compressed camera preview frame.
    Btc4 = 0,
    /// Compact JPEG preview chunk.
    Jpeg = 1,
    /// Raw 8-bit luma chunk.
    RawLuma = 2,
    /// Compact frame metadata/summary without full pixel payload.
    Summary = 3,
}

impl RelayCodec {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`RelayMuxError::InvalidCodec`].
    pub const fn from_u8(v: u8) -> Result<Self, RelayMuxError> {
        match v {
            0 => Ok(Self::Btc4),
            1 => Ok(Self::Jpeg),
            2 => Ok(Self::RawLuma),
            3 => Ok(Self::Summary),
            other => Err(RelayMuxError::InvalidCodec(other)),
        }
    }
}

/// Sink acknowledgement outcome carried by `"RA"` v1 [`RelayAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RelayAckStatus {
    /// Frame chunk/summary verified and consumed.
    Accepted = 0,
    /// Sink detected CRC-32C or framing corruption on an incoming `"RM"` packet.
    CrcError = 1,
    /// Sink dropped an out-of-order or stale frame.
    DroppedLate = 2,
    /// Sink reconnected and requests immediate resync / fresh keyframe.
    Reconnected = 3,
}

impl RelayAckStatus {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`RelayMuxError::InvalidAckStatus`].
    pub const fn from_u8(v: u8) -> Result<Self, RelayMuxError> {
        match v {
            0 => Ok(Self::Accepted),
            1 => Ok(Self::CrcError),
            2 => Ok(Self::DroppedLate),
            3 => Ok(Self::Reconnected),
            other => Err(RelayMuxError::InvalidAckStatus(other)),
        }
    }
}

/// Computes the exact wire byte length of an `"RM"` v1 packet carrying `payload_len` bytes.
#[must_use]
pub const fn relay_frame_wire_len(payload_len: usize) -> usize {
    RELAY_FRAME_OVERHEAD + payload_len
}

/// Fixed header of an `"RM"` v1 relay-frame chunk/summary packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayFrameHeader {
    /// Payload codec (`Btc4`, `Jpeg`, `RawLuma`, `Summary`).
    pub codec: RelayCodec,
    /// Bitmask of `RELAY_FLAG_*`.
    pub flags: u8,
    /// Frame width in pixels (`1..=4096`).
    pub width: u16,
    /// Frame height in pixels (`1..=4096`).
    pub height: u16,
    /// Zero-based chunk index (`< chunk_count`).
    pub chunk_idx: u16,
    /// Total chunks in this frame (`1..=64`).
    pub chunk_count: u16,
    /// Payload byte length (`<= RELAY_MAX_PAYLOAD`).
    pub payload_len: u16,
    /// Source node ID (`!= 0`).
    pub source_node_id: u32,
    /// Destination sink ID (`0` = [`RELAY_SINK_BROADCAST`], otherwise unicast sink ID).
    pub target_sink_id: u32,
    /// Monotonic source frame sequence (`!= 0`).
    pub frame_seq: u32,
    /// Source capture/dispatch timestamp in microseconds.
    pub capture_ts_us: u64,
}

impl RelayFrameHeader {
    /// Validates all invariants fail-closed.
    ///
    /// # Errors
    ///
    /// Returns a [`RelayMuxError`] describing the first failed invariant.
    pub const fn validate(&self) -> Result<(), RelayMuxError> {
        if (self.flags & !RELAY_FLAGS_MASK) != 0 {
            return Err(RelayMuxError::UnknownFlags(self.flags));
        }
        if self.source_node_id == 0 || self.frame_seq == 0 {
            return Err(RelayMuxError::ZeroIdentifier);
        }
        if self.width == 0
            || self.width > RELAY_MAX_DIM
            || self.height == 0
            || self.height > RELAY_MAX_DIM
        {
            return Err(RelayMuxError::InvalidDimensions);
        }
        if self.chunk_count == 0
            || self.chunk_count > RELAY_MAX_CHUNKS
            || self.chunk_idx >= self.chunk_count
        {
            return Err(RelayMuxError::InvalidChunking);
        }
        let is_last = (self.chunk_idx + 1) == self.chunk_count;
        let has_eof = (self.flags & RELAY_FLAG_END_OF_FRAME) != 0;
        if is_last != has_eof {
            return Err(RelayMuxError::InvalidChunking);
        }
        if (self.payload_len as usize) > RELAY_MAX_PAYLOAD {
            return Err(RelayMuxError::PayloadTooLarge(self.payload_len as usize));
        }
        Ok(())
    }

    /// Returns whether [`RELAY_FLAG_KEYFRAME`] is set.
    #[must_use]
    pub const fn is_keyframe(&self) -> bool {
        (self.flags & RELAY_FLAG_KEYFRAME) != 0
    }

    /// Returns whether [`RELAY_FLAG_COALESCED`] is set.
    #[must_use]
    pub const fn is_coalesced(&self) -> bool {
        (self.flags & RELAY_FLAG_COALESCED) != 0
    }

    /// Returns whether [`RELAY_FLAG_END_OF_FRAME`] is set.
    #[must_use]
    pub const fn is_end_of_frame(&self) -> bool {
        (self.flags & RELAY_FLAG_END_OF_FRAME) != 0
    }
}

/// Zero-copy decoded view of an `"RM"` v1 relay packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayFrameView<'a> {
    /// Validated header fields.
    pub header: RelayFrameHeader,
    /// Borrowed payload slice (`payload.len() == header.payload_len as usize`).
    pub payload: &'a [u8],
}

/// Encodes an `"RM"` v1 relay packet (`header + payload + CRC-32C`) into `dst`.
///
/// # Errors
///
/// Returns [`RelayMuxError`] if `header` fails validation, `payload.len()` disagrees with
/// `header.payload_len`, or `dst` is too small.
pub fn encode_relay_frame(
    header: &RelayFrameHeader,
    payload: &[u8],
    dst: &mut [u8],
) -> Result<usize, RelayMuxError> {
    header.validate()?;
    if payload.len() != header.payload_len as usize {
        return Err(RelayMuxError::InvalidLength);
    }
    let total = relay_frame_wire_len(payload.len());
    if dst.len() < total {
        return Err(RelayMuxError::BufferTooSmall);
    }

    dst[0..2].copy_from_slice(&RELAY_FRAME_MAGIC);
    dst[2] = RELAY_MUX_VERSION;
    dst[3] = header.codec as u8;
    dst[4] = header.flags;
    dst[5] = 0;
    dst[6..8].copy_from_slice(&header.width.to_le_bytes());
    dst[8..10].copy_from_slice(&header.height.to_le_bytes());
    dst[10..12].copy_from_slice(&header.chunk_idx.to_le_bytes());
    dst[12..14].copy_from_slice(&header.chunk_count.to_le_bytes());
    dst[14..16].copy_from_slice(&header.payload_len.to_le_bytes());
    dst[16..20].copy_from_slice(&header.source_node_id.to_le_bytes());
    dst[20..24].copy_from_slice(&header.target_sink_id.to_le_bytes());
    dst[24..28].copy_from_slice(&header.frame_seq.to_le_bytes());
    dst[28..36].copy_from_slice(&header.capture_ts_us.to_le_bytes());

    let payload_end = RELAY_FRAME_HEADER_LEN + payload.len();
    dst[RELAY_FRAME_HEADER_LEN..payload_end].copy_from_slice(payload);
    let crc = crc32c(&dst[..payload_end]);
    dst[payload_end..total].copy_from_slice(&crc.to_le_bytes());
    Ok(total)
}

/// Decodes and validates an `"RM"` v1 relay packet zero-copy from `src`.
///
/// # Errors
///
/// Returns [`RelayMuxError`] on bad length, magic, version, CRC-32C, or invariant violation.
pub fn decode_relay_frame(src: &[u8]) -> Result<RelayFrameView<'_>, RelayMuxError> {
    if src.len() < RELAY_FRAME_OVERHEAD || src.len() > RELAY_FRAME_MAX_WIRE_LEN {
        return Err(RelayMuxError::InvalidLength);
    }
    if src[0..2] != RELAY_FRAME_MAGIC {
        return Err(RelayMuxError::BadMagic);
    }
    if src[2] != RELAY_MUX_VERSION {
        return Err(RelayMuxError::UnsupportedVersion(src[2]));
    }
    let crc_off = src.len() - RELAY_CRC_LEN;
    let want_crc = u32::from_le_bytes([
        src[crc_off],
        src[crc_off + 1],
        src[crc_off + 2],
        src[crc_off + 3],
    ]);
    if crc32c(&src[..crc_off]) != want_crc {
        return Err(RelayMuxError::BadCrc);
    }
    if src[5] != 0 {
        return Err(RelayMuxError::NonZeroReserved);
    }
    let codec = RelayCodec::from_u8(src[3])?;
    let payload_len = u16::from_le_bytes([src[14], src[15]]);
    let expected_total = relay_frame_wire_len(payload_len as usize);
    if src.len() != expected_total {
        return Err(RelayMuxError::InvalidLength);
    }
    let header = RelayFrameHeader {
        codec,
        flags: src[4],
        width: u16::from_le_bytes([src[6], src[7]]),
        height: u16::from_le_bytes([src[8], src[9]]),
        chunk_idx: u16::from_le_bytes([src[10], src[11]]),
        chunk_count: u16::from_le_bytes([src[12], src[13]]),
        payload_len,
        source_node_id: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
        target_sink_id: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
        frame_seq: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
        capture_ts_us: u64::from_le_bytes([
            src[28], src[29], src[30], src[31], src[32], src[33], src[34], src[35],
        ]),
    };
    header.validate()?;
    Ok(RelayFrameView {
        header,
        payload: &src[RELAY_FRAME_HEADER_LEN..crc_off],
    })
}

/// `"RA"` v1 sink-to-source relay acknowledgement (`32 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayAckFrame {
    /// Acknowledging sink node ID (`!= 0`).
    pub sink_id: u32,
    /// Source node ID this acknowledgement targets (`!= 0`).
    pub source_node_id: u32,
    /// Frame sequence being acknowledged (`!= 0` for `Accepted`/`DroppedLate`; `0` allowed for `CrcError`/`Reconnected`).
    pub acked_frame_seq: u32,
    /// Chunk index acknowledged (`< RELAY_MAX_CHUNKS`).
    pub acked_chunk_idx: u16,
    /// Acknowledgement outcome.
    pub status: RelayAckStatus,
    /// Sink-observed cumulative CRC/framing errors.
    pub sink_crc_err_count: u32,
    /// Sink local processing latency in microseconds (`<= RELAY_MAX_LAT_US`).
    pub sink_proc_us: u32,
}

impl RelayAckFrame {
    /// Validates all invariants fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`RelayMuxError`] on zero identifiers, out-of-range chunk index, or bad latency.
    pub const fn validate(&self) -> Result<(), RelayMuxError> {
        if self.sink_id == 0 || self.source_node_id == 0 {
            return Err(RelayMuxError::ZeroIdentifier);
        }
        if matches!(
            self.status,
            RelayAckStatus::Accepted | RelayAckStatus::DroppedLate
        ) && self.acked_frame_seq == 0
        {
            return Err(RelayMuxError::ZeroIdentifier);
        }
        if self.acked_chunk_idx >= RELAY_MAX_CHUNKS {
            return Err(RelayMuxError::InvalidChunking);
        }
        if self.sink_proc_us > RELAY_MAX_LAT_US {
            return Err(RelayMuxError::LatencyOutOfRange(self.sink_proc_us));
        }
        Ok(())
    }

    /// Encodes the `"RA"` v1 packet (`32 B`) into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`RelayMuxError`] if validation fails or `dst.len() < RELAY_ACK_LEN`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, RelayMuxError> {
        self.validate()?;
        if dst.len() < RELAY_ACK_LEN {
            return Err(RelayMuxError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&RELAY_ACK_MAGIC);
        dst[2] = RELAY_MUX_VERSION;
        dst[3] = self.status as u8;
        dst[4..8].copy_from_slice(&self.sink_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.source_node_id.to_le_bytes());
        dst[12..16].copy_from_slice(&self.acked_frame_seq.to_le_bytes());
        dst[16..18].copy_from_slice(&self.acked_chunk_idx.to_le_bytes());
        dst[18..20].copy_from_slice(&0_u16.to_le_bytes());
        dst[20..24].copy_from_slice(&self.sink_crc_err_count.to_le_bytes());
        dst[24..28].copy_from_slice(&self.sink_proc_us.to_le_bytes());
        let crc = crc32c(&dst[..28]);
        dst[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(RELAY_ACK_LEN)
    }

    /// Decodes and validates an `"RA"` v1 packet (`32 B`) from `src`.
    ///
    /// # Errors
    ///
    /// Returns [`RelayMuxError`] on bad length, magic, version, CRC-32C, or invariant violation.
    pub fn decode(src: &[u8]) -> Result<Self, RelayMuxError> {
        if src.len() != RELAY_ACK_LEN {
            return Err(RelayMuxError::InvalidLength);
        }
        if src[0..2] != RELAY_ACK_MAGIC {
            return Err(RelayMuxError::BadMagic);
        }
        if src[2] != RELAY_MUX_VERSION {
            return Err(RelayMuxError::UnsupportedVersion(src[2]));
        }
        let want_crc = u32::from_le_bytes([src[28], src[29], src[30], src[31]]);
        if crc32c(&src[..28]) != want_crc {
            return Err(RelayMuxError::BadCrc);
        }
        if src[18] != 0 || src[19] != 0 {
            return Err(RelayMuxError::NonZeroReserved);
        }
        let frame = Self {
            sink_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            source_node_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            acked_frame_seq: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            acked_chunk_idx: u16::from_le_bytes([src[16], src[17]]),
            status: RelayAckStatus::from_u8(src[3])?,
            sink_crc_err_count: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
            sink_proc_us: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_frame_and_ack_round_trip_and_reject_tamper_and_bad_bounds() {
        let payload = [0x5A_u8; 64];
        let hdr = RelayFrameHeader {
            codec: RelayCodec::Btc4,
            flags: RELAY_FLAG_KEYFRAME | RELAY_FLAG_END_OF_FRAME,
            width: 320,
            height: 240,
            chunk_idx: 0,
            chunk_count: 1,
            payload_len: payload.len() as u16,
            source_node_id: 101,
            target_sink_id: 102,
            frame_seq: 42,
            capture_ts_us: 987_654_321,
        };
        let mut buf = [0_u8; RELAY_FRAME_MAX_WIRE_LEN];
        let n = encode_relay_frame(&hdr, &payload, &mut buf).expect("encode RM");
        assert_eq!(n, relay_frame_wire_len(64));

        let view = decode_relay_frame(&buf[..n]).expect("decode RM");
        assert_eq!(view.header, hdr);
        assert_eq!(view.payload, &payload);
        assert!(view.header.is_keyframe());
        assert!(!view.header.is_coalesced());
        assert!(view.header.is_end_of_frame());

        // CRC tamper rejection
        let mut bad = buf;
        bad[RELAY_FRAME_HEADER_LEN + 7] ^= 0x01;
        assert_eq!(decode_relay_frame(&bad[..n]), Err(RelayMuxError::BadCrc));

        // Reserved byte rejection (re-signed CRC)
        let mut res = buf;
        res[5] = 0x01;
        let crc_off = n - RELAY_CRC_LEN;
        let crc = crc32c(&res[..crc_off]);
        res[crc_off..n].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_relay_frame(&res[..n]),
            Err(RelayMuxError::NonZeroReserved)
        );

        // EOF flag mismatch rejection
        let mut bad_eof = hdr;
        bad_eof.flags = RELAY_FLAG_KEYFRAME;
        assert_eq!(bad_eof.validate(), Err(RelayMuxError::InvalidChunking));

        // Zero source / zero frame_seq / bad dim
        let mut zero_src = hdr;
        zero_src.source_node_id = 0;
        assert_eq!(zero_src.validate(), Err(RelayMuxError::ZeroIdentifier));
        let mut bad_dim = hdr;
        bad_dim.width = 0;
        assert_eq!(bad_dim.validate(), Err(RelayMuxError::InvalidDimensions));

        // RA v1 round-trip
        let ack = RelayAckFrame {
            sink_id: 102,
            source_node_id: 101,
            acked_frame_seq: 42,
            acked_chunk_idx: 0,
            status: RelayAckStatus::Accepted,
            sink_crc_err_count: 0,
            sink_proc_us: 320,
        };
        let mut abuf = [0_u8; RELAY_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf), Ok(RELAY_ACK_LEN));
        assert_eq!(RelayAckFrame::decode(&abuf), Ok(ack));

        // RA CRC tamper rejection
        let mut abad = abuf;
        abad[12] ^= 0x80;
        assert_eq!(RelayAckFrame::decode(&abad), Err(RelayMuxError::BadCrc));

        // RA CrcError & Reconnected allow acked_frame_seq == 0; Accepted forbids it
        let crc_ack = RelayAckFrame {
            acked_frame_seq: 0,
            status: RelayAckStatus::CrcError,
            sink_crc_err_count: 3,
            ..ack
        };
        assert_eq!(crc_ack.encode(&mut abuf), Ok(RELAY_ACK_LEN));
        assert_eq!(RelayAckFrame::decode(&abuf), Ok(crc_ack));

        let bad_acc = RelayAckFrame {
            acked_frame_seq: 0,
            status: RelayAckStatus::Accepted,
            ..ack
        };
        assert_eq!(bad_acc.validate(), Err(RelayMuxError::ZeroIdentifier));

        let bad_lat = RelayAckFrame {
            sink_proc_us: RELAY_MAX_LAT_US + 1,
            ..ack
        };
        assert_eq!(
            bad_lat.validate(),
            Err(RelayMuxError::LatencyOutOfRange(RELAY_MAX_LAT_US + 1))
        );
    }
}
