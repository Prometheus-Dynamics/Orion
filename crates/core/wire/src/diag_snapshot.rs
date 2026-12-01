//! Zero-float `#![no_std]` binary diagnostic snapshot query/reply wire codecs
//! (`"DQ"` v1 diagnostic query + `"DR"` v1 diagnostic reply with `0..=128 B` opaque snapshot).
//!
//! Supports unicast or broadcast (`0xFFFF`) diagnostic sweeps across health, peers, stack stats,
//! LLDP, time sync, mDNS, ARP, IGMP, and full-node binary receipts with zero-copy decode and
//! fail-closed Castagnoli CRC-32C verification.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

use crate::codec_io::{
    WireWriter, has_magic, rd_array, rd_slice, rd_u8, rd_u16, rd_u32, verify_crc32c, wr_bytes,
};

/// Magic bytes for `"DQ"` v1 diagnostic snapshot queries.
pub const DIAG_QUERY_MAGIC: [u8; 2] = *b"DQ";
/// Magic bytes for `"DR"` v1 diagnostic snapshot replies.
pub const DIAG_REPLY_MAGIC: [u8; 2] = *b"DR";
/// Protocol version for `"DQ"` / `"DR"` frames.
pub const DIAG_SNAPSHOT_VERSION: u8 = 1;

/// Exact wire length of a `"DQ"` v1 [`DiagQueryFrame`] (`20 B` body + `4 B` CRC-32C).
pub const DIAG_QUERY_LEN: usize = 24;
/// Fixed header length in bytes of a `"DR"` v1 reply (before opaque payload and trailing CRC-32C).
pub const DIAG_REPLY_HEADER_LEN: usize = 20;
/// Trailing Castagnoli CRC-32C length in bytes.
pub const DIAG_CRC_LEN: usize = 4;
/// Total framing overhead (`20 B` header + `4 B` CRC-32C) of a `"DR"` v1 reply.
pub const DIAG_REPLY_OVERHEAD: usize = DIAG_REPLY_HEADER_LEN + DIAG_CRC_LEN;
/// Maximum opaque binary snapshot payload bytes carried by a `"DR"` v1 reply (`128 B`).
pub const DIAG_REPLY_MAX_PAYLOAD: usize = 128;
/// Maximum wire length of a `"DR"` v1 reply (`152 B`).
pub const DIAG_REPLY_MAX_WIRE_LEN: usize = DIAG_REPLY_OVERHEAD + DIAG_REPLY_MAX_PAYLOAD;

/// Broadcast `target_node_id` sentinel (`0xFFFF`) targeting all nodes in the fleet.
pub const DIAG_TARGET_BROADCAST: u32 = 0xFFFF;

/// `"DQ"` flag: dispatch query on the urgent lane immediately.
pub const DQ_FLAG_URGENT: u8 = 1 << 0;
/// `"DQ"` flag: require fresh snapshot data (stale cached snapshots report `DiagReplyStatus::Stale`).
pub const DQ_FLAG_REQUIRE_FRESH: u8 = 1 << 1;
/// Valid bitmask for `"DQ"` `flags`.
pub const DQ_FLAGS_MASK: u8 = DQ_FLAG_URGENT | DQ_FLAG_REQUIRE_FRESH;

/// Validation and codec errors for `"DQ"` / `"DR"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagSnapshotError {
    /// Destination buffer too small for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact expected wire length.
    InvalidLength,
    /// Magic bytes did not match `"DQ"` or `"DR"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C verification failed (corrupted or tampered packet).
    BadCrc,
    /// Unknown [`DiagSnapshotKind`] discriminant.
    InvalidKind(u8),
    /// Unknown [`DiagReplyStatus`] discriminant.
    InvalidStatus(u8),
    /// Unknown flag bits set.
    UnknownFlags(u8),
    /// Reserved byte(s) were non-zero.
    NonZeroReserved,
    /// Required identifier (`requester_id`, `target_node_id`, `node_id`, or `query_seq`) was zero.
    ZeroIdentifier,
    /// Snapshot payload length exceeded [`DIAG_REPLY_MAX_PAYLOAD`].
    PayloadTooLarge(usize),
}

/// Diagnostic snapshot kind requested by `"DQ"` and returned by `"DR"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DiagSnapshotKind {
    /// Vision/MCU health receipt.
    Health = 0,
    /// Active fleet peer table snapshot.
    Peers = 1,
    /// Transport/network stack counters.
    StackStats = 2,
    /// LLDP neighbor receipt.
    Lldp = 3,
    /// Fleet time-sync lock receipt.
    TimeSync = 4,
    /// mDNS service discovery receipt.
    Mdns = 5,
    /// ARP neighbor cache receipt.
    Arp = 6,
    /// IGMP multicast group receipt.
    Igmp = 7,
    /// Combined full-node binary diagnostic summary.
    FullNode = 8,
}

/// Total number of [`DiagSnapshotKind`] variants (`0..=8`).
pub const DIAG_KIND_COUNT: usize = 9;

impl DiagSnapshotKind {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagSnapshotError::InvalidKind`].
    pub const fn from_u8(v: u8) -> Result<Self, DiagSnapshotError> {
        match v {
            0 => Ok(Self::Health),
            1 => Ok(Self::Peers),
            2 => Ok(Self::StackStats),
            3 => Ok(Self::Lldp),
            4 => Ok(Self::TimeSync),
            5 => Ok(Self::Mdns),
            6 => Ok(Self::Arp),
            7 => Ok(Self::Igmp),
            8 => Ok(Self::FullNode),
            other => Err(DiagSnapshotError::InvalidKind(other)),
        }
    }

    /// Zero-based dense index (`0..DIAG_KIND_COUNT`).
    #[must_use]
    pub const fn index(self) -> usize {
        self as usize
    }
}

/// Outcome status carried by `"DR"` v1 [`DiagReplyHeader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DiagReplyStatus {
    /// Fresh valid snapshot payload attached.
    Ok = 0,
    /// Node does not support the requested [`DiagSnapshotKind`].
    Unsupported = 1,
    /// Cached snapshot is stale (especially when `DQ_FLAG_REQUIRE_FRESH` is set).
    Stale = 2,
    /// Node is temporarily busy and cannot capture the requested snapshot.
    Busy = 3,
}

impl DiagReplyStatus {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`DiagSnapshotError::InvalidStatus`].
    pub const fn from_u8(v: u8) -> Result<Self, DiagSnapshotError> {
        match v {
            0 => Ok(Self::Ok),
            1 => Ok(Self::Unsupported),
            2 => Ok(Self::Stale),
            3 => Ok(Self::Busy),
            other => Err(DiagSnapshotError::InvalidStatus(other)),
        }
    }
}

/// Computes the exact wire length of a `"DR"` v1 reply carrying `payload_len` bytes.
#[must_use]
pub const fn diag_reply_wire_len(payload_len: usize) -> usize {
    DIAG_REPLY_OVERHEAD + payload_len
}

/// `"DQ"` v1 diagnostic snapshot query (`24 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagQueryFrame {
    /// Issuing requester node ID (`!= 0`).
    pub requester_id: u32,
    /// Target node ID (`!= 0`, or [`DIAG_TARGET_BROADCAST`] = `0xFFFF` for fleet broadcast).
    pub target_node_id: u32,
    /// Strictly increasing query sequence for fan-out correlation (`!= 0`).
    pub query_seq: u32,
    /// Requested diagnostic snapshot kind.
    pub kind: DiagSnapshotKind,
    /// Bitmask of `DQ_FLAG_*`.
    pub flags: u8,
}

impl DiagQueryFrame {
    /// Returns whether this query is a fleet broadcast (`target_node_id == 0xFFFF`).
    #[must_use]
    pub const fn is_broadcast(&self) -> bool {
        self.target_node_id == DIAG_TARGET_BROADCAST
    }

    /// Validates all invariants fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] on unknown flags or zero identifiers.
    pub const fn validate(&self) -> Result<(), DiagSnapshotError> {
        if (self.flags & !DQ_FLAGS_MASK) != 0 {
            return Err(DiagSnapshotError::UnknownFlags(self.flags));
        }
        if self.requester_id == 0 || self.target_node_id == 0 || self.query_seq == 0 {
            return Err(DiagSnapshotError::ZeroIdentifier);
        }
        Ok(())
    }

    /// Encodes this `"DQ"` v1 frame (`24 B`) into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] if validation fails or `dst.len() < DIAG_QUERY_LEN`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DiagSnapshotError> {
        self.validate()?;
        if dst.len() < DIAG_QUERY_LEN {
            return Err(DiagSnapshotError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&DIAG_QUERY_MAGIC)
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.u8(DIAG_SNAPSHOT_VERSION)
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.u8(self.kind as u8)
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.u8(self.flags).ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.bytes(&[0_u8; 3])
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.u32(self.requester_id)
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.u32(self.target_node_id)
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.u32(self.query_seq)
            .ok_or(DiagSnapshotError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(DiagSnapshotError::BufferTooSmall)
    }

    /// Decodes and validates a `"DQ"` v1 frame (`24 B`) from `src`.
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] on bad length, magic, version, CRC-32C, or invariant error.
    pub fn decode(src: &[u8]) -> Result<Self, DiagSnapshotError> {
        if src.len() != DIAG_QUERY_LEN {
            return Err(DiagSnapshotError::InvalidLength);
        }
        if !has_magic(src, DIAG_QUERY_MAGIC) {
            return Err(DiagSnapshotError::BadMagic);
        }
        let ver = rd_u8(src, 2).ok_or(DiagSnapshotError::InvalidLength)?;
        if ver != DIAG_SNAPSHOT_VERSION {
            return Err(DiagSnapshotError::UnsupportedVersion(ver));
        }
        if !verify_crc32c(src, 20) {
            return Err(DiagSnapshotError::BadCrc);
        }
        if rd_array::<3>(src, 5) != Some([0, 0, 0]) {
            return Err(DiagSnapshotError::NonZeroReserved);
        }
        let frame = Self {
            requester_id: rd_u32(src, 8).ok_or(DiagSnapshotError::InvalidLength)?,
            target_node_id: rd_u32(src, 12).ok_or(DiagSnapshotError::InvalidLength)?,
            query_seq: rd_u32(src, 16).ok_or(DiagSnapshotError::InvalidLength)?,
            kind: DiagSnapshotKind::from_u8(
                rd_u8(src, 3).ok_or(DiagSnapshotError::InvalidLength)?,
            )?,
            flags: rd_u8(src, 4).ok_or(DiagSnapshotError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Fixed header of a `"DR"` v1 diagnostic reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagReplyHeader {
    /// Responding camera/MCU node ID (`!= 0`).
    pub node_id: u32,
    /// Original requester ID (`!= 0`).
    pub requester_id: u32,
    /// Correlated query sequence (`!= 0`).
    pub query_seq: u32,
    /// Snapshot kind answered.
    pub kind: DiagSnapshotKind,
    /// Reply status (`Ok | Unsupported | Stale | Busy`).
    pub status: DiagReplyStatus,
    /// Opaque binary snapshot length (`0..=128`).
    pub payload_len: u16,
}

impl DiagReplyHeader {
    /// Validates all header invariants fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] on zero IDs or `payload_len > DIAG_REPLY_MAX_PAYLOAD`.
    pub const fn validate(&self) -> Result<(), DiagSnapshotError> {
        if self.node_id == 0 || self.requester_id == 0 || self.query_seq == 0 {
            return Err(DiagSnapshotError::ZeroIdentifier);
        }
        if (self.payload_len as usize) > DIAG_REPLY_MAX_PAYLOAD {
            return Err(DiagSnapshotError::PayloadTooLarge(
                self.payload_len as usize,
            ));
        }
        Ok(())
    }
}

/// Zero-copy decoded view of a `"DR"` v1 diagnostic reply packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagReplyView<'a> {
    /// Validated reply header.
    pub header: DiagReplyHeader,
    /// Borrowed opaque binary snapshot payload (`payload.len() == header.payload_len as usize`).
    pub payload: &'a [u8],
}

/// Inline stack-resident `"DR"` v1 reply frame (`0..=128 B` payload).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagReplyFrame {
    /// Reply header metadata.
    pub header: DiagReplyHeader,
    /// Fixed inline payload buffer (valid bytes in `..header.payload_len as usize`).
    pub payload: [u8; DIAG_REPLY_MAX_PAYLOAD],
}

impl DiagReplyFrame {
    /// Constructs a [`DiagReplyFrame`] from header metadata and a payload slice (`<= 128 B`).
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] if `payload.len() > 128` or header validation fails.
    pub fn new(
        node_id: u32,
        requester_id: u32,
        query_seq: u32,
        kind: DiagSnapshotKind,
        status: DiagReplyStatus,
        payload: &[u8],
    ) -> Result<Self, DiagSnapshotError> {
        if payload.len() > DIAG_REPLY_MAX_PAYLOAD {
            return Err(DiagSnapshotError::PayloadTooLarge(payload.len()));
        }
        let header = DiagReplyHeader {
            node_id,
            requester_id,
            query_seq,
            kind,
            status,
            payload_len: payload.len() as u16,
        };
        header.validate()?;
        let mut buf = [0_u8; DIAG_REPLY_MAX_PAYLOAD];
        wr_bytes(&mut buf, 0, payload).ok_or(DiagSnapshotError::PayloadTooLarge(payload.len()))?;
        Ok(Self {
            header,
            payload: buf,
        })
    }

    /// Borrowed active payload slice.
    #[must_use]
    pub fn payload_slice(&self) -> &[u8] {
        self.payload
            .get(..(self.header.payload_len as usize).min(DIAG_REPLY_MAX_PAYLOAD))
            .unwrap_or(&self.payload)
    }

    /// Wire byte length of this reply.
    #[must_use]
    pub const fn wire_len(&self) -> usize {
        diag_reply_wire_len(self.header.payload_len as usize)
    }

    /// Encodes this `"DR"` v1 reply into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] if validation fails or `dst` is too small.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DiagSnapshotError> {
        encode_diag_reply(&self.header, self.payload_slice(), dst)
    }

    /// Decodes a `"DR"` v1 reply into an owned stack [`DiagReplyFrame`].
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] on wire or CRC validation failure.
    pub fn decode(src: &[u8]) -> Result<Self, DiagSnapshotError> {
        let view = decode_diag_reply(src)?;
        let mut buf = [0_u8; DIAG_REPLY_MAX_PAYLOAD];
        wr_bytes(&mut buf, 0, view.payload).ok_or(DiagSnapshotError::InvalidLength)?;
        Ok(Self {
            header: view.header,
            payload: buf,
        })
    }
}

/// Encodes a `"DR"` v1 diagnostic reply (`header + payload + CRC-32C`) into `dst`.
///
/// # Errors
///
/// Returns [`DiagSnapshotError`] on invalid header, mismatched `payload.len()`, or small `dst`.
pub fn encode_diag_reply(
    header: &DiagReplyHeader,
    payload: &[u8],
    dst: &mut [u8],
) -> Result<usize, DiagSnapshotError> {
    header.validate()?;
    if payload.len() != header.payload_len as usize {
        return Err(DiagSnapshotError::InvalidLength);
    }
    let total = diag_reply_wire_len(payload.len());
    if dst.len() < total {
        return Err(DiagSnapshotError::BufferTooSmall);
    }
    let mut w = WireWriter::new(dst);
    w.bytes(&DIAG_REPLY_MAGIC)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u8(DIAG_SNAPSHOT_VERSION)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u8(header.kind as u8)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u8(header.status as u8)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u8(0).ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u16(header.payload_len)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u32(header.node_id)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u32(header.requester_id)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.u32(header.query_seq)
        .ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.bytes(payload).ok_or(DiagSnapshotError::BufferTooSmall)?;
    w.finish_crc32c().ok_or(DiagSnapshotError::BufferTooSmall)
}

/// Decodes and validates a `"DR"` v1 diagnostic reply zero-copy from `src`.
///
/// # Errors
///
/// Returns [`DiagSnapshotError`] on bad length, magic, version, CRC-32C, or invariant error.
pub fn decode_diag_reply(src: &[u8]) -> Result<DiagReplyView<'_>, DiagSnapshotError> {
    if src.len() < DIAG_REPLY_OVERHEAD || src.len() > DIAG_REPLY_MAX_WIRE_LEN {
        return Err(DiagSnapshotError::InvalidLength);
    }
    if !has_magic(src, DIAG_REPLY_MAGIC) {
        return Err(DiagSnapshotError::BadMagic);
    }
    let ver = rd_u8(src, 2).ok_or(DiagSnapshotError::InvalidLength)?;
    if ver != DIAG_SNAPSHOT_VERSION {
        return Err(DiagSnapshotError::UnsupportedVersion(ver));
    }
    let crc_off = src
        .len()
        .checked_sub(DIAG_CRC_LEN)
        .ok_or(DiagSnapshotError::InvalidLength)?;
    if !verify_crc32c(src, crc_off) {
        return Err(DiagSnapshotError::BadCrc);
    }
    if rd_u8(src, 5) != Some(0) {
        return Err(DiagSnapshotError::NonZeroReserved);
    }
    let kind = DiagSnapshotKind::from_u8(rd_u8(src, 3).ok_or(DiagSnapshotError::InvalidLength)?)?;
    let status = DiagReplyStatus::from_u8(rd_u8(src, 4).ok_or(DiagSnapshotError::InvalidLength)?)?;
    let payload_len = rd_u16(src, 6).ok_or(DiagSnapshotError::InvalidLength)?;
    if src.len() != diag_reply_wire_len(payload_len as usize) {
        return Err(DiagSnapshotError::InvalidLength);
    }
    let header = DiagReplyHeader {
        node_id: rd_u32(src, 8).ok_or(DiagSnapshotError::InvalidLength)?,
        requester_id: rd_u32(src, 12).ok_or(DiagSnapshotError::InvalidLength)?,
        query_seq: rd_u32(src, 16).ok_or(DiagSnapshotError::InvalidLength)?,
        kind,
        status,
        payload_len,
    };
    header.validate()?;
    let payload =
        rd_slice(src, DIAG_REPLY_HEADER_LEN, crc_off).ok_or(DiagSnapshotError::InvalidLength)?;
    Ok(DiagReplyView { header, payload })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crc32c;

    #[test]
    fn diag_query_and_reply_round_trip_zero_copy_and_reject_tamper_and_bad_bounds() {
        let q = DiagQueryFrame {
            requester_id: 101,
            target_node_id: DIAG_TARGET_BROADCAST,
            query_seq: 11,
            kind: DiagSnapshotKind::FullNode,
            flags: DQ_FLAG_URGENT | DQ_FLAG_REQUIRE_FRESH,
        };
        assert!(q.is_broadcast());
        let mut qbuf = [0_u8; DIAG_QUERY_LEN];
        assert_eq!(q.encode(&mut qbuf), Ok(DIAG_QUERY_LEN));
        assert_eq!(DiagQueryFrame::decode(&qbuf), Ok(q));

        // DQ CRC tamper rejection
        let mut qbad = qbuf;
        qbad[12] ^= 0x01;
        assert_eq!(
            DiagQueryFrame::decode(&qbad),
            Err(DiagSnapshotError::BadCrc)
        );

        // DQ reserved-byte rejection (re-signed)
        let mut qres = qbuf;
        qres[6] = 1;
        let qcrc = crc32c(&qres[..20]);
        qres[20..24].copy_from_slice(&qcrc.to_le_bytes());
        assert_eq!(
            DiagQueryFrame::decode(&qres),
            Err(DiagSnapshotError::NonZeroReserved)
        );

        // DR v1 zero-copy decode with 96 B opaque binary snapshot
        let snap = [0x3C_u8; 96];
        let rep = DiagReplyFrame::new(
            102,
            101,
            11,
            DiagSnapshotKind::FullNode,
            DiagReplyStatus::Ok,
            &snap,
        )
        .unwrap();
        let mut rbuf = [0_u8; DIAG_REPLY_MAX_WIRE_LEN];
        let n = rep.encode(&mut rbuf).unwrap();
        assert_eq!(n, diag_reply_wire_len(96));
        let view = decode_diag_reply(&rbuf[..n]).unwrap();
        assert_eq!(view.header, rep.header);
        assert_eq!(view.payload, &snap);
        assert_eq!(DiagReplyFrame::decode(&rbuf[..n]), Ok(rep));

        // DR CRC tamper rejection
        let mut rbad = rbuf;
        rbad[DIAG_REPLY_HEADER_LEN + 10] ^= 0x80;
        assert_eq!(
            decode_diag_reply(&rbad[..n]),
            Err(DiagSnapshotError::BadCrc)
        );

        // Oversized payload rejection
        let big = [0_u8; DIAG_REPLY_MAX_PAYLOAD + 1];
        assert_eq!(
            DiagReplyFrame::new(
                102,
                101,
                11,
                DiagSnapshotKind::Health,
                DiagReplyStatus::Ok,
                &big
            ),
            Err(DiagSnapshotError::PayloadTooLarge(
                DIAG_REPLY_MAX_PAYLOAD + 1
            ))
        );
    }
}
