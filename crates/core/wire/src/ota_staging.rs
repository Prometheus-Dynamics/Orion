//! Zero-float `#![no_std]` binary chunked OTA staging wire codecs
//! (`"OM"` v1 manifest, `"OC"` v1 zero-copy chunk up to `512 B`, `"OA"` v1 selective-NACK ack).
//!
//! Supports unicast or broadcast (`0xFFFF`) chunked OTA staging across mixed-transport MCU fleets,
//! selective missing-chunk retransmission via a 64-bit `missing_window_mask`, full-image
//! Castagnoli CRC-32C verification, and atomic fleet-wide `Commit` or fail-closed `AbortRollback`.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

use crate::crc32c;

/// Magic bytes for `"OM"` v1 OTA staging manifest frames.
pub const OTA_MANIFEST_MAGIC: [u8; 2] = *b"OM";
/// Magic bytes for `"OC"` v1 OTA staging chunk frames.
pub const OTA_CHUNK_MAGIC: [u8; 2] = *b"OC";
/// Magic bytes for `"OA"` v1 OTA staging ack frames.
pub const OTA_STAGING_ACK_MAGIC: [u8; 2] = *b"OA";
/// Protocol version for `"OM"` / `"OC"` / `"OA"` frames.
pub const OTA_STAGING_VERSION: u8 = 1;

/// Exact wire length of an `"OM"` v1 [`OtaManifestFrame`] (`36 B` body + `4 B` CRC-32C).
pub const OTA_MANIFEST_LEN: usize = 40;
/// Fixed header length in bytes of an `"OC"` v1 chunk frame (before payload and trailing CRC-32C).
pub const OTA_STAGING_CHUNK_HEADER_LEN: usize = 20;
/// Trailing Castagnoli CRC-32C length in bytes.
pub const OTA_STAGING_CRC_LEN: usize = 4;
/// Total framing overhead (`20 B` header + `4 B` CRC-32C) of an `"OC"` v1 chunk frame.
pub const OTA_STAGING_CHUNK_OVERHEAD: usize = OTA_STAGING_CHUNK_HEADER_LEN + OTA_STAGING_CRC_LEN;
/// Maximum payload bytes carried by a single `"OC"` v1 chunk frame (`512 B`).
pub const OTA_STAGING_CHUNK_MAX_PAYLOAD: usize = 512;
/// Maximum wire length of an `"OC"` v1 chunk frame (`536 B`).
pub const OTA_STAGING_CHUNK_MAX_WIRE_LEN: usize =
    OTA_STAGING_CHUNK_OVERHEAD + OTA_STAGING_CHUNK_MAX_PAYLOAD;
/// Exact wire length of an `"OA"` v1 [`OtaAckFrame`] (`28 B` body + `4 B` CRC-32C).
pub const OTA_STAGING_ACK_LEN: usize = 32;
/// Width in chunks of `missing_window_mask` inside [`OtaAckFrame`].
pub const OTA_MISSING_WINDOW_BITS: usize = 64;

/// Broadcast `target_node_id` sentinel (`0xFFFF`) targeting all nodes in the fleet.
pub const OTA_TARGET_BROADCAST: u32 = 0xFFFF;

/// `"OM"` flag: restart staging even if this `rollout_id` is already in progress.
pub const OM_FLAG_FORCE_REWRITE: u8 = 1 << 0;
/// `"OM"` flag: require every registered node to reach `VerifiedReady` before fleet `Commit`.
pub const OM_FLAG_REQUIRE_ALL_NODES: u8 = 1 << 1;
/// `"OM"` flag: mark manifest control frame urgent.
pub const OM_FLAG_URGENT: u8 = 1 << 2;
/// Valid bitmask for `"OM"` `flags`.
pub const OM_FLAGS_MASK: u8 = OM_FLAG_FORCE_REWRITE | OM_FLAG_REQUIRE_ALL_NODES | OM_FLAG_URGENT;

/// Validation and codec errors for `"OM"` / `"OC"` / `"OA"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaStagingError {
    /// Destination buffer too small for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact expected wire length.
    InvalidLength,
    /// Magic bytes did not match `"OM"`, `"OC"`, or `"OA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// Castagnoli CRC-32C verification failed (corrupted or tampered packet).
    BadCrc,
    /// Unknown [`OtaStagingPhase`] discriminant.
    InvalidPhase(u8),
    /// Unknown [`OtaStagingStatus`] discriminant.
    InvalidStatus(u8),
    /// Unknown flag bits set.
    UnknownFlags(u8),
    /// Reserved byte(s) were non-zero.
    NonZeroReserved,
    /// Required identifier (`coordinator_id`, `target_node_id`, `node_id`, or `rollout_id`) was 0.
    ZeroIdentifier,
    /// Manifest geometry (`total_bytes`, `chunk_size`, `total_chunks`) was inconsistent.
    InvalidGeometry,
    /// Chunk payload length exceeded [`OTA_STAGING_CHUNK_MAX_PAYLOAD`].
    PayloadTooLarge(usize),
}

/// Phase commanded by an `"OM"` v1 [`OtaManifestFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OtaStagingPhase {
    /// Begin or nudge chunked OTA staging for `rollout_id`.
    Stage = 1,
    /// Atomically commit the verified staged image.
    Commit = 2,
    /// Fail-closed abort and roll back any staged image without activating it.
    AbortRollback = 3,
}

impl OtaStagingPhase {
    /// Decode from wire byte.
    pub const fn from_wire(raw: u8) -> Result<Self, OtaStagingError> {
        match raw {
            1 => Ok(Self::Stage),
            2 => Ok(Self::Commit),
            3 => Ok(Self::AbortRollback),
            other => Err(OtaStagingError::InvalidPhase(other)),
        }
    }

    /// Encode to wire byte.
    pub const fn to_wire(self) -> u8 {
        self as u8
    }
}

/// Status reported by a node in an `"OA"` v1 [`OtaAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OtaStagingStatus {
    /// Node accepted the `"OM"` staging manifest and initialized its chunk bitmap.
    ManifestAccepted = 1,
    /// Node accepted chunk(s) and reports remaining missing chunks in `missing_window_mask`.
    ChunkProgress = 2,
    /// Node received all chunks and verified full-image Castagnoli CRC-32C.
    VerifiedReady = 3,
    /// Node atomically committed the staged image.
    Committed = 4,
    /// Node aborted staging / rolled back cleanly without promoting the staged image.
    RolledBack = 5,
    /// Node received all chunks, but full-image Castagnoli CRC-32C did NOT match (fail-closed).
    CrcMismatch = 6,
    /// Node rejected manifest or commit (capacity overflow, unverified commit, or bad state).
    Rejected = 7,
}

impl OtaStagingStatus {
    /// Decode from wire byte.
    pub const fn from_wire(raw: u8) -> Result<Self, OtaStagingError> {
        match raw {
            1 => Ok(Self::ManifestAccepted),
            2 => Ok(Self::ChunkProgress),
            3 => Ok(Self::VerifiedReady),
            4 => Ok(Self::Committed),
            5 => Ok(Self::RolledBack),
            6 => Ok(Self::CrcMismatch),
            7 => Ok(Self::Rejected),
            other => Err(OtaStagingError::InvalidStatus(other)),
        }
    }

    /// Encode to wire byte.
    pub const fn to_wire(self) -> u8 {
        self as u8
    }
}

/// `"OM"` v1 OTA staging manifest frame (`40 B` exact with trailing Castagnoli CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaManifestFrame {
    /// Coordinator node identifier sending the rollout command.
    pub coordinator_id: u32,
    /// Target node identifier (unicast) or [`OTA_TARGET_BROADCAST`] (`0xFFFF`).
    pub target_node_id: u32,
    /// Monotonic rollout identifier correlating `OM`, `OC`, and `OA`.
    pub rollout_id: u32,
    /// Target firmware image version.
    pub image_version: u32,
    /// Exact total image length in bytes.
    pub total_bytes: u32,
    /// Nominal chunk payload size in bytes (`1..=512`).
    pub chunk_size: u16,
    /// Total chunk count (`ceil(total_bytes / chunk_size)`, checked with multiplication only).
    pub total_chunks: u16,
    /// Full-image Castagnoli CRC-32C verified prior to [`OtaStagingStatus::VerifiedReady`].
    pub image_crc32c: u32,
    /// Commanded staging phase.
    pub phase: OtaStagingPhase,
    /// Manifest flags (`OM_FLAG_*`).
    pub flags: u8,
}

impl OtaManifestFrame {
    /// Validate semantic invariants with zero division and zero floating-point.
    pub const fn validate(&self) -> Result<(), OtaStagingError> {
        if self.coordinator_id == 0 || self.target_node_id == 0 || self.rollout_id == 0 {
            return Err(OtaStagingError::ZeroIdentifier);
        }
        if (self.flags & !OM_FLAGS_MASK) != 0 {
            return Err(OtaStagingError::UnknownFlags(self.flags & !OM_FLAGS_MASK));
        }
        if self.total_bytes == 0
            || self.chunk_size == 0
            || (self.chunk_size as usize) > OTA_STAGING_CHUNK_MAX_PAYLOAD
            || self.total_chunks == 0
        {
            return Err(OtaStagingError::InvalidGeometry);
        }
        let max_covered = (self.total_chunks as u64) * (self.chunk_size as u64);
        let prev_covered = ((self.total_chunks - 1) as u64) * (self.chunk_size as u64);
        let total = self.total_bytes as u64;
        if total > max_covered || total <= prev_covered {
            return Err(OtaStagingError::InvalidGeometry);
        }
        Ok(())
    }

    /// Return `true` when this manifest addresses all nodes in the fleet.
    pub const fn is_broadcast(&self) -> bool {
        self.target_node_id == OTA_TARGET_BROADCAST
    }

    /// Return `true` when this manifest applies to `node_id`.
    pub const fn matches_node(&self, node_id: u32) -> bool {
        self.target_node_id == OTA_TARGET_BROADCAST || self.target_node_id == node_id
    }

    /// Compute the exact byte offset and payload length for `chunk_idx` using zero division.
    pub const fn chunk_span(&self, chunk_idx: u16) -> Option<(usize, usize)> {
        if chunk_idx >= self.total_chunks {
            return None;
        }
        let offset = (chunk_idx as u32).saturating_mul(self.chunk_size as u32);
        if offset >= self.total_bytes {
            return None;
        }
        let rem = self.total_bytes - offset;
        let len = if rem < (self.chunk_size as u32) {
            rem as usize
        } else {
            self.chunk_size as usize
        };
        Some((offset as usize, len))
    }

    /// Encode this `"OM"` v1 frame into `dst` (must be at least [`OTA_MANIFEST_LEN`] bytes).
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, OtaStagingError> {
        self.validate()?;
        if dst.len() < OTA_MANIFEST_LEN {
            return Err(OtaStagingError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&OTA_MANIFEST_MAGIC);
        dst[2] = OTA_STAGING_VERSION;
        dst[3] = self.phase.to_wire();
        dst[4] = self.flags;
        dst[5] = 0;
        dst[6..8].copy_from_slice(&self.chunk_size.to_le_bytes());
        dst[8..12].copy_from_slice(&self.coordinator_id.to_le_bytes());
        dst[12..16].copy_from_slice(&self.target_node_id.to_le_bytes());
        dst[16..20].copy_from_slice(&self.rollout_id.to_le_bytes());
        dst[20..24].copy_from_slice(&self.image_version.to_le_bytes());
        dst[24..28].copy_from_slice(&self.total_bytes.to_le_bytes());
        dst[28..32].copy_from_slice(&self.image_crc32c.to_le_bytes());
        dst[32..34].copy_from_slice(&self.total_chunks.to_le_bytes());
        dst[34..36].copy_from_slice(&0u16.to_le_bytes());
        let crc = crc32c(&dst[0..36]);
        dst[36..40].copy_from_slice(&crc.to_le_bytes());
        Ok(OTA_MANIFEST_LEN)
    }

    /// Decode and fail-closed verify an `"OM"` v1 frame from `src`.
    pub fn decode(src: &[u8]) -> Result<Self, OtaStagingError> {
        if src.len() != OTA_MANIFEST_LEN {
            return Err(OtaStagingError::InvalidLength);
        }
        if src[0..2] != OTA_MANIFEST_MAGIC {
            return Err(OtaStagingError::BadMagic);
        }
        if src[2] != OTA_STAGING_VERSION {
            return Err(OtaStagingError::UnsupportedVersion(src[2]));
        }
        let expected_crc = u32::from_le_bytes([src[36], src[37], src[38], src[39]]);
        if crc32c(&src[0..36]) != expected_crc {
            return Err(OtaStagingError::BadCrc);
        }
        if src[5] != 0 || src[34] != 0 || src[35] != 0 {
            return Err(OtaStagingError::NonZeroReserved);
        }
        let frame = Self {
            coordinator_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            target_node_id: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            rollout_id: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
            image_version: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
            total_bytes: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
            chunk_size: u16::from_le_bytes([src[6], src[7]]),
            total_chunks: u16::from_le_bytes([src[32], src[33]]),
            image_crc32c: u32::from_le_bytes([src[28], src[29], src[30], src[31]]),
            phase: OtaStagingPhase::from_wire(src[3])?,
            flags: src[4],
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Fixed header of an `"OC"` v1 chunk frame (`20 B` on wire before `0..=512 B` payload + `4 B` CRC).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaChunkHeader {
    /// Coordinator node identifier sending the chunk.
    pub coordinator_id: u32,
    /// Target node identifier (unicast for selective retransmit or `0xFFFF` for broadcast).
    pub target_node_id: u32,
    /// Rollout identifier correlating this chunk to an active [`OtaManifestFrame`].
    pub rollout_id: u32,
    /// Zero-based chunk index (`0..total_chunks`).
    pub chunk_idx: u16,
    /// Byte length of the chunk payload (`0..=512`).
    pub payload_len: u16,
}

impl OtaChunkHeader {
    /// Validate header invariants.
    pub const fn validate(&self) -> Result<(), OtaStagingError> {
        if self.coordinator_id == 0 || self.target_node_id == 0 || self.rollout_id == 0 {
            return Err(OtaStagingError::ZeroIdentifier);
        }
        if (self.payload_len as usize) > OTA_STAGING_CHUNK_MAX_PAYLOAD {
            return Err(OtaStagingError::PayloadTooLarge(self.payload_len as usize));
        }
        Ok(())
    }

    /// Return `true` when this chunk applies to `node_id`.
    pub const fn matches_node(&self, node_id: u32) -> bool {
        self.target_node_id == OTA_TARGET_BROADCAST || self.target_node_id == node_id
    }
}

/// Compute exact wire length of an `"OC"` v1 chunk frame carrying `payload_len` bytes.
pub const fn ota_staging_chunk_wire_len(payload_len: usize) -> Option<usize> {
    if payload_len > OTA_STAGING_CHUNK_MAX_PAYLOAD {
        None
    } else {
        Some(OTA_STAGING_CHUNK_OVERHEAD + payload_len)
    }
}

/// Zero-copy decoded view of an `"OC"` v1 chunk frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaChunkView<'a> {
    /// Decoded fixed header.
    pub header: OtaChunkHeader,
    /// Borrowed zero-copy chunk payload slice (`0..=512 B`).
    pub payload: &'a [u8],
}

/// Encode an `"OC"` v1 chunk header + zero-copy payload + trailing Castagnoli CRC-32C into `dst`.
pub fn encode_ota_chunk(
    header: &OtaChunkHeader,
    payload: &[u8],
    dst: &mut [u8],
) -> Result<usize, OtaStagingError> {
    header.validate()?;
    if payload.len() != (header.payload_len as usize) {
        return Err(OtaStagingError::InvalidLength);
    }
    let total = OTA_STAGING_CHUNK_OVERHEAD + payload.len();
    if dst.len() < total {
        return Err(OtaStagingError::BufferTooSmall);
    }
    dst[0..2].copy_from_slice(&OTA_CHUNK_MAGIC);
    dst[2] = OTA_STAGING_VERSION;
    dst[3] = 0;
    dst[4..8].copy_from_slice(&header.coordinator_id.to_le_bytes());
    dst[8..12].copy_from_slice(&header.target_node_id.to_le_bytes());
    dst[12..16].copy_from_slice(&header.rollout_id.to_le_bytes());
    dst[16..18].copy_from_slice(&header.chunk_idx.to_le_bytes());
    dst[18..20].copy_from_slice(&header.payload_len.to_le_bytes());
    let payload_end = OTA_STAGING_CHUNK_HEADER_LEN + payload.len();
    dst[OTA_STAGING_CHUNK_HEADER_LEN..payload_end].copy_from_slice(payload);
    let crc = crc32c(&dst[0..payload_end]);
    dst[payload_end..total].copy_from_slice(&crc.to_le_bytes());
    Ok(total)
}

/// Decode and fail-closed verify an `"OC"` v1 chunk frame from `src` with zero copy.
pub fn decode_ota_chunk(src: &[u8]) -> Result<OtaChunkView<'_>, OtaStagingError> {
    if src.len() < OTA_STAGING_CHUNK_OVERHEAD || src.len() > OTA_STAGING_CHUNK_MAX_WIRE_LEN {
        return Err(OtaStagingError::InvalidLength);
    }
    if src[0..2] != OTA_CHUNK_MAGIC {
        return Err(OtaStagingError::BadMagic);
    }
    if src[2] != OTA_STAGING_VERSION {
        return Err(OtaStagingError::UnsupportedVersion(src[2]));
    }
    let payload_end = src.len() - OTA_STAGING_CRC_LEN;
    let expected_crc = u32::from_le_bytes([
        src[payload_end],
        src[payload_end + 1],
        src[payload_end + 2],
        src[payload_end + 3],
    ]);
    if crc32c(&src[0..payload_end]) != expected_crc {
        return Err(OtaStagingError::BadCrc);
    }
    if src[3] != 0 {
        return Err(OtaStagingError::NonZeroReserved);
    }
    let payload_len = u16::from_le_bytes([src[18], src[19]]);
    if (payload_len as usize) != payload_end - OTA_STAGING_CHUNK_HEADER_LEN {
        return Err(OtaStagingError::InvalidLength);
    }
    let header = OtaChunkHeader {
        coordinator_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
        target_node_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
        rollout_id: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
        chunk_idx: u16::from_le_bytes([src[16], src[17]]),
        payload_len,
    };
    header.validate()?;
    Ok(OtaChunkView {
        header,
        payload: &src[OTA_STAGING_CHUNK_HEADER_LEN..payload_end],
    })
}

/// Owned fixed-capacity `"OC"` v1 chunk frame (`no_std`, zero heap allocation).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaChunkFrame {
    /// Fixed chunk header.
    pub header: OtaChunkHeader,
    /// Inline fixed backing storage for chunk payload bytes (`[..header.payload_len]`).
    payload: [u8; OTA_STAGING_CHUNK_MAX_PAYLOAD],
}

impl OtaChunkFrame {
    /// Construct an owned chunk frame by copying `payload` (`0..=512 B`).
    pub fn new(
        coordinator_id: u32,
        target_node_id: u32,
        rollout_id: u32,
        chunk_idx: u16,
        payload: &[u8],
    ) -> Result<Self, OtaStagingError> {
        if payload.len() > OTA_STAGING_CHUNK_MAX_PAYLOAD {
            return Err(OtaStagingError::PayloadTooLarge(payload.len()));
        }
        let header = OtaChunkHeader {
            coordinator_id,
            target_node_id,
            rollout_id,
            chunk_idx,
            payload_len: payload.len() as u16,
        };
        header.validate()?;
        let mut buf = [0u8; OTA_STAGING_CHUNK_MAX_PAYLOAD];
        buf[..payload.len()].copy_from_slice(payload);
        Ok(Self {
            header,
            payload: buf,
        })
    }

    /// Borrow the active chunk payload bytes.
    pub fn payload(&self) -> &[u8] {
        &self.payload[..self.header.payload_len as usize]
    }

    /// Exact encoded wire length in bytes.
    pub const fn wire_len(&self) -> usize {
        OTA_STAGING_CHUNK_OVERHEAD + (self.header.payload_len as usize)
    }

    /// Encode this chunk frame into `dst`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, OtaStagingError> {
        encode_ota_chunk(&self.header, self.payload(), dst)
    }

    /// Decode an `"OC"` v1 frame into an owned [`OtaChunkFrame`].
    pub fn decode(src: &[u8]) -> Result<Self, OtaStagingError> {
        let view = decode_ota_chunk(src)?;
        let mut buf = [0u8; OTA_STAGING_CHUNK_MAX_PAYLOAD];
        buf[..view.payload.len()].copy_from_slice(view.payload);
        Ok(Self {
            header: view.header,
            payload: buf,
        })
    }
}

/// `"OA"` v1 OTA staging acknowledgment frame (`32 B` exact with trailing Castagnoli CRC-32C).
///
/// Carries a 64-bit `missing_window_mask` rooted at `first_missing_chunk`: bit `k` set to `1`
/// indicates chunk `first_missing_chunk + k` is still missing and needs selective retransmission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaAckFrame {
    /// Responding node identifier.
    pub node_id: u32,
    /// Coordinator node identifier echoed from the manifest/chunk.
    pub coordinator_id: u32,
    /// Rollout identifier being acknowledged.
    pub rollout_id: u32,
    /// Current node staging/commit/rollback status.
    pub status: OtaStagingStatus,
    /// Number of valid unique chunks received so far for this rollout.
    pub received_chunks: u16,
    /// Lowest chunk index not yet received (equals `total_chunks` once complete).
    pub first_missing_chunk: u16,
    /// Selective NACK bitmask for chunks `[first_missing_chunk .. first_missing_chunk + 64)`.
    pub missing_window_mask: u64,
}

impl OtaAckFrame {
    /// Validate ack invariants.
    pub const fn validate(&self) -> Result<(), OtaStagingError> {
        if self.node_id == 0 || self.coordinator_id == 0 || self.rollout_id == 0 {
            return Err(OtaStagingError::ZeroIdentifier);
        }
        Ok(())
    }

    /// Return `true` if `chunk_idx` is flagged missing inside `missing_window_mask`.
    pub const fn is_chunk_missing(&self, chunk_idx: u16) -> bool {
        if chunk_idx < self.first_missing_chunk {
            return false;
        }
        let delta = (chunk_idx - self.first_missing_chunk) as usize;
        if delta >= OTA_MISSING_WINDOW_BITS {
            return false;
        }
        (self.missing_window_mask & (1u64 << delta)) != 0
    }

    /// Encode this `"OA"` v1 frame into `dst` (must be at least [`OTA_STAGING_ACK_LEN`] bytes).
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, OtaStagingError> {
        self.validate()?;
        if dst.len() < OTA_STAGING_ACK_LEN {
            return Err(OtaStagingError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&OTA_STAGING_ACK_MAGIC);
        dst[2] = OTA_STAGING_VERSION;
        dst[3] = self.status.to_wire();
        dst[4..8].copy_from_slice(&self.node_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.coordinator_id.to_le_bytes());
        dst[12..16].copy_from_slice(&self.rollout_id.to_le_bytes());
        dst[16..18].copy_from_slice(&self.received_chunks.to_le_bytes());
        dst[18..20].copy_from_slice(&self.first_missing_chunk.to_le_bytes());
        dst[20..28].copy_from_slice(&self.missing_window_mask.to_le_bytes());
        let crc = crc32c(&dst[0..28]);
        dst[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(OTA_STAGING_ACK_LEN)
    }

    /// Decode and fail-closed verify an `"OA"` v1 frame from `src`.
    pub fn decode(src: &[u8]) -> Result<Self, OtaStagingError> {
        if src.len() != OTA_STAGING_ACK_LEN {
            return Err(OtaStagingError::InvalidLength);
        }
        if src[0..2] != OTA_STAGING_ACK_MAGIC {
            return Err(OtaStagingError::BadMagic);
        }
        if src[2] != OTA_STAGING_VERSION {
            return Err(OtaStagingError::UnsupportedVersion(src[2]));
        }
        let expected_crc = u32::from_le_bytes([src[28], src[29], src[30], src[31]]);
        if crc32c(&src[0..28]) != expected_crc {
            return Err(OtaStagingError::BadCrc);
        }
        let frame = Self {
            node_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            coordinator_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            rollout_id: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            status: OtaStagingStatus::from_wire(src[3])?,
            received_chunks: u16::from_le_bytes([src[16], src[17]]),
            first_missing_chunk: u16::from_le_bytes([src[18], src[19]]),
            missing_window_mask: u64::from_le_bytes([
                src[20], src[21], src[22], src[23], src[24], src[25], src[26], src[27],
            ]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn om_oc_oa_roundtrip_and_fail_closed_validation() {
        let manifest = OtaManifestFrame {
            coordinator_id: 100,
            target_node_id: OTA_TARGET_BROADCAST,
            rollout_id: 7,
            image_version: 0x0002_0100,
            total_bytes: 1_200,
            chunk_size: 512,
            total_chunks: 3,
            image_crc32c: 0xDEAD_BEEF,
            phase: OtaStagingPhase::Stage,
            flags: OM_FLAG_REQUIRE_ALL_NODES | OM_FLAG_URGENT,
        };
        assert!(manifest.is_broadcast());
        assert!(manifest.matches_node(42));
        assert_eq!(manifest.chunk_span(0), Some((0, 512)));
        assert_eq!(manifest.chunk_span(1), Some((512, 512)));
        assert_eq!(manifest.chunk_span(2), Some((1024, 176)));
        assert_eq!(manifest.chunk_span(3), None);

        let mut mbuf = [0u8; OTA_MANIFEST_LEN];
        assert_eq!(manifest.encode(&mut mbuf), Ok(OTA_MANIFEST_LEN));
        assert_eq!(OtaManifestFrame::decode(&mbuf), Ok(manifest));

        // Corrupt a manifest byte -> BadCrc.
        let mut bad_m = mbuf;
        bad_m[20] ^= 0x01;
        assert_eq!(
            OtaManifestFrame::decode(&bad_m),
            Err(OtaStagingError::BadCrc)
        );

        // Bad geometry (total_chunks doesn't match ceil(total_bytes / chunk_size)).
        let mut bad_geom = manifest;
        bad_geom.total_chunks = 4;
        assert_eq!(bad_geom.validate(), Err(OtaStagingError::InvalidGeometry));

        // Zero-copy OC chunk roundtrip (including max 512 B payload).
        let mut payload = [0u8; OTA_STAGING_CHUNK_MAX_PAYLOAD];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = (i as u8).wrapping_mul(37).wrapping_add(5);
        }
        let chunk = OtaChunkFrame::new(100, 102, 7, 1, &payload).expect("valid chunk");
        assert_eq!(chunk.wire_len(), OTA_STAGING_CHUNK_MAX_WIRE_LEN);
        assert_eq!(
            ota_staging_chunk_wire_len(OTA_STAGING_CHUNK_MAX_PAYLOAD),
            Some(OTA_STAGING_CHUNK_MAX_WIRE_LEN)
        );
        assert_eq!(
            ota_staging_chunk_wire_len(OTA_STAGING_CHUNK_MAX_PAYLOAD + 1),
            None
        );

        let mut cbuf = [0u8; OTA_STAGING_CHUNK_MAX_WIRE_LEN];
        let written = chunk.encode(&mut cbuf).expect("encode chunk");
        assert_eq!(written, OTA_STAGING_CHUNK_MAX_WIRE_LEN);
        let view = decode_ota_chunk(&cbuf[..written]).expect("zero-copy decode");
        assert_eq!(view.header, chunk.header);
        assert_eq!(view.payload, &payload[..]);
        assert_eq!(OtaChunkFrame::decode(&cbuf[..written]), Ok(chunk));

        // Corrupt a payload byte -> BadCrc fail-closed.
        let mut bad_c = cbuf;
        bad_c[OTA_STAGING_CHUNK_HEADER_LEN + 17] ^= 0x80;
        assert_eq!(
            decode_ota_chunk(&bad_c[..written]),
            Err(OtaStagingError::BadCrc)
        );

        // OA selective NACK ack roundtrip.
        let ack = OtaAckFrame {
            node_id: 102,
            coordinator_id: 100,
            rollout_id: 7,
            status: OtaStagingStatus::ChunkProgress,
            received_chunks: 10,
            first_missing_chunk: 2,
            missing_window_mask: (1u64 << 0) | (1u64 << 3) | (1u64 << 63),
        };
        assert!(!ack.is_chunk_missing(1));
        assert!(ack.is_chunk_missing(2));
        assert!(!ack.is_chunk_missing(3));
        assert!(ack.is_chunk_missing(5));
        assert!(ack.is_chunk_missing(65));
        assert!(!ack.is_chunk_missing(66));

        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf), Ok(OTA_STAGING_ACK_LEN));
        assert_eq!(OtaAckFrame::decode(&abuf), Ok(ack));

        let mut bad_a = abuf;
        bad_a[22] ^= 0x04;
        assert_eq!(OtaAckFrame::decode(&bad_a), Err(OtaStagingError::BadCrc));
    }
}
