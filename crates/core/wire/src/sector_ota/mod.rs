//! Zero-alloc `#![no_std]` 4 KiB sector-delta OTA wire codec (`"OD"` v1 [`OtaDeltaChunkFrame`]
//! and `"OA"` v1 [`OtaDeltaAck`]), delta planner, and [`OtaDeltaReceiver`].
//!
//! Streams 4 KiB flash-sector delta operations ([`SectorOp::CopyBase`], [`SectorOp::EraseFF`],
//! [`SectorOp::WriteData`]) in `<= 1024 B` chunks with per-chunk, per-sector, and whole-target
//! Castagnoli CRC-32C integrity checks, selective-ACK chunk bitmasks for dropped/corrupted chunk
//! resume, and an atomic commit gate that refuses tampered sector or target CRCs.
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `OtaDeltaChunkFrame` wire layout (`"OD"` v1, 40 B header + `0..=1024 B` payload + 4 B CRC)
//! ```text
//! [0..2]   magic          = *b"OD"
//! [2]      version        = 1
//! [3]      op             = u8 (`SectorOp`: 1=CopyBase, 2=EraseFF, 3=WriteData)
//! [4..8]   session_id     = u32 LE (!= 0)
//! [8..12]  target_crc32c  = u32 LE (whole-target Castagnoli CRC-32C over total_sectors * 4096 B)
//! [12..16] sector_crc32c  = u32 LE (Castagnoli CRC-32C over this 4096 B sector)
//! [16..18] total_sectors  = u16 LE (>= 1)
//! [18..20] sector_idx     = u16 LE (< total_sectors)
//! [20..22] src_sector     = u16 LE (CopyBase source sector index; 0 otherwise)
//! [22..24] chunk_offset   = u16 LE (byte offset within 4096 B sector; 0 for CopyBase/EraseFF)
//! [24..26] chunk_len      = u16 LE (0 for CopyBase/EraseFF; 1..=1024 for WriteData)
//! [26]     chunk_idx      = u8     (0 for CopyBase/EraseFF; 0..chunk_count for WriteData)
//! [27]     chunk_count    = u8     (1 for CopyBase/EraseFF; 1..=16 for WriteData)
//! [28..32] tx_seq         = u32 LE (sender monotonic tx sequence != 0)
//! [32..40] timestamp_us   = u64 LE (sender timestamp in microseconds)
//! [40..40+chunk_len]       chunk payload bytes
//! [end-4..end]             chunk_crc32c = u32 LE covering [0..end-4]
//! ```
//!
//! ## `OtaDeltaAck` wire layout (`"OA"` v1, 32 B exact including 4 B trailing CRC-32C)
//! ```text
//! [0..2]   magic               = *b"OA"
//! [2]      version             = 1
//! [3]      status              = u8 (`OtaDeltaAckStatus`)
//! [4..8]   node_id             = u32 LE (!= 0)
//! [8..12]  session_id          = u32 LE
//! [12..14] sector_idx          = u16 LE
//! [14..16] sectors_done        = u16 LE
//! [16..18] received_chunk_mask = u16 LE
//! [18..20] missing_chunk_mask  = u16 LE
//! [20..24] last_tx_seq         = u32 LE
//! [24..28] detail              = u32 LE (target_crc32c on Committed, error code on Rejected/Nack)
//! [28..32] ack_crc32c          = u32 LE covering [0..28]
//! ```

mod receiver;
#[cfg(test)]
mod tests;

use crate::{Crc32c, crc32c};

pub use receiver::{
    MemSectorFlash, OtaDeltaEvent, OtaDeltaReceiver, OtaDeltaRxStats, SectorFlashBackend,
};

/// Magic bytes starting every encoded [`OtaDeltaChunkFrame`]: `"OD"`.
pub const OTA_SECTOR_MAGIC: [u8; 2] = *b"OD";

/// Magic bytes starting every encoded [`OtaDeltaAck`]: `"OA"`.
pub const OTA_SECTOR_ACK_MAGIC: [u8; 2] = *b"OA";

/// Current sector-delta OTA wire format version.
pub const OTA_SECTOR_VERSION: u8 = 1;

/// Fixed 4 KiB flash sector size in bytes.
pub const OTA_SECTOR_BYTES: usize = 4_096;

/// Maximum payload bytes carried in a single [`OtaDeltaChunkFrame`] (`1024 B`).
pub const OTA_CHUNK_MAX_PAYLOAD: usize = 1_024;

/// Maximum number of chunks per 4 KiB sector (matching the `u16` selective-ACK bitmask).
pub const OTA_SECTOR_MAX_CHUNKS: usize = 16;

/// Fixed byte length of the `"OD"` v1 chunk header.
pub const OTA_CHUNK_HEADER_LEN: usize = 40;

/// Fixed byte length of the trailing Castagnoli CRC-32C.
pub const OTA_CHUNK_CRC_LEN: usize = 4;

/// Maximum encoded wire length of one [`OtaDeltaChunkFrame`] (`40 + 1024 + 4 = 1068 B`).
pub const OTA_CHUNK_MAX_WIRE_LEN: usize =
    OTA_CHUNK_HEADER_LEN + OTA_CHUNK_MAX_PAYLOAD + OTA_CHUNK_CRC_LEN;

/// Fixed encoded wire length of one [`OtaDeltaAck`] (`32 B`, including 4 B CRC-32C).
pub const OTA_ACK_LEN: usize = 32;

/// Exact encoded wire length for an `"OD"` v1 chunk carrying `payload_len` bytes.
#[must_use]
pub const fn ota_chunk_wire_len(payload_len: usize) -> usize {
    OTA_CHUNK_HEADER_LEN + payload_len + OTA_CHUNK_CRC_LEN
}

/// Returns the full `u16` chunk bitmask for `chunk_count` (`1..=16`).
#[must_use]
pub const fn ota_full_chunk_mask(chunk_count: u8) -> u16 {
    if chunk_count == 0 {
        0
    } else if chunk_count >= 16 {
        u16::MAX
    } else {
        (1_u16 << chunk_count) - 1
    }
}

/// Computes `ceil(4096 / max_chunk_bytes)` with zero integer division (`<= 16` steps).
/// Returns `None` if `max_chunk_bytes == 0`, `> 1024`, or requires more than `16` chunks.
#[must_use]
pub const fn compute_ota_chunk_count(max_chunk_bytes: usize) -> Option<u8> {
    if max_chunk_bytes == 0 || max_chunk_bytes > OTA_CHUNK_MAX_PAYLOAD {
        return None;
    }
    let mut rem = OTA_SECTOR_BYTES;
    let mut count = 0_usize;
    while rem > 0 {
        count += 1;
        if count > OTA_SECTOR_MAX_CHUNKS {
            return None;
        }
        if rem <= max_chunk_bytes {
            break;
        }
        rem -= max_chunk_bytes;
    }
    Some(count as u8)
}

/// Errors produced when validating, encoding, decoding, or applying sector-delta OTA frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaDeltaError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required by header, payload, or CRC trailer.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"OD"` or `b"OA"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Unrecognized [`SectorOp`] or [`OtaDeltaAckStatus`] discriminant.
    InvalidOp,
    /// Invalid header bounds or inconsistent session metadata.
    InvalidHeader,
    /// Per-chunk or ACK wire Castagnoli CRC-32C check failed.
    BadChunkCrc,
    /// Reassembled 4 KiB sector failed its per-sector Castagnoli CRC-32C check.
    BadSectorCrc,
    /// Whole-target Castagnoli CRC-32C check failed at the atomic commit gate.
    BadTargetCrc,
    /// `total_sectors` exceeds receiver `MAX_SECTORS` capacity.
    TooManySectors,
    /// Underlying flash backend read/write/commit failed.
    BackendError,
}

impl OtaDeltaError {
    /// Stable numeric code carried in [`OtaDeltaAck::detail`] on `NackChunk` / `Rejected`.
    #[must_use]
    pub const fn code(self) -> u32 {
        match self {
            Self::BufferTooSmall => 1,
            Self::Truncated => 2,
            Self::TrailingBytes => 3,
            Self::BadMagic => 4,
            Self::UnsupportedVersion => 5,
            Self::InvalidOp => 6,
            Self::InvalidHeader => 7,
            Self::BadChunkCrc => 8,
            Self::BadSectorCrc => 9,
            Self::BadTargetCrc => 10,
            Self::TooManySectors => 11,
            Self::BackendError => 12,
        }
    }
}

/// 4 KiB flash-sector delta operation carried by [`OtaDeltaChunkFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SectorOp {
    /// Copy an unchanged 4 KiB sector directly from the active base flash slot.
    CopyBase = 1,
    /// Erase a 4 KiB target sector to `0xFF` without transmitting payload bytes.
    EraseFF = 2,
    /// Write a modified 4 KiB sector streamed across `1..=16` chunks (`<= 1024 B` each).
    WriteData = 3,
}

impl SectorOp {
    /// Decodes a wire discriminant into [`SectorOp`].
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::InvalidOp`].
    pub const fn from_u8(raw: u8) -> Result<Self, OtaDeltaError> {
        match raw {
            1 => Ok(Self::CopyBase),
            2 => Ok(Self::EraseFF),
            3 => Ok(Self::WriteData),
            _ => Err(OtaDeltaError::InvalidOp),
        }
    }
}

/// Header metadata carried in every `"OD"` v1 [`OtaDeltaChunkFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaDeltaChunkHeader {
    /// Sector operation (`CopyBase`, `EraseFF`, or `WriteData`).
    pub op: SectorOp,
    /// Non-zero OTA session identifier.
    pub session_id: u32,
    /// Whole-target Castagnoli CRC-32C covering all `total_sectors * 4096` bytes.
    pub target_crc32c: u32,
    /// Castagnoli CRC-32C covering this reconstructed 4096-byte sector.
    pub sector_crc32c: u32,
    /// Total 4 KiB sectors in the target image (`>= 1`).
    pub total_sectors: u16,
    /// Target sector index (`0..total_sectors`).
    pub sector_idx: u16,
    /// Source sector index in the active base slot (`0` unless `op == SectorOp::CopyBase`).
    pub src_sector: u16,
    /// Byte offset inside the 4 KiB sector (`0` for `CopyBase` / `EraseFF`).
    pub chunk_offset: u16,
    /// Payload byte length (`0` for `CopyBase` / `EraseFF`; `1..=1024` for `WriteData`).
    pub chunk_len: u16,
    /// Zero-based chunk index (`0` for `CopyBase` / `EraseFF`; `0..chunk_count` for `WriteData`).
    pub chunk_idx: u8,
    /// Total chunks in this sector (`1` for `CopyBase` / `EraseFF`; `1..=16` for `WriteData`).
    pub chunk_count: u8,
    /// Sender monotonic transmission sequence (`!= 0`).
    pub tx_seq: u32,
    /// Sender timestamp in microseconds.
    pub timestamp_us: u64,
}

impl OtaDeltaChunkHeader {
    /// Validates all header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), OtaDeltaError> {
        if self.session_id == 0
            || self.tx_seq == 0
            || self.total_sectors == 0
            || self.sector_idx >= self.total_sectors
        {
            return Err(OtaDeltaError::InvalidHeader);
        }
        match self.op {
            SectorOp::CopyBase => {
                if self.chunk_offset != 0
                    || self.chunk_len != 0
                    || self.chunk_idx != 0
                    || self.chunk_count != 1
                {
                    return Err(OtaDeltaError::InvalidHeader);
                }
            }
            SectorOp::EraseFF => {
                if self.src_sector != 0
                    || self.chunk_offset != 0
                    || self.chunk_len != 0
                    || self.chunk_idx != 0
                    || self.chunk_count != 1
                {
                    return Err(OtaDeltaError::InvalidHeader);
                }
            }
            SectorOp::WriteData => {
                if self.src_sector != 0
                    || self.chunk_len == 0
                    || (self.chunk_len as usize) > OTA_CHUNK_MAX_PAYLOAD
                    || self.chunk_count == 0
                    || (self.chunk_count as usize) > OTA_SECTOR_MAX_CHUNKS
                    || self.chunk_idx >= self.chunk_count
                {
                    return Err(OtaDeltaError::InvalidHeader);
                }
                let end = (self.chunk_offset as usize) + (self.chunk_len as usize);
                if end > OTA_SECTOR_BYTES {
                    return Err(OtaDeltaError::InvalidHeader);
                }
            }
        }
        Ok(())
    }
}

/// Zero-copy view of one `"OD"` v1 sector-delta OTA chunk frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaDeltaChunkFrame<'a> {
    /// Validated chunk header.
    pub header: OtaDeltaChunkHeader,
    /// Borrowed payload slice (`payload.len() == header.chunk_len as usize`).
    pub payload: &'a [u8],
}

impl<'a> OtaDeltaChunkFrame<'a> {
    /// Encodes this `"OD"` v1 chunk frame into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::InvalidHeader`] or [`OtaDeltaError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, OtaDeltaError> {
        self.header.validate()?;
        if self.payload.len() != usize::from(self.header.chunk_len) {
            return Err(OtaDeltaError::InvalidHeader);
        }
        let total = ota_chunk_wire_len(self.payload.len());
        if dst.len() < total {
            return Err(OtaDeltaError::BufferTooSmall);
        }
        let h = &self.header;
        dst[0..2].copy_from_slice(&OTA_SECTOR_MAGIC);
        dst[2] = OTA_SECTOR_VERSION;
        dst[3] = h.op as u8;
        dst[4..8].copy_from_slice(&h.session_id.to_le_bytes());
        dst[8..12].copy_from_slice(&h.target_crc32c.to_le_bytes());
        dst[12..16].copy_from_slice(&h.sector_crc32c.to_le_bytes());
        dst[16..18].copy_from_slice(&h.total_sectors.to_le_bytes());
        dst[18..20].copy_from_slice(&h.sector_idx.to_le_bytes());
        dst[20..22].copy_from_slice(&h.src_sector.to_le_bytes());
        dst[22..24].copy_from_slice(&h.chunk_offset.to_le_bytes());
        dst[24..26].copy_from_slice(&h.chunk_len.to_le_bytes());
        dst[26] = h.chunk_idx;
        dst[27] = h.chunk_count;
        dst[28..32].copy_from_slice(&h.tx_seq.to_le_bytes());
        dst[32..40].copy_from_slice(&h.timestamp_us.to_le_bytes());
        let body_end = OTA_CHUNK_HEADER_LEN + self.payload.len();
        if !self.payload.is_empty() {
            dst[OTA_CHUNK_HEADER_LEN..body_end].copy_from_slice(self.payload);
        }
        let crc = crc32c(&dst[..body_end]);
        dst[body_end..total].copy_from_slice(&crc.to_le_bytes());
        Ok(total)
    }

    /// Decodes and validates one `"OD"` v1 chunk frame from `src` (fail-closed).
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError`].
    pub fn decode(src: &'a [u8]) -> Result<Self, OtaDeltaError> {
        if src.len() < OTA_CHUNK_HEADER_LEN + OTA_CHUNK_CRC_LEN {
            return Err(OtaDeltaError::Truncated);
        }
        if src[0..2] != OTA_SECTOR_MAGIC {
            return Err(OtaDeltaError::BadMagic);
        }
        if src[2] != OTA_SECTOR_VERSION {
            return Err(OtaDeltaError::UnsupportedVersion);
        }
        let op = SectorOp::from_u8(src[3])?;
        let header = OtaDeltaChunkHeader {
            op,
            session_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            target_crc32c: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            sector_crc32c: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            total_sectors: u16::from_le_bytes([src[16], src[17]]),
            sector_idx: u16::from_le_bytes([src[18], src[19]]),
            src_sector: u16::from_le_bytes([src[20], src[21]]),
            chunk_offset: u16::from_le_bytes([src[22], src[23]]),
            chunk_len: u16::from_le_bytes([src[24], src[25]]),
            chunk_idx: src[26],
            chunk_count: src[27],
            tx_seq: u32::from_le_bytes([src[28], src[29], src[30], src[31]]),
            timestamp_us: u64::from_le_bytes([
                src[32], src[33], src[34], src[35], src[36], src[37], src[38], src[39],
            ]),
        };
        header.validate()?;

        let expected = ota_chunk_wire_len(usize::from(header.chunk_len));
        if src.len() < expected {
            return Err(OtaDeltaError::Truncated);
        }
        if src.len() > expected {
            return Err(OtaDeltaError::TrailingBytes);
        }
        let body_end = expected - OTA_CHUNK_CRC_LEN;
        let want_crc = u32::from_le_bytes([
            src[body_end],
            src[body_end + 1],
            src[body_end + 2],
            src[body_end + 3],
        ]);
        if crc32c(&src[..body_end]) != want_crc {
            return Err(OtaDeltaError::BadChunkCrc);
        }
        Ok(Self {
            header,
            payload: &src[OTA_CHUNK_HEADER_LEN..body_end],
        })
    }
}

/// Selective-ACK status carried in `"OA"` v1 [`OtaDeltaAck`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OtaDeltaAckStatus {
    /// Chunk accepted; `received_chunk_mask` and `missing_chunk_mask` report sector progress.
    ChunkAck = 1,
    /// Full 4 KiB sector verified against `sector_crc32c` and written to target flash.
    SectorComplete = 2,
    /// Dropped/tampered chunk or bad sector CRC; sender should retransmit `missing_chunk_mask`.
    NackChunk = 3,
    /// All sectors verified and whole-target Castagnoli CRC-32C passed atomic commit gate.
    Committed = 4,
    /// Atomic commit gate or session refused fail-closed; active firmware remains untouched.
    Rejected = 5,
}

impl OtaDeltaAckStatus {
    /// Decodes a wire discriminant into [`OtaDeltaAckStatus`].
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::InvalidOp`].
    pub const fn from_u8(raw: u8) -> Result<Self, OtaDeltaError> {
        match raw {
            1 => Ok(Self::ChunkAck),
            2 => Ok(Self::SectorComplete),
            3 => Ok(Self::NackChunk),
            4 => Ok(Self::Committed),
            5 => Ok(Self::Rejected),
            _ => Err(OtaDeltaError::InvalidOp),
        }
    }
}

/// Fixed 32-byte selective acknowledgement frame (`"OA"` v1) with trailing Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaDeltaAck {
    /// Acknowledgement status.
    pub status: OtaDeltaAckStatus,
    /// Acknowledging MCU `node_id` (`!= 0`).
    pub node_id: u32,
    /// OTA session identifier (`0` only if an incoming frame could not be decoded).
    pub session_id: u32,
    /// Sector index this selective ACK refers to.
    pub sector_idx: u16,
    /// Total verified sectors completed so far in this session.
    pub sectors_done: u16,
    /// Bitmask of chunks received for `sector_idx`.
    pub received_chunk_mask: u16,
    /// Bitmask of chunks still missing for `sector_idx` (`0` when complete).
    pub missing_chunk_mask: u16,
    /// Sender `tx_seq` echoed for latency / RTT measurement.
    pub last_tx_seq: u32,
    /// Verified `target_crc32c` on `Committed`, [`OtaDeltaError::code`] on `NackChunk`/`Rejected`,
    /// or `0`.
    pub detail: u32,
}

impl OtaDeltaAck {
    /// Encodes this 32-byte `"OA"` v1 ACK into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::InvalidHeader`] or [`OtaDeltaError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, OtaDeltaError> {
        if self.node_id == 0 {
            return Err(OtaDeltaError::InvalidHeader);
        }
        if dst.len() < OTA_ACK_LEN {
            return Err(OtaDeltaError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&OTA_SECTOR_ACK_MAGIC);
        dst[2] = OTA_SECTOR_VERSION;
        dst[3] = self.status as u8;
        dst[4..8].copy_from_slice(&self.node_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.session_id.to_le_bytes());
        dst[12..14].copy_from_slice(&self.sector_idx.to_le_bytes());
        dst[14..16].copy_from_slice(&self.sectors_done.to_le_bytes());
        dst[16..18].copy_from_slice(&self.received_chunk_mask.to_le_bytes());
        dst[18..20].copy_from_slice(&self.missing_chunk_mask.to_le_bytes());
        dst[20..24].copy_from_slice(&self.last_tx_seq.to_le_bytes());
        dst[24..28].copy_from_slice(&self.detail.to_le_bytes());
        let crc = crc32c(&dst[..28]);
        dst[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(OTA_ACK_LEN)
    }

    /// Decodes and validates an exact 32-byte `"OA"` v1 [`OtaDeltaAck`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError`].
    pub fn decode(src: &[u8]) -> Result<Self, OtaDeltaError> {
        if src.len() < OTA_ACK_LEN {
            return Err(OtaDeltaError::Truncated);
        }
        if src.len() > OTA_ACK_LEN {
            return Err(OtaDeltaError::TrailingBytes);
        }
        if src[0..2] != OTA_SECTOR_ACK_MAGIC {
            return Err(OtaDeltaError::BadMagic);
        }
        if src[2] != OTA_SECTOR_VERSION {
            return Err(OtaDeltaError::UnsupportedVersion);
        }
        let want_crc = u32::from_le_bytes([src[28], src[29], src[30], src[31]]);
        if crc32c(&src[..28]) != want_crc {
            return Err(OtaDeltaError::BadChunkCrc);
        }
        let status = OtaDeltaAckStatus::from_u8(src[3])?;
        let node_id = u32::from_le_bytes([src[4], src[5], src[6], src[7]]);
        if node_id == 0 {
            return Err(OtaDeltaError::InvalidHeader);
        }
        Ok(Self {
            status,
            node_id,
            session_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            sector_idx: u16::from_le_bytes([src[12], src[13]]),
            sectors_done: u16::from_le_bytes([src[14], src[15]]),
            received_chunk_mask: u16::from_le_bytes([src[16], src[17]]),
            missing_chunk_mask: u16::from_le_bytes([src[18], src[19]]),
            last_tx_seq: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
            detail: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
        })
    }
}

/// Planned delta operation and CRC-32C for one 4 KiB flash sector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SectorPlanEntry {
    /// Selected delta operation (`CopyBase`, `EraseFF`, or `WriteData`).
    pub op: SectorOp,
    /// Source base sector index for [`SectorOp::CopyBase`] (`0` otherwise).
    pub src_sector: u16,
    /// Castagnoli CRC-32C of the target 4 KiB sector.
    pub sector_crc32c: u32,
}

impl SectorPlanEntry {
    /// Default empty placeholder for fixed-size arrays.
    pub const EMPTY: Self = Self {
        op: SectorOp::EraseFF,
        src_sector: 0,
        sector_crc32c: 0,
    };
}

/// Summary produced by [`plan_sector_delta`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SectorDeltaPlan<const MAX_SECTORS: usize> {
    /// Total number of 4 KiB sectors in the target image (`1..=MAX_SECTORS`).
    pub total_sectors: u16,
    /// Whole-target Castagnoli CRC-32C over all `total_sectors * 4096` target bytes.
    pub target_crc32c: u32,
    /// Number of unchanged sectors planned as [`SectorOp::CopyBase`].
    pub copy_sectors: u16,
    /// Number of erased `0xFF` sectors planned as [`SectorOp::EraseFF`].
    pub erase_sectors: u16,
    /// Number of modified sectors planned as [`SectorOp::WriteData`].
    pub write_sectors: u16,
    /// Per-sector operations (`entries[0..total_sectors]`).
    pub entries: [SectorPlanEntry; MAX_SECTORS],
}

/// Plans a 4 KiB sector-delta update comparing `base` against `target` with zero heap allocation.
///
/// Classifies each target sector as:
/// - [`SectorOp::CopyBase`] when equal to the same-index base sector (or any earlier matching base
///   sector),
/// - [`SectorOp::EraseFF`] when all 4096 target bytes are `0xFF`,
/// - [`SectorOp::WriteData`] otherwise.
///
/// # Errors
///
/// [`OtaDeltaError::InvalidHeader`] if `target` is empty or [`OtaDeltaError::TooManySectors`] if
/// `target.len() > MAX_SECTORS`.
pub fn plan_sector_delta<const MAX_SECTORS: usize>(
    base: &[[u8; OTA_SECTOR_BYTES]],
    target: &[[u8; OTA_SECTOR_BYTES]],
) -> Result<SectorDeltaPlan<MAX_SECTORS>, OtaDeltaError> {
    if target.is_empty() {
        return Err(OtaDeltaError::InvalidHeader);
    }
    if target.len() > MAX_SECTORS || target.len() > usize::from(u16::MAX) {
        return Err(OtaDeltaError::TooManySectors);
    }

    let mut entries = [SectorPlanEntry::EMPTY; MAX_SECTORS];
    let mut whole_crc = Crc32c::new();
    let mut copy_sectors = 0_u16;
    let mut erase_sectors = 0_u16;
    let mut write_sectors = 0_u16;

    for (idx, tsec) in target.iter().enumerate() {
        whole_crc.update(tsec);
        let sector_crc32c = crc32c(tsec);

        if base.get(idx).is_some_and(|b| b == tsec) {
            entries[idx] = SectorPlanEntry {
                op: SectorOp::CopyBase,
                src_sector: idx as u16,
                sector_crc32c,
            };
            copy_sectors += 1;
        } else if tsec.iter().all(|&b| b == 0xFF) {
            entries[idx] = SectorPlanEntry {
                op: SectorOp::EraseFF,
                src_sector: 0,
                sector_crc32c,
            };
            erase_sectors += 1;
        } else {
            entries[idx] = SectorPlanEntry {
                op: SectorOp::WriteData,
                src_sector: 0,
                sector_crc32c,
            };
            write_sectors += 1;
        }
    }

    Ok(SectorDeltaPlan {
        total_sectors: target.len() as u16,
        target_crc32c: whole_crc.finish(),
        copy_sectors,
        erase_sectors,
        write_sectors,
        entries,
    })
}
