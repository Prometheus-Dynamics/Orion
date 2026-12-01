//! Zero-alloc `#![no_std]` 4 KiB block-diff OTA patch wire codec and diff planner.
//!
//! Encodes and validates streaming block-level firmware delta patches that reconstruct a target
//! image into an inactive flash slot by copying unchanged blocks from the active slot
//! ([`CopyBlock`]) and writing changed blocks with Castagnoli CRC-32C integrity checks
//! ([`WriteBlock`] or sub-block [`WriteChunk`] for constrained links), followed by whole-image
//! SHA-256 verification on [`DeltaCommit`].
//!
//! ## Wire formats (all little-endian, fail-closed)
//!
//! Every patch frame begins with a 4-byte prefix `[b'O', b'P', version=1, op]`:
//! - `op = 1` [`DeltaBegin`] (88 B exact): `transfer_id`, power-of-two `block_size` (default
//!   4096), `flags=0`, `base_size`, `target_size`, `total_ops`, `base_sha256[32]`,
//!   `target_sha256[32]`.
//! - `op = 2` [`CopyBlock`] (16 B exact): `transfer_id`, `src_block`, `dst_block`.
//! - `op = 3` [`WriteBlock`] (`18 + data_len` B): `transfer_id`, `dst_block`, `crc32c`,
//!   `data_len`, `data[data_len]`.
//! - `op = 4` [`WriteChunk`] (`22 + data_len` B): `transfer_id`, `dst_block`, `offset_in_block`,
//!   `data_len`, `block_crc32c`, `chunk_crc16`, `data[data_len]`.
//! - `op = 5` [`DeltaCommit`] (12 B exact): `transfer_id`, `expected_ops`.
//!
//! Every acknowledgement frame [`DeltaAck`] is 16 bytes exact (`[b'O', b'A', version=1, status]`).
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{WireWriter, has_magic, rd_array, rd_slice, rd_u8, rd_u16, rd_u32};
use crate::crc32c;

mod diff;

pub use diff::{DeltaPlanSummary, PlannedOp, diff_blocks};

/// Magic bytes starting every delta patch wire frame: `"OP"`.
pub const OTA_DELTA_MAGIC: [u8; 2] = *b"OP";

/// Magic bytes starting every delta acknowledgement frame: `"OA"`.
pub const OTA_DELTA_ACK_MAGIC: [u8; 2] = *b"OA";

/// Current delta patch wire format version.
pub const OTA_DELTA_VERSION: u8 = 1;

/// Standard 4 KiB block-diff patch block size.
pub const DEFAULT_BLOCK_SIZE: u16 = 4_096;

/// Minimum supported power-of-two block size (256 B).
pub const MIN_BLOCK_SIZE: u16 = 256;

/// Maximum supported power-of-two block size (16 KiB).
pub const MAX_BLOCK_SIZE: u16 = 16_384;

/// Fixed wire length of [`DeltaBegin`].
pub const DELTA_BEGIN_LEN: usize = 88;

/// Fixed wire length of [`CopyBlock`].
pub const DELTA_COPY_BLOCK_LEN: usize = 16;

/// Fixed header length preceding payload bytes in [`WriteBlock`].
pub const DELTA_WRITE_HEADER_LEN: usize = 18;

/// Fixed header length preceding payload bytes in [`WriteChunk`].
pub const DELTA_CHUNK_HEADER_LEN: usize = 22;

/// Fixed wire length of [`DeltaCommit`].
pub const DELTA_COMMIT_LEN: usize = 12;

/// Fixed wire length of [`DeltaAck`].
pub const DELTA_ACK_LEN: usize = 16;

mod op {
    pub const BEGIN: u8 = 1;
    pub const COPY_BLOCK: u8 = 2;
    pub const WRITE_BLOCK: u8 = 3;
    pub const WRITE_CHUNK: u8 = 4;
    pub const COMMIT: u8 = 5;
}

/// Errors produced when validating, encoding, decoding, or planning delta patches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input frame is shorter than its required header or declared payload.
    Truncated,
    /// Input frame has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"OP"` or `b"OA"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Unknown opcode or status value.
    UnknownOp,
    /// Block size is not a power of two within `256..=16384`.
    InvalidBlockSize,
    /// Non-zero reserved flags or zero transfer/target size/ops.
    InvalidHeader,
    /// Castagnoli CRC-32C check failed on a [`WriteBlock`] or [`WriteChunk`] payload.
    BadBlockCrc,
}

/// Returns `log2(block_size)` if `block_size` is a valid power of two in `256..=16384`.
#[must_use]
pub const fn block_size_shift(block_size: u16) -> Option<u32> {
    if block_size < MIN_BLOCK_SIZE
        || block_size > MAX_BLOCK_SIZE
        || (block_size & block_size.wrapping_sub(1)) != 0
    {
        return None;
    }
    Some(block_size.trailing_zeros())
}

/// Starts a streaming block-diff OTA transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaBegin {
    /// Non-zero sender-chosen transfer identifier.
    pub transfer_id: u32,
    /// Power-of-two block size in bytes (standard: `4096`).
    pub block_size: u16,
    /// Reserved flags (must be `0` in version 1).
    pub flags: u16,
    /// Expected length of the currently active base image in bytes.
    pub base_size: u32,
    /// Exact length of the reconstructed target image in bytes (`> 0`).
    pub target_size: u32,
    /// Total number of block operations (`CopyBlock` + `WriteBlock`/`WriteChunk` blocks).
    pub total_ops: u32,
    /// Expected SHA-256 of the active base image (`[0; 32]` skips base digest check).
    pub base_sha256: [u8; 32],
    /// Required SHA-256 of the reconstructed target image.
    pub target_sha256: [u8; 32],
}

impl DeltaBegin {
    /// Validates all header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`DeltaError::InvalidBlockSize`] or [`DeltaError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), DeltaError> {
        if block_size_shift(self.block_size).is_none() {
            return Err(DeltaError::InvalidBlockSize);
        }
        if self.transfer_id == 0 || self.flags != 0 || self.target_size == 0 || self.total_ops == 0
        {
            return Err(DeltaError::InvalidHeader);
        }
        Ok(())
    }

    /// Encodes this `Begin` frame into `dst` (88 bytes).
    ///
    /// # Errors
    ///
    /// [`DeltaError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DeltaError> {
        self.validate()?;
        if dst.len() < DELTA_BEGIN_LEN {
            return Err(DeltaError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&OTA_DELTA_MAGIC)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u8(OTA_DELTA_VERSION).ok_or(DeltaError::BufferTooSmall)?;
        w.u8(op::BEGIN).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.transfer_id).ok_or(DeltaError::BufferTooSmall)?;
        w.u16(self.block_size).ok_or(DeltaError::BufferTooSmall)?;
        w.u16(self.flags).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.base_size).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.target_size).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.total_ops).ok_or(DeltaError::BufferTooSmall)?;
        w.bytes(&self.base_sha256)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.bytes(&self.target_sha256)
            .ok_or(DeltaError::BufferTooSmall)?;
        Ok(DELTA_BEGIN_LEN)
    }
}

/// Copies one unchanged block from the active slot (`src_block`) to the target slot (`dst_block`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CopyBlock {
    /// Transfer identifier matching [`DeltaBegin::transfer_id`].
    pub transfer_id: u32,
    /// Source block index in the active flash slot.
    pub src_block: u32,
    /// Destination block index in the target flash slot.
    pub dst_block: u32,
}

impl CopyBlock {
    /// Encodes this `CopyBlock` frame into `dst` (16 bytes).
    ///
    /// # Errors
    ///
    /// [`DeltaError::InvalidHeader`] or [`DeltaError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DeltaError> {
        if self.transfer_id == 0 {
            return Err(DeltaError::InvalidHeader);
        }
        if dst.len() < DELTA_COPY_BLOCK_LEN {
            return Err(DeltaError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&OTA_DELTA_MAGIC)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u8(OTA_DELTA_VERSION).ok_or(DeltaError::BufferTooSmall)?;
        w.u8(op::COPY_BLOCK).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.transfer_id).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.src_block).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.dst_block).ok_or(DeltaError::BufferTooSmall)?;
        Ok(DELTA_COPY_BLOCK_LEN)
    }
}

/// Writes one changed block into the target slot with Castagnoli CRC-32C verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteBlock<'a> {
    /// Transfer identifier matching [`DeltaBegin::transfer_id`].
    pub transfer_id: u32,
    /// Destination block index in the target flash slot.
    pub dst_block: u32,
    /// Castagnoli CRC-32C of `data`.
    pub crc32c: u32,
    /// Exact changed block payload bytes (`1..=block_size`).
    pub data: &'a [u8],
}

impl<'a> WriteBlock<'a> {
    /// Builds a [`WriteBlock`] computing its Castagnoli CRC-32C automatically.
    #[must_use]
    pub fn new(transfer_id: u32, dst_block: u32, data: &'a [u8]) -> Self {
        Self {
            transfer_id,
            dst_block,
            crc32c: crc32c(data),
            data,
        }
    }

    /// Encodes this `WriteBlock` frame into `dst` (`18 + data.len()` bytes).
    ///
    /// # Errors
    ///
    /// [`DeltaError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DeltaError> {
        let len_u16 = u16::try_from(self.data.len()).map_err(|_| DeltaError::InvalidHeader)?;
        if self.transfer_id == 0 || len_u16 == 0 || len_u16 > MAX_BLOCK_SIZE {
            return Err(DeltaError::InvalidHeader);
        }
        let total = DELTA_WRITE_HEADER_LEN + self.data.len();
        if dst.len() < total {
            return Err(DeltaError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&OTA_DELTA_MAGIC)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u8(OTA_DELTA_VERSION).ok_or(DeltaError::BufferTooSmall)?;
        w.u8(op::WRITE_BLOCK).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.transfer_id).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.dst_block).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.crc32c).ok_or(DeltaError::BufferTooSmall)?;
        w.u16(len_u16).ok_or(DeltaError::BufferTooSmall)?;
        w.bytes(self.data).ok_or(DeltaError::BufferTooSmall)?;
        Ok(total)
    }
}

/// Streams a sub-chunk of a changed block for links whose MTU is smaller than `block_size`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteChunk<'a> {
    /// Transfer identifier matching [`DeltaBegin::transfer_id`].
    pub transfer_id: u32,
    /// Destination block index in the target flash slot.
    pub dst_block: u32,
    /// Byte offset within `dst_block`.
    pub offset_in_block: u16,
    /// Castagnoli CRC-32C of the complete `dst_block`.
    pub block_crc32c: u32,
    /// Low 16 bits of the Castagnoli CRC-32C of this sub-chunk's `data`.
    pub chunk_crc16: u16,
    /// Sub-chunk payload bytes (`>= 1`).
    pub data: &'a [u8],
}

impl<'a> WriteChunk<'a> {
    /// Builds a [`WriteChunk`] computing `chunk_crc16` automatically.
    #[must_use]
    pub fn new(
        transfer_id: u32,
        dst_block: u32,
        offset_in_block: u16,
        block_crc32c: u32,
        data: &'a [u8],
    ) -> Self {
        Self {
            transfer_id,
            dst_block,
            offset_in_block,
            block_crc32c,
            chunk_crc16: (crc32c(data) & 0xFFFF) as u16,
            data,
        }
    }

    /// Encodes this `WriteChunk` frame into `dst` (`22 + data.len()` bytes).
    ///
    /// # Errors
    ///
    /// [`DeltaError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DeltaError> {
        let len_u16 = u16::try_from(self.data.len()).map_err(|_| DeltaError::InvalidHeader)?;
        if self.transfer_id == 0 || len_u16 == 0 || len_u16 > MAX_BLOCK_SIZE {
            return Err(DeltaError::InvalidHeader);
        }
        let total = DELTA_CHUNK_HEADER_LEN + self.data.len();
        if dst.len() < total {
            return Err(DeltaError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&OTA_DELTA_MAGIC)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u8(OTA_DELTA_VERSION).ok_or(DeltaError::BufferTooSmall)?;
        w.u8(op::WRITE_CHUNK).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.transfer_id).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.dst_block).ok_or(DeltaError::BufferTooSmall)?;
        w.u16(self.offset_in_block)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u16(len_u16).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.block_crc32c).ok_or(DeltaError::BufferTooSmall)?;
        w.u16(self.chunk_crc16).ok_or(DeltaError::BufferTooSmall)?;
        w.bytes(self.data).ok_or(DeltaError::BufferTooSmall)?;
        Ok(total)
    }
}

/// Finalizes a delta transfer and triggers whole-image SHA-256 + `ImageGuard` verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaCommit {
    /// Transfer identifier matching [`DeltaBegin::transfer_id`].
    pub transfer_id: u32,
    /// Total block operations expected to have been applied.
    pub expected_ops: u32,
}

impl DeltaCommit {
    /// Encodes this `Commit` frame into `dst` (12 bytes).
    ///
    /// # Errors
    ///
    /// [`DeltaError::InvalidHeader`] or [`DeltaError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DeltaError> {
        if self.transfer_id == 0 || self.expected_ops == 0 {
            return Err(DeltaError::InvalidHeader);
        }
        if dst.len() < DELTA_COMMIT_LEN {
            return Err(DeltaError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&OTA_DELTA_MAGIC)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u8(OTA_DELTA_VERSION).ok_or(DeltaError::BufferTooSmall)?;
        w.u8(op::COMMIT).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.transfer_id).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.expected_ops).ok_or(DeltaError::BufferTooSmall)?;
        Ok(DELTA_COMMIT_LEN)
    }
}

/// Decoded zero-copy view of any streaming delta patch wire frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaFrame<'a> {
    /// Begin transfer and erase inactive target slot.
    Begin(DeltaBegin),
    /// Copy one unchanged block from active slot to target slot.
    CopyBlock(CopyBlock),
    /// Write one changed block (CRC-32C already verified).
    WriteBlock(WriteBlock<'a>),
    /// Write one sub-chunk of a changed block (sub-chunk CRC-16 already verified).
    WriteChunk(WriteChunk<'a>),
    /// Verify whole-image SHA-256 + `ImageGuard` and mark target slot bootable on trial.
    Commit(DeltaCommit),
}

#[inline]
const fn check_exact_len(actual: usize, expected: usize) -> Result<(), DeltaError> {
    if actual < expected {
        Err(DeltaError::Truncated)
    } else if actual > expected {
        Err(DeltaError::TrailingBytes)
    } else {
        Ok(())
    }
}

impl<'a> DeltaFrame<'a> {
    /// Decodes and validates a delta patch wire frame (fail-closed, verifying CRC-32C on data).
    ///
    /// # Errors
    ///
    /// [`DeltaError`].
    pub fn decode(src: &'a [u8]) -> Result<Self, DeltaError> {
        if src.len() < 4 {
            return Err(DeltaError::Truncated);
        }
        if !has_magic(src, OTA_DELTA_MAGIC) {
            return Err(DeltaError::BadMagic);
        }
        if rd_u8(src, 2) != Some(OTA_DELTA_VERSION) {
            return Err(DeltaError::UnsupportedVersion);
        }
        match rd_u8(src, 3).ok_or(DeltaError::Truncated)? {
            op::BEGIN => {
                check_exact_len(src.len(), DELTA_BEGIN_LEN)?;
                let begin = DeltaBegin {
                    transfer_id: rd_u32(src, 4).ok_or(DeltaError::Truncated)?,
                    block_size: rd_u16(src, 8).ok_or(DeltaError::Truncated)?,
                    flags: rd_u16(src, 10).ok_or(DeltaError::Truncated)?,
                    base_size: rd_u32(src, 12).ok_or(DeltaError::Truncated)?,
                    target_size: rd_u32(src, 16).ok_or(DeltaError::Truncated)?,
                    total_ops: rd_u32(src, 20).ok_or(DeltaError::Truncated)?,
                    base_sha256: rd_array::<32>(src, 24).ok_or(DeltaError::Truncated)?,
                    target_sha256: rd_array::<32>(src, 56).ok_or(DeltaError::Truncated)?,
                };
                begin.validate()?;
                Ok(Self::Begin(begin))
            }
            op::COPY_BLOCK => {
                check_exact_len(src.len(), DELTA_COPY_BLOCK_LEN)?;
                let transfer_id = rd_u32(src, 4).ok_or(DeltaError::Truncated)?;
                if transfer_id == 0 {
                    return Err(DeltaError::InvalidHeader);
                }
                Ok(Self::CopyBlock(CopyBlock {
                    transfer_id,
                    src_block: rd_u32(src, 8).ok_or(DeltaError::Truncated)?,
                    dst_block: rd_u32(src, 12).ok_or(DeltaError::Truncated)?,
                }))
            }
            op::WRITE_BLOCK => {
                if src.len() < DELTA_WRITE_HEADER_LEN {
                    return Err(DeltaError::Truncated);
                }
                let transfer_id = rd_u32(src, 4).ok_or(DeltaError::Truncated)?;
                let dst_block = rd_u32(src, 8).ok_or(DeltaError::Truncated)?;
                let want_crc = rd_u32(src, 12).ok_or(DeltaError::Truncated)?;
                let data_len = rd_u16(src, 16).ok_or(DeltaError::Truncated)?;
                if transfer_id == 0 || data_len == 0 || data_len > MAX_BLOCK_SIZE {
                    return Err(DeltaError::InvalidHeader);
                }
                let expected = DELTA_WRITE_HEADER_LEN + usize::from(data_len);
                check_exact_len(src.len(), expected)?;
                let data =
                    rd_slice(src, DELTA_WRITE_HEADER_LEN, expected).ok_or(DeltaError::Truncated)?;
                if crc32c(data) != want_crc {
                    return Err(DeltaError::BadBlockCrc);
                }
                Ok(Self::WriteBlock(WriteBlock {
                    transfer_id,
                    dst_block,
                    crc32c: want_crc,
                    data,
                }))
            }
            op::WRITE_CHUNK => {
                if src.len() < DELTA_CHUNK_HEADER_LEN {
                    return Err(DeltaError::Truncated);
                }
                let transfer_id = rd_u32(src, 4).ok_or(DeltaError::Truncated)?;
                let dst_block = rd_u32(src, 8).ok_or(DeltaError::Truncated)?;
                let offset_in_block = rd_u16(src, 12).ok_or(DeltaError::Truncated)?;
                let data_len = rd_u16(src, 14).ok_or(DeltaError::Truncated)?;
                let block_crc32c = rd_u32(src, 16).ok_or(DeltaError::Truncated)?;
                let chunk_crc16 = rd_u16(src, 20).ok_or(DeltaError::Truncated)?;
                if transfer_id == 0 || data_len == 0 || data_len > MAX_BLOCK_SIZE {
                    return Err(DeltaError::InvalidHeader);
                }
                let expected = DELTA_CHUNK_HEADER_LEN + usize::from(data_len);
                check_exact_len(src.len(), expected)?;
                let data =
                    rd_slice(src, DELTA_CHUNK_HEADER_LEN, expected).ok_or(DeltaError::Truncated)?;
                if ((crc32c(data) & 0xFFFF) as u16) != chunk_crc16 {
                    return Err(DeltaError::BadBlockCrc);
                }
                Ok(Self::WriteChunk(WriteChunk {
                    transfer_id,
                    dst_block,
                    offset_in_block,
                    block_crc32c,
                    chunk_crc16,
                    data,
                }))
            }
            op::COMMIT => {
                check_exact_len(src.len(), DELTA_COMMIT_LEN)?;
                let transfer_id = rd_u32(src, 4).ok_or(DeltaError::Truncated)?;
                let expected_ops = rd_u32(src, 8).ok_or(DeltaError::Truncated)?;
                if transfer_id == 0 || expected_ops == 0 {
                    return Err(DeltaError::InvalidHeader);
                }
                Ok(Self::Commit(DeltaCommit {
                    transfer_id,
                    expected_ops,
                }))
            }
            _ => Err(DeltaError::UnknownOp),
        }
    }
}

/// Status code carried inside [`DeltaAck`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DeltaStatus {
    /// `DeltaBegin` accepted and target slot erased.
    Accepted = 0,
    /// Block or sub-chunk applied cleanly.
    Applied = 1,
    /// Whole image verified (SHA-256 + `ImageGuard`) and target slot marked bootable on trial.
    Committed = 2,
    /// Transfer rejected fail-closed; active slot and boot record remain untouched.
    Rejected = 3,
}

impl DeltaStatus {
    const fn from_u8(v: u8) -> Result<Self, DeltaError> {
        match v {
            0 => Ok(Self::Accepted),
            1 => Ok(Self::Applied),
            2 => Ok(Self::Committed),
            3 => Ok(Self::Rejected),
            _ => Err(DeltaError::UnknownOp),
        }
    }
}

/// Compact 16-byte acknowledgement emitted by an MCU delta receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaAck {
    /// Outcome status.
    pub status: DeltaStatus,
    /// Transfer identifier (`0` if frame could not be decoded).
    pub transfer_id: u32,
    /// Next expected `dst_block` (or slot index on `Committed`, or rejection reason code on `Rejected`).
    pub detail: u32,
    /// Cumulative bytes written into the target slot so far.
    pub bytes_written: u32,
}

impl DeltaAck {
    /// Encodes this 16-byte acknowledgement into `dst`.
    ///
    /// # Errors
    ///
    /// [`DeltaError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, DeltaError> {
        if dst.len() < DELTA_ACK_LEN {
            return Err(DeltaError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&OTA_DELTA_ACK_MAGIC)
            .ok_or(DeltaError::BufferTooSmall)?;
        w.u8(OTA_DELTA_VERSION).ok_or(DeltaError::BufferTooSmall)?;
        w.u8(self.status as u8).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.transfer_id).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.detail).ok_or(DeltaError::BufferTooSmall)?;
        w.u32(self.bytes_written)
            .ok_or(DeltaError::BufferTooSmall)?;
        Ok(DELTA_ACK_LEN)
    }

    /// Decodes an exact 16-byte [`DeltaAck`].
    ///
    /// # Errors
    ///
    /// [`DeltaError`].
    pub fn decode(src: &[u8]) -> Result<Self, DeltaError> {
        if src.len() < DELTA_ACK_LEN {
            return Err(DeltaError::Truncated);
        }
        if src.len() > DELTA_ACK_LEN {
            return Err(DeltaError::TrailingBytes);
        }
        if !has_magic(src, OTA_DELTA_ACK_MAGIC) {
            return Err(DeltaError::BadMagic);
        }
        if rd_u8(src, 2) != Some(OTA_DELTA_VERSION) {
            return Err(DeltaError::UnsupportedVersion);
        }
        Ok(Self {
            status: DeltaStatus::from_u8(rd_u8(src, 3).ok_or(DeltaError::Truncated)?)?,
            transfer_id: rd_u32(src, 4).ok_or(DeltaError::Truncated)?,
            detail: rd_u32(src, 8).ok_or(DeltaError::Truncated)?,
            bytes_written: rd_u32(src, 12).ok_or(DeltaError::Truncated)?,
        })
    }
}
