//! Zero-alloc `#![no_std]` content-addressed block-diff OTA patch planner.

use crate::crc32c;

use super::{
    DELTA_BEGIN_LEN, DELTA_COMMIT_LEN, DELTA_COPY_BLOCK_LEN, DELTA_WRITE_HEADER_LEN, DeltaError,
    block_size_shift,
};

/// One planned block operation yielded by [`diff_blocks`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlannedOp<'a> {
    /// Target block equals base block `src_block`.
    CopyBlock {
        /// Matching block index in `base`.
        src_block: u32,
        /// Destination block index in `target`.
        dst_block: u32,
    },
    /// Target block changed and must be transmitted with its Castagnoli CRC-32C.
    WriteBlock {
        /// Destination block index in `target`.
        dst_block: u32,
        /// Castagnoli CRC-32C of `data`.
        crc32c: u32,
        /// Changed block payload bytes.
        data: &'a [u8],
    },
}

/// Summary statistics returned by [`diff_blocks`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaPlanSummary {
    /// Total block operations emitted (`copy_blocks + write_blocks`).
    pub total_ops: u32,
    /// Number of unchanged/matched blocks emitted as [`CopyBlock`](super::CopyBlock).
    pub copy_blocks: u32,
    /// Number of changed blocks emitted as [`WriteBlock`](super::WriteBlock).
    pub write_blocks: u32,
    /// Total encoded wire bytes (`Begin` + ops + `Commit`).
    pub wire_bytes: usize,
    /// Original full target image size in bytes.
    pub target_bytes: usize,
}

/// Plans a content-addressed block-diff patch from `base` to `target` using power-of-two
/// `block_size` (`256..=16384`, standard `4096`) with zero heap allocation and zero division.
///
/// Checks `src_block == dst_block` first (`O(1)` fast path) and then scans `base` blocks so even
/// shifted identical blocks emit compact 16-byte [`CopyBlock`](super::CopyBlock) ops instead of
/// [`WriteBlock`](super::WriteBlock).
///
/// # Errors
///
/// [`DeltaError::InvalidBlockSize`] or [`DeltaError::InvalidHeader`] if `target` is empty.
pub fn diff_blocks<'a, F>(
    base: &[u8],
    target: &'a [u8],
    block_size: u16,
    mut on_op: F,
) -> Result<DeltaPlanSummary, DeltaError>
where
    F: FnMut(PlannedOp<'a>),
{
    let shift = block_size_shift(block_size).ok_or(DeltaError::InvalidBlockSize)?;
    if target.is_empty() {
        return Err(DeltaError::InvalidHeader);
    }
    let bs = usize::from(block_size);
    let base_blocks = if base.is_empty() {
        0_usize
    } else {
        (base.len() + bs - 1) >> shift
    };
    let mut dst_block = 0_u32;
    let mut off = 0_usize;
    let mut copy_blocks = 0_u32;
    let mut write_blocks = 0_u32;
    let mut wire_bytes = DELTA_BEGIN_LEN + DELTA_COMMIT_LEN;

    while off < target.len() {
        let end = (off + bs).min(target.len());
        let Some(dst_slice) = target.get(off..end) else {
            break;
        };
        let mut matched: Option<u32> = None;

        // Fast path: check same index first.
        if (dst_block as usize) < base_blocks {
            let b_end = (off + bs).min(base.len());
            if base.get(off..b_end) == Some(dst_slice) {
                matched = Some(dst_block);
            }
        }
        // Fallback: content-addressed scan for shifted identical blocks.
        if matched.is_none() {
            let mut sb = 0_usize;
            let mut b_off = 0_usize;
            while sb < base_blocks {
                let b_end = (b_off + bs).min(base.len());
                if base.get(b_off..b_end) == Some(dst_slice) {
                    matched = Some(sb as u32);
                    break;
                }
                sb += 1;
                b_off += bs;
            }
        }

        if let Some(src_block) = matched {
            on_op(PlannedOp::CopyBlock {
                src_block,
                dst_block,
            });
            copy_blocks += 1;
            wire_bytes += DELTA_COPY_BLOCK_LEN;
        } else {
            on_op(PlannedOp::WriteBlock {
                dst_block,
                crc32c: crc32c(dst_slice),
                data: dst_slice,
            });
            write_blocks += 1;
            wire_bytes += DELTA_WRITE_HEADER_LEN + dst_slice.len();
        }
        dst_block += 1;
        off = end;
    }

    Ok(DeltaPlanSummary {
        total_ops: copy_blocks + write_blocks,
        copy_blocks,
        write_blocks,
        wire_bytes,
        target_bytes: target.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::super::*;

    #[test]
    fn delta_frames_and_ack_round_trip_and_reject_tamper() {
        let mut buf = [0_u8; 4_200];

        let begin = DeltaBegin {
            transfer_id: 7,
            block_size: DEFAULT_BLOCK_SIZE,
            flags: 0,
            base_size: 65_536,
            target_size: 65_536,
            total_ops: 16,
            base_sha256: [0x11; 32],
            target_sha256: [0x22; 32],
        };
        let n = begin.encode(&mut buf).unwrap();
        assert_eq!(n, DELTA_BEGIN_LEN);
        assert_eq!(DeltaFrame::decode(&buf[..n]), Ok(DeltaFrame::Begin(begin)));

        let cp = CopyBlock {
            transfer_id: 7,
            src_block: 3,
            dst_block: 4,
        };
        let n = cp.encode(&mut buf).unwrap();
        assert_eq!(DeltaFrame::decode(&buf[..n]), Ok(DeltaFrame::CopyBlock(cp)));

        let payload = [0xAB_u8; 512];
        let wb = WriteBlock::new(7, 5, &payload);
        let n = wb.encode(&mut buf).unwrap();
        assert_eq!(
            DeltaFrame::decode(&buf[..n]),
            Ok(DeltaFrame::WriteBlock(wb))
        );

        // Flip 1 bit in WriteBlock payload -> fail-closed BadBlockCrc!
        buf[DELTA_WRITE_HEADER_LEN + 17] ^= 0x01;
        assert_eq!(DeltaFrame::decode(&buf[..n]), Err(DeltaError::BadBlockCrc));

        let wc = WriteChunk::new(7, 6, 256, crc32c(&payload), &payload[..128]);
        let n = wc.encode(&mut buf).unwrap();
        assert_eq!(
            DeltaFrame::decode(&buf[..n]),
            Ok(DeltaFrame::WriteChunk(wc))
        );
        buf[DELTA_CHUNK_HEADER_LEN + 5] ^= 0x80;
        assert_eq!(DeltaFrame::decode(&buf[..n]), Err(DeltaError::BadBlockCrc));

        let cm = DeltaCommit {
            transfer_id: 7,
            expected_ops: 16,
        };
        let n = cm.encode(&mut buf).unwrap();
        assert_eq!(DeltaFrame::decode(&buf[..n]), Ok(DeltaFrame::Commit(cm)));

        let ack = DeltaAck {
            status: DeltaStatus::Committed,
            transfer_id: 7,
            detail: 1,
            bytes_written: 65_536,
        };
        let n = ack.encode(&mut buf).unwrap();
        assert_eq!(DeltaAck::decode(&buf[..n]), Ok(ack));
    }

    #[test]
    fn diff_blocks_matches_unchanged_and_shifted_blocks_achieving_high_compression() {
        // 16 x 4 KiB blocks (64 KiB): 13 identical in place, 1 shifted, 2 changed.
        let mut base = [0_u8; 16 * 4_096];
        for (i, b) in base.iter_mut().enumerate() {
            *b = ((i >> 12) as u8)
                .wrapping_mul(17)
                .wrapping_add((i & 0xFF) as u8);
        }
        let mut target = base;
        // Shift block 2 -> block 10 (content-addressed CopyBlock matches src=2 -> dst=10!).
        target[10 * 4_096..11 * 4_096].copy_from_slice(&base[2 * 4_096..3 * 4_096]);
        // Mutate blocks 4 and 15.
        for b in &mut target[4 * 4_096..5 * 4_096] {
            *b ^= 0x5A;
        }
        for b in &mut target[15 * 4_096..16 * 4_096] {
            *b = b.wrapping_add(3);
        }

        let mut shifted_seen = false;
        let summary = diff_blocks(&base, &target, DEFAULT_BLOCK_SIZE, |op| {
            if let PlannedOp::CopyBlock {
                src_block: 2,
                dst_block: 10,
            } = op
            {
                shifted_seen = true;
            }
        })
        .unwrap();
        assert!(shifted_seen);
        assert_eq!(summary.total_ops, 16);
        assert_eq!(summary.copy_blocks, 14);
        assert_eq!(summary.write_blocks, 2);
        // 65,536 B full image -> 8,556 B wire bytes (>7.6x reduction!).
        assert!(summary.wire_bytes * 7 < summary.target_bytes);
    }
}
