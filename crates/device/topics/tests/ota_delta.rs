//! Tests for [`OtaDeltaReceiver`]: 4 KiB block-diff reconstruction, `WriteChunk` sub-block
//! streaming, fail-closed tamper refusal (CRC-32C, SHA-256, base digest, `ImagePolicy`
//! anti-downgrade), `boot_checked` trial activation, and zero-alloc verification.

use orion_device_firmware::{
    FlashError, GuardRefused, HEADER_LEN, HeaderLocation, ImageHeader, ImagePolicy, RECORD_LEN,
    ResetReason, Sha256, SlotFlash, Slots, TargetId, VersionCheck, boot_checked,
};
use orion_device_topics::{
    CopyBlock, DEFAULT_BLOCK_SIZE, DeltaBegin, DeltaCommit, DeltaError, DeltaRxError, DeltaRxEvent,
    DeltaStatus, OtaDeltaReceiver, PlannedOp, WriteBlock, WriteChunk, diff_blocks,
};

const SLOT_CAP: usize = 65_536;

struct MemFlash {
    slots: [[u8; SLOT_CAP]; 2],
    records: [[u8; RECORD_LEN]; 2],
}

impl MemFlash {
    fn new() -> Self {
        Self {
            slots: [[0xFF; SLOT_CAP]; 2],
            records: [[0xFF; RECORD_LEN]; 2],
        }
    }
}

impl SlotFlash for MemFlash {
    fn slot_capacity(&self) -> u32 {
        SLOT_CAP as u32
    }

    fn erase_slot(&mut self, slot: u8) -> Result<(), FlashError> {
        self.slots
            .get_mut(usize::from(slot))
            .ok_or(FlashError)?
            .fill(0xFF);
        Ok(())
    }

    fn write_slot(&mut self, slot: u8, offset: u32, data: &[u8]) -> Result<(), FlashError> {
        let s = self.slots.get_mut(usize::from(slot)).ok_or(FlashError)?;
        let start = offset as usize;
        let end = start.checked_add(data.len()).ok_or(FlashError)?;
        s.get_mut(start..end)
            .ok_or(FlashError)?
            .copy_from_slice(data);
        Ok(())
    }

    fn read_slot(&self, slot: u8, offset: u32, out: &mut [u8]) -> Result<(), FlashError> {
        let s = self.slots.get(usize::from(slot)).ok_or(FlashError)?;
        let start = offset as usize;
        let end = start.checked_add(out.len()).ok_or(FlashError)?;
        out.copy_from_slice(s.get(start..end).ok_or(FlashError)?);
        Ok(())
    }

    fn read_record(&self, copy: u8, out: &mut [u8; RECORD_LEN]) -> Result<(), FlashError> {
        let r = self.records.get(usize::from(copy)).ok_or(FlashError)?;
        out.copy_from_slice(r);
        Ok(())
    }

    fn write_record(&mut self, copy: u8, data: &[u8; RECORD_LEN]) -> Result<(), FlashError> {
        let r = self.records.get_mut(usize::from(copy)).ok_or(FlashError)?;
        r.copy_from_slice(data);
        Ok(())
    }
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finish()
}

fn build_ofw1_image(version: u32, seed: u8, mut_blocks: &[usize]) -> Vec<u8> {
    let mut img = vec![0_u8; SLOT_CAP];
    for (i, b) in img.iter_mut().enumerate() {
        *b = ((i >> 12) as u8)
            .wrapping_mul(29)
            .wrapping_add((i & 0xFF) as u8)
            .wrapping_add(seed);
    }
    for &blk in mut_blocks {
        let start = blk * usize::from(DEFAULT_BLOCK_SIZE);
        for (j, b) in img[start..start + usize::from(DEFAULT_BLOCK_SIZE)]
            .iter_mut()
            .enumerate()
        {
            *b = b.wrapping_add((j as u8).wrapping_mul(7) ^ 0xA5);
        }
    }
    let hdr = ImageHeader::new(
        TargetId::from_name("delta-mcu").unwrap(),
        1,
        1,
        version,
        SLOT_CAP as u32,
    )
    .encode();
    img[SLOT_CAP - HEADER_LEN..].copy_from_slice(&hdr);
    img
}

fn seed_active_v1(v1: &[u8]) -> Slots<MemFlash> {
    let mut slots = Slots::new(MemFlash::new());
    let dig = sha256(v1);
    slots.begin(1, v1.len() as u64, &dig).unwrap();
    slots.write(1, 0, v1).unwrap();
    let slot = slots.commit(1).unwrap();
    assert_eq!(slot, 1);
    slots.confirm().unwrap();
    slots
}

#[test]
fn ota_delta_receiver_reconstructs_v2_bit_exact_and_refuses_tamper_and_downgrade() {
    let v1 = build_ofw1_image(1, 0x10, &[]);
    let v2 = build_ofw1_image(2, 0x10, &[3]); // 14 unchanged 4 KiB blocks + 2 changed (blk 3 + trailer blk 15).
    let v1_sha = sha256(&v1);
    let v2_sha = sha256(&v2);

    let policy = ImagePolicy::new(
        HeaderLocation::Trailer,
        TargetId::from_name("delta-mcu").unwrap(),
        1,
        VersionCheck::GreaterThan(1),
    );
    let mut rx = OtaDeltaReceiver::with_guard(seed_active_v1(&v1), policy);

    let mut frames: Vec<Vec<u8>> = Vec::new();
    let summary = diff_blocks(&v1, &v2, DEFAULT_BLOCK_SIZE, |op| {
        let mut wire = vec![0_u8; 4_200];
        let n = match op {
            PlannedOp::CopyBlock {
                src_block,
                dst_block,
            } => CopyBlock {
                transfer_id: 10,
                src_block,
                dst_block,
            }
            .encode(&mut wire)
            .unwrap(),
            PlannedOp::WriteBlock {
                dst_block, data, ..
            } => WriteBlock::new(10, dst_block, data)
                .encode(&mut wire)
                .unwrap(),
        };
        wire.truncate(n);
        frames.push(wire);
    })
    .unwrap();
    assert_eq!((summary.copy_blocks, summary.write_blocks), (14, 2));
    assert!(summary.wire_bytes * 7 < summary.target_bytes);

    let mut begin_wire = [0_u8; 128];
    let bn = DeltaBegin {
        transfer_id: 10,
        block_size: DEFAULT_BLOCK_SIZE,
        flags: 0,
        base_size: v1.len() as u32,
        target_size: v2.len() as u32,
        total_ops: summary.total_ops,
        base_sha256: v1_sha,
        target_sha256: v2_sha,
    }
    .encode(&mut begin_wire)
    .unwrap();

    // 1. Fail-closed tamper test: corrupt 1 bit of a WriteBlock -> rejected, active slot untouched!
    assert!(matches!(
        rx.apply_frame(&begin_wire[..bn]),
        Ok(DeltaRxEvent::Started { .. })
    ));
    let mut bad_frame = frames[3].clone();
    bad_frame[25] ^= 0x04;
    for f in &frames[..3] {
        rx.apply_frame(f).unwrap();
    }
    assert_eq!(
        rx.apply_frame(&bad_frame),
        Err(DeltaRxError::Wire(DeltaError::BadBlockCrc))
    );
    assert!(!rx.is_active());
    assert_eq!(rx.pending_ack().unwrap().status, DeltaStatus::Rejected);
    assert_eq!(rx.slots().record().active, 1);

    // 2. Clean delta transfer succeeds, passes SHA-256 + ImagePolicy, and boots slot 0 bit-exact!
    rx.apply_frame(&begin_wire[..bn]).unwrap();
    for f in &frames {
        rx.apply_frame(f).unwrap();
    }
    let mut commit_wire = [0_u8; 16];
    let cn = DeltaCommit {
        transfer_id: 10,
        expected_ops: summary.total_ops,
    }
    .encode(&mut commit_wire)
    .unwrap();
    let ev = rx.apply_frame(&commit_wire[..cn]).unwrap();
    assert_eq!(
        ev,
        DeltaRxEvent::Committed {
            transfer_id: 10,
            slot: 0,
            bytes_written: SLOT_CAP as u32,
        }
    );
    assert_eq!(rx.slots().flash().slots[0], v2.as_slice());
    assert_eq!(
        boot_checked(rx.slots_mut().flash_mut(), ResetReason::Normal, &policy),
        Some(0)
    );
    rx.slots_mut().confirm().unwrap();

    // 3. Anti-downgrade guard test: applying a valid v1 image under VersionCheck::GreaterThan(1)
    //    must fail closed on Commit!
    let mut dg_frames: Vec<Vec<u8>> = Vec::new();
    let dg_sum = diff_blocks(&v2, &v1, DEFAULT_BLOCK_SIZE, |op| {
        let mut wire = vec![0_u8; 4_200];
        let n = match op {
            PlannedOp::CopyBlock {
                src_block,
                dst_block,
            } => CopyBlock {
                transfer_id: 11,
                src_block,
                dst_block,
            }
            .encode(&mut wire)
            .unwrap(),
            PlannedOp::WriteBlock {
                dst_block, data, ..
            } => WriteBlock::new(11, dst_block, data)
                .encode(&mut wire)
                .unwrap(),
        };
        wire.truncate(n);
        dg_frames.push(wire);
    })
    .unwrap();
    let bn2 = DeltaBegin {
        transfer_id: 11,
        block_size: DEFAULT_BLOCK_SIZE,
        flags: 0,
        base_size: v2.len() as u32,
        target_size: v1.len() as u32,
        total_ops: dg_sum.total_ops,
        base_sha256: v2_sha,
        target_sha256: v1_sha,
    }
    .encode(&mut begin_wire)
    .unwrap();
    rx.apply_frame(&begin_wire[..bn2]).unwrap();
    for f in &dg_frames {
        rx.apply_frame(f).unwrap();
    }
    let cn2 = DeltaCommit {
        transfer_id: 11,
        expected_ops: dg_sum.total_ops,
    }
    .encode(&mut commit_wire)
    .unwrap();
    assert_eq!(
        rx.apply_frame(&commit_wire[..cn2]),
        Err(DeltaRxError::Guard(GuardRefused::Downgrade))
    );
    // Active slot stays 0 (v2)!
    assert_eq!(rx.slots().record().active, 0);
}

#[test]
fn ota_delta_write_chunk_streams_sub_blocks_with_zero_heap_allocs() {
    let v1 = build_ofw1_image(1, 0x20, &[]);
    let v2 = build_ofw1_image(2, 0x20, &[5]);
    let v1_sha = sha256(&v1);
    let v2_sha = sha256(&v2);
    let mut rx = OtaDeltaReceiver::new(seed_active_v1(&v1));

    // Pre-encode all frames using 512 B WriteChunks for changed blocks before zero-alloc window.
    let mut wire_buf = [0_u8; 600];
    let mut begin_buf = [0_u8; 88];
    let mut commit_buf = [0_u8; 12];
    let mut total_ops = 0_u32;
    let _ = diff_blocks(&v1, &v2, DEFAULT_BLOCK_SIZE, |_| total_ops += 1).unwrap();
    DeltaBegin {
        transfer_id: 20,
        block_size: DEFAULT_BLOCK_SIZE,
        flags: 0,
        base_size: v1.len() as u32,
        target_size: v2.len() as u32,
        total_ops,
        base_sha256: v1_sha,
        target_sha256: v2_sha,
    }
    .encode(&mut begin_buf)
    .unwrap();
    DeltaCommit {
        transfer_id: 20,
        expected_ops: total_ops,
    }
    .encode(&mut commit_buf)
    .unwrap();

    orion_measure::harness::assert_steady_no_allocs("ota delta sub-chunk apply", 0, 1, || {
        rx.apply_frame(&begin_buf).unwrap();
        let _ = diff_blocks(&v1, &v2, DEFAULT_BLOCK_SIZE, |op| match op {
            PlannedOp::CopyBlock {
                src_block,
                dst_block,
            } => {
                let n = CopyBlock {
                    transfer_id: 20,
                    src_block,
                    dst_block,
                }
                .encode(&mut wire_buf)
                .unwrap();
                rx.apply_frame(&wire_buf[..n]).unwrap();
            }
            PlannedOp::WriteBlock {
                dst_block,
                crc32c,
                data,
            } => {
                let mut off = 0_usize;
                while off < data.len() {
                    let end = (off + 512).min(data.len());
                    let n = WriteChunk::new(20, dst_block, off as u16, crc32c, &data[off..end])
                        .encode(&mut wire_buf)
                        .unwrap();
                    rx.apply_frame(&wire_buf[..n]).unwrap();
                    off = end;
                }
            }
        })
        .unwrap();
        let ev = rx.apply_frame(&commit_buf).unwrap();
        assert_eq!(
            ev,
            DeltaRxEvent::Committed {
                transfer_id: 20,
                slot: 0,
                bytes_written: SLOT_CAP as u32,
            }
        );
    });
    assert_eq!(rx.slots().flash().slots[0], v2.as_slice());
}
