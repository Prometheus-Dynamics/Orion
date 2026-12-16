//! Shared in-memory dual-slot flash and 4 KiB block-diff OTA helpers for device tests.

#![allow(dead_code)]

use orion_device_firmware::{
    FlashError, HEADER_LEN, HeaderLocation, ImageHeader, ImagePolicy, RECORD_LEN, Sha256,
    SlotFlash, Slots, TargetId, VersionCheck,
};
use orion_device_topics::{
    CopyBlock, DEFAULT_BLOCK_SIZE, DeltaBegin, DeltaCommit, PlannedOp, WriteBlock, diff_blocks,
};

pub struct MemFlash {
    pub slots: [Vec<u8>; 2],
    pub records: [[u8; RECORD_LEN]; 2],
}

impl MemFlash {
    pub fn new(slot_bytes: usize) -> Self {
        Self {
            slots: [vec![0xFF; slot_bytes], vec![0xFF; slot_bytes]],
            records: [[0xFF; RECORD_LEN]; 2],
        }
    }
}

impl SlotFlash for MemFlash {
    fn slot_capacity(&self) -> u32 {
        self.slots[0].len() as u32
    }
    fn erase_slot(&mut self, slot: u8) -> Result<(), FlashError> {
        self.slots
            .get_mut(usize::from(slot))
            .ok_or(FlashError)?
            .fill(0xFF);
        Ok(())
    }
    fn write_slot(&mut self, slot: u8, off: u32, data: &[u8]) -> Result<(), FlashError> {
        let s = self.slots.get_mut(usize::from(slot)).ok_or(FlashError)?;
        let st = off as usize;
        let en = st.checked_add(data.len()).ok_or(FlashError)?;
        s.get_mut(st..en).ok_or(FlashError)?.copy_from_slice(data);
        Ok(())
    }
    fn read_slot(&self, slot: u8, off: u32, out: &mut [u8]) -> Result<(), FlashError> {
        let s = self.slots.get(usize::from(slot)).ok_or(FlashError)?;
        let st = off as usize;
        let en = st.checked_add(out.len()).ok_or(FlashError)?;
        out.copy_from_slice(s.get(st..en).ok_or(FlashError)?);
        Ok(())
    }
    fn read_record(&self, copy: u8, out: &mut [u8; RECORD_LEN]) -> Result<(), FlashError> {
        out.copy_from_slice(self.records.get(usize::from(copy)).ok_or(FlashError)?);
        Ok(())
    }
    fn write_record(&mut self, copy: u8, data: &[u8; RECORD_LEN]) -> Result<(), FlashError> {
        self.records
            .get_mut(usize::from(copy))
            .ok_or(FlashError)?
            .copy_from_slice(data);
        Ok(())
    }
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finish()
}

pub fn build_ofw1_image(size: usize, target: &str, version: u32, mut_blocks: &[usize]) -> Vec<u8> {
    let mut img = vec![0_u8; size];
    for (i, b) in img.iter_mut().enumerate() {
        *b = ((i >> 12) as u8)
            .wrapping_mul(37)
            .wrapping_add((i & 0xFF) as u8);
    }
    for &blk in mut_blocks {
        let start = blk * 4_096;
        for (j, b) in img[start..start + 4_096].iter_mut().enumerate() {
            *b = b.wrapping_add(((j as u8).wrapping_mul(11)) ^ 0x5A);
        }
    }
    let hdr = ImageHeader::new(
        TargetId::from_name(target).expect("target"),
        1,
        1,
        version,
        size as u32,
    )
    .encode();
    img[size - HEADER_LEN..].copy_from_slice(&hdr);
    img
}

pub fn seed_active_v1(v1: &[u8]) -> Slots<MemFlash> {
    let mut slots = Slots::new(MemFlash::new(v1.len()));
    let d = sha256(v1);
    slots.begin(1, v1.len() as u64, &d).unwrap();
    slots.write(1, 0, v1).unwrap();
    assert_eq!(slots.commit(1).unwrap(), 1);
    slots.confirm().unwrap();
    slots
}

pub fn policy_gt(target: &str, min_exclusive: u32) -> ImagePolicy {
    ImagePolicy::new(
        HeaderLocation::Trailer,
        TargetId::from_name(target).expect("target"),
        1,
        VersionCheck::GreaterThan(min_exclusive),
    )
}

pub fn encode_patch_frames(
    transfer_id: u32,
    v1: &[u8],
    v2: &[u8],
) -> (Vec<Vec<u8>>, usize, u32, u32) {
    let mut ops: Vec<Vec<u8>> = Vec::new();
    let sum = diff_blocks(v1, v2, DEFAULT_BLOCK_SIZE, |op| {
        let mut wire = vec![0_u8; 4_200];
        let n = match op {
            PlannedOp::CopyBlock {
                src_block,
                dst_block,
            } => CopyBlock {
                transfer_id,
                src_block,
                dst_block,
            }
            .encode(&mut wire)
            .unwrap(),
            PlannedOp::WriteBlock {
                dst_block, data, ..
            } => WriteBlock::new(transfer_id, dst_block, data)
                .encode(&mut wire)
                .unwrap(),
        };
        wire.truncate(n);
        ops.push(wire);
    })
    .unwrap();

    let mut all = Vec::with_capacity(ops.len() + 2);
    let mut begin = vec![0_u8; 88];
    DeltaBegin {
        transfer_id,
        block_size: DEFAULT_BLOCK_SIZE,
        flags: 0,
        base_size: v1.len() as u32,
        target_size: v2.len() as u32,
        total_ops: sum.total_ops,
        base_sha256: sha256(v1),
        target_sha256: sha256(v2),
    }
    .encode(&mut begin)
    .unwrap();
    all.push(begin);
    all.extend(ops);
    let mut commit = vec![0_u8; 12];
    DeltaCommit {
        transfer_id,
        expected_ops: sum.total_ops,
    }
    .encode(&mut commit)
    .unwrap();
    all.push(commit);
    (all, sum.wire_bytes, sum.copy_blocks, sum.write_blocks)
}
