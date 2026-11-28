//! Unit tests for `"OD"` v1 / `"OA"` v1 sector-delta OTA wire codec, planner, selective-ACK
//! recovery, and atomic commit gate.

use crate::crc32c;

use super::{
    MemSectorFlash, OTA_ACK_LEN, OTA_CHUNK_MAX_WIRE_LEN, OTA_SECTOR_BYTES, OtaDeltaAck,
    OtaDeltaAckStatus, OtaDeltaChunkFrame, OtaDeltaChunkHeader, OtaDeltaError, OtaDeltaEvent,
    OtaDeltaReceiver, SectorOp, compute_ota_chunk_count, plan_sector_delta,
};

fn make_base_and_target() -> ([[u8; OTA_SECTOR_BYTES]; 4], [[u8; OTA_SECTOR_BYTES]; 4]) {
    let mut base = [[0_u8; OTA_SECTOR_BYTES]; 4];
    for (s, sec) in base.iter_mut().enumerate() {
        for (i, b) in sec.iter_mut().enumerate() {
            *b = ((s * 31 + i * 7 + 3) & 0xFF) as u8;
        }
    }
    let mut target = base;
    // Sector 0: modified (WriteData).
    for (i, b) in target[0].iter_mut().enumerate() {
        *b = ((i * 19 + 0x5A) & 0xFF) as u8;
    }
    // Sector 1: unchanged (CopyBase).
    // Sector 2: erased 0xFF (EraseFF).
    target[2].fill(0xFF);
    // Sector 3: modified (WriteData).
    for (i, b) in target[3].iter_mut().enumerate() {
        *b = ((i * 53 + 0xA5) & 0xFF) as u8;
    }
    (base, target)
}

#[test]
fn four_sector_delta_with_dropped_and_tampered_chunks_commits_atomically() {
    assert_eq!(compute_ota_chunk_count(1_024), Some(4));
    assert_eq!(compute_ota_chunk_count(512), Some(8));
    assert_eq!(compute_ota_chunk_count(256), Some(16));
    assert_eq!(compute_ota_chunk_count(0), None);
    assert_eq!(compute_ota_chunk_count(1_025), None);

    let (base, target) = make_base_and_target();
    let plan = plan_sector_delta::<4>(&base, &target).unwrap();
    assert_eq!(plan.total_sectors, 4);
    assert_eq!(plan.copy_sectors, 1);
    assert_eq!(plan.erase_sectors, 1);
    assert_eq!(plan.write_sectors, 2);
    assert_eq!(plan.entries[0].op, SectorOp::WriteData);
    assert_eq!(plan.entries[1].op, SectorOp::CopyBase);
    assert_eq!(plan.entries[2].op, SectorOp::EraseFF);
    assert_eq!(plan.entries[3].op, SectorOp::WriteData);

    let mut flash = MemSectorFlash::<4>::new(base);
    let mut rx = OtaDeltaReceiver::<4>::new(102);
    let mut wire = [0_u8; OTA_CHUNK_MAX_WIRE_LEN];
    let mut ack_wire = [0_u8; OTA_ACK_LEN];
    let mut tx_seq = 1_u32;

    // Sector 0: send chunk 0, drop chunk 1, tamper chunk 2, send chunk 3 -> selective-ACK
    // reports missing_chunk_mask = 0b0110 -> retransmit chunk 1 & 2!
    let make_write = |sec: u16, cidx: u8, seq: u32| -> OtaDeltaChunkFrame<'_> {
        let off = usize::from(cidx) * 1_024;
        OtaDeltaChunkFrame {
            header: OtaDeltaChunkHeader {
                op: SectorOp::WriteData,
                session_id: 77,
                target_crc32c: plan.target_crc32c,
                sector_crc32c: plan.entries[usize::from(sec)].sector_crc32c,
                total_sectors: 4,
                sector_idx: sec,
                src_sector: 0,
                chunk_offset: off as u16,
                chunk_len: 1_024,
                chunk_idx: cidx,
                chunk_count: 4,
                tx_seq: seq,
                timestamp_us: 10_000,
            },
            payload: &target[usize::from(sec)][off..off + 1_024],
        }
    };

    let n0 = make_write(0, 0, tx_seq).encode(&mut wire).unwrap();
    tx_seq += 1;
    assert_eq!(
        rx.push_bytes(&wire[..n0], &mut flash).unwrap(),
        OtaDeltaEvent::ChunkStaged {
            session_id: 77,
            sector_idx: 0,
            received_chunk_mask: 0b0001,
            missing_chunk_mask: 0b1110,
        }
    );

    // Chunk 2 tampered on wire -> BadChunkCrc + NackChunk!
    let n2 = make_write(0, 2, tx_seq).encode(&mut wire).unwrap();
    tx_seq += 1;
    wire[64] ^= 0x80;
    assert_eq!(
        rx.push_bytes(&wire[..n2], &mut flash),
        Err(OtaDeltaError::BadChunkCrc)
    );
    let nack = rx.take_pending_ack().unwrap();
    let an = nack.encode(&mut ack_wire).unwrap();
    assert_eq!(OtaDeltaAck::decode(&ack_wire[..an]).unwrap(), nack);
    assert_eq!(nack.status, OtaDeltaAckStatus::NackChunk);
    assert_eq!(nack.missing_chunk_mask, 0b1110);

    // Chunk 3 arrives -> missing_chunk_mask becomes 0b0110 (chunks 1 and 2).
    let n3 = make_write(0, 3, tx_seq).encode(&mut wire).unwrap();
    tx_seq += 1;
    assert_eq!(
        rx.push_bytes(&wire[..n3], &mut flash).unwrap(),
        OtaDeltaEvent::ChunkStaged {
            session_id: 77,
            sector_idx: 0,
            received_chunk_mask: 0b1001,
            missing_chunk_mask: 0b0110,
        }
    );

    // Retransmit missing chunks 1 and 2 -> sector 0 completes!
    let n1 = make_write(0, 1, tx_seq).encode(&mut wire).unwrap();
    tx_seq += 1;
    assert!(matches!(
        rx.push_bytes(&wire[..n1], &mut flash).unwrap(),
        OtaDeltaEvent::ChunkStaged {
            missing_chunk_mask: 0b0100,
            ..
        }
    ));
    let n2_ok = make_write(0, 2, tx_seq).encode(&mut wire).unwrap();
    tx_seq += 1;
    assert_eq!(
        rx.push_bytes(&wire[..n2_ok], &mut flash).unwrap(),
        OtaDeltaEvent::SectorCompleted {
            session_id: 77,
            sector_idx: 0,
            op: SectorOp::WriteData,
            sectors_done: 1,
        }
    );

    // Sector 1: CopyBase (0 payload bytes!).
    let copy1 = OtaDeltaChunkFrame {
        header: OtaDeltaChunkHeader {
            op: SectorOp::CopyBase,
            session_id: 77,
            target_crc32c: plan.target_crc32c,
            sector_crc32c: plan.entries[1].sector_crc32c,
            total_sectors: 4,
            sector_idx: 1,
            src_sector: 1,
            chunk_offset: 0,
            chunk_len: 0,
            chunk_idx: 0,
            chunk_count: 1,
            tx_seq,
            timestamp_us: 20_000,
        },
        payload: &[],
    };
    tx_seq += 1;
    let nc = copy1.encode(&mut wire).unwrap();
    assert_eq!(nc, 44);
    assert_eq!(
        rx.push_bytes(&wire[..nc], &mut flash).unwrap(),
        OtaDeltaEvent::SectorCompleted {
            session_id: 77,
            sector_idx: 1,
            op: SectorOp::CopyBase,
            sectors_done: 2,
        }
    );

    // Sector 2: EraseFF (0 payload bytes!).
    let erase2 = OtaDeltaChunkFrame {
        header: OtaDeltaChunkHeader {
            op: SectorOp::EraseFF,
            session_id: 77,
            target_crc32c: plan.target_crc32c,
            sector_crc32c: plan.entries[2].sector_crc32c,
            total_sectors: 4,
            sector_idx: 2,
            src_sector: 0,
            chunk_offset: 0,
            chunk_len: 0,
            chunk_idx: 0,
            chunk_count: 1,
            tx_seq,
            timestamp_us: 30_000,
        },
        payload: &[],
    };
    tx_seq += 1;
    let ne = erase2.encode(&mut wire).unwrap();
    assert_eq!(ne, 44);
    assert_eq!(
        rx.push_bytes(&wire[..ne], &mut flash).unwrap(),
        OtaDeltaEvent::SectorCompleted {
            session_id: 77,
            sector_idx: 2,
            op: SectorOp::EraseFF,
            sectors_done: 3,
        }
    );

    // Sector 3: WriteData (4 chunks) -> triggers atomic commit gate!
    for cidx in 0..3_u8 {
        let n = make_write(3, cidx, tx_seq).encode(&mut wire).unwrap();
        tx_seq += 1;
        assert!(matches!(
            rx.push_bytes(&wire[..n], &mut flash).unwrap(),
            OtaDeltaEvent::ChunkStaged { .. }
        ));
    }
    let n_last = make_write(3, 3, tx_seq).encode(&mut wire).unwrap();
    assert_eq!(
        rx.push_bytes(&wire[..n_last], &mut flash).unwrap(),
        OtaDeltaEvent::Committed {
            session_id: 77,
            total_sectors: 4,
            target_crc32c: plan.target_crc32c,
        }
    );
    assert_eq!(flash.target, target);
    assert_eq!(flash.committed, Some((77, 4, plan.target_crc32c)));
    assert_eq!(rx.stats().commits_ok, 1);
    assert_eq!(rx.stats().bad_chunk_crc, 1);
}

#[test]
fn atomic_commit_gate_refuses_tampered_sector_crc_and_tampered_target_crc() {
    let (base, target) = make_base_and_target();
    let plan = plan_sector_delta::<4>(&base, &target).unwrap();
    let mut flash = MemSectorFlash::<4>::new(base);
    let mut rx = OtaDeltaReceiver::<4>::new(103);
    let mut wire = [0_u8; OTA_CHUNK_MAX_WIRE_LEN];

    // 1) Tampered per-sector CRC (valid chunk wire CRC, wrong sector_crc32c): refused!
    for cidx in 0..4_u8 {
        let off = usize::from(cidx) * 1_024;
        let frame = OtaDeltaChunkFrame {
            header: OtaDeltaChunkHeader {
                op: SectorOp::WriteData,
                session_id: 88,
                target_crc32c: plan.target_crc32c,
                sector_crc32c: plan.entries[0].sector_crc32c ^ 0x00FF_0000,
                total_sectors: 1,
                sector_idx: 0,
                src_sector: 0,
                chunk_offset: off as u16,
                chunk_len: 1_024,
                chunk_idx: cidx,
                chunk_count: 4,
                tx_seq: u32::from(cidx) + 1,
                timestamp_us: 1_000,
            },
            payload: &target[0][off..off + 1_024],
        };
        let n = frame.encode(&mut wire).unwrap();
        if cidx < 3 {
            assert!(rx.push_bytes(&wire[..n], &mut flash).is_ok());
        } else {
            assert_eq!(
                rx.push_bytes(&wire[..n], &mut flash),
                Err(OtaDeltaError::BadSectorCrc)
            );
        }
    }
    assert_eq!(flash.target_writes, 0);
    assert_eq!(flash.committed, None);
    assert_eq!(rx.stats().bad_sector_crc, 1);

    // 2) Valid per-sector CRC, tampered whole-target CRC: atomic commit gate refuses!
    let bad_target_crc = plan.target_crc32c ^ 0xDEAD_BEEF;
    let copy0 = OtaDeltaChunkFrame {
        header: OtaDeltaChunkHeader {
            op: SectorOp::CopyBase,
            session_id: 89,
            target_crc32c: bad_target_crc,
            sector_crc32c: crc32c(&base[0]),
            total_sectors: 1,
            sector_idx: 0,
            src_sector: 0,
            chunk_offset: 0,
            chunk_len: 0,
            chunk_idx: 0,
            chunk_count: 1,
            tx_seq: 10,
            timestamp_us: 2_000,
        },
        payload: &[],
    };
    let n = copy0.encode(&mut wire).unwrap();
    assert_eq!(
        rx.push_bytes(&wire[..n], &mut flash),
        Err(OtaDeltaError::BadTargetCrc)
    );
    assert_eq!(flash.committed, None);
    assert!(flash.aborts >= 1);
    assert_eq!(rx.stats().bad_target_crc, 1);
    let rej = rx.take_pending_ack().unwrap();
    assert_eq!(rej.status, OtaDeltaAckStatus::Rejected);
    assert_eq!(rej.detail, OtaDeltaError::BadTargetCrc.code());
}
