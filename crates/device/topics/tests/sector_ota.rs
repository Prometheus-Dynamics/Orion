//! Tests for [`SectorOtaPublisher`] and [`SectorOtaSubscriber`] (4 KiB sector-delta OTA
//! `"OD"` v1 / `"OA"` v1, `CopyBase` + `EraseFF` + `WriteData`, dropped & tampered chunk
//! selective-ACK retry, atomic commit gate refusal on bad sector/target CRC, and zero
//! steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, MemSectorFlash, OTA_ACK_LEN, OTA_CHUNK_MAX_WIRE_LEN, OTA_SECTOR_BYTES,
    OtaDeltaAckStatus, OtaDeltaError, OtaDeltaEvent, SectorOtaPublisher, SectorOtaSubscriber,
    TopicSpec, Topics, plan_sector_delta,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 1_536;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "ota.delta.chunks",
        fields: &[Field::new("od", FieldType::Bytes, "")],
        history: 32,
        expiry_ms: 0,
        max_payload: OTA_CHUNK_MAX_WIRE_LEN as u32,
    },
    TopicSpec {
        name: "ota.delta.ack",
        fields: &[Field::new("oa", FieldType::Bytes, "")],
        history: 32,
        expiry_ms: 0,
        max_payload: OTA_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (idx, dec) in declares.iter().enumerate() {
        let handle = 610 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
        rig.send(&Demand {
            handle,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn drain_sample_into(rig: &mut TopicRig, out: &mut [u8; TX]) -> Option<usize> {
    let mut wire = [0_u8; TX + 64];
    let mut dec = StreamDecoder::<TX>::new();
    let mut got = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_, _, _, _, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                out[..bytes.len()].copy_from_slice(bytes);
                got = Some(bytes.len());
            }
        }
    }
    got
}

fn make_four_sectors(salt: u8) -> ([[u8; OTA_SECTOR_BYTES]; 4], [[u8; OTA_SECTOR_BYTES]; 4]) {
    let mut base = [[0_u8; OTA_SECTOR_BYTES]; 4];
    for (s, sec) in base.iter_mut().enumerate() {
        for (i, b) in sec.iter_mut().enumerate() {
            *b = ((s * 29 + i * 11 + usize::from(salt)) & 0xFF) as u8;
        }
    }
    let mut target = base;
    // Sector 0: modified (WriteData).
    for (i, b) in target[0].iter_mut().enumerate() {
        *b = ((i * 37 + usize::from(salt) + 0x41) & 0xFF) as u8;
    }
    // Sector 1: unchanged (CopyBase).
    // Sector 2: erased 0xFF (EraseFF).
    target[2].fill(0xFF);
    // Sector 3: modified (WriteData).
    for (i, b) in target[3].iter_mut().enumerate() {
        *b = ((i * 71 + usize::from(salt) + 0x93) & 0xFF) as u8;
    }
    (base, target)
}

#[test]
fn sector_ota_pub_sub_recovers_dropped_and_tampered_chunks_and_refuses_bad_target_crc() {
    let mut rig = open_rig();
    let (base, target) = make_four_sectors(7);
    let plan = plan_sector_delta::<4>(&base, &target).unwrap();

    let mut opub = SectorOtaPublisher::<4, 4>::new(1001, plan, 1, 1_024, 20).unwrap();
    opub.inject_drop_once(0, 1);
    opub.inject_tamper_once(3, 2);

    let mut osub = SectorOtaSubscriber::<4>::new(102);
    let mut flash = MemSectorFlash::<4>::new(base);
    let mut scratch = [0_u8; TX];
    let mut now_ms = 0_u32;

    for _ in 0..64 {
        if opub.all_committed() {
            break;
        }
        now_ms += 5;
        let ts_us = u64::from(now_ms) * 1_000;
        if opub
            .poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                &target,
                now_ms,
                ts_us,
                ts_us * 1_000,
            )
            .unwrap()
            && let Some(len) = drain_sample_into(&mut rig, &mut scratch)
        {
            let _ = osub.ingest(&scratch[..len], &mut flash);
        }
        while osub
            .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), ts_us * 1_000)
            .unwrap()
        {
            if let Some(alen) = drain_sample_into(&mut rig, &mut scratch) {
                opub.ingest_ack(&scratch[..alen]).unwrap();
            }
        }
    }

    assert!(opub.all_committed());
    assert_eq!(opub.stats().injected_drops, 1);
    assert_eq!(opub.stats().injected_tampers, 1);
    assert!(opub.stats().retransmits >= 2);
    assert_eq!(osub.rx_stats().bad_chunk_crc, 1);
    assert_eq!(osub.rx_stats().sectors_copied, 1);
    assert_eq!(osub.rx_stats().sectors_erased, 1);
    assert_eq!(osub.rx_stats().sectors_written, 2);
    assert_eq!(osub.rx_stats().commits_ok, 1);
    assert_eq!(flash.target, target);
    assert_eq!(flash.committed, Some((1001, 4, plan.target_crc32c)));

    // Now prove atomic commit gate refuses a tampered whole-target CRC!
    let mut bad_plan = plan;
    bad_plan.target_crc32c ^= 0x1234_5678;
    let mut bad_pub = SectorOtaPublisher::<4, 4>::new(1002, bad_plan, 1, 1_024, 20).unwrap();
    let mut bad_flash = MemSectorFlash::<4>::new(base);
    let mut bad_sub = SectorOtaSubscriber::<4>::new(103);
    let mut saw_bad_target = false;

    for step in 0..48_u32 {
        if bad_pub.all_finished() {
            break;
        }
        let ts_us = u64::from(step + 1) * 5_000;
        if bad_pub
            .poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                &target,
                step * 5,
                ts_us,
                ts_us * 1_000,
            )
            .unwrap()
            && let Some(len) = drain_sample_into(&mut rig, &mut scratch)
            && bad_sub.ingest(&scratch[..len], &mut bad_flash) == Err(OtaDeltaError::BadTargetCrc)
        {
            saw_bad_target = true;
        }
        while bad_sub
            .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), ts_us * 1_000)
            .unwrap()
        {
            if let Some(alen) = drain_sample_into(&mut rig, &mut scratch) {
                let ack = bad_pub.ingest_ack(&scratch[..alen]).unwrap();
                if ack.status == OtaDeltaAckStatus::Rejected {
                    assert_eq!(ack.detail, OtaDeltaError::BadTargetCrc.code());
                }
            }
        }
    }

    assert!(saw_bad_target);
    assert_eq!(bad_pub.committed_peers(), 0);
    assert_eq!(bad_pub.rejected_peers(), 1);
    assert_eq!(bad_flash.committed, None);
    assert_eq!(bad_sub.rx_stats().bad_target_crc, 1);
    assert_eq!(bad_sub.rx_stats().commits_ok, 0);
}

#[test]
fn sector_ota_pub_sub_allocates_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let (base, target) = make_four_sectors(19);
    let plan = plan_sector_delta::<4>(&base, &target).unwrap();
    let mut osub = SectorOtaSubscriber::<4>::new(104);
    let mut flash = MemSectorFlash::<4>::new(base);
    let mut scratch = [0_u8; TX];
    let mut session_id = 2_000_u32;

    orion_measure::harness::assert_steady_no_allocs("sector ota steady state", 1, 8, || {
        session_id = session_id.wrapping_add(1);
        let mut opub = SectorOtaPublisher::<4, 2>::new(session_id, plan, 1, 1_024, 20).unwrap();
        let mut committed = false;
        let mut now_ms = 0_u32;
        while !opub.all_committed() {
            now_ms += 2;
            let ts_us = u64::from(now_ms) * 1_000;
            if opub
                .poll_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    &target,
                    now_ms,
                    ts_us,
                    ts_us * 1_000,
                )
                .unwrap()
                && let Some(len) = drain_sample_into(&mut rig, &mut scratch)
                && matches!(
                    osub.ingest(&scratch[..len], &mut flash).unwrap(),
                    OtaDeltaEvent::Committed { .. }
                )
            {
                committed = true;
            }
            while osub
                .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), ts_us * 1_000)
                .unwrap()
            {
                if let Some(alen) = drain_sample_into(&mut rig, &mut scratch) {
                    opub.ingest_ack(&scratch[..alen]).unwrap();
                }
            }
        }
        assert!(committed);
    });
    assert_eq!(osub.rx_stats().bad_chunk_crc, 0);
    assert_eq!(osub.rx_stats().bad_sector_crc, 0);
    assert_eq!(osub.rx_stats().bad_target_crc, 0);
    assert_eq!(osub.rx_stats().commits_ok, 9);
}
