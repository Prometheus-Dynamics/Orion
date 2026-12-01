//! Tests for [`CalibrationPublisher`] and [`CalibrationSubscriber`] (multi-camera rollout,
//! selective unicast retry on missing/unacked peers, monotonic anti-rollback `StaleIgnored`,
//! physically invalid `RejectedInvalid`, wire corruption `CrcMismatch`, and zero steady-state
//! heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    CALIB_Q15_ONE, CALIB_SRC_CLOCK_LOCKED, CALIB_SRC_EXTRINSICS_VALID, CALIB_SRC_SELF_CAL,
    CAMERA_CALIB_ACK_LEN, CAMERA_CALIB_LEN, CalibrationAckStatus, CalibrationError,
    CalibrationPublisher, CalibrationRxOutcome, CalibrationSubscriber, CameraCalibrationFrame,
    Field, FieldType, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "calib.sync.cb",
        fields: &[Field::new("cb", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: CAMERA_CALIB_LEN as u32,
    },
    TopicSpec {
        name: "calib.sync.ca",
        fields: &[Field::new("ca", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: CAMERA_CALIB_ACK_LEN as u32,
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
        let handle = 710 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 1024,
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

fn make_calib(camera_id: u8, seq: u32) -> CameraCalibrationFrame {
    CameraCalibrationFrame {
        target_peer_id: 0,
        camera_id,
        calib_seq: seq,
        width: 1280,
        height: 800,
        fx_upx: 910_000_000 + seq * 50_000,
        fy_upx: 909_500_000 + seq * 50_000,
        cx_upx: 640_000_000,
        cy_upx: 400_000_000,
        k1_e6: -120_000,
        k2_e6: 42_000,
        p1_e6: -800,
        p2_e6: 650,
        k3_e6: -3_100,
        tx_um: 145_000 + (i32::from(camera_id) * 50_000),
        ty_um: -35_000,
        tz_um: 280_000,
        qx_q15: 0,
        qy_q15: 0,
        qz_q15: 0,
        qw_q15: CALIB_Q15_ONE,
        reproj_err_upx: 165_000,
        source_flags: CALIB_SRC_SELF_CAL | CALIB_SRC_EXTRINSICS_VALID | CALIB_SRC_CLOCK_LOCKED,
        timestamp_us: u64::from(seq) * 10_000,
    }
}

#[test]
fn calibration_pub_sub_converges_with_selective_retry_and_rejects_stale_and_invalid() {
    let mut rig = open_rig();
    let mut cpub = CalibrationPublisher::<4>::new(15);
    assert!(cpub.register_peer(102));
    assert!(cpub.register_peer(103));
    let mut sub1 = CalibrationSubscriber::<4>::new(102);
    let mut sub2 = CalibrationSubscriber::<4>::new(103);
    let mut scratch = [0_u8; TX];

    // 1) Rollout seq=2 on cam 0; deliver broadcast to sub1 ONLY (simulate drop to sub2), then
    // prove selective unicast retry converges sub2 without disturbing sub1!
    let c2 = make_calib(0, 2);
    let crc2 = cpub.begin_rollout(c2, 2).unwrap();
    assert!(
        cpub.poll_wanted(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            10,
            10_000,
            10_000_000
        )
        .unwrap()
    );
    let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert_eq!(
        sub1.ingest(&scratch[..len]).unwrap(),
        CalibrationRxOutcome::Applied {
            camera_id: 0,
            calib_seq: 2,
            applied_crc32c: crc2,
        }
    );
    // sub2 dropped that first packet!
    assert!(
        sub1.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 11_000_000)
            .unwrap()
    );
    let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    cpub.ingest_ack(&scratch[..alen]).unwrap();
    assert_eq!(cpub.done_peers(), 1);

    // Advance past retry_timeout_ms (15 ms): publisher emits unicast retry targeted at peer 103!
    assert!(
        cpub.poll_wanted(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            30,
            30_000,
            30_000_000
        )
        .unwrap()
    );
    let rlen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert_eq!(
        sub1.ingest(&scratch[..rlen]).unwrap(),
        CalibrationRxOutcome::IgnoredOtherTarget
    );
    assert_eq!(
        sub2.ingest(&scratch[..rlen]).unwrap(),
        CalibrationRxOutcome::Applied {
            camera_id: 0,
            calib_seq: 2,
            applied_crc32c: crc2,
        }
    );
    assert!(
        sub2.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 31_000_000)
            .unwrap()
    );
    let alen2 = drain_sample_into(&mut rig, &mut scratch).unwrap();
    cpub.ingest_ack(&scratch[..alen2]).unwrap();
    assert!(cpub.all_done());
    assert_eq!(cpub.stats().selective_retries, 1);

    // 2) Stale rollback (seq=1 < active seq=2) -> StaleIgnored, active seq=2 preserved!
    let stale = make_calib(0, 1);
    cpub.begin_raw_probe(stale, 2).unwrap();
    assert!(
        cpub.poll_wanted(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            50,
            50_000,
            50_000_000
        )
        .unwrap()
    );
    let slen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert_eq!(
        sub1.ingest(&scratch[..slen]).unwrap(),
        CalibrationRxOutcome::StaleIgnored {
            camera_id: 0,
            active_seq: 2,
        }
    );
    assert_eq!(
        sub2.ingest(&scratch[..slen]).unwrap(),
        CalibrationRxOutcome::StaleIgnored {
            camera_id: 0,
            active_seq: 2,
        }
    );
    for sub in [&mut sub1, &mut sub2] {
        assert!(
            sub.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 51_000_000)
                .unwrap()
        );
        let a = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let ack = cpub.ingest_ack(&scratch[..a]).unwrap();
        assert_eq!(ack.status, CalibrationAckStatus::StaleIgnored);
        assert_eq!(ack.active_seq, 2);
        assert_eq!(ack.applied_crc32c, crc2);
    }
    assert_eq!(cpub.count_status(CalibrationAckStatus::StaleIgnored), 2);

    // 3) Physically invalid calibration (non-unit Q15 quaternion, seq=3) -> RejectedInvalid!
    let mut bad = make_calib(0, 3);
    bad.qx_q15 = 12_000;
    bad.qy_q15 = 12_000;
    bad.qz_q15 = 12_000;
    bad.qw_q15 = CALIB_Q15_ONE;
    cpub.begin_raw_probe(bad, 2).unwrap();
    assert!(
        cpub.poll_wanted(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            70,
            70_000,
            70_000_000
        )
        .unwrap()
    );
    let blen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    let saved_cb = scratch;
    assert_eq!(
        sub1.ingest(&scratch[..blen]),
        Err(CalibrationError::NonUnitQuaternion)
    );
    assert_eq!(
        sub2.ingest(&scratch[..blen]),
        Err(CalibrationError::NonUnitQuaternion)
    );
    for sub in [&mut sub1, &mut sub2] {
        assert!(
            sub.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 71_000_000)
                .unwrap()
        );
        let a = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let ack = cpub.ingest_ack(&scratch[..a]).unwrap();
        assert_eq!(ack.status, CalibrationAckStatus::RejectedInvalid);
        assert_eq!(ack.active_seq, 2);
        assert_eq!(ack.applied_crc32c, crc2);
    }
    assert_eq!(cpub.count_status(CalibrationAckStatus::RejectedInvalid), 2);

    // 4) Corrupted wire CRC -> CrcMismatch!
    let mut bad_crc = saved_cb;
    bad_crc[10] ^= 0xFF;
    assert_eq!(sub1.ingest(&bad_crc[..blen]), Err(CalibrationError::BadCrc));
    assert_eq!(sub1.stats().bad_crc, 1);
    assert_eq!(sub1.active(0).unwrap().0.calib_seq, 2);
    assert_eq!(sub1.active(0).unwrap().1, crc2);
}

#[test]
fn calibration_pub_sub_allocates_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut cpub = CalibrationPublisher::<4>::new(15);
    let mut csub = CalibrationSubscriber::<4>::new(102);
    let mut scratch = [0_u8; TX];
    let mut seq = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("calibration steady state", 2, 16, || {
        seq = seq.wrapping_add(1);
        let cam = (seq & 1) as u8;
        let frame = make_calib(cam, seq);
        let crc = cpub.begin_rollout(frame, 1).unwrap();
        let ts_us = u64::from(seq) * 10_000;
        assert!(
            cpub.poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                seq * 10,
                ts_us,
                ts_us * 1_000
            )
            .unwrap()
        );
        let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert_eq!(
            csub.ingest(&scratch[..len]).unwrap(),
            CalibrationRxOutcome::Applied {
                camera_id: cam,
                calib_seq: seq,
                applied_crc32c: crc,
            }
        );
        assert!(
            csub.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), ts_us * 1_000)
                .unwrap()
        );
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let ack = cpub.ingest_ack(&scratch[..alen]).unwrap();
        assert_eq!(ack.status, CalibrationAckStatus::Applied);
        assert!(cpub.all_done());
    });
    assert_eq!(csub.stats().bad_crc, 0);
    assert_eq!(csub.stats().rejected_invalid, 0);
    assert_eq!(csub.stats().applied, 18);
}
