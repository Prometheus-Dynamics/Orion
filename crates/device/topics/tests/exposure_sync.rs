//! Tests for [`ExposureSyncPublisher`] and [`ExposureSyncSubscriber`] (synchronized exposure/gain
//! & AWB lock, local sensor clamping, coordinator epoch failover, stale-epoch & CRC-tamper
//! rejection, local sensor fault gate, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    EXP_ACK_ANTI_FLICKER_UNSUPPORTED, EXP_ACK_CLAMP_AWB, EXP_ACK_CLAMP_EXPOSURE,
    EXP_ACK_CLAMP_GAIN, EXP_ACK_SENSOR_FAULT, EXP_ACK_STALE_EPOCH, EXP_ACK_WRONG_COORDINATOR,
    EXP_LOCK_ANTI_FLICKER, EXP_LOCK_AWB, EXP_LOCK_EXPOSURE, EXP_LOCK_GAIN, EXPOSURE_ACK_LEN,
    EXPOSURE_SYNC_LEN, ExposureAckStatus, ExposureRxOutcome, ExposureSyncError, ExposureSyncFrame,
    ExposureSyncPublisher, ExposureSyncSettings, ExposureSyncSubscriber, FaultSeverity, Field,
    FieldType, McuFaultCode, McuFaultFrame, SensorExposureCaps, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "exp.sync.ex",
        fields: &[Field::new("ex", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: EXPOSURE_SYNC_LEN as u32,
    },
    TopicSpec {
        name: "exp.sync.ea",
        fields: &[Field::new("ea", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: EXPOSURE_ACK_LEN as u32,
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
        let handle = 980 + idx as u32;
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

#[test]
fn exposure_sync_converges_clamps_and_rejects_stale_wrong_coord_tamper_and_faulted() {
    let mut rig = open_rig();
    let mut pub_c = ExposureSyncPublisher::<4>::new(101, 2);
    let mut sub_full = ExposureSyncSubscriber::new(102, SensorExposureCaps::full_range());
    let mut sub_clamped = ExposureSyncSubscriber::new(
        103,
        SensorExposureCaps {
            min_exposure_us: 100,
            max_exposure_us: 3_000,
            min_gain_q8_8: 128,
            max_gain_q8_8: 768,
            min_awb_q8_8: 128,
            max_awb_q8_8: 448,
            supports_anti_flicker: false,
        },
    );
    sub_full.set_epoch_authority(2, Some(101));
    sub_clamped.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];

    // 1) Normal matched broadcast (within both sensors' caps except anti-flicker on sub_clamped).
    let settings = ExposureSyncSettings {
        exposure_us: 4_500,
        gain_q8_8: 1_024,
        anti_flicker_hz: 60,
        awb_r_q8_8: 512,
        awb_g_q8_8: 256,
        awb_b_q8_8: 320,
        lock_flags: EXP_LOCK_EXPOSURE | EXP_LOCK_GAIN | EXP_LOCK_AWB | EXP_LOCK_ANTI_FLICKER,
    };
    let f1 = pub_c.broadcast(settings).unwrap();
    assert!(
        pub_c
            .poll_broadcast_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 1_000)
            .unwrap()
    );
    let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert_eq!(len, EXPOSURE_SYNC_LEN);

    // Full-range follower applies exact values.
    assert!(matches!(
        sub_full.ingest(&scratch[..len]).unwrap(),
        ExposureRxOutcome::Applied(st) if st.exposure_us == 4_500 && st.gain_q8_8 == 1_024 && st.awb_r_q8_8 == 512
    ));
    // Constrained follower clamps exposure, gain, AWB-R, and flags anti-flicker unsupported.
    let expected_clamp = EXP_ACK_CLAMP_EXPOSURE
        | EXP_ACK_CLAMP_GAIN
        | EXP_ACK_CLAMP_AWB
        | EXP_ACK_ANTI_FLICKER_UNSUPPORTED;
    assert!(matches!(
        sub_clamped.ingest(&scratch[..len]).unwrap(),
        ExposureRxOutcome::AppliedClamped { state, clamp_flags }
            if state.exposure_us == 3_000
                && state.gain_q8_8 == 768
                && state.awb_r_q8_8 == 448
                && state.anti_flicker_hz == 0
                && clamp_flags == expected_clamp
    ));

    // Feed both ACKs back into coordinator and verify cycle summary.
    for sub in [&mut sub_full, &mut sub_clamped] {
        assert!(
            sub.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 2_000)
                .unwrap()
        );
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let _ = pub_c.ingest_ack(&scratch[..alen]).unwrap();
    }
    let sum = pub_c.cycle_summary(f1.seq).unwrap();
    assert_eq!(sum.applied_peers, 1);
    assert_eq!(sum.clamped_peers, 1);
    assert_eq!(sum.union_clamp_fault_flags, expected_clamp);

    // 2) CRC tamper rejected fail-closed; active exposure unchanged.
    let mut bad = [0_u8; EXPOSURE_SYNC_LEN];
    f1.encode(&mut bad).unwrap();
    bad[20] ^= 0x20;
    assert_eq!(sub_full.ingest(&bad), Err(ExposureSyncError::BadCrc));
    assert_eq!(sub_full.stats().bad_frames, 1);
    assert_eq!(sub_full.applied().exposure_us, 4_500);

    // 3) Stale-epoch (epoch=1 < 2) AND wrong-coordinator (epoch=2, coord=199) rejected fail-closed!
    let stale = ExposureSyncFrame {
        coordinator_peer_id: 199,
        epoch: 1,
        seq: 99,
        ..f1
    };
    stale.encode(&mut bad).unwrap();
    assert_eq!(
        sub_full.ingest(&bad).unwrap(),
        ExposureRxOutcome::StaleEpochRejected {
            seq: 99,
            active_epoch: 2,
            reason_flags: EXP_ACK_STALE_EPOCH,
        }
    );
    let wrong_c = ExposureSyncFrame {
        coordinator_peer_id: 199,
        epoch: 2,
        seq: 100,
        ..f1
    };
    wrong_c.encode(&mut bad).unwrap();
    assert_eq!(
        sub_full.ingest(&bad).unwrap(),
        ExposureRxOutcome::StaleEpochRejected {
            seq: 100,
            active_epoch: 2,
            reason_flags: EXP_ACK_WRONG_COORDINATOR,
        }
    );
    assert_eq!(sub_full.applied().seq, f1.seq);

    // 4) Local sensor fault skips cleanly until FaultSeverity::Cleared!
    let fault = McuFaultFrame::new(
        102,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xDEAD_0102,
        1,
        5_000,
        1,
        "csi",
    );
    sub_full.observe_fault(&fault);
    let f2 = pub_c
        .broadcast(ExposureSyncSettings {
            exposure_us: 1_100,
            ..ExposureSyncSettings::new()
        })
        .unwrap();
    f2.encode(&mut bad).unwrap();
    assert_eq!(
        sub_full.ingest(&bad).unwrap(),
        ExposureRxOutcome::FaultedSkipped { seq: f2.seq }
    );
    assert_eq!(sub_full.applied().exposure_us, 4_500);

    let cleared = McuFaultFrame::new(
        102,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Cleared,
        0,
        0,
        6_000,
        2,
        "ok",
    );
    sub_full.observe_fault(&cleared);
    assert!(matches!(
        sub_full.ingest(&bad).unwrap(),
        ExposureRxOutcome::Applied(st) if st.exposure_us == 1_100
    ));

    // Drain queued ACKs from sub_full (2 stale + 1 faulted + 1 applied) into coordinator.
    let mut got_fault_flag = false;
    while sub_full
        .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 3_000)
        .unwrap()
    {
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (ack, _) = pub_c.ingest_ack(&scratch[..alen]).unwrap();
        if ack.status == ExposureAckStatus::FaultedSkipped
            && (ack.clamp_fault_flags & EXP_ACK_SENSOR_FAULT) != 0
        {
            got_fault_flag = true;
        }
    }
    assert!(got_fault_flag);
    assert_eq!(pub_c.stats().acks_stale_epoch, 2);
    assert_eq!(pub_c.stats().acks_faulted, 1);
}

#[test]
fn exposure_sync_publisher_and_subscriber_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut pub_c = ExposureSyncPublisher::<4>::new(101, 2);
    let mut sub = ExposureSyncSubscriber::new(102, SensorExposureCaps::full_range());
    sub.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("exposure sync steady state", 2, 32, || {
        step += 1;
        let s = ExposureSyncSettings {
            exposure_us: 1_000 + step * 20,
            gain_q8_8: 256 + (step as u16) * 4,
            ..ExposureSyncSettings::new()
        };
        let _ = pub_c.broadcast(s).unwrap();
        assert!(
            pub_c
                .poll_broadcast_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    u64::from(step) * 1_000,
                )
                .unwrap()
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            sub.ingest(&scratch[..n]).unwrap(),
            ExposureRxOutcome::Applied(_)
        ));
        assert!(
            sub.poll_ack_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                u64::from(step) * 1_000 + 500,
            )
            .unwrap()
        );
        let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (ack, _) = pub_c.ingest_ack(&scratch[..an]).unwrap();
        assert_eq!(ack.status, ExposureAckStatus::Applied);
    });
    assert_eq!(pub_c.stats().acks_bad, 0);
    assert_eq!(sub.stats().bad_frames, 0);
    assert_eq!(pub_c.stats().acks_applied, 34);
    assert_eq!(sub.stats().applied, 34);
}
