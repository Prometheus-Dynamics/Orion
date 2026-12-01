//! Tests for [`CalibPublisher`], [`CalibReceiver`], and [`CalibSyncManager`] (atomic
//! revision-checked hot-apply, idempotent ACKs, fail-closed CRC-32C tamper & downgrade refusal
//! preserving active calibration, NACK-triggered retry, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    CALIB_FLAG_CLOCK_LOCKED, CALIB_FLAG_FACTORY, CALIB_FLAG_FIELD, CALIB_Q14_ONE, CalibAckStatus,
    CalibPayload, CalibPublisher, CalibReceiver, CalibSensorKind, CalibSyncManager,
    CameraIntrinsicsCalib, Field, FieldType, ImuBiasCalib, SENSOR_CALIB_LEN, SensorCalibRecord,
    TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "fleet.calib",
        fields: &[Field::new("sc", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 80,
    },
    TopicSpec {
        name: "fleet.calib.ack",
        fields: &[Field::new("ca", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 48,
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
    for (idx, h) in [100_u32, 101].into_iter().enumerate() {
        rig.send(&Opened {
            request_seq: declares[idx].seq(),
            handle: h,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
        rig.send(&Demand {
            handle: h,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn intr_rec(node: u16, rev: u32, fx: u32, flags: u16) -> SensorCalibRecord {
    SensorCalibRecord {
        target_node_id: node,
        sensor_index: 0,
        calib_rev: rev,
        seq: 1,
        flags,
        payload: CalibPayload::CameraIntrinsics(CameraIntrinsicsCalib {
            fx_q16: fx << 16,
            fy_q16: fx << 16,
            cx_q16: 320 << 16,
            cy_q16: 240 << 16,
            dist_q16: [-10_000, 2_500, 50, -40, 200],
            frame_w: 640,
            frame_h: 480,
        }),
    }
}

fn imu_rec(node: u16, rev: u32, bias_x: i16) -> SensorCalibRecord {
    SensorCalibRecord {
        target_node_id: node,
        sensor_index: 0,
        calib_rev: rev,
        seq: 1,
        flags: CALIB_FLAG_FIELD | CALIB_FLAG_CLOCK_LOCKED,
        payload: CalibPayload::ImuBias(ImuBiasCalib {
            accel_bias_mg: [bias_x, -12, 8],
            gyro_bias_mdps: [300, -210, 140],
            accel_scale_q14: [CALIB_Q14_ONE; 3],
            temp_ref_cdeg: 2_600,
        }),
    }
}

#[test]
fn calib_sync_manager_and_receiver_hot_apply_idempotent_ack_tamper_and_downgrade_refusal() {
    let mut rig = open_rig();
    let mut mgr = CalibSyncManager::<6>::new();
    let mut rx = CalibReceiver::<4>::new(2);

    // Seed factory rev 1 locally.
    let factory = intr_rec(2, 1, 510, CALIB_FLAG_FACTORY);
    assert!(rx.seed(factory));
    assert_eq!(rx.active_rev(CalibSensorKind::CameraIntrinsics, 0), 1);

    // Register field rev 2 intrinsics + rev 2 IMU bias for node 2.
    let rev2_intr = intr_rec(2, 2, 525, CALIB_FLAG_FIELD | CALIB_FLAG_CLOCK_LOCKED);
    let rev2_imu = imu_rec(2, 2, 24);
    assert!(mgr.register(rev2_intr));
    assert!(mgr.register(rev2_imu));
    assert!(!mgr.all_synced());

    // Push both via sync manager -> receive -> emit ACK -> observe ACK.
    for step in 0..2_u32 {
        assert_eq!(
            mgr.poll(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                step * 10,
                u64::from(step) * 1_000,
                100
            ),
            Ok(true)
        );
        let f = rig.drain();
        let s: Sample<'_> = f[0].body();
        let ack = rx.apply_bytes(s.payload.0);
        assert_eq!(ack.status, CalibAckStatus::Applied);
        assert_eq!(
            rx.poll_ack(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                u64::from(step) * 1_000
            ),
            Ok(true)
        );
        let fa = rig.drain();
        let sa: Sample<'_> = fa[0].body();
        let decoded_ack = mgr.observe_ack_bytes(sa.payload.0).unwrap();
        assert_eq!(decoded_ack.status, CalibAckStatus::Applied);
    }
    assert!(mgr.all_synced());
    assert_eq!(rx.active_rev(CalibSensorKind::CameraIntrinsics, 0), 2);
    assert_eq!(rx.active_rev(CalibSensorKind::ImuBias, 0), 2);

    // Idempotent duplicate delivery of rev 2 -> AlreadyCurrent.
    let mut buf = [0_u8; SENSOR_CALIB_LEN];
    rev2_intr.encode(&mut buf).unwrap();
    let ack_dup = rx.apply_bytes(&buf);
    assert_eq!(ack_dup.status, CalibAckStatus::AlreadyCurrent);
    assert_eq!(ack_dup.active_rev, 2);

    // Tampered CRC-32C packet MUST fail closed & preserve active rev 2!
    let mut bad = buf;
    bad[22] ^= 0xFF;
    let ack_crc = rx.apply_bytes(&bad);
    assert_eq!(ack_crc.status, CalibAckStatus::RejectedCrc);
    assert_eq!(rx.active_rev(CalibSensorKind::CameraIntrinsics, 0), 2);
    assert_eq!(
        rx.get(CalibSensorKind::CameraIntrinsics, 0)
            .unwrap()
            .payload,
        rev2_intr.payload
    );

    // Downgrade to rev 1 without FORCE_APPLY MUST fail closed & preserve active rev 2!
    factory.encode(&mut buf).unwrap();
    let ack_dg = rx.apply_bytes(&buf);
    assert_eq!(ack_dg.status, CalibAckStatus::RejectedDowngrade);
    assert_eq!(ack_dg.active_rev, 2);
    assert_eq!(rx.active_rev(CalibSensorKind::CameraIntrinsics, 0), 2);

    // Upgrade to rev 3: simulate tampered packet NACK -> immediate retry -> Applied!
    let rev3_intr = intr_rec(2, 3, 532, CALIB_FLAG_FIELD | CALIB_FLAG_CLOCK_LOCKED);
    assert!(mgr.register(rev3_intr));
    assert!(!mgr.all_synced());
    assert_eq!(
        mgr.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            100,
            100_000,
            500
        ),
        Ok(true)
    );
    let f = rig.drain();
    let s: Sample<'_> = f[0].body();
    let mut tampered = [0_u8; SENSOR_CALIB_LEN];
    tampered.copy_from_slice(s.payload.0);
    tampered[30] ^= 0x40;
    let nack = rx.apply_bytes(&tampered);
    assert_eq!(nack.status, CalibAckStatus::RejectedCrc);
    assert_eq!(rx.active_rev(CalibSensorKind::CameraIntrinsics, 0), 2);
    mgr.observe_ack(nack);
    assert_eq!(mgr.stats().nacks_received, 1);

    // Because NACK cleared retry timer, poll at t=101 (< 500 ms retry!) retries immediately!
    assert_eq!(
        mgr.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            101,
            101_000,
            500
        ),
        Ok(true)
    );
    let f2 = rig.drain();
    let s2: Sample<'_> = f2[0].body();
    let ack3 = rx.apply_bytes(s2.payload.0);
    assert_eq!((ack3.status, ack3.active_rev), (CalibAckStatus::Applied, 3));
    mgr.observe_ack(ack3);
    assert!(mgr.all_synced());
    assert_eq!(rx.active_rev(CalibSensorKind::CameraIntrinsics, 0), 3);
}

#[test]
fn calib_publisher_receiver_and_sync_manager_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut pub_ = CalibPublisher::new();
    let mut rx = CalibReceiver::<4>::new(2);
    let mut mgr = CalibSyncManager::<4>::new();
    let mut wire = [0_u8; TX + 32];
    let mut rev = 1_u32;

    orion_measure::harness::assert_steady_no_allocs("calib steady state", 6, 256, || {
        rev += 1;
        let rec = intr_rec(2, rev, 520, CALIB_FLAG_FIELD | CALIB_FLAG_CLOCK_LOCKED);
        assert!(mgr.register(rec));
        assert_eq!(
            pub_.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                u64::from(rev) * 1_000,
                rec
            ),
            Ok(true)
        );
        let n1 = rig.device.transmit(&mut wire);
        let mut dec = orion_wire::StreamDecoder::<TX>::new();
        for &b in &wire[..n1] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_h, _f, _t, _fl, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                let ack = rx.apply_bytes(bytes);
                assert_eq!(ack.status, CalibAckStatus::Applied);
            }
        }
        assert_eq!(
            rx.poll_ack(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                u64::from(rev) * 1_000
            ),
            Ok(true)
        );
        let n2 = rig.device.transmit(&mut wire);
        let mut dec2 = orion_wire::StreamDecoder::<TX>::new();
        for &b in &wire[..n2] {
            if let Ok(Some(f)) = dec2.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_h, _f, _t, _fl, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                let ack = mgr.observe_ack_bytes(bytes).unwrap();
                assert_eq!(ack.active_rev, rev);
            }
        }
    });
    assert!(mgr.all_synced());
    assert_eq!(mgr.stats().malformed_acks, 0);
}
