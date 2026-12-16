//! Tests for [`FusedPosePublisher`] and [`FleetPoseAggregator`] (quality-weighted consensus,
//! antipodal Q15 quaternion averaging + pure-integer renormalization, ambiguity / translational
//! outlier / stale-timestamp / `McuFaultFrame` exclusion, and zero steady-state heap allocs).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    FLAG_CLOCK_LOCKED, FLAG_COPLANAR_CONSENSUS, FLAG_EXTRINSICS_APPLIED, FLAG_LOW_AMBIGUITY,
    FLAG_MULTI_TAG, FUSED_POSE_LEN, FUSED_POSE_Q15_ONE, FaultSeverity, Field, FieldType,
    FleetPoseAggregator, FusedPoseError, FusedPoseObservationFrame, FusedPosePublisher,
    McuFaultCode, McuFaultFrame, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec {
    name: "pose.obs.0",
    fields: &[Field::new("fp", FieldType::Bytes, "")],
    history: 16,
    expiry_ms: 0,
    max_payload: FUSED_POSE_LEN as u32,
}];

fn poll(topics: &mut Topics<1>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<1>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 1);
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 810,
        shared_memory: false,
        ring_bytes: 1024,
        boot: 0,
    });
    rig.send(&Demand {
        handle: 810,
        subscribers: 1,
        request: Bytes(b""),
    });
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

fn make_obs(
    peer_id: u32,
    seq: u32,
    ts_us: u64,
    xyz: (i32, i32, i32),
    q: (i16, i16, i16, i16),
    weight: u16,
    amb_milli: u16,
) -> FusedPoseObservationFrame {
    FusedPoseObservationFrame {
        peer_id,
        camera_id: 0,
        frame_seq: seq,
        capture_ts_us: ts_us,
        tag_count: 3,
        avg_reproj_upx: 180_000,
        ambiguity_ratio_milli: amb_milli,
        x_um: xyz.0,
        y_um: xyz.1,
        z_um: xyz.2,
        qx_q15: q.0,
        qy_q15: q.1,
        qz_q15: q.2,
        qw_q15: q.3,
        quality_weight: weight,
        flags: FLAG_COPLANAR_CONSENSUS
            | FLAG_MULTI_TAG
            | FLAG_CLOCK_LOCKED
            | FLAG_EXTRINSICS_APPLIED
            | FLAG_LOW_AMBIGUITY,
    }
}

#[test]
fn fleet_pose_aggregator_fuses_antipodal_quats_and_rejects_ambiguous_outlier_stale_and_faulted() {
    let mut rig = open_rig();
    let mut pub_p = FusedPosePublisher::new(102, 0);
    let mut agg = FleetPoseAggregator::<8>::new();
    let mut scratch = [0_u8; TX];
    let ts = 5_000_000_u64;

    // 3 clean peers near (2_000_000, -500_000, 300_000) with 90-deg yaw (one with negated antipodal
    // quaternion `-q` to prove sign alignment works!).
    let p1 = make_obs(
        102,
        1,
        ts,
        (2_000_000, -500_000, 300_000),
        (0, 0, 23_170, 23_170),
        1_000,
        35,
    );
    let p2 = make_obs(
        103,
        1,
        ts + 2_000,
        (2_010_000, -490_000, 305_000),
        (0, 0, -23_170, -23_170), // Antipodal -q!
        1_000,
        40,
    );
    let p3 = make_obs(
        104,
        1,
        ts + 1_000,
        (1_990_000, -510_000, 295_000),
        (0, 0, 23_170, 23_170),
        1_000,
        45,
    );

    // 4 negative probes:
    // - Peer 105: high-ambiguity single-tag branch flip (ambiguity=750 > 200) -> rejected!
    let p_amb = make_obs(
        105,
        1,
        ts + 1_000,
        (9_000_000, 9_000_000, 300_000),
        (0, 0, 0, FUSED_POSE_Q15_ONE),
        1_000,
        750,
    );
    // - Peer 106: translational outlier jumping +3.0 m even with HUGE weight -> median rejects it!
    let p_out = make_obs(
        106,
        1,
        ts + 1_000,
        (5_000_000, -500_000, 300_000),
        (0, 0, 23_170, 23_170),
        9_000,
        30,
    );
    // - Peer 107: stale timestamp (400 ms old > 50 ms window) -> rejected!
    let p_stale = make_obs(
        107,
        1,
        ts - 400_000,
        (2_000_000, -500_000, 300_000),
        (0, 0, 23_170, 23_170),
        1_000,
        30,
    );
    // - Peer 108: faulted via McuFaultFrame (CsiTimeout Critical) -> excluded immediately!
    let p_fault = make_obs(
        108,
        1,
        ts + 1_000,
        (2_000_000, -500_000, 300_000),
        (0, 0, 23_170, 23_170),
        1_000,
        30,
    );

    for obs in [p1, p2, p3, p_amb, p_out, p_stale, p_fault] {
        assert!(
            pub_p
                .publish_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    obs,
                    ts * 1_000
                )
                .unwrap()
        );
        let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
        agg.ingest(&scratch[..len]).unwrap();
    }

    // Tampered wire CRC rejected fail-closed.
    scratch[20] ^= 0x40;
    assert_eq!(
        agg.ingest(&scratch[..FUSED_POSE_LEN]),
        Err(FusedPoseError::BadCrc)
    );

    // Mark peer 108 faulted via McuFaultFrame.
    let fault = McuFaultFrame::new(
        108,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xDEAD_0001,
        1,
        ts,
        1,
        "csi0 timeout",
    );
    agg.observe_fault(&fault);

    let consensus = agg.fuse(None).expect("consensus pose");
    assert_eq!(consensus.inlier_peers, 3);
    assert_eq!(consensus.rejected_ambiguous, 1);
    assert_eq!(consensus.rejected_outliers, 1);
    assert_eq!(consensus.rejected_stale, 1);
    assert_eq!(consensus.rejected_faulted, 1);
    assert!((consensus.x_um - 2_000_000).abs() <= 2);
    assert!((consensus.y_um - (-500_000)).abs() <= 2);
    assert!((consensus.z_um - 300_000).abs() <= 2);
    // Antipodal-aligned quaternion must preserve 90-deg yaw unit quaternion!
    assert!((consensus.qz_q15 - 23_170).abs() <= 4);
    assert!((consensus.qw_q15 - 23_170).abs() <= 4);

    // Clearing fault on peer 108 immediately restores it to the inlier set!
    let cleared = McuFaultFrame::cleared(108, McuFaultCode::CsiTimeout, ts + 5_000, 2, "ok");
    agg.observe_fault(&cleared);
    let c2 = agg.fuse(None).expect("consensus after recovery");
    assert_eq!(c2.inlier_peers, 4);
    assert_eq!(c2.rejected_faulted, 0);
}

#[test]
fn fused_pose_pub_and_aggregator_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut pub_p = FusedPosePublisher::new(102, 0);
    let mut agg = FleetPoseAggregator::<8>::new();
    let mut scratch = [0_u8; TX];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("fused pose steady state", 2, 24, || {
        step = step.wrapping_add(1);
        let ts = u64::from(step) * 16_666;
        for peer in [102_u32, 103, 104, 105] {
            let obs = make_obs(
                peer,
                step,
                ts,
                (1_500_000 + (step as i32) * 1_000, -250_000, 320_000),
                (0, 0, 23_170, 23_170),
                900,
                40,
            );
            assert!(
                pub_p
                    .publish_wanted(
                        &mut rig.layer,
                        &mut rig.device.link,
                        (0, 0),
                        obs,
                        ts * 1_000
                    )
                    .unwrap()
            );
            let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
            agg.ingest(&scratch[..len]).unwrap();
        }
        let consensus = agg.fuse(Some(ts)).unwrap();
        assert_eq!(consensus.inlier_peers, 4);
        assert_eq!(consensus.rejected_outliers, 0);
    });
    assert_eq!(agg.stats().obs_malformed, 0);
    assert_eq!(agg.stats().fusions_ok, 26);
}
