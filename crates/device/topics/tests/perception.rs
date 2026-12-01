//! Tests for [`ColorBlobPublisher`], [`ColorBlobSubscriber`], [`VisualOdometryPublisher`],
//! [`VisualOdometrySubscriber`], and [`DeadReckoningIntegrator`] (pure-integer Q14 rotated VO
//! dead reckoning during fiducial occlusion blackout, low-inlier rejection, clean tag re-lock
//! snapping, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    BLOB_FLAG_CLOCK_LOCKED, BlobObservation, ColorBlobPublisher, ColorBlobSubscriber,
    DeadReckoningConfig, DeadReckoningIntegrator, DeadReckoningMode, Field, FieldPoseFrame,
    FieldType, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID, TopicSpec, Topics, VO_FLAG_CLOCK_LOCKED,
    VO_FLAG_SCALE_VALID, VO_FLAG_VALID, VO_Q12_ONE, VisualOdometryFrame, VisualOdometryPublisher,
    VisualOdometrySubscriber,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "perception.blobs",
        fields: &[Field::new("cb", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 192,
    },
    TopicSpec {
        name: "perception.vo",
        fields: &[Field::new("vo", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 64,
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
    for (idx, h) in [110_u32, 111].into_iter().enumerate() {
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

fn tag_pose(ts_us: u64, x_mm: i32, y_mm: i32, yaw_cdeg: i16) -> FieldPoseFrame {
    FieldPoseFrame {
        seq: 1,
        capture_ts_us: ts_us,
        x_mm,
        y_mm,
        z_mm: 0,
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg,
        vx_mm_s: 0,
        vy_mm_s: 0,
        omega_cdeg_s: 0,
        reproj_err_mpix: 120,
        tags_used: 2,
        cams_used: 1,
        flags: POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED,
    }
}

fn vo_step(ts_us: u64, dx_q4: i16, dy_q4: i16, yaw_cdeg: i16, inliers: u16) -> VisualOdometryFrame {
    VisualOdometryFrame {
        seq: 0,
        capture_ts_us: ts_us,
        sensor_id: 2,
        vo_us: 950,
        matches: 90,
        inliers,
        dx_q4,
        dy_q4,
        yaw_cdeg,
        scale_q12: VO_Q12_ONE,
        flags: VO_FLAG_VALID | VO_FLAG_CLOCK_LOCKED | VO_FLAG_SCALE_VALID,
    }
}

#[test]
fn dead_reckoning_integrator_tracks_rotated_vo_during_tag_blackout_and_snaps_on_relock() {
    let mut rig = open_rig();
    let mut vo_pub = VisualOdometryPublisher::new(2);
    let mut vo_sub = VisualOdometrySubscriber::new();
    let mut dr = DeadReckoningIntegrator::with_config(DeadReckoningConfig {
        tag_timeout_us: 40_000,
        vo_timeout_us: 100_000,
        min_inliers: 12,
    });

    assert_eq!(dr.mode(), DeadReckoningMode::Uninitialized);
    assert!(
        dr.observe_tag_pose(10_000, &tag_pose(10_000, 1_000, 2_000, 9_000))
            .is_some()
    );
    assert_eq!(dr.mode(), DeadReckoningMode::TagLocked);

    let mut send_vo = |rig: &mut TopicRig, t_us: u64, frame: VisualOdometryFrame| {
        assert_eq!(
            vo_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                t_us * 1_000,
                frame
            ),
            Ok(true)
        );
        let f = rig.drain();
        let s: Sample<'_> = f[0].body();
        vo_sub.decode(s.payload.0).unwrap()
    };

    // While tag pose is fresh (dt = 15 ms <= 40 ms), VO does not take over.
    let v0 = send_vo(&mut rig, 25_000, vo_step(25_000, 320, 0, 0, 64));
    assert!(dr.observe_vo(25_000, &v0, 2).is_none());
    assert_eq!(dr.mode(), DeadReckoningMode::TagLocked);

    // Tag blackout: 24 VO steps of +20.0 mm body X at +90 deg heading -> +480 mm in field +Y!
    let mut out_seq = 2_u32;
    let mut t = 60_000_u64;
    for _ in 0..24 {
        let v = send_vo(&mut rig, t, vo_step(t, 320, 0, 0, 72));
        let p = dr.observe_vo(t, &v, out_seq).expect("VO fallback pose");
        assert_eq!(dr.mode(), DeadReckoningMode::VoFallback);
        assert!(p.is_valid() && p.tags_used == 0);
        out_seq += 1;
        t += 16_666;
    }

    // Low-inlier VO rejected without perturbing pose.
    let v_bad = send_vo(&mut rig, t, vo_step(t, 1_600, 0, 500, 5));
    assert!(dr.observe_vo(t, &v_bad, out_seq).is_none());
    assert_eq!(dr.stats().vo_rejected, 1);

    let est = dr.current_pose(out_seq).unwrap();
    assert!(
        est.x_mm.abs_diff(1_000) <= 2,
        "expected x ~ 1000, got {}",
        est.x_mm
    );
    assert!(
        est.y_mm.abs_diff(2_480) <= 2,
        "expected y ~ 2480, got {}",
        est.y_mm
    );
    assert_eq!(est.yaw_cdeg, 9_000);

    // Tag re-locks cleanly at (1_005, 2_485) -> snaps back to TagLocked!
    let relock = dr
        .observe_tag_pose(t + 10_000, &tag_pose(t + 10_000, 1_005, 2_485, 9_000))
        .unwrap();
    assert_eq!(dr.mode(), DeadReckoningMode::TagLocked);
    assert_eq!((relock.x_mm, relock.y_mm), (1_005, 2_485));
    assert_eq!(
        (
            dr.stats().blackout_entries,
            dr.stats().tag_relocks,
            dr.stats().vo_steps_integrated
        ),
        (1, 1, 24)
    );
    assert!(dr.stats().last_relock_err_mm <= 12);
}

#[test]
fn perception_publishers_subscribers_and_integrator_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut b_pub = ColorBlobPublisher::new(1, 2, 640, 480);
    let mut b_sub = ColorBlobSubscriber::new();
    let mut vo_pub = VisualOdometryPublisher::new(2);
    let mut vo_sub = VisualOdometrySubscriber::new();
    let mut dr = DeadReckoningIntegrator::new();
    dr.observe_tag_pose(1_000, &tag_pose(1_000, 1_000, 1_000, 4_500));

    let blob = BlobObservation {
        cx_q4: 320 << 4,
        cy_q4: 240 << 4,
        bbox_x: 300,
        bbox_y: 220,
        bbox_w: 40,
        bbox_h: 40,
        area_px: 1_200,
        angle_cdeg: 1_500,
        elongation_q8: 300,
    };
    let mut wire = [0_u8; TX + 32];
    let mut now_us = 100_000_u64;
    let mut seq = 1_u32;

    orion_measure::harness::assert_steady_no_allocs("perception steady state", 6, 256, || {
        now_us += 16_666;
        seq += 1;
        assert_eq!(
            b_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                (now_us, BLOB_FLAG_CLOCK_LOCKED),
                now_us * 1_000,
                &[blob],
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
                let view = b_sub.decode(bytes).unwrap();
                assert_eq!(view.len(), 1);
            }
        }
        assert_eq!(
            vo_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_us * 1_000,
                vo_step(now_us, 160, 0, 100, 64),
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
                let vo = vo_sub.decode(bytes).unwrap();
                let _ = dr.observe_vo(now_us, &vo, seq);
            }
        }
    });
    assert_eq!((b_sub.stats().malformed, vo_sub.stats().malformed), (0, 0));
}
