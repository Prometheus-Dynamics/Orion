//! Tests for [`ImuPublisher`], [`ImuSubscriber`], [`TwistPublisher`], [`TwistSubscriber`], and
//! [`SafetyGatedTwistMux`] (priority preemption, TTL expiry handback, symmetric clamps,
//! zero-division caution-zone linear speed derating, hard E-stop zeroing, and steady-state zero
//! heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldPoseFrame, FieldType, IMU_FLAG_ACCEL_VALID, IMU_FLAG_ATTITUDE_VALID,
    IMU_FLAG_CLOCK_LOCKED, IMU_FLAG_GYRO_VALID, IMU_FLAG_VALID, ImuOdometryFrame, ImuPublisher,
    ImuSubscriber, ObstacleRadarFrame, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID, SCALE_Q8_FULL,
    SafetyConfig, SafetyGatedTwistMux, SafetyReason, SafetyState, SafetyStopWatchdog,
    TWIST_FLAG_ACTIVE, TWIST_FLAG_BRAKE, TWIST_FLAG_CLOCK_LOCKED, TopicSpec, Topics,
    TwistGateReason, TwistMuxConfig, TwistPublisher, TwistSubscriber,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "motion.imu",
        fields: &[Field::new("im", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 64,
    },
    TopicSpec {
        name: "motion.twist",
        fields: &[Field::new("tw", FieldType::Bytes, "")],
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
    for (idx, h) in [90_u32, 91].into_iter().enumerate() {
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

fn valid_pose(ts_us: u64) -> FieldPoseFrame {
    FieldPoseFrame {
        seq: 1,
        capture_ts_us: ts_us,
        x_mm: 1_000,
        y_mm: 0,
        z_mm: 0,
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg: 0,
        vx_mm_s: 0,
        vy_mm_s: 0,
        omega_cdeg_s: 0,
        reproj_err_mpix: 100,
        tags_used: 2,
        cams_used: 2,
        flags: POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED,
    }
}

fn radar_at(seq: u32, ts_us: u64, dist_mm: u16) -> ObstacleRadarFrame {
    ObstacleRadarFrame::from_sectors(seq, ts_us, 3, 9_000, 150, 5_000, &[dist_mm; 8]).unwrap()
}

fn sample_imu(ts_us: u64) -> ImuOdometryFrame {
    ImuOdometryFrame {
        seq: 0,
        capture_ts_us: ts_us,
        sensor_id: 0,
        accel_mg: [15, -20, 1_000],
        gyro_mdps: [250, -120, 12_500],
        roll_cdeg: 10,
        pitch_cdeg: -25,
        yaw_cdeg: 4_500,
        temp_cdeg: 3_380,
        flags: IMU_FLAG_VALID
            | IMU_FLAG_CLOCK_LOCKED
            | IMU_FLAG_ACCEL_VALID
            | IMU_FLAG_GYRO_VALID
            | IMU_FLAG_ATTITUDE_VALID,
    }
}

#[test]
fn twist_mux_priority_preemption_ttl_handback_caution_derating_and_hard_safety_clamp() {
    let mut rig = open_rig();
    let mut auto_pub = TwistPublisher::new(1, 1, 100);
    let mut teleop_pub = TwistPublisher::new(2, 2, 100);
    let mut tsub = TwistSubscriber::new();

    let mut wd = SafetyStopWatchdog::with_config(SafetyConfig {
        pose_timeout_us: 100_000,
        radar_timeout_us: 100_000,
        stop_dist_mm: 450,
        release_dist_mm: 650,
        release_clear_frames: 2,
        require_pose_valid: true,
    });
    let mut mux = SafetyGatedTwistMux::<4>::with_config(TwistMuxConfig {
        max_vx_mm_s: 2_000,
        max_vy_mm_s: 1_200,
        max_omega_cdeg_s: 9_000,
        stop_dist_mm: 450,
        caution_span_shift: 10, // 1_024 mm span -> caution zone (450, 1_474] mm.
        min_caution_scale_q8: 32,
    });

    let mut send_twist = |rig: &mut TopicRig,
                          pub_: &mut TwistPublisher,
                          now_us: u64,
                          twist: (i16, i16, i16),
                          flags: u16| {
        assert_eq!(
            pub_.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                (now_us, now_us * 1_000),
                twist,
                flags
            ),
            Ok(true)
        );
        let f = rig.drain();
        let s: Sample<'_> = f[0].body();
        tsub.decode(s.payload.0).unwrap()
    };

    // 1. Watchdog starts Armed -> active teleop is hard-zeroed!
    let c_tel = send_twist(
        &mut rig,
        &mut teleop_pub,
        10_000,
        (2_500, -1_500, 12_000),
        TWIST_FLAG_ACTIVE,
    );
    assert!(mux.ingest(10_000, c_tel));
    let out = mux.evaluate(10_000, &wd);
    assert!(out.is_zero());
    assert_eq!(out.gate, TwistGateReason::SafetyStopped(SafetyState::Armed));
    assert_eq!(mux.stats().safety_clamps, 1);

    // 2. Clear watchdog at 2_400 mm (outside caution zone) -> Autonomous prio 1 runs clamped.
    let mut rseq = 1_u32;
    for t in [20_000_u64, 36_000] {
        wd.observe_pose(t, &valid_pose(t));
        wd.observe_radar(t, &radar_at(rseq, t, 2_400));
        rseq += 1;
    }
    assert_eq!(wd.state(), SafetyState::Clear);
    // Teleop expired after 100 ms -> at t=140_000 only autonomous prio 1 is fresh.
    wd.observe_pose(140_000, &valid_pose(140_000));
    wd.observe_radar(140_000, &radar_at(rseq, 140_000, 2_400));
    rseq += 1;
    let c_auto = send_twist(
        &mut rig,
        &mut auto_pub,
        140_000,
        (3_200, -1_600, -11_000),
        TWIST_FLAG_ACTIVE | TWIST_FLAG_CLOCK_LOCKED,
    );
    assert!(mux.ingest(140_000, c_auto));
    let out = mux.evaluate(140_000, &wd);
    assert_eq!(
        (out.vx_mm_s, out.vy_mm_s, out.omega_cdeg_s),
        (2_000, -1_200, -9_000)
    );
    assert_eq!(
        (out.active_source_id, out.active_priority, out.scale_q8),
        (Some(1), 1, SCALE_Q8_FULL)
    );
    assert_eq!(out.gate, TwistGateReason::Active);

    // Stale duplicate sequence from same source rejected.
    assert!(!mux.ingest(145_000, c_auto));
    assert_eq!(mux.stats().cmds_stale_rejected, 1);

    // 3. Teleop prio 2 preempts autonomous prio 1!
    let c_tel2 = send_twist(
        &mut rig,
        &mut teleop_pub,
        150_000,
        (1_600, -800, 4_500),
        TWIST_FLAG_ACTIVE,
    );
    assert!(mux.ingest(150_000, c_tel2));
    let out = mux.evaluate(150_000, &wd);
    assert_eq!(
        (out.vx_mm_s, out.vy_mm_s, out.omega_cdeg_s),
        (1_600, -800, 4_500)
    );
    assert_eq!((out.active_source_id, out.active_priority), (Some(2), 2));
    assert_eq!(mux.stats().preemptions, 1);

    // 4. Obstacle enters caution zone midpoint: 450 + 512 = 962 mm -> exact 50% (scale_q8 = 128)!
    wd.observe_pose(160_000, &valid_pose(160_000));
    wd.observe_radar(160_000, &radar_at(rseq, 160_000, 962));
    rseq += 1;
    let out = mux.evaluate(160_000, &wd);
    assert_eq!(out.gate, TwistGateReason::CautionDerated);
    assert_eq!(out.scale_q8, 128);
    assert_eq!(
        (out.vx_mm_s, out.vy_mm_s, out.omega_cdeg_s),
        (800, -400, 4_500)
    );

    // 5. Brake flag hard-zeros output.
    let c_brk = send_twist(
        &mut rig,
        &mut teleop_pub,
        165_000,
        (1_000, 0, 0),
        TWIST_FLAG_BRAKE,
    );
    assert!(mux.ingest(165_000, c_brk));
    let out = mux.evaluate(165_000, &wd);
    assert!(out.is_zero() && out.gate == TwistGateReason::BrakeRequested);

    // 6. Active full-speed teleop + sudden obstacle breach (320 mm <= 450 mm) -> HARD (0,0,0)!
    let c_tel3 = send_twist(
        &mut rig,
        &mut teleop_pub,
        170_000,
        (2_000, 0, 5_000),
        TWIST_FLAG_ACTIVE,
    );
    assert!(mux.ingest(170_000, c_tel3));
    assert_eq!(
        wd.observe_radar(170_000, &radar_at(rseq, 170_000, 320)),
        SafetyState::Stopped(SafetyReason::ObstacleBreach)
    );
    rseq += 1;
    let out = mux.evaluate(170_000, &wd);
    assert!(out.is_zero());
    assert_eq!(
        out.gate,
        TwistGateReason::SafetyStopped(SafetyState::Stopped(SafetyReason::ObstacleBreach))
    );

    // 7. Recover watchdog, refresh autonomous prio 1, let teleop expire -> handback to prio 1!
    for t in [200_000_u64, 280_000] {
        wd.observe_pose(t, &valid_pose(t));
        wd.observe_radar(t, &radar_at(rseq, t, 2_400));
        rseq += 1;
    }
    assert_eq!(wd.state(), SafetyState::Clear);
    let c_auto2 = send_twist(
        &mut rig,
        &mut auto_pub,
        280_000,
        (1_000, 0, 0),
        TWIST_FLAG_ACTIVE,
    );
    assert!(mux.ingest(280_000, c_auto2));
    let out = mux.evaluate(280_000, &wd);
    assert_eq!(
        (out.vx_mm_s, out.active_source_id, out.active_priority),
        (1_000, Some(1), 1)
    );
    assert_eq!(mux.stats().handbacks, 2);

    // 8. All command sources expire -> fail-safe hard (0, 0, 0)!
    wd.observe_pose(390_000, &valid_pose(390_000));
    wd.observe_radar(390_000, &radar_at(rseq, 390_000, 2_400));
    let out = mux.evaluate(390_000, &wd);
    assert!(out.is_zero() && out.gate == TwistGateReason::NoActiveSource);
    assert_eq!(mux.stats().expiry_zeroes, 1);
}

#[test]
fn motion_publishers_subscribers_and_mux_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut imu_pub = ImuPublisher::new(1);
    let mut imu_sub = ImuSubscriber::new();
    let mut twist_pub = TwistPublisher::new(1, 1, 100);
    let mut twist_sub = TwistSubscriber::new();
    let mut wd = SafetyStopWatchdog::new();
    let mut mux = SafetyGatedTwistMux::<4>::new();
    let mut wire = [0_u8; TX + 32];
    let mut now_us = 10_000_u64;

    orion_measure::harness::assert_steady_no_allocs("motion steady state", 6, 256, || {
        now_us += 5_000;
        assert_eq!(
            imu_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now_us * 1_000,
                sample_imu(now_us)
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
                let imu = imu_sub.decode(bytes).unwrap();
                assert!(imu.is_valid());
            }
        }
        assert_eq!(
            twist_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                (now_us, now_us * 1_000),
                (1_200, 0, 1_500),
                TWIST_FLAG_ACTIVE | TWIST_FLAG_CLOCK_LOCKED,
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
                let cmd = twist_sub.decode(bytes).unwrap();
                assert!(mux.ingest(now_us, cmd));
                let _ = mux.evaluate(now_us, &wd);
                let _ = wd.poll(now_us);
            }
        }
    });
    assert_eq!(
        (imu_sub.stats().malformed, twist_sub.stats().malformed),
        (0, 0)
    );
}
