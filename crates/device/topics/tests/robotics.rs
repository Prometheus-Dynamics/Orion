//! Tests for [`FieldPosePublisher`], [`FieldPoseSubscriber`], [`ObstacleRadarPublisher`],
//! [`ObstacleRadarSubscriber`], and fail-safe [`SafetyStopWatchdog`] (obstacle breach latch,
//! deadband hysteresis hold, consecutive clear-frame recovery, pose/radar timeouts, and
//! steady-state zero heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldPoseFrame, FieldPosePublisher, FieldPoseSubscriber, FieldType,
    ObstacleRadarPublisher, ObstacleRadarSubscriber, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID,
    RADAR_NO_RETURN_MM, SafetyConfig, SafetyReason, SafetyState, SafetyStopWatchdog, TopicSpec,
    Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "autonomy.pose",
        fields: &[Field::new("fp", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 128,
    },
    TopicSpec {
        name: "autonomy.radar",
        fields: &[Field::new("or", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 128,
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
    for (idx, h) in [80_u32, 81].into_iter().enumerate() {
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
        seq: 0,
        capture_ts_us: ts_us,
        x_mm: 2_500,
        y_mm: 1_100,
        z_mm: 200,
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg: 4_500,
        vx_mm_s: 1_200,
        vy_mm_s: 0,
        omega_cdeg_s: 0,
        reproj_err_mpix: 310,
        tags_used: 3,
        cams_used: 2,
        flags: POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED,
    }
}

#[test]
fn safety_watchdog_latches_on_obstacle_and_timeouts_and_requires_hysteresis_clear_streak() {
    let mut rig = open_rig();
    let mut p_pub = FieldPosePublisher::new();
    let mut p_sub = FieldPoseSubscriber::new();
    let mut r_pub = ObstacleRadarPublisher::new(3, 9_000, 150, 5_000);
    let mut r_sub = ObstacleRadarSubscriber::new();
    let mut wd = SafetyStopWatchdog::with_config(SafetyConfig {
        pose_timeout_us: 50_000,
        radar_timeout_us: 60_000,
        stop_dist_mm: 450,
        release_dist_mm: 650,
        release_clear_frames: 3,
        require_pose_valid: true,
    });

    // Starts fail-safe Armed (stopped).
    assert_eq!(wd.state(), SafetyState::Armed);
    assert!(wd.is_stopped());

    let mut push_pose =
        |rig: &mut TopicRig, wd: &mut SafetyStopWatchdog, now_us: u64, frame: FieldPoseFrame| {
            assert_eq!(
                p_pub.publish_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    now_us * 1_000,
                    frame
                ),
                Ok(true)
            );
            let f = rig.drain();
            let s: Sample<'_> = f[0].body();
            let dec = p_sub.decode(s.payload.0).unwrap();
            wd.observe_pose(now_us, &dec)
        };
    let mut push_radar =
        |rig: &mut TopicRig, wd: &mut SafetyStopWatchdog, now_us: u64, sectors: &[u16]| {
            assert_eq!(
                r_pub.publish_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    now_us,
                    now_us * 1_000,
                    sectors
                ),
                Ok(true)
            );
            let f = rig.drain();
            let s: Sample<'_> = f[0].body();
            let dec = r_sub.decode(s.payload.0).unwrap();
            wd.observe_radar(now_us, &dec)
        };

    let clear = [2_400_u16; 8];
    let deadband = [550_u16; 8];
    let breach = [2_400, 2_400, 320, 2_400, 2_400, 2_400, 2_400, 2_400];

    // 1. Arm -> Clear requires fresh pose + 3 consecutive clear radar frames.
    push_pose(&mut rig, &mut wd, 10_000, valid_pose(10_000));
    assert_eq!(
        push_radar(&mut rig, &mut wd, 10_000, &clear),
        SafetyState::Armed
    );
    assert_eq!(
        push_radar(&mut rig, &mut wd, 26_000, &clear),
        SafetyState::Armed
    );
    push_pose(&mut rig, &mut wd, 40_000, valid_pose(40_000));
    assert_eq!(
        push_radar(&mut rig, &mut wd, 42_000, &clear),
        SafetyState::Clear
    );
    assert!(!wd.is_stopped());

    // 2. Sudden near-obstacle (320 mm <= 450 mm) immediately latches E-stop!
    assert_eq!(
        push_radar(&mut rig, &mut wd, 58_000, &breach),
        SafetyState::Stopped(SafetyReason::ObstacleBreach)
    );
    assert!(wd.is_stopped());

    // 3. Obstacle retreats into hysteresis deadband (550 mm: 450 < 550 <= 650) -> stays STOPPED!
    push_pose(&mut rig, &mut wd, 70_000, valid_pose(70_000));
    for t in [74_000, 90_000, 106_000] {
        push_pose(&mut rig, &mut wd, t, valid_pose(t));
        assert_eq!(
            push_radar(&mut rig, &mut wd, t, &deadband),
            SafetyState::Stopped(SafetyReason::ObstacleBreach)
        );
        assert_eq!(wd.clear_streak(), 0);
    }

    // 4. Obstacle clears (> 650 mm): needs 3 consecutive clear frames to unlatch -> Clear!
    push_pose(&mut rig, &mut wd, 122_000, valid_pose(122_000));
    assert!(wd.is_stopped());
    assert_eq!(
        push_radar(&mut rig, &mut wd, 122_000, &clear),
        SafetyState::Stopped(SafetyReason::ObstacleBreach)
    );
    assert_eq!(wd.clear_streak(), 1);
    push_pose(&mut rig, &mut wd, 138_000, valid_pose(138_000));
    assert_eq!(
        push_radar(&mut rig, &mut wd, 138_000, &clear),
        SafetyState::Stopped(SafetyReason::ObstacleBreach)
    );
    assert_eq!(wd.clear_streak(), 2);
    push_pose(&mut rig, &mut wd, 154_000, valid_pose(154_000));
    assert_eq!(
        push_radar(&mut rig, &mut wd, 154_000, &clear),
        SafetyState::Clear
    );
    assert!(!wd.is_stopped());

    // 5. Stereo radar silence (> 60_000 us) latches RadarTimeout on poll!
    push_pose(&mut rig, &mut wd, 200_000, valid_pose(200_000));
    assert_eq!(
        wd.poll(220_000),
        SafetyState::Stopped(SafetyReason::RadarTimeout)
    );
    assert!(wd.is_stopped());

    // 6. Fresh pose + 3 clear radar frames recover again!
    for step in 0..3_u64 {
        let t = 230_000 + step * 16_000;
        push_pose(&mut rig, &mut wd, t, valid_pose(t));
        let st = push_radar(&mut rig, &mut wd, t, &[RADAR_NO_RETURN_MM; 8]);
        if step < 2 {
            assert!(wd.is_stopped());
        } else {
            assert_eq!(st, SafetyState::Clear);
        }
    }
    let st = wd.stats();
    assert_eq!(
        (
            st.estop_latches,
            st.obstacle_trips,
            st.radar_timeouts,
            st.recoveries
        ),
        (2, 1, 1, 2)
    );
}

#[test]
fn robotics_publishers_subscribers_and_watchdog_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut p_pub = FieldPosePublisher::new();
    let mut p_sub = FieldPoseSubscriber::new();
    let mut r_pub = ObstacleRadarPublisher::new(3, 9_000, 150, 5_000);
    let mut r_sub = ObstacleRadarSubscriber::new();
    let mut wd = SafetyStopWatchdog::new();
    let sectors = [2_000_u16; 16];
    let mut wire = [0_u8; TX + 32];
    let mut now_us = 10_000_u64;

    orion_measure::harness::assert_steady_no_allocs("robotics steady state", 6, 256, || {
        now_us += 10_000;
        assert_eq!(
            p_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now_us * 1_000,
                valid_pose(now_us),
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
                let pose = p_sub.decode(bytes).unwrap();
                let _ = wd.observe_pose(now_us, &pose);
            }
        }
        assert_eq!(
            r_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_us,
                now_us * 1_000,
                &sectors,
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
                let radar = r_sub.decode(bytes).unwrap();
                let _ = wd.observe_radar(now_us, &radar);
            }
        }
        let _ = wd.poll(now_us);
    });
    assert_eq!(wd.state(), SafetyState::Clear);
}
