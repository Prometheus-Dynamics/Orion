//! Reusable MCU runners for the 5-board closed-loop robotics autonomy & safety soak.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    ClockSync, Field, FieldPoseFrame, FieldPosePublisher, FieldPoseSubscriber, FieldType,
    FusionConfig, FusionStats, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon,
    HealthReportConfig, HealthReporter, MultiCamFusionBuffer, ObstacleRadarPublisher,
    ObstacleRadarSubscriber, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID, QUAT_Q14_ONE,
    RoboticsPubStats, RoboticsSubStats, SafetyConfig, SafetyReason, SafetyState,
    SafetyStopWatchdog, SafetyWatchdogStats, SubscribeSpec, SubscriptionHeard, SubscriptionState,
    Subscriptions, TagObservation, TopicSpec, Topics, VISION_FLAG_CLOCK_LOCKED,
    VISION_FLAG_EXPOSURE_VALID, VisionPubStats, VisionPublisher, VisionSubStats, VisionSubscriber,
    health_reset,
};

use super::clock::{ClockHandle, soak_clock_cfg};
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const CAMS: usize = 2;
const DEVICE_RX: usize = 4_096;
const DEVICE_TX: usize = 1_024;
const VISION_PERIOD_US: u64 = 8_333; // 120 Hz.
const POSE_PERIOD_US: u64 = 10_000; // 100 Hz.
const RADAR_PERIOD_US: u64 = 16_666; // 60 Hz.
const RADAR_SECTORS: usize = 16;

pub const RADAR_CLEAR: u8 = 0;
pub const RADAR_BREACH: u8 = 1;
pub const RADAR_DEADBAND: u8 = 2;
pub const RADAR_SILENT: u8 = 3;

pub const CTRL_CLEAR: u8 = 1;
pub const CTRL_STOP_OBSTACLE: u8 = 2;
pub const CTRL_STOP_RADAR_TIMEOUT: u8 = 3;

static BYTES_FIELD: [Field; 1] = [Field::new("payload", FieldType::Bytes, "")];
const fn topic(name: &'static str, history: u32, max: usize) -> TopicSpec {
    TopicSpec {
        name,
        fields: &BYTES_FIELD,
        history,
        expiry_ms: 0,
        max_payload: max as u32,
    }
}
static COORD_TOPICS: [TopicSpec; 2] = [
    topic("autonomy.pose", 64, 128),
    topic("node.0.ctrl", 32, 64),
];
static COORD_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("cam.1.vision"),
    SubscribeSpec::new("cam.2.vision"),
];
static CAM_TOPICS: [[TopicSpec; 2]; CAMS] = [
    [topic("cam.1.vision", 64, 512), topic("node.1.ctrl", 32, 64)],
    [topic("cam.2.vision", 64, 512), topic("node.2.ctrl", 32, 64)],
];
static RADAR_TOPICS: [TopicSpec; 2] = [
    topic("autonomy.radar", 64, 128),
    topic("node.3.ctrl", 32, 64),
];
static CTRL_TOPICS: [TopicSpec; 1] = [topic("node.4.ctrl", 32, 64)];
static CTRL_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("autonomy.pose"),
    SubscribeSpec::new("autonomy.radar"),
];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

fn safety_cfg() -> SafetyConfig {
    SafetyConfig {
        pose_timeout_us: 120_000,
        radar_timeout_us: 70_000,
        stop_dist_mm: 450,
        release_dist_mm: 650,
        release_clear_frames: 5,
        require_pose_valid: true,
    }
}

fn health_rep() -> HealthReporter {
    HealthReporter::with_config(HealthReportConfig {
        period_ms: 150,
        immediate_on_session: true,
    })
}

fn topics_ready<const N: usize>(clock: &ClockSync, t: &Topics<N>) -> bool {
    clock.is_settled() && (0..N).all(|i| t.is_open(i) && t.subscribers(i) > 0)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

fn make_beacon(now_ms: u32, drops: u32, locked: bool, streaming: bool) -> HealthBeacon {
    HealthBeacon {
        uptime_ms: now_ms,
        reset_reason: health_reset::POWER_ON,
        boot_count: 1,
        free_ram_kb: 248,
        cpu_permille: 360,
        temp_cdeg: 3_620,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if streaming { HEALTH_FLAG_STREAMING } else { 0 }),
    }
}

fn make_tags(cam: usize, seq: u32) -> [TagObservation; 2] {
    let base_id = (cam as u16) * 10;
    let dx = ((seq & 0x1F) as i16) * 16;
    let t0 = TagObservation::new_2d(
        base_id + 1,
        0,
        215,
        [160 + dx, 200, 320 + dx, 200, 320 + dx, 360, 160 + dx, 360],
    )
    .with_pose(
        [
            (1_200 + (cam as i32) * 200) * 4096,
            (dx as i32) * 256,
            2_100 * 4096,
        ],
        [QUAT_Q14_ONE, 0, 0, 0],
    );
    let t1 = TagObservation::new_2d(
        base_id + 2,
        1,
        180,
        [600 + dx, 120, 760 + dx, 120, 760 + dx, 280, 600 + dx, 280],
    )
    .with_pose(
        [-(750 + (cam as i32) * 120) * 4096, 280 * 4096, 1_750 * 4096],
        [0, QUAT_Q14_ONE, 0, 0],
    );
    [t0, t1]
}

fn state_code(st: SafetyState) -> u8 {
    match st {
        SafetyState::Armed => 0,
        SafetyState::Clear => CTRL_CLEAR,
        SafetyState::Stopped(SafetyReason::ObstacleBreach) => CTRL_STOP_OBSTACLE,
        SafetyState::Stopped(SafetyReason::RadarTimeout) => CTRL_STOP_RADAR_TIMEOUT,
        SafetyState::Stopped(_) => 4,
    }
}

#[derive(Default)]
pub struct Shared {
    pub ready_mask: AtomicU32,
    pub start_shutter_us: AtomicU64,
    pub radar_mode: AtomicU8,
    pub breach_injected_us: AtomicU64,
    pub breach_injected_clk_us: AtomicU64,
    pub silence_started_us: AtomicU64,
    pub ctrl_state: AtomicU8,
    pub ctrl_pose_rx: AtomicU32,
    pub ctrl_recoveries: AtomicU32,
    pub ctrl_deadband_frames: AtomicU32,
    pub breach_latch_us: AtomicU64,
    pub breach_latch_clk_us: AtomicU64,
    pub timeout_latch_us: AtomicU64,
    pub stop: AtomicBool,
}

impl Shared {
    pub fn mark_ready(&self, bid: usize) {
        self.ready_mask.fetch_or(1 << bid, Ordering::Release);
    }
    pub fn all_ready(&self) -> bool {
        self.ready_mask.load(Ordering::Acquire) == (1 << BOARDS) - 1
    }
}

pub struct CamReport {
    pub bid: usize,
    pub vpub: VisionPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct CoordReport {
    pub vsub: VisionSubStats,
    pub fstats: FusionStats,
    pub ppub: RoboticsPubStats,
    pub port: PortStats,
    pub skew_us: Vec<u64>,
    pub clock_err_us: u64,
}

pub struct RadarReport {
    pub rpub: RoboticsPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct CtrlReport {
    pub psub: RoboticsSubStats,
    pub rsub: RoboticsSubStats,
    pub wd: SafetyWatchdogStats,
    pub port: PortStats,
    pub pose_lat_us: Vec<u64>,
    pub radar_lat_us: Vec<u64>,
    pub clock_err_us: u64,
}

pub fn spawn_vision_cam(
    bid: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CamReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<2>::new(&CAM_TOPICS[bid - 1]);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut vpub = VisionPublisher::new(bid as u16, 640, 480);
        let mut health = health_rep();
        let boot = Instant::now();
        let offset_ns = (bid as u64) * 53_000_000_000 + 17_000_000;
        let local_ns = || offset_ns + boot.elapsed().as_nanos() as u64;
        let (mut next_shutter, mut max_err) = (0_u64, 0_u64);
        let mut pending: Option<(u64, u64, [TagObservation; 2])> = None;

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) {
                sh.mark_ready(bid);
            }

            let epoch = sh.start_shutter_us.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if epoch > 0 && pending.is_none() {
                if next_shutter == 0 {
                    next_shutter = epoch + (bid as u64) * 35;
                }
                if host_us >= next_shutter {
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    pending = Some((host_us, hns, make_tags(bid - 1, vpub.next_seq())));
                    next_shutter += VISION_PERIOD_US;
                    if host_us > next_shutter + VISION_PERIOD_US * 2 {
                        next_shutter = host_us;
                    }
                }
            }

            let bcn = make_beacon(
                now_ms,
                port.stats().busy_drops,
                clock.is_locked(),
                epoch > 0,
            );
            let flags = VISION_FLAG_CLOCK_LOCKED | VISION_FLAG_EXPOSURE_VALID;
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((ts_us, t_ns, ref tags)) = pending
                    && vpub
                        .publish_wanted(
                            &mut topics,
                            link,
                            (0, 0),
                            (ts_us, 4_200, flags),
                            t_ns,
                            tags,
                        )
                        .unwrap_or(false)
                {
                    pending = None;
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }
        CamReport {
            bid,
            vpub: vpub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_coordinator(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CoordReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&COORD_TOPICS);
        let mut subs = Subscriptions::<2>::new(&COORD_SUBS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut vsub = VisionSubscriber::new();
        let mut fusion = MultiCamFusionBuffer::<CAMS, 8>::with_config(FusionConfig {
            max_skew_us: 4_000,
            stale_after_us: 40_000,
            min_cams: CAMS as u8,
        });
        let mut ppub = FieldPosePublisher::new();
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 31_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_pose_us, mut max_err) = (0_u64, 0_u64);
        let mut skew_us = Vec::with_capacity(512);
        let mut pending: Option<FieldPoseFrame> = None;

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f)
                    && let Ok(view) = vsub.decode(s.payload)
                    && let Ok(Some(snap)) = fusion.ingest(s.topic, view)
                {
                    skew_us.push(u64::from(snap.skew_us));
                    if next_pose_us == 0 {
                        next_pose_us = snap.ref_ts_us;
                    }
                    if snap.ref_ts_us >= next_pose_us {
                        let (mut sx, mut sy, mut sz, mut n) = (0_i64, 0_i64, 0_i64, 0_u8);
                        for t in snap.frames.iter().flatten().flat_map(|fr| fr.tags()) {
                            sx += i64::from(t.translation_q12_mm[0] >> 12);
                            sy += i64::from(t.translation_q12_mm[1] >> 12);
                            sz += i64::from(t.translation_q12_mm[2] >> 12);
                            n = n.saturating_add(1);
                        }
                        let shf = if n >= 4 { 2 } else { 0 };
                        pending = Some(FieldPoseFrame {
                            seq: 0,
                            capture_ts_us: snap.ref_ts_us,
                            x_mm: (sx >> shf) as i32,
                            y_mm: (sy >> shf) as i32,
                            z_mm: (sz >> shf) as i32,
                            roll_cdeg: 0,
                            pitch_cdeg: 0,
                            yaw_cdeg: 9_000,
                            vx_mm_s: 1_100,
                            vy_mm_s: 0,
                            omega_cdeg_s: 0,
                            reproj_err_mpix: 120,
                            tags_used: n,
                            cams_used: snap.cam_count,
                            flags: POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED,
                        });
                        next_pose_us = (next_pose_us + POSE_PERIOD_US).max(snap.ref_ts_us);
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) && subs_ready(&subs) {
                sh.mark_ready(0);
            }

            let hns = clock.to_host_ns(local_ns());
            if pending.is_some() {
                max_err = max_err.max(orion_wire::ns_to_us_u64(hns).abs_diff(now_host_us()));
            }
            let bcn = make_beacon(
                now_ms,
                port.stats().busy_drops,
                clock.is_locked(),
                ppub.stats().frames_sent > 0,
            );
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some(frame) = pending
                    && ppub
                        .publish_wanted(&mut topics, link, (0, 0), hns, frame)
                        .unwrap_or(false)
                {
                    pending = None;
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }
        CoordReport {
            vsub: vsub.stats(),
            fstats: fusion.stats(),
            ppub: ppub.stats(),
            port: port.stats(),
            skew_us,
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_radar_mcu(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<RadarReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[3],
        );
        let mut topics = Topics::<2>::new(&RADAR_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut rpub = ObstacleRadarPublisher::new(3, 9_000, 150, 5_000);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 180_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut prev_mode, mut max_err) = (0_u64, RADAR_CLEAR, 0_u64);
        let mut pending: Option<(u64, u64, [u16; RADAR_SECTORS])> = None;

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) {
                sh.mark_ready(3);
            }

            let epoch = sh.start_shutter_us.load(Ordering::Acquire);
            let mode = sh.radar_mode.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if mode == RADAR_SILENT {
                pending = None;
            } else if epoch > 0 {
                let immediate = mode == RADAR_BREACH && prev_mode != RADAR_BREACH;
                if immediate || (pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us)) {
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    let mut sectors = [2_400_u16; RADAR_SECTORS];
                    if mode == RADAR_BREACH {
                        sectors[7] = 320;
                        if immediate {
                            sh.breach_injected_clk_us
                                .store(clk.now_us(), Ordering::Release);
                            sh.breach_injected_us
                                .store(now_host_us(), Ordering::Release);
                        }
                    } else if mode == RADAR_DEADBAND {
                        sectors[7] = 550;
                    }
                    pending = Some((host_us, hns, sectors));
                    next_tx_us = host_us + RADAR_PERIOD_US;
                }
            }
            prev_mode = mode;

            let bcn = make_beacon(
                now_ms,
                port.stats().busy_drops,
                clock.is_locked(),
                epoch > 0,
            );
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((ts_us, t_ns, ref secs)) = pending
                    && rpub
                        .publish_wanted(&mut topics, link, (0, 0), ts_us, t_ns, secs)
                        .unwrap_or(false)
                {
                    pending = None;
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }
        RadarReport {
            rpub: rpub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

fn sync_ctrl_state(wd: &SafetyStopWatchdog, wd_us: u64, sh: &Shared) {
    let st = wd.state();
    sh.ctrl_state.store(state_code(st), Ordering::Release);
    sh.ctrl_recoveries
        .store(wd.stats().recoveries, Ordering::Release);
    if st == SafetyState::Stopped(SafetyReason::ObstacleBreach)
        && sh.breach_latch_us.load(Ordering::Relaxed) == 0
    {
        let inj = sh.breach_injected_us.load(Ordering::Acquire);
        if inj > 0 {
            let inj_clk = sh.breach_injected_clk_us.load(Ordering::Acquire);
            sh.breach_latch_clk_us
                .store(wd_us.saturating_sub(inj_clk), Ordering::Release);
            sh.breach_latch_us
                .store(now_host_us().saturating_sub(inj).max(1), Ordering::Release);
        }
    }
    if st == SafetyState::Stopped(SafetyReason::RadarTimeout)
        && sh.timeout_latch_us.load(Ordering::Relaxed) == 0
    {
        let t0 = sh.silence_started_us.load(Ordering::Acquire);
        if t0 > 0 {
            sh.timeout_latch_us
                .store(wd_us.saturating_sub(t0).max(1), Ordering::Release);
        }
    }
}

pub fn spawn_controller_mcu(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CtrlReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[4],
        );
        let mut topics = Topics::<1>::new(&CTRL_TOPICS);
        let mut subs = Subscriptions::<2>::new(&CTRL_SUBS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut psub = FieldPoseSubscriber::new();
        let mut rsub = ObstacleRadarSubscriber::new();
        let mut wd = SafetyStopWatchdog::with_config(safety_cfg());
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 240_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut pose_lat_us, mut radar_lat_us, mut max_err) =
            (Vec::with_capacity(512), Vec::with_capacity(512), 0_u64);

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let wd_us = clk.now_us();
            let lns = local_ns();
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f) {
                    let host_us = orion_wire::ns_to_us_u64(clock.to_host_ns(local_ns()));
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    if s.topic == 0 {
                        if let Ok(pose) = psub.decode(s.payload) {
                            pose_lat_us.push(host_us.saturating_sub(pose.capture_ts_us));
                            let _ = wd.observe_pose(wd_us, &pose);
                            sh.ctrl_pose_rx
                                .store(psub.stats().frames_ok, Ordering::Release);
                            sync_ctrl_state(&wd, wd_us, &sh);
                        }
                    } else if let Ok(radar) = rsub.decode(s.payload) {
                        radar_lat_us.push(host_us.saturating_sub(radar.capture_ts_us));
                        let st = wd.observe_radar(wd_us, &radar);
                        if sh.radar_mode.load(Ordering::Acquire) == RADAR_DEADBAND
                            && radar.nearest_valid_mm() == Some((7, 550))
                            && st == SafetyState::Stopped(SafetyReason::ObstacleBreach)
                        {
                            sh.ctrl_deadband_frames.fetch_add(1, Ordering::Release);
                        }
                        sync_ctrl_state(&wd, wd_us, &sh);
                    }
                }
            });
            let _ = wd.poll(wd_us);
            sync_ctrl_state(&wd, wd_us, &sh);
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) && subs_ready(&subs) {
                sh.mark_ready(4);
            }

            let hns = clock.to_host_ns(local_ns());
            let bcn = make_beacon(
                now_ms,
                port.stats().busy_drops,
                clock.is_locked(),
                !wd.is_stopped(),
            );
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(health
                    .poll(&mut topics, link, (0, 0), now_ms, hns, || bcn)
                    .unwrap_or(false))
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }
        CtrlReport {
            psub: psub.stats(),
            rsub: rsub.stats(),
            wd: wd.stats(),
            port: port.stats(),
            pose_lat_us,
            radar_lat_us,
            clock_err_us: max_err,
        }
    })
}
