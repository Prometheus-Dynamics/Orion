//! Reusable MCU runners for the 5-board Autonomy + Teleop + 200 Hz IMU + Stereo Radar
//! safety-gated drive-command soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicI16, AtomicU8, AtomicU16, AtomicU32, AtomicU64, Ordering,
};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    ClockSync, EffectiveTwist, Field, FieldPoseFrame, FieldType, HEALTH_FLAG_CLOCK_LOCKED,
    HEALTH_FLAG_STREAMING, HealthBeacon, HealthReportConfig, HealthReporter, IMU_FLAG_ACCEL_VALID,
    IMU_FLAG_ATTITUDE_VALID, IMU_FLAG_CALIBRATED, IMU_FLAG_CLOCK_LOCKED, IMU_FLAG_GYRO_VALID,
    IMU_FLAG_TEMP_VALID, IMU_FLAG_VALID, ImuOdometryFrame, ImuPublisher, ImuSubscriber,
    MotionPubStats, MotionSubStats, ObstacleRadarPublisher, ObstacleRadarSubscriber,
    POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID, RoboticsPubStats, RoboticsSubStats, SafetyConfig,
    SafetyGatedTwistMux, SafetyReason, SafetyState, SafetyStopWatchdog, SafetyWatchdogStats,
    SubscribeSpec, SubscriptionHeard, SubscriptionState, Subscriptions, TWIST_FLAG_ACTIVE,
    TWIST_FLAG_CLOCK_LOCKED, TopicSpec, Topics, TwistGateReason, TwistMuxConfig, TwistMuxStats,
    TwistPublisher, TwistSubscriber, health_reset,
};

use super::clock::{ClockHandle, soak_clock_cfg};
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
const DEVICE_RX: usize = 4_096;
const DEVICE_TX: usize = 1_024;
const TWIST_PERIOD_US: u64 = 20_000; // 50 Hz.
const IMU_PERIOD_US: u64 = 5_000; // 200 Hz.
const RADAR_PERIOD_US: u64 = 16_666; // 60 Hz.
const RADAR_SECTORS: usize = 16;

pub const RADAR_CLEAR: u8 = 0;
pub const RADAR_CAUTION: u8 = 1;
pub const RADAR_BREACH: u8 = 2;

pub const DRIVE_ACTIVE: u8 = 1;
pub const DRIVE_CAUTION: u8 = 2;
pub const DRIVE_NO_SOURCE: u8 = 3;
pub const DRIVE_SAFETY_STOPPED: u8 = 4;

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
static AUTO_TOPICS: [TopicSpec; 2] = [topic("drive.auto", 64, 64), topic("node.0.ctrl", 32, 64)];
static TELEOP_TOPICS: [TopicSpec; 2] =
    [topic("drive.teleop", 64, 64), topic("node.1.ctrl", 32, 64)];
static IMU_TOPICS: [TopicSpec; 2] = [topic("sensor.imu", 128, 64), topic("node.2.ctrl", 32, 64)];
static RADAR_TOPICS: [TopicSpec; 2] =
    [topic("sensor.radar", 64, 128), topic("node.3.ctrl", 32, 64)];
static CTRL_TOPICS: [TopicSpec; 1] = [topic("node.4.ctrl", 32, 64)];
static CTRL_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new("drive.auto"),
    SubscribeSpec::new("drive.teleop"),
    SubscribeSpec::new("sensor.imu"),
    SubscribeSpec::new("sensor.radar"),
];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

fn safety_cfg() -> SafetyConfig {
    SafetyConfig {
        pose_timeout_us: 100_000,
        radar_timeout_us: 80_000,
        stop_dist_mm: 450,
        release_dist_mm: 650,
        release_clear_frames: 4,
        require_pose_valid: true,
    }
}

fn mux_cfg() -> TwistMuxConfig {
    TwistMuxConfig {
        max_vx_mm_s: 2_000,
        max_vy_mm_s: 1_200,
        max_omega_cdeg_s: 9_000,
        stop_dist_mm: 450,
        caution_span_shift: 10, // 1_024 mm span -> (450, 1_474] mm; 962 mm = exact 50%.
        min_caution_scale_q8: 32,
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
        free_ram_kb: 244,
        cpu_permille: 350,
        temp_cdeg: 3_580,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if streaming { HEALTH_FLAG_STREAMING } else { 0 }),
    }
}

fn gate_code(g: TwistGateReason) -> u8 {
    match g {
        TwistGateReason::Active => DRIVE_ACTIVE,
        TwistGateReason::CautionDerated => DRIVE_CAUTION,
        TwistGateReason::NoActiveSource => DRIVE_NO_SOURCE,
        TwistGateReason::SafetyStopped(_) => DRIVE_SAFETY_STOPPED,
        TwistGateReason::BrakeRequested => 5,
    }
}

#[derive(Default)]
pub struct Shared {
    pub ready_mask: AtomicU32,
    pub live: AtomicBool,
    pub auto_enabled: AtomicBool,
    pub teleop_enabled: AtomicBool,
    pub radar_mode: AtomicU8,
    pub breach_injected_us: AtomicU64,
    pub breach_injected_clk_us: AtomicU64,
    pub breach_estop_us: AtomicU64,
    pub breach_estop_clk_us: AtomicU64,
    pub ctrl_imu_rx: AtomicU32,
    pub ctrl_eff_vx: AtomicI16,
    pub ctrl_eff_vy: AtomicI16,
    pub ctrl_eff_omega: AtomicI16,
    pub ctrl_eff_source: AtomicU8,
    pub ctrl_eff_scale_q8: AtomicU16,
    pub ctrl_eff_gate: AtomicU8,
    pub ctrl_safety_clamps: AtomicU32,
    pub ctrl_preemptions: AtomicU32,
    pub ctrl_handbacks: AtomicU32,
    pub ctrl_expiry_zeroes: AtomicU32,
    pub ctrl_recoveries: AtomicU32,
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

pub struct TwistSrcReport {
    pub tpub: MotionPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct ImuReport {
    pub ipub: MotionPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct RadarReport {
    pub rpub: RoboticsPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct DriveCtrlReport {
    pub isub: MotionSubStats,
    pub tsub: MotionSubStats,
    pub rsub: RoboticsSubStats,
    pub wd: SafetyWatchdogStats,
    pub mux: TwistMuxStats,
    pub port: PortStats,
    pub imu_lat_us: Vec<u64>,
    pub radar_lat_us: Vec<u64>,
    pub twist_lat_us: Vec<u64>,
    pub clock_err_us: u64,
    pub non_zero_while_stopped: u32,
}

pub fn spawn_auto_planner(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<TwistSrcReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&AUTO_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut tpub = TwistPublisher::new(1, 1, 100);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 29_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut max_err) = (0_u64, 0_u64);
        let mut pending: Option<(u64, u64)> = None;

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
                sh.mark_ready(0);
            }

            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            let active = sh.live.load(Ordering::Acquire) && sh.auto_enabled.load(Ordering::Acquire);
            if !active {
                pending = None;
            } else if pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                pending = Some((host_us, hns));
                next_tx_us = host_us + TWIST_PERIOD_US;
            }
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), active);
            let flags = TWIST_FLAG_ACTIVE | TWIST_FLAG_CLOCK_LOCKED;
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some(timing) = pending
                    && tpub
                        .publish_wanted(&mut topics, link, (0, 0), timing, (1_400, 0, 1_000), flags)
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
        TwistSrcReport {
            tpub: tpub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_teleop_override(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<TwistSrcReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[1],
        );
        let mut topics = Topics::<2>::new(&TELEOP_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut tpub = TwistPublisher::new(2, 2, 80);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 71_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut was_en, mut max_err) = (0_u64, false, 0_u64);
        let mut pending: Option<(u64, u64)> = None;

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
                sh.mark_ready(1);
            }

            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            let en = sh.live.load(Ordering::Acquire) && sh.teleop_enabled.load(Ordering::Acquire);
            if !en {
                pending = None;
            } else if (!was_en) || (pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us))
            {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                pending = Some((host_us, hns));
                next_tx_us = host_us + TWIST_PERIOD_US;
            }
            was_en = en;
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), en);
            let flags = TWIST_FLAG_ACTIVE | TWIST_FLAG_CLOCK_LOCKED;
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some(timing) = pending
                    && tpub
                        .publish_wanted(
                            &mut topics,
                            link,
                            (0, 0),
                            timing,
                            (2_400, -1_600, 4_500),
                            flags,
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
        TwistSrcReport {
            tpub: tpub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_imu_mcu(master: File, sh: Arc<Shared>, clk_h: ClockHandle) -> JoinHandle<ImuReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[2],
        );
        let mut topics = Topics::<2>::new(&IMU_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut ipub = ImuPublisher::new(2);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 119_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut max_err) = (0_u64, 0_u64);
        let mut pending: Option<(u64, ImuOdometryFrame)> = None;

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
                sh.mark_ready(2);
            }

            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            let live = sh.live.load(Ordering::Acquire);
            if live && pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                let seq = ipub.next_seq();
                let frame = ImuOdometryFrame {
                    seq,
                    capture_ts_us: host_us,
                    sensor_id: 2,
                    accel_mg: [18, -12, 1_004],
                    gyro_mdps: [300, -150, 9_500],
                    roll_cdeg: 12,
                    pitch_cdeg: -24,
                    yaw_cdeg: ((seq as i32 * 7) % 18_000) as i16,
                    temp_cdeg: 3_410,
                    flags: IMU_FLAG_VALID
                        | IMU_FLAG_CLOCK_LOCKED
                        | IMU_FLAG_ACCEL_VALID
                        | IMU_FLAG_GYRO_VALID
                        | IMU_FLAG_ATTITUDE_VALID
                        | IMU_FLAG_TEMP_VALID
                        | IMU_FLAG_CALIBRATED,
                };
                pending = Some((hns, frame));
                next_tx_us = if next_tx_us == 0 || host_us > next_tx_us + IMU_PERIOD_US * 2 {
                    host_us + IMU_PERIOD_US
                } else {
                    next_tx_us + IMU_PERIOD_US
                };
            }
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), live);
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((t_ns, frame)) = pending
                    && ipub
                        .publish_wanted(&mut topics, link, (0, 0), t_ns, frame)
                        .unwrap_or(false)
                {
                    pending = None;
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        ImuReport {
            ipub: ipub.stats(),
            port: port.stats(),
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
        let local_ns = || 181_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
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

            let live = sh.live.load(Ordering::Acquire);
            let mode = sh.radar_mode.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if live {
                let immediate = mode != prev_mode && mode == RADAR_BREACH;
                if immediate || (pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us)) {
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    let mut sectors = [2_400_u16; RADAR_SECTORS];
                    if mode == RADAR_CAUTION {
                        sectors[7] = 962; // Midpoint of (450, 1_474] -> scale_q8 == 128 (50%).
                    } else if mode == RADAR_BREACH {
                        sectors[7] = 320;
                        if immediate {
                            sh.breach_injected_clk_us
                                .store(clk.now_us(), Ordering::Release);
                            sh.breach_injected_us
                                .store(now_host_us(), Ordering::Release);
                        }
                    }
                    pending = Some((host_us, hns, sectors));
                    next_tx_us = host_us + RADAR_PERIOD_US;
                }
            }
            prev_mode = mode;

            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), live);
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
            std::thread::sleep(Duration::from_micros(200));
        }
        RadarReport {
            rpub: rpub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

fn publish_ctrl_metrics(
    out: EffectiveTwist,
    wd: &SafetyStopWatchdog,
    wd_us: u64,
    mux: &SafetyGatedTwistMux<4>,
    sh: &Shared,
    non_zero_while_stopped: &mut u32,
) {
    if wd.is_stopped() && !out.is_zero() {
        *non_zero_while_stopped += 1;
    }
    sh.ctrl_eff_vx.store(out.vx_mm_s, Ordering::Release);
    sh.ctrl_eff_vy.store(out.vy_mm_s, Ordering::Release);
    sh.ctrl_eff_omega.store(out.omega_cdeg_s, Ordering::Release);
    sh.ctrl_eff_source
        .store(out.active_source_id.unwrap_or(0), Ordering::Release);
    sh.ctrl_eff_scale_q8.store(out.scale_q8, Ordering::Release);
    sh.ctrl_eff_gate
        .store(gate_code(out.gate), Ordering::Release);
    let ms = mux.stats();
    sh.ctrl_safety_clamps
        .store(ms.safety_clamps, Ordering::Release);
    sh.ctrl_preemptions.store(ms.preemptions, Ordering::Release);
    sh.ctrl_handbacks.store(ms.handbacks, Ordering::Release);
    sh.ctrl_expiry_zeroes
        .store(ms.expiry_zeroes, Ordering::Release);
    sh.ctrl_recoveries
        .store(wd.stats().recoveries, Ordering::Release);
    if wd.state() == SafetyState::Stopped(SafetyReason::ObstacleBreach)
        && out.is_zero()
        && sh.breach_estop_us.load(Ordering::Relaxed) == 0
    {
        let inj = sh.breach_injected_us.load(Ordering::Acquire);
        if inj > 0 {
            let inj_clk = sh.breach_injected_clk_us.load(Ordering::Acquire);
            sh.breach_estop_clk_us
                .store(wd_us.saturating_sub(inj_clk), Ordering::Release);
            sh.breach_estop_us
                .store(now_host_us().saturating_sub(inj).max(1), Ordering::Release);
        }
    }
}

pub fn spawn_drive_controller(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<DriveCtrlReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[4],
        );
        let mut topics = Topics::<1>::new(&CTRL_TOPICS);
        let mut subs = Subscriptions::<4>::new(&CTRL_SUBS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut isub = ImuSubscriber::new();
        let mut tsub = TwistSubscriber::new();
        let mut rsub = ObstacleRadarSubscriber::new();
        let mut wd = SafetyStopWatchdog::with_config(safety_cfg());
        let mut mux = SafetyGatedTwistMux::<4>::with_config(mux_cfg());
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 243_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut imu_lat_us, mut radar_lat_us, mut twist_lat_us) = (
            Vec::with_capacity(1024),
            Vec::with_capacity(256),
            Vec::with_capacity(512),
        );
        let (mut max_err, mut non_zero_while_stopped) = (0_u64, 0_u32);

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
                    match s.topic {
                        0 | 1 => {
                            if let Ok(cmd) = tsub.decode(s.payload) {
                                twist_lat_us.push(host_us.saturating_sub(cmd.ts_us));
                                let _ = mux.ingest(wd_us, cmd);
                            }
                        }
                        2 => {
                            if let Ok(imu) = isub.decode(s.payload) {
                                imu_lat_us.push(host_us.saturating_sub(imu.capture_ts_us));
                                let pose = FieldPoseFrame {
                                    seq: imu.seq,
                                    capture_ts_us: imu.capture_ts_us,
                                    x_mm: 0,
                                    y_mm: 0,
                                    z_mm: 0,
                                    roll_cdeg: imu.roll_cdeg,
                                    pitch_cdeg: imu.pitch_cdeg,
                                    yaw_cdeg: imu.yaw_cdeg,
                                    vx_mm_s: 0,
                                    vy_mm_s: 0,
                                    omega_cdeg_s: 0,
                                    reproj_err_mpix: 0,
                                    tags_used: 0,
                                    cams_used: 0,
                                    flags: if imu.is_valid() {
                                        POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED
                                    } else {
                                        0
                                    },
                                };
                                let _ = wd.observe_pose(wd_us, &pose);
                                sh.ctrl_imu_rx
                                    .store(isub.stats().frames_ok, Ordering::Release);
                            }
                        }
                        _ => {
                            if let Ok(radar) = rsub.decode(s.payload) {
                                radar_lat_us.push(host_us.saturating_sub(radar.capture_ts_us));
                                let _ = wd.observe_radar(wd_us, &radar);
                            }
                        }
                    }
                    let out = mux.evaluate(wd_us, &wd);
                    publish_ctrl_metrics(out, &wd, wd_us, &mux, &sh, &mut non_zero_while_stopped);
                }
            });
            let _ = wd.poll(wd_us);
            let out = mux.evaluate(wd_us, &wd);
            publish_ctrl_metrics(out, &wd, wd_us, &mux, &sh, &mut non_zero_while_stopped);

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
            std::thread::sleep(Duration::from_micros(200));
        }

        DriveCtrlReport {
            isub: isub.stats(),
            tsub: tsub.stats(),
            rsub: rsub.stats(),
            wd: wd.stats(),
            mux: mux.stats(),
            port: port.stats(),
            imu_lat_us,
            radar_lat_us,
            twist_lat_us,
            clock_err_us: max_err,
            non_zero_while_stopped,
        }
    })
}
