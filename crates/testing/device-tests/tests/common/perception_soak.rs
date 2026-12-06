//! Reusable MCU runners for the 5-board Tag-Occlusion Visual-Odometry Fallback & Target-Track soak.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    BLOB_FLAG_CLOCK_LOCKED, BLOB_FLAG_EXPOSURE_VALID, BlobObservation, ClockSync,
    ColorBlobPublisher, ColorBlobSubscriber, DeadReckoningConfig, DeadReckoningIntegrator,
    DeadReckoningMode, DeadReckoningStats, Field, FieldPoseFrame, FieldPosePublisher,
    FieldPoseSubscriber, FieldType, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon,
    HealthReportConfig, HealthReporter, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_VALID,
    PerceptionPubStats, PerceptionSubStats, RoboticsPubStats, RoboticsSubStats, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics, VO_FLAG_CLOCK_LOCKED,
    VO_FLAG_SCALE_VALID, VO_FLAG_VALID, VO_Q12_ONE, VisualOdometryFrame, VisualOdometryPublisher,
    VisualOdometrySubscriber, health_reset,
};

use super::clock::{ClockHandle, soak_clock_cfg};
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
const DEVICE_RX: usize = 4_096;
const DEVICE_TX: usize = 1_024;
const BLOB_PERIOD_US: u64 = 8_333; // 120 Hz.
const VO_PERIOD_US: u64 = 16_666; // 60 Hz.
const TAG_PERIOD_US: u64 = 20_000; // 50 Hz.

pub const DR_TAG_LOCKED: u8 = 1;
pub const DR_VO_FALLBACK: u8 = 2;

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
static COORD_TOPICS: [TopicSpec; 2] = [topic("fused.pose", 64, 128), topic("node.0.ctrl", 32, 64)];
static COORD_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("perception.tag_pose"),
    SubscribeSpec::new("perception.vo"),
];
static BLOB_TOPICS: [TopicSpec; 2] = [
    topic("perception.blobs", 64, 256),
    topic("node.1.ctrl", 32, 64),
];
static VO_TOPICS: [TopicSpec; 2] = [topic("perception.vo", 64, 64), topic("node.2.ctrl", 32, 64)];
static TAG_TOPICS: [TopicSpec; 2] = [
    topic("perception.tag_pose", 64, 128),
    topic("node.3.ctrl", 32, 64),
];
static CTRL_TOPICS: [TopicSpec; 1] = [topic("node.4.ctrl", 32, 64)];
static CTRL_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("fused.pose"),
    SubscribeSpec::new("perception.blobs"),
];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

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
        free_ram_kb: 242,
        cpu_permille: 360,
        temp_cdeg: 3_620,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if streaming { HEALTH_FLAG_STREAMING } else { 0 }),
    }
}

fn make_blobs(seq: u32) -> [BlobObservation; 2] {
    let dx = ((seq & 0x3F) as u16) * 4;
    [
        BlobObservation {
            cx_q4: (280 + dx) << 4,
            cy_q4: 220 << 4,
            bbox_x: 260 + dx,
            bbox_y: 200,
            bbox_w: 40,
            bbox_h: 40,
            area_px: 1_280,
            angle_cdeg: 1_800,
            elongation_q8: 310,
        },
        BlobObservation {
            cx_q4: (120 + dx) << 4,
            cy_q4: 110 << 4,
            bbox_x: 108 + dx,
            bbox_y: 96,
            bbox_w: 24,
            bbox_h: 28,
            area_px: 540,
            angle_cdeg: -1_200,
            elongation_q8: 280,
        },
    ]
}

#[derive(Default)]
pub struct Shared {
    pub ready_mask: AtomicU32,
    pub epoch_host_us: AtomicU64,
    pub tag_occluded: AtomicBool,
    pub dr_mode: AtomicU8,
    pub dr_blackouts: AtomicU32,
    pub dr_relocks: AtomicU32,
    pub dr_vo_steps: AtomicU32,
    pub ctrl_tag_poses: AtomicU32,
    pub ctrl_vo_poses: AtomicU32,
    pub ctrl_blob_rx: AtomicU32,
    pub blob_tx: AtomicU32,
    pub vo_tx: AtomicU32,
    pub tag_tx: AtomicU32,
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

pub struct BlobMcuReport {
    pub bpub: PerceptionPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct VoMcuReport {
    pub vopub: PerceptionPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct TagMcuReport {
    pub ppub: RoboticsPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct CoordDrReport {
    pub psub: RoboticsSubStats,
    pub vosub: PerceptionSubStats,
    pub ppub: RoboticsPubStats,
    pub dr: DeadReckoningStats,
    pub port: PortStats,
    pub vo_lat_us: Vec<u64>,
    pub clock_err_us: u64,
}

pub struct DisplayCtrlReport {
    pub psub: RoboticsSubStats,
    pub bsub: PerceptionSubStats,
    pub port: PortStats,
    pub pose_lat_us: Vec<u64>,
    pub blob_lat_us: Vec<u64>,
    pub blob_seq_gaps: u32,
    pub max_pose_gap_us: u64,
    pub tag_poses: u32,
    pub vo_poses: u32,
    pub clock_err_us: u64,
}

pub fn spawn_blob_mcu(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<BlobMcuReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[1],
        );
        let mut topics = Topics::<2>::new(&BLOB_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut bpub = ColorBlobPublisher::new(1, 2, 640, 480);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 41_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut max_err) = (0_u64, 0_u64);
        let mut pending: Option<(u64, u64, [BlobObservation; 2])> = None;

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

            let epoch = sh.epoch_host_us.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if epoch > 0 && pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                pending = Some((host_us, hns, make_blobs(bpub.next_seq())));
                next_tx_us = if next_tx_us == 0 || host_us > next_tx_us + BLOB_PERIOD_US * 2 {
                    host_us + BLOB_PERIOD_US
                } else {
                    next_tx_us + BLOB_PERIOD_US
                };
            }
            let bcn = make_beacon(
                now_ms,
                port.stats().busy_drops,
                clock.is_locked(),
                epoch > 0,
            );
            let flags = BLOB_FLAG_CLOCK_LOCKED | BLOB_FLAG_EXPOSURE_VALID;
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((ts_us, t_ns, ref blobs)) = pending
                    && bpub
                        .publish_wanted(&mut topics, link, (0, 0), (ts_us, flags), t_ns, blobs)
                        .unwrap_or(false)
                {
                    pending = None;
                    sh.blob_tx
                        .store(bpub.stats().frames_sent, Ordering::Release);
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        BlobMcuReport {
            bpub: bpub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_vo_mcu(master: File, sh: Arc<Shared>, clk_h: ClockHandle) -> JoinHandle<VoMcuReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[2],
        );
        let mut topics = Topics::<2>::new(&VO_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut vopub = VisualOdometryPublisher::new(2);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 97_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut max_err) = (0_u64, 0_u64);
        let mut pending: Option<(u64, VisualOdometryFrame)> = None;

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

            let epoch = sh.epoch_host_us.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if epoch > 0 && pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                // +16.0 mm body X per 60 Hz frame = 960 mm/s along +90 deg heading (+Y field).
                let frame = VisualOdometryFrame {
                    seq: 0,
                    capture_ts_us: host_us,
                    sensor_id: 2,
                    vo_us: 1_150,
                    matches: 92,
                    inliers: 74,
                    dx_q4: 256, // +16.0 mm
                    dy_q4: 0,
                    yaw_cdeg: 0,
                    scale_q12: VO_Q12_ONE,
                    flags: VO_FLAG_VALID | VO_FLAG_CLOCK_LOCKED | VO_FLAG_SCALE_VALID,
                };
                pending = Some((hns, frame));
                next_tx_us = if next_tx_us == 0 || host_us > next_tx_us + VO_PERIOD_US * 2 {
                    host_us + VO_PERIOD_US
                } else {
                    next_tx_us + VO_PERIOD_US
                };
            }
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
                if let Some((t_ns, frame)) = pending
                    && vopub
                        .publish_wanted(&mut topics, link, (0, 0), t_ns, frame)
                        .unwrap_or(false)
                {
                    pending = None;
                    sh.vo_tx.store(vopub.stats().frames_sent, Ordering::Release);
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        VoMcuReport {
            vopub: vopub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_tag_pose_mcu(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<TagMcuReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[3],
        );
        let mut topics = Topics::<2>::new(&TAG_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut ppub = FieldPosePublisher::new();
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 163_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut max_err) = (0_u64, 0_u64);
        let mut pending: Option<(u64, FieldPoseFrame)> = None;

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

            let epoch = sh.epoch_host_us.load(Ordering::Acquire);
            let occluded = sh.tag_occluded.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if occluded {
                pending = None;
            } else if epoch > 0 && pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                let dt_ms = host_us.saturating_sub(epoch) / 1_000;
                // Ground-truth trajectory: x = 1_000 mm, y = 2_000 + 0.96 * dt_ms, yaw = +90 deg.
                let y_mm = 2_000 + ((dt_ms * 960) / 1_000) as i32;
                let frame = FieldPoseFrame {
                    seq: 0,
                    capture_ts_us: host_us,
                    x_mm: 1_000,
                    y_mm,
                    z_mm: 0,
                    roll_cdeg: 0,
                    pitch_cdeg: 0,
                    yaw_cdeg: 9_000,
                    vx_mm_s: 0,
                    vy_mm_s: 960,
                    omega_cdeg_s: 0,
                    reproj_err_mpix: 110,
                    tags_used: 2,
                    cams_used: 1,
                    flags: POSE_FLAG_VALID | POSE_FLAG_CLOCK_LOCKED,
                };
                pending = Some((hns, frame));
                next_tx_us = host_us + TAG_PERIOD_US;
            }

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
                if let Some((t_ns, frame)) = pending
                    && ppub
                        .publish_wanted(&mut topics, link, (0, 0), t_ns, frame)
                        .unwrap_or(false)
                {
                    pending = None;
                    sh.tag_tx.store(ppub.stats().frames_sent, Ordering::Release);
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        TagMcuReport {
            ppub: ppub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_dr_coordinator(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CoordDrReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&COORD_TOPICS);
        let mut subs = Subscriptions::<2>::new(&COORD_SUBS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut psub = FieldPoseSubscriber::new();
        let mut vosub = VisualOdometrySubscriber::new();
        let mut ppub = FieldPosePublisher::new();
        let mut dr = DeadReckoningIntegrator::with_config(DeadReckoningConfig {
            tag_timeout_us: 45_000,
            vo_timeout_us: 120_000,
            min_inliers: 12,
        });
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 17_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let mut vo_lat_us = Vec::with_capacity(256);
        let mut pending: Option<(u64, FieldPoseFrame)> = None;
        let mut max_err = 0_u64;

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let dr_us = clk.now_us();
            let lns = local_ns();
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f) {
                    let hns = clock.to_host_ns(local_ns());
                    let host_us = orion_wire::ns_to_us_u64(hns);
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    if s.topic == 0 {
                        if let Ok(pose) = psub.decode(s.payload)
                            && let Some(out) = dr.observe_tag_pose(dr_us, &pose)
                        {
                            pending = Some((hns, out));
                        }
                    } else if let Ok(vo) = vosub.decode(s.payload) {
                        vo_lat_us.push(host_us.saturating_sub(vo.capture_ts_us));
                        if let Some(out) = dr.observe_vo(dr_us, &vo, ppub.next_seq()) {
                            pending = Some((hns, out));
                        }
                    }
                    let m = match dr.mode() {
                        DeadReckoningMode::TagLocked => DR_TAG_LOCKED,
                        DeadReckoningMode::VoFallback => DR_VO_FALLBACK,
                        _ => 0,
                    };
                    sh.dr_mode.store(m, Ordering::Release);
                    let ds = dr.stats();
                    sh.dr_blackouts
                        .store(ds.blackout_entries, Ordering::Release);
                    sh.dr_relocks.store(ds.tag_relocks, Ordering::Release);
                    sh.dr_vo_steps
                        .store(ds.vo_steps_integrated, Ordering::Release);
                }
            });
            let _ = dr.poll(dr_us);
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) && subs_ready(&subs) {
                sh.mark_ready(0);
            }
            let hns = clock.to_host_ns(local_ns());
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), true);
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((t_ns, frame)) = pending
                    && ppub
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

        CoordDrReport {
            psub: psub.stats(),
            vosub: vosub.stats(),
            ppub: ppub.stats(),
            dr: dr.stats(),
            port: port.stats(),
            vo_lat_us,
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_display_controller(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<DisplayCtrlReport> {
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
        let mut bsub = ColorBlobSubscriber::new();
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 241_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut pose_lat_us, mut blob_lat_us) = (Vec::with_capacity(256), Vec::with_capacity(512));
        let (mut last_pose_rx_us, mut max_pose_gap_us) = (0_u64, 0_u64);
        let (mut last_bseq, mut blob_seq_gaps) = (0_u32, 0_u32);
        let (mut tag_poses, mut vo_poses, mut max_err) = (0_u32, 0_u32, 0_u64);

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let now_us = clk.now_us();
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
                            if last_pose_rx_us > 0 {
                                max_pose_gap_us =
                                    max_pose_gap_us.max(now_us.saturating_sub(last_pose_rx_us));
                            }
                            last_pose_rx_us = now_us;
                            if pose.tags_used > 0 {
                                tag_poses += 1;
                                sh.ctrl_tag_poses.store(tag_poses, Ordering::Release);
                            } else {
                                vo_poses += 1;
                                sh.ctrl_vo_poses.store(vo_poses, Ordering::Release);
                            }
                        }
                    } else if let Ok(view) = bsub.decode(s.payload) {
                        let hdr = view.header();
                        blob_lat_us.push(host_us.saturating_sub(hdr.capture_ts_us));
                        if last_bseq != 0 && hdr.seq != last_bseq.wrapping_add(1) {
                            blob_seq_gaps += 1;
                        }
                        last_bseq = hdr.seq;
                        sh.ctrl_blob_rx
                            .store(bsub.stats().frames_ok, Ordering::Release);
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) && subs_ready(&subs) {
                sh.mark_ready(4);
            }
            let hns = clock.to_host_ns(local_ns());
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), true);
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(health
                    .poll(&mut topics, link, (0, 0), now_ms, hns, || bcn)
                    .unwrap_or(false))
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        DisplayCtrlReport {
            psub: psub.stats(),
            bsub: bsub.stats(),
            port: port.stats(),
            pose_lat_us,
            blob_lat_us,
            blob_seq_gaps,
            max_pose_gap_us,
            tag_poses,
            vo_poses,
            clock_err_us: max_err,
        }
    })
}
