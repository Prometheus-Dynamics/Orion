//! Reusable MCU runners for the 5-board Battery-Sag & Thermal Load-Shedding soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    BrownoutConfig, BrownoutGovernor, BrownoutStats, ClockSync, Field, FieldType,
    HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon, HealthReportConfig,
    HealthReporter, ObstacleRadarPublisher, ObstacleRadarSubscriber, POWER_FLAG_CLOCK_LOCKED,
    POWER_FLAG_SOC_VALID, POWER_FLAG_VALID, PowerBudgetPolicy, PowerBudgetPublisher,
    PowerBudgetSubscriber, PowerPubStats, PowerPublisher, PowerStatusFrame, PowerSubStats,
    PowerSubscriber, PowerTier, QUAT_Q14_ONE, RoboticsPubStats, RoboticsSubStats, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TagObservation, TopicSpec, Topics,
    VISION_FLAG_CLOCK_LOCKED, VISION_FLAG_EXPOSURE_VALID, VisionPubStats, VisionPublisher,
    VisionSubStats, VisionSubscriber, health_reset,
};

use super::clock::{ClockHandle, soak_clock_cfg};
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
const DEVICE_RX: usize = 4_096;
const DEVICE_TX: usize = 1_024;
const POWER_PERIOD_US: u64 = 20_000; // 50 Hz.
const VISION_PERIOD_US: u64 = 8_333; // 120 Hz.
const RADAR_PERIOD_US: u64 = 16_666; // 60 Hz.
const PREVIEW_NOMINAL_US: u64 = 16_666; // 60 Hz.
const PREVIEW_CONSERVE_US: u64 = 66_666; // 15 Hz.
const PREVIEW_PAYLOAD_LEN: usize = 160;

pub const PWR_NOMINAL: u8 = 0;
pub const PWR_INRUSH: u8 = 1;
pub const PWR_CONSERVE: u8 = 2;
pub const PWR_SURVIVAL: u8 = 3;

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
static COORD_TOPICS: [TopicSpec; 2] = [topic("power.budget", 32, 64), topic("node.0.ctrl", 32, 64)];
static COORD_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new("power.status"),
    SubscribeSpec::new("cam.2.vision"),
    SubscribeSpec::new("cam.3.vision"),
    SubscribeSpec::new("safety.radar"),
];
static PWR_TOPICS: [TopicSpec; 2] = [topic("power.status", 64, 64), topic("node.1.ctrl", 32, 64)];
static CAM_TOPICS: [[TopicSpec; 3]; 2] = [
    [
        topic("cam.2.vision", 64, 512),
        topic("media.2.prev", 64, 256),
        topic("node.2.ctrl", 32, 64),
    ],
    [
        topic("cam.3.vision", 64, 512),
        topic("media.3.prev", 64, 256),
        topic("node.3.ctrl", 32, 64),
    ],
];
static BUDGET_SUB: [SubscribeSpec; 1] = [SubscribeSpec::new("power.budget")];
static SAFETY_TOPICS: [TopicSpec; 2] =
    [topic("safety.radar", 64, 128), topic("node.4.ctrl", 32, 64)];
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
        cpu_permille: 340,
        temp_cdeg: 3_640,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if streaming { HEALTH_FLAG_STREAMING } else { 0 }),
    }
}

fn make_tag(cam: usize, seq: u32) -> [TagObservation; 1] {
    let dx = ((seq & 0x1F) as i16) * 8;
    [TagObservation::new_2d(
        (cam as u16) * 10 + 1,
        0,
        210,
        [160 + dx, 200, 320 + dx, 200, 320 + dx, 360, 160 + dx, 360],
    )
    .with_pose(
        [1_200 * 4096, (dx as i32) * 128, 2_100 * 4096],
        [QUAT_Q14_ONE, 0, 0, 0],
    )]
}

#[derive(Default)]
pub struct Shared {
    pub ready_mask: AtomicU32,
    pub live: AtomicBool,
    pub power_mode: AtomicU8,
    pub inrush_done: AtomicBool,
    pub gov_tier: AtomicU8,
    pub gov_dips_rejected: AtomicU32,
    pub gov_escalations: AtomicU32,
    pub gov_recoveries: AtomicU32,
    pub coord_vis_rx: AtomicU32,
    pub cam_tier: [AtomicU8; 2],
    pub cam_preview_tx: [AtomicU32; 2],
    pub cam_vis_tx: [AtomicU32; 2],
    pub safety_tier: AtomicU8,
    pub safety_drive_q8: AtomicU8,
    pub safety_radar_tx: AtomicU32,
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

pub struct PowerMonReport {
    pub ppub: PowerPubStats,
    pub port: PortStats,
    pub clock_err_us: u64,
}

pub struct CoordGovReport {
    pub psub: PowerSubStats,
    pub bpub: PowerPubStats,
    pub vsub: VisionSubStats,
    pub rsub: RoboticsSubStats,
    pub gov: BrownoutStats,
    pub port: PortStats,
    pub power_lat_us: Vec<u64>,
    pub vision_lat_us: Vec<u64>,
    pub radar_lat_us: Vec<u64>,
    pub vis_seq_gaps: u32,
    pub radar_seq_gaps: u32,
    pub clock_err_us: u64,
}

pub struct CamMediaReport {
    pub bid: usize,
    pub vpub: VisionPubStats,
    pub bsub: PowerSubStats,
    pub port: PortStats,
    pub preview_sent: u32,
    pub preview_in_survival: u32,
    pub budget_lat_us: Vec<u64>,
    pub clock_err_us: u64,
}

pub struct SafetyCtrlReport {
    pub rpub: RoboticsPubStats,
    pub bsub: PowerSubStats,
    pub port: PortStats,
    pub budget_lat_us: Vec<u64>,
    pub clock_err_us: u64,
}

pub fn spawn_power_monitor(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<PowerMonReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[1],
        );
        let mut topics = Topics::<2>::new(&PWR_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut ppub = PowerPublisher::new(1);
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 47_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut inrush_left, mut max_err) = (0_u64, 0_u8, 0_u64);
        let mut inrush_started = false;
        let mut pending: Option<(u64, PowerStatusFrame)> = None;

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

            let live = sh.live.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if live && pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                let mode = sh.power_mode.load(Ordering::Acquire);
                if mode == PWR_INRUSH && !inrush_started {
                    inrush_started = true;
                    inrush_left = 3; // Strictly < escalate_samples (4) -> must NOT trip!
                }
                let (mv, ma, soc, temp) = if inrush_left > 0 {
                    inrush_left -= 1;
                    if inrush_left == 0 {
                        sh.power_mode.store(PWR_NOMINAL, Ordering::Release);
                        sh.inrush_done.store(true, Ordering::Release);
                    }
                    (10_100, 24_000, 810, 4_200)
                } else {
                    match mode {
                        PWR_CONSERVE => (10_900, 9_500, 620, 4_600),
                        PWR_SURVIVAL => (10_200, 12_500, 480, 5_100),
                        _ => (12_300, 3_800, 820, 4_100),
                    }
                };
                let frame = PowerStatusFrame {
                    seq: 0,
                    capture_ts_us: host_us,
                    node_id: 1,
                    pack_mv: mv,
                    pack_ma: ma,
                    soc_permille: soc,
                    die_temp_cdeg: temp,
                    rail_mv: [5_010, 3_305, mv],
                    flags: POWER_FLAG_VALID | POWER_FLAG_CLOCK_LOCKED | POWER_FLAG_SOC_VALID,
                };
                pending = Some((hns, frame));
                next_tx_us = host_us + POWER_PERIOD_US;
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
            std::thread::sleep(Duration::from_micros(250));
        }
        PowerMonReport {
            ppub: ppub.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_coord_governor(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CoordGovReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&COORD_TOPICS);
        let mut subs = Subscriptions::<4>::new(&COORD_SUBS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut psub = PowerSubscriber::new();
        let mut bpub = PowerBudgetPublisher::new();
        let mut vsub = VisionSubscriber::new();
        let mut rsub = ObstacleRadarSubscriber::new();
        let mut gov = BrownoutGovernor::with_config(BrownoutConfig {
            escalate_samples: 4,
            recover_samples: 5,
            ..BrownoutConfig::new()
        });
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 19_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut power_lat_us, mut vision_lat_us, mut radar_lat_us) = (
            Vec::with_capacity(256),
            Vec::with_capacity(1024),
            Vec::with_capacity(256),
        );
        let (mut last_vseq, mut last_rseq) = ([0_u32; 2], 0_u32);
        let (mut vis_seq_gaps, mut radar_seq_gaps, mut max_err) = (0_u32, 0_u32, 0_u64);
        let mut pending_pol: Option<(u64, PowerBudgetPolicy)> = None;

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f) {
                    let hns = clock.to_host_ns(local_ns());
                    let host_us = orion_wire::ns_to_us_u64(hns);
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    match s.topic {
                        0 => {
                            if let Ok(pw) = psub.decode(s.payload) {
                                power_lat_us.push(host_us.saturating_sub(pw.capture_ts_us));
                                if let Some(mut pol) = gov.observe(&pw) {
                                    pol.ts_us = host_us;
                                    pending_pol = Some((hns, pol));
                                }
                                let gs = gov.stats();
                                sh.gov_tier.store(gov.tier().as_u8(), Ordering::Release);
                                sh.gov_dips_rejected
                                    .store(gs.transient_dips_rejected, Ordering::Release);
                                sh.gov_escalations.store(gs.escalations, Ordering::Release);
                                sh.gov_recoveries.store(gs.recoveries, Ordering::Release);
                            }
                        }
                        1 | 2 => {
                            let idx = s.topic - 1;
                            if let Ok(view) = vsub.decode(s.payload) {
                                let hdr = view.header();
                                vision_lat_us.push(host_us.saturating_sub(hdr.capture_ts_us));
                                if last_vseq[idx] != 0 && hdr.seq != last_vseq[idx].wrapping_add(1)
                                {
                                    vis_seq_gaps += 1;
                                }
                                last_vseq[idx] = hdr.seq;
                                sh.coord_vis_rx
                                    .store(vsub.stats().frames_ok, Ordering::Release);
                            }
                        }
                        _ => {
                            if let Ok(rf) = rsub.decode(s.payload) {
                                radar_lat_us.push(host_us.saturating_sub(rf.capture_ts_us));
                                if last_rseq != 0 && rf.seq != last_rseq.wrapping_add(1) {
                                    radar_seq_gaps += 1;
                                }
                                last_rseq = rf.seq;
                            }
                        }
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
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), true);
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((t_ns, pol)) = pending_pol
                    && bpub
                        .publish_wanted(&mut topics, link, (0, 0), t_ns, pol)
                        .unwrap_or(false)
                {
                    pending_pol = None;
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        CoordGovReport {
            psub: psub.stats(),
            bpub: bpub.stats(),
            vsub: vsub.stats(),
            rsub: rsub.stats(),
            gov: gov.stats(),
            port: port.stats(),
            power_lat_us,
            vision_lat_us,
            radar_lat_us,
            vis_seq_gaps,
            radar_seq_gaps,
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_vision_media_mcu(
    bid: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CamMediaReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let cam_idx = bid - 2;
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<3>::new(&CAM_TOPICS[cam_idx]);
        let mut subs = Subscriptions::<1>::new(&BUDGET_SUB);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut vpub = VisionPublisher::new(bid as u16, 640, 480);
        let mut bsub = PowerBudgetSubscriber::new();
        let mut health = health_rep();
        let boot = Instant::now();
        let offset_ns = (bid as u64) * 61_000_000_000 + 13_000_000;
        let local_ns = || offset_ns + boot.elapsed().as_nanos() as u64;
        let (mut next_vis_us, mut next_prev_us, mut max_err) = (0_u64, 0_u64, 0_u64);
        let (mut active_tier, mut max_preview_hz) = (PowerTier::Nominal, 60_u8);
        let (mut preview_sent, mut preview_in_survival) = (0_u32, 0_u32);
        let mut budget_lat_us = Vec::with_capacity(16);
        let mut pending_vis: Option<(u64, u64, [TagObservation; 1])> = None;
        let mut pending_prev: Option<u64> = None;
        let prev_buf = [0x5A_u8; PREVIEW_PAYLOAD_LEN];

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f)
                    && let Ok(pol) = bsub.decode(s.payload)
                    && let Some(t) = pol.power_tier()
                {
                    let host_us = orion_wire::ns_to_us_u64(clock.to_host_ns(local_ns()));
                    budget_lat_us.push(host_us.saturating_sub(pol.ts_us));
                    active_tier = t;
                    max_preview_hz = pol.max_preview_hz;
                    if max_preview_hz == 0 {
                        pending_prev = None;
                    }
                    sh.cam_tier[cam_idx].store(t.as_u8(), Ordering::Release);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if topics_ready(&clock, &topics) && subs_ready(&subs) {
                sh.mark_ready(bid);
            }

            let live = sh.live.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if live {
                if pending_vis.is_none() && (next_vis_us == 0 || host_us >= next_vis_us) {
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    pending_vis = Some((host_us, hns, make_tag(cam_idx, vpub.next_seq())));
                    next_vis_us =
                        if next_vis_us == 0 || host_us > next_vis_us + VISION_PERIOD_US * 2 {
                            host_us + VISION_PERIOD_US
                        } else {
                            next_vis_us + VISION_PERIOD_US
                        };
                }
                if max_preview_hz > 0 && pending_prev.is_none() {
                    let period = if max_preview_hz >= 30 {
                        PREVIEW_NOMINAL_US
                    } else {
                        PREVIEW_CONSERVE_US
                    };
                    if next_prev_us == 0 || host_us >= next_prev_us {
                        pending_prev = Some(hns);
                        next_prev_us = host_us + period;
                    }
                }
            }

            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), live);
            let flags = VISION_FLAG_CLOCK_LOCKED | VISION_FLAG_EXPOSURE_VALID;
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (2, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((ts_us, t_ns, ref tags)) = pending_vis
                    && vpub
                        .publish_wanted(
                            &mut topics,
                            link,
                            (0, 0),
                            (ts_us, 3_000, flags),
                            t_ns,
                            tags,
                        )
                        .unwrap_or(false)
                {
                    pending_vis = None;
                    sh.cam_vis_tx[cam_idx].store(vpub.stats().frames_sent, Ordering::Release);
                    return Ok(true);
                }
                if let Some(t_ns) = pending_prev
                    && link.is_free()
                    && topics.publish(link, 1, 0, t_ns, &prev_buf).is_ok()
                {
                    pending_prev = None;
                    preview_sent += 1;
                    if active_tier == PowerTier::Survival {
                        preview_in_survival += 1;
                    }
                    sh.cam_preview_tx[cam_idx].store(preview_sent, Ordering::Release);
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        CamMediaReport {
            bid,
            vpub: vpub.stats(),
            bsub: bsub.stats(),
            port: port.stats(),
            preview_sent,
            preview_in_survival,
            budget_lat_us,
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_safety_controller(
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SafetyCtrlReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[4],
        );
        let mut topics = Topics::<2>::new(&SAFETY_TOPICS);
        let mut subs = Subscriptions::<1>::new(&BUDGET_SUB);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut rpub = ObstacleRadarPublisher::new(4, 9_000, 150, 5_000);
        let mut bsub = PowerBudgetSubscriber::new();
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 251_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_tx_us, mut max_err) = (0_u64, 0_u64);
        let mut budget_lat_us = Vec::with_capacity(16);
        let mut pending: Option<(u64, u64)> = None;
        sh.safety_drive_q8.store(255, Ordering::Release);

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f)
                    && let Ok(pol) = bsub.decode(s.payload)
                    && let Some(t) = pol.power_tier()
                {
                    let host_us = orion_wire::ns_to_us_u64(clock.to_host_ns(local_ns()));
                    budget_lat_us.push(host_us.saturating_sub(pol.ts_us));
                    sh.safety_tier.store(t.as_u8(), Ordering::Release);
                    sh.safety_drive_q8
                        .store(pol.max_drive_scale_q8, Ordering::Release);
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

            let live = sh.live.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if live && pending.is_none() && (next_tx_us == 0 || host_us >= next_tx_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                pending = Some((host_us, hns));
                next_tx_us = host_us + RADAR_PERIOD_US;
            }
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), live);
            let sectors = [2_400_u16; 16];
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if health
                    .poll(&mut topics, link, (1, 0), now_ms, hns, || bcn)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some((ts_us, t_ns)) = pending
                    && rpub
                        .publish_wanted(&mut topics, link, (0, 0), ts_us, t_ns, &sectors)
                        .unwrap_or(false)
                {
                    pending = None;
                    sh.safety_radar_tx
                        .store(rpub.stats().frames_sent, Ordering::Release);
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }
        SafetyCtrlReport {
            rpub: rpub.stats(),
            bsub: bsub.stats(),
            port: port.stats(),
            budget_lat_us,
            clock_err_us: max_err,
        }
    })
}
