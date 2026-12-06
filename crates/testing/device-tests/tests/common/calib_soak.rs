//! Reusable MCU runners for the 5-board Fleet Calibration Push, Tamper-Rejection & Hot-Apply soak.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    CALIB_FLAG_CLOCK_LOCKED, CALIB_FLAG_FACTORY, CALIB_FLAG_FIELD, CALIB_Q14_ONE, CalibPayload,
    CalibReceiver, CalibRxStats, CalibSensorKind, CalibSyncManager, CalibSyncStats,
    CameraExtrinsicsCalib, CameraIntrinsicsCalib, ClockSync, Field, FieldType,
    HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon, HealthReportConfig,
    HealthReporter, ImuBiasCalib, QUAT_Q14_ONE, SENSOR_CALIB_LEN, SensorCalibRecord, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TagObservation, TopicSpec, Topics,
    VISION_FLAG_CLOCK_LOCKED, VISION_FLAG_EXPOSURE_VALID, VisionPubStats, VisionPublisher,
    VisionSubStats, VisionSubscriber, health_reset,
};

use super::clock::{ClockHandle, soak_clock_cfg};
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const NODES: usize = 4;
pub const TOTAL_TARGETS: usize = NODES * 3;
const DEVICE_RX: usize = 4_096;
const DEVICE_TX: usize = 1_024;
const VISION_PERIOD_US: u64 = 8_333; // 120 Hz.

pub const PHASE_IDLE: u8 = 0;
pub const PHASE_PUSH_REV2: u8 = 1;
pub const PHASE_INJECT_TAMPER: u8 = 2;
pub const PHASE_PUSH_REV3: u8 = 3;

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
static COORD_TOPICS: [TopicSpec; 2] = [topic("fleet.calib", 64, 80), topic("node.0.ctrl", 32, 64)];
static COORD_SUBS: [SubscribeSpec; 8] = [
    SubscribeSpec::new("calib.ack.1"),
    SubscribeSpec::new("calib.ack.2"),
    SubscribeSpec::new("calib.ack.3"),
    SubscribeSpec::new("calib.ack.4"),
    SubscribeSpec::new("cam.1.vision"),
    SubscribeSpec::new("cam.2.vision"),
    SubscribeSpec::new("cam.3.vision"),
    SubscribeSpec::new("cam.4.vision"),
];
static NODE_TOPICS: [[TopicSpec; 3]; NODES] = [
    [
        topic("cam.1.vision", 64, 512),
        topic("calib.ack.1", 32, 48),
        topic("node.1.ctrl", 32, 64),
    ],
    [
        topic("cam.2.vision", 64, 512),
        topic("calib.ack.2", 32, 48),
        topic("node.2.ctrl", 32, 64),
    ],
    [
        topic("cam.3.vision", 64, 512),
        topic("calib.ack.3", 32, 48),
        topic("node.3.ctrl", 32, 64),
    ],
    [
        topic("cam.4.vision", 64, 512),
        topic("calib.ack.4", 32, 48),
        topic("node.4.ctrl", 32, 64),
    ],
];
static CALIB_SUB: [SubscribeSpec; 1] = [SubscribeSpec::new("fleet.calib")];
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
        free_ram_kb: 240,
        cpu_permille: 380,
        temp_cdeg: 3_660,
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
        215,
        [160 + dx, 200, 320 + dx, 200, 320 + dx, 360, 160 + dx, 360],
    )
    .with_pose(
        [1_200 * 4096, (dx as i32) * 128, 2_100 * 4096],
        [QUAT_Q14_ONE, 0, 0, 0],
    )]
}

/// Deterministic unique per-board calibration trio (`Intrinsics`, `Extrinsics`, `ImuBias`) for
/// `node_id` (`1..=4`) at revision `rev`.
pub fn calib_trio(node_id: u16, rev: u32, factory: bool) -> [SensorCalibRecord; 3] {
    let flags = if factory {
        CALIB_FLAG_FACTORY
    } else {
        CALIB_FLAG_FIELD | CALIB_FLAG_CLOCK_LOCKED
    };
    let n = u32::from(node_id);
    let intr = SensorCalibRecord {
        target_node_id: node_id,
        sensor_index: 0,
        calib_rev: rev,
        seq: 1,
        flags,
        payload: CalibPayload::CameraIntrinsics(CameraIntrinsicsCalib {
            fx_q16: (510 + n * 7 + rev * 3) << 16,
            fy_q16: (512 + n * 7 + rev * 3) << 16,
            cx_q16: (318 + n) << 16,
            cy_q16: (238 + n) << 16,
            dist_q16: [
                -12_000 + (n as i32) * 100,
                2_400 + (rev as i32) * 50,
                40,
                -30,
                120,
            ],
            frame_w: 640,
            frame_h: 480,
        }),
    };
    let extr = SensorCalibRecord {
        target_node_id: node_id,
        sensor_index: 0,
        calib_rev: rev,
        seq: 1,
        flags,
        payload: CalibPayload::CameraExtrinsics(CameraExtrinsicsCalib {
            translation_q12_mm: [
                ((200 + (n as i32) * 25 + (rev as i32) * 2) << 12),
                ((-120 + (n as i32) * 30) << 12),
                ((300 + (n as i32) * 10) << 12),
            ],
            quat_q14: [CALIB_Q14_ONE as i16, 0, 0, 0],
            reproj_rms_mpix: 140 + node_id * 5,
        }),
    };
    let imu = SensorCalibRecord {
        target_node_id: node_id,
        sensor_index: 0,
        calib_rev: rev,
        seq: 1,
        flags,
        payload: CalibPayload::ImuBias(ImuBiasCalib {
            accel_bias_mg: [(node_id as i16) * 5 + (rev as i16), -14, 9],
            gyro_bias_mdps: [(n as i32) * 110 + (rev as i32) * 15, -220, 140],
            accel_scale_q14: [
                CALIB_Q14_ONE,
                CALIB_Q14_ONE + node_id * 2,
                CALIB_Q14_ONE - node_id,
            ],
            temp_ref_cdeg: 2_600 + (node_id as i16) * 25,
        }),
    };
    [intr, extr, imu]
}

#[derive(Default)]
pub struct Shared {
    pub ready_mask: AtomicU32,
    pub live: AtomicBool,
    pub phase: AtomicU8,
    pub coord_synced: AtomicU32,
    pub coord_nacks: AtomicU32,
    pub coord_vis_rx: AtomicU32,
    pub tamper_sent: AtomicBool,
    pub node_crc_rejects: [AtomicU32; NODES],
    pub node_min_rev: [AtomicU32; NODES],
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

pub struct CoordCalibReport {
    pub sync: CalibSyncStats,
    pub vsub: VisionSubStats,
    pub port: PortStats,
    pub vision_lat_us: Vec<u64>,
    pub calib_rtt_us: Vec<u64>,
    pub vis_seq_gaps: u32,
    pub all_synced: bool,
    pub clock_err_us: u64,
}

pub struct NodeCalibReport {
    pub bid: usize,
    pub vpub: VisionPubStats,
    pub rx: CalibRxStats,
    pub port: PortStats,
    pub final_trio: [Option<SensorCalibRecord>; 3],
    pub rev2_preserved_after_tamper: bool,
    pub clock_err_us: u64,
}

pub fn spawn_calib_coordinator(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CoordCalibReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&COORD_TOPICS);
        let mut subs = Subscriptions::<8>::new(&COORD_SUBS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut mgr = CalibSyncManager::<TOTAL_TARGETS>::new();
        let mut vsub = VisionSubscriber::new();
        let mut health = health_rep();
        let boot = Instant::now();
        let local_ns = || 23_000_000_000_u64 + boot.elapsed().as_nanos() as u64;

        let mut vision_lat_us = Vec::with_capacity(1024);
        let mut calib_rtt_us = Vec::with_capacity(64);
        let mut last_vseq = [0_u32; NODES];
        let (mut vis_seq_gaps, mut max_err) = (0_u32, 0_u64);
        let mut registered_phase = PHASE_IDLE;
        let mut pending_tamper: Option<[u8; SENSOR_CALIB_LEN]> = None;
        let mut push_ts_us = [[0_u64; 3]; NODES];

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let phase = sh.phase.load(Ordering::Acquire);
            if phase != registered_phase {
                registered_phase = phase;
                match phase {
                    PHASE_PUSH_REV2 => {
                        push_ts_us = [[0_u64; 3]; NODES];
                        for n in 1..=(NODES as u16) {
                            for rec in calib_trio(n, 2, false) {
                                assert!(mgr.register(rec));
                            }
                        }
                        sh.coord_synced
                            .store(mgr.synced_count() as u32, Ordering::Release);
                    }
                    PHASE_INJECT_TAMPER => {
                        let mut bad = [0_u8; SENSOR_CALIB_LEN];
                        calib_trio(1, 3, false)[0].encode(&mut bad).unwrap();
                        bad[28] ^= 0xA5; // Flip byte inside payload -> guaranteed CRC-32C failure!
                        pending_tamper = Some(bad);
                    }
                    PHASE_PUSH_REV3 => {
                        push_ts_us = [[0_u64; 3]; NODES];
                        for n in 1..=(NODES as u16) {
                            for rec in calib_trio(n, 3, false) {
                                assert!(mgr.register(rec));
                            }
                        }
                        sh.coord_synced
                            .store(mgr.synced_count() as u32, Ordering::Release);
                    }
                    _ => {}
                }
            }

            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f) {
                    let host_us = orion_wire::ns_to_us_u64(clock.to_host_ns(local_ns()));
                    max_err = max_err.max(host_us.abs_diff(now_host_us()));
                    if s.topic < NODES {
                        if let Ok(ack) = mgr.observe_ack_bytes(s.payload) {
                            if ack.status.is_ok()
                                && (1..=NODES as u16).contains(&ack.node_id)
                                && (ack.sensor_kind as usize) < 3
                            {
                                let slot = &mut push_ts_us[(ack.node_id - 1) as usize]
                                    [ack.sensor_kind as usize];
                                if *slot > 0 {
                                    calib_rtt_us.push(now_host_us().saturating_sub(*slot));
                                    *slot = 0;
                                }
                            }
                            sh.coord_synced
                                .store(mgr.synced_count() as u32, Ordering::Release);
                            sh.coord_nacks
                                .store(mgr.stats().nacks_received, Ordering::Release);
                        }
                    } else {
                        let cam = s.topic - NODES;
                        if let Ok(view) = vsub.decode(s.payload) {
                            let hdr = view.header();
                            vision_lat_us.push(host_us.saturating_sub(hdr.capture_ts_us));
                            if last_vseq[cam] != 0 && hdr.seq != last_vseq[cam].wrapping_add(1) {
                                vis_seq_gaps += 1;
                            }
                            last_vseq[cam] = hdr.seq;
                            sh.coord_vis_rx
                                .store(vsub.stats().frames_ok, Ordering::Release);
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
                if let Some(bad) = pending_tamper {
                    if link.is_free() && topics.publish(link, 0, 0, hns, &bad).is_ok() {
                        pending_tamper = None;
                        sh.tamper_sent.store(true, Ordering::Release);
                        return Ok(true);
                    }
                    return Ok(false);
                }
                let before = mgr.stats().pushes_sent;
                if mgr
                    .poll(&mut topics, link, (0, 0), now_ms, hns, 80)
                    .unwrap_or(false)
                {
                    let pushed = mgr.stats().pushes_sent > before;
                    if pushed {
                        let now_u = now_host_us();
                        for row in &mut push_ts_us {
                            for slot in row {
                                if *slot == 0 {
                                    *slot = now_u;
                                }
                            }
                        }
                    }
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        CoordCalibReport {
            sync: mgr.stats(),
            vsub: vsub.stats(),
            port: port.stats(),
            vision_lat_us,
            calib_rtt_us,
            vis_seq_gaps,
            all_synced: mgr.all_synced(),
            clock_err_us: max_err,
        }
    })
}

pub fn spawn_calib_node(
    bid: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeCalibReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let idx = bid - 1;
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<3>::new(&NODE_TOPICS[idx]);
        let mut subs = Subscriptions::<1>::new(&CALIB_SUB);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut vpub = VisionPublisher::new(bid as u16, 640, 480);
        let mut rx = CalibReceiver::<4>::new(bid as u16);
        let mut health = health_rep();

        // Seed factory rev 1 calibration at boot.
        for rec in calib_trio(bid as u16, 1, true) {
            assert!(rx.seed(rec));
        }
        sh.node_min_rev[idx].store(1, Ordering::Release);

        let boot = Instant::now();
        let offset_ns = (bid as u64) * 57_000_000_000 + 11_000_000;
        let local_ns = || offset_ns + boot.elapsed().as_nanos() as u64;
        let (mut next_vis_us, mut max_err) = (0_u64, 0_u64);
        let mut pending_vis: Option<(u64, u64, [TagObservation; 1])> = None;
        let mut rev2_preserved_after_tamper = true;
        let want_rev2 = calib_trio(bid as u16, 2, false);

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, lns) = (clk.now_ms(), local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f) {
                    let _ = rx.apply_bytes(s.payload);
                    let rs = rx.stats();
                    sh.node_crc_rejects[idx].store(rs.rejected_crc, Ordering::Release);
                    let r_min = rx
                        .active_rev(CalibSensorKind::CameraIntrinsics, 0)
                        .min(rx.active_rev(CalibSensorKind::CameraExtrinsics, 0))
                        .min(rx.active_rev(CalibSensorKind::ImuBias, 0));
                    sh.node_min_rev[idx].store(r_min, Ordering::Release);
                    if sh.phase.load(Ordering::Acquire) == PHASE_INJECT_TAMPER {
                        let ok = [
                            CalibSensorKind::CameraIntrinsics,
                            CalibSensorKind::CameraExtrinsics,
                            CalibSensorKind::ImuBias,
                        ]
                        .iter()
                        .enumerate()
                        .all(|(k, &kind)| {
                            rx.get(kind, 0).is_some_and(|r| {
                                r.calib_rev == 2 && r.payload == want_rev2[k].payload
                            })
                        });
                        if !ok {
                            rev2_preserved_after_tamper = false;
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
                sh.mark_ready(bid);
            }

            let live = sh.live.load(Ordering::Acquire);
            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);
            if live && pending_vis.is_none() && (next_vis_us == 0 || host_us >= next_vis_us) {
                max_err = max_err.max(host_us.abs_diff(now_host_us()));
                pending_vis = Some((host_us, hns, make_tag(idx, vpub.next_seq())));
                next_vis_us = if next_vis_us == 0 || host_us > next_vis_us + VISION_PERIOD_US * 2 {
                    host_us + VISION_PERIOD_US
                } else {
                    next_vis_us + VISION_PERIOD_US
                };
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
                if rx.poll_ack(&mut topics, link, (1, 0), hns).unwrap_or(false) {
                    return Ok(true);
                }
                if let Some((ts_us, t_ns, ref tags)) = pending_vis
                    && vpub
                        .publish_wanted(
                            &mut topics,
                            link,
                            (0, 0),
                            (ts_us, 2_800, flags),
                            t_ns,
                            tags,
                        )
                        .unwrap_or(false)
                {
                    pending_vis = None;
                    return Ok(true);
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        let final_trio = [
            rx.get(CalibSensorKind::CameraIntrinsics, 0).copied(),
            rx.get(CalibSensorKind::CameraExtrinsics, 0).copied(),
            rx.get(CalibSensorKind::ImuBias, 0).copied(),
        ];
        NodeCalibReport {
            bid,
            vpub: vpub.stats(),
            rx: rx.stats(),
            port: port.stats(),
            final_trio,
            rev2_preserved_after_tamper,
            clock_err_us: max_err,
        }
    })
}
