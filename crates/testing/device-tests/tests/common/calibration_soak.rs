//! Reusable MCU runners for the 5-MCU Mixed-Transport Fleet Calibration Sync (`"CB"` v1 /
//! `"CA"` v1: multi-camera intrinsics & camera-to-body extrinsics, selective unicast retry after
//! wire drop, stale-seq anti-rollback `StaleIgnored`, physically invalid `RejectedInvalid`) +
//! Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    CALIB_Q15_ONE, CALIB_SRC_CLOCK_LOCKED, CALIB_SRC_EXTRINSICS_VALID, CALIB_SRC_SELF_CAL,
    CAMERA_CALIB_ACK_LEN, CAMERA_CALIB_LEN, CalibrationAckStatus, CalibrationPubStats,
    CalibrationPublisher, CalibrationSubStats, CalibrationSubscriber, CameraCalibrationFrame,
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, Field, FieldType, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics, tag_family,
};

use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const PEERS: usize = BOARDS - 1;
pub const HOST_NODE_ID: u32 = 101;
pub const PEER_NODE_IDS: [u32; PEERS] = [102, 103, 104, 105];

const HOST_RX: usize = 4_096;
const HOST_TX: usize = 2_048;
const PEER_RX: usize = 4_096;
const PEER_TX: usize = 1_024;
const TAG_PERIOD_US: u64 = 16_666; // 60 Hz concurrent detections.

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

static HOST_TOPICS: [TopicSpec; 2] = [
    topic("calib.sync.cb", 32, CAMERA_CALIB_LEN),
    topic("calib.sync.tags", 64, 1_024),
];
static HOST_SUBS: [SubscribeSpec; PEERS] = [
    SubscribeSpec::new("calib.sync.ack.0"),
    SubscribeSpec::new("calib.sync.ack.1"),
    SubscribeSpec::new("calib.sync.ack.2"),
    SubscribeSpec::new("calib.sync.ack.3"),
];
static PEER_ACK_TOPICS: [[TopicSpec; 1]; PEERS] = [
    [topic("calib.sync.ack.0", 32, CAMERA_CALIB_ACK_LEN)],
    [topic("calib.sync.ack.1", 32, CAMERA_CALIB_ACK_LEN)],
    [topic("calib.sync.ack.2", 32, CAMERA_CALIB_ACK_LEN)],
    [topic("calib.sync.ack.3", 32, CAMERA_CALIB_ACK_LEN)],
];
static PEER_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("calib.sync.cb"),
    SubscribeSpec::new("calib.sync.tags"),
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

pub fn make_valid_calib(camera_id: u8, seq: u32) -> CameraCalibrationFrame {
    // Rotate cam 0 by 0 deg (identity) and cam 1 by 90 deg yaw (Q15: qz=23170, qw=23170).
    let (qz_q15, qw_q15) = if camera_id == 0 {
        (0, CALIB_Q15_ONE)
    } else {
        (23_170, 23_170)
    };
    CameraCalibrationFrame {
        target_peer_id: 0,
        camera_id,
        calib_seq: seq,
        width: 1280,
        height: 800,
        fx_upx: 910_000_000 + seq * 25_000,
        fy_upx: 909_500_000 + seq * 25_000,
        cx_upx: 640_000_000 + (u32::from(camera_id) * 100_000),
        cy_upx: 400_000_000,
        k1_e6: -120_000 + (seq as i32) * 100,
        k2_e6: 44_000,
        p1_e6: -900,
        p2_e6: 700,
        k3_e6: -3_200,
        tx_um: 150_000 + i32::from(camera_id) * 60_000,
        ty_um: -40_000,
        tz_um: 300_000,
        qx_q15: 0,
        qy_q15: 0,
        qz_q15,
        qw_q15,
        reproj_err_upx: 175_000,
        source_flags: CALIB_SRC_SELF_CAL | CALIB_SRC_EXTRINSICS_VALID | CALIB_SRC_CLOCK_LOCKED,
        timestamp_us: 0,
    }
}

fn make_tags_16(seq: u32) -> [DenseTagEntry; 16] {
    let shift = ((seq & 0x1F) as i16) * 2;
    core::array::from_fn(|i| DenseTagEntry {
        tag: DenseTag2d {
            tag_id: (i as u16) + 1,
            family_id: tag_family::TAG_36H11,
            hamming: 0,
            decision_margin_q4: 600,
            corners_q4: [
                100 + shift,
                80,
                160 + shift,
                80,
                160 + shift,
                140,
                100 + shift,
                140,
            ],
        },
        pose: Some(DenseTagPose {
            translation_q12_mm: [(1_000 + (i as i32) * 30) << 12, -100 << 12, 1_800 << 12],
            quat_q14: [16_384, 0, 0, 0],
            reproj_err_q8: 24,
        }),
    })
}

fn topics_ready<const N: usize>(t: &Topics<N>, want_subs: u32) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) == want_subs)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub start: AtomicBool,
    pub stop: AtomicBool,
    pub host_done: AtomicBool,
    pub peer_tags_ok: [AtomicU32; PEERS],
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn min_tags_ok(&self) -> u32 {
        self.peer_tags_ok
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }
}

#[derive(Clone, Copy)]
struct RolloutStep {
    frame: CameraCalibrationFrame,
    raw_probe: bool,
    drop_broadcast_once: bool,
    want_status: CalibrationAckStatus,
}

fn build_plan(valid_pairs: u32) -> (Vec<RolloutStep>, u32, u32, u32, u32) {
    let mut steps = Vec::with_capacity((valid_pairs as usize) * 2 + 4);
    let mut cam0_seq = 0_u32;
    let mut cam1_seq = 0_u32;

    for pair in 0..valid_pairs {
        cam0_seq += 1;
        steps.push(RolloutStep {
            frame: make_valid_calib(0, cam0_seq),
            raw_probe: false,
            drop_broadcast_once: pair == 0,
            want_status: CalibrationAckStatus::Applied,
        });
        cam1_seq += 1;
        steps.push(RolloutStep {
            frame: make_valid_calib(1, cam1_seq),
            raw_probe: false,
            drop_broadcast_once: false,
            want_status: CalibrationAckStatus::Applied,
        });
    }

    // Stale rollback attempt on cam 0 (seq=1 while active seq >= 2): must reply StaleIgnored!
    steps.push(RolloutStep {
        frame: make_valid_calib(0, 1),
        raw_probe: true,
        drop_broadcast_once: false,
        want_status: CalibrationAckStatus::StaleIgnored,
    });

    // Physically invalid probe #1: fx_upx == 0 on cam 0 with strictly newer seq -> RejectedInvalid!
    let mut bad_fx = make_valid_calib(0, cam0_seq + 10);
    bad_fx.fx_upx = 0;
    steps.push(RolloutStep {
        frame: bad_fx,
        raw_probe: true,
        drop_broadcast_once: false,
        want_status: CalibrationAckStatus::RejectedInvalid,
    });

    // Physically invalid probe #2: non-unit Q15 quaternion on cam 1 -> RejectedInvalid!
    let mut bad_q = make_valid_calib(1, cam1_seq + 10);
    bad_q.qx_q15 = 12_000;
    bad_q.qy_q15 = 12_000;
    bad_q.qz_q15 = 12_000;
    bad_q.qw_q15 = CALIB_Q15_ONE;
    steps.push(RolloutStep {
        frame: bad_q,
        raw_probe: true,
        drop_broadcast_once: false,
        want_status: CalibrationAckStatus::RejectedInvalid,
    });

    // Final valid superseding rollout on cam 0!
    cam0_seq += 1;
    let final_cam0 = make_valid_calib(0, cam0_seq);
    let final_cam0_crc = final_cam0.content_crc32c();
    let final_cam1_crc = make_valid_calib(1, cam1_seq).content_crc32c();
    steps.push(RolloutStep {
        frame: final_cam0,
        raw_probe: false,
        drop_broadcast_once: false,
        want_status: CalibrationAckStatus::Applied,
    });

    (steps, cam0_seq, final_cam0_crc, cam1_seq, final_cam1_crc)
}

pub struct CalibHostReport {
    pub port: PortStats,
    pub calib_pub: CalibrationPubStats,
    pub tag_pub: DenseTagPubStats,
    pub steps_completed: usize,
    pub stale_acks_total: usize,
    pub rejected_invalid_acks_total: usize,
    pub rollout_converge_lat_us: Vec<u64>,
    pub final_cam0_seq: u32,
    pub final_cam0_crc: u32,
    pub final_cam1_seq: u32,
    pub final_cam1_crc: u32,
}

pub struct PeerCalibReport {
    pub node_id: u32,
    pub port: PortStats,
    pub calib_sub: CalibrationSubStats,
    pub tag_sub: DenseTagSubStats,
    pub calib_lat_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
    pub active_cam0: Option<(u32, u32)>,
    pub active_cam1: Option<(u32, u32)>,
    pub simulated_peer_drop: bool,
}

pub fn spawn_calib_host(
    addr: SocketAddr,
    valid_pairs: u32,
    sh: Arc<Shared>,
) -> JoinHandle<CalibHostReport> {
    spawn(move || {
        let mut port =
            SocketPort::<PollTcp, HOST_RX, HOST_TX>::client(PollTcp::connect(addr), "calib-host-0");
        let mut topics = Topics::<2>::new(&HOST_TOPICS);
        let mut subs = Subscriptions::<PEERS>::new(&HOST_SUBS);
        let mut cpub = CalibrationPublisher::<PEERS>::new(20);
        for nid in PEER_NODE_IDS {
            assert!(cpub.register_peer(nid));
        }
        let mut tpub = DenseTagPublisher::new(HOST_NODE_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let (steps, final_cam0_seq, final_cam0_crc, final_cam1_seq, final_cam1_crc) =
            build_plan(valid_pairs);
        let mut step_idx = 0_usize;
        let mut step_started = false;
        let mut step_t0_us = 0_u64;
        let mut stale_acks_total = 0_usize;
        let mut rejected_invalid_acks_total = 0_usize;
        let mut rollout_converge_lat_us = Vec::with_capacity(steps.len());

        let mut next_tag_us = 0_u64;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let boot = Instant::now();

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let _ = cpub.ingest_ack(s.payload);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready(&topics, PEERS as u32) && subs_ready(&subs) {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let host_us = now_host_us();

                if step_idx < steps.len() {
                    if !step_started {
                        let st = steps[step_idx];
                        if st.raw_probe {
                            cpub.begin_raw_probe(st.frame, PEERS).expect("raw probe");
                        } else {
                            cpub.begin_rollout(st.frame, PEERS).expect("rollout");
                        }
                        if st.drop_broadcast_once {
                            cpub.inject_drop_once();
                        }
                        step_started = true;
                        step_t0_us = host_us;
                    } else if cpub.all_done() {
                        let st = steps[step_idx];
                        match st.want_status {
                            CalibrationAckStatus::Applied => {
                                rollout_converge_lat_us.push(host_us.saturating_sub(step_t0_us));
                            }
                            CalibrationAckStatus::StaleIgnored => {
                                stale_acks_total +=
                                    cpub.count_status(CalibrationAckStatus::StaleIgnored);
                            }
                            CalibrationAckStatus::RejectedInvalid => {
                                rejected_invalid_acks_total +=
                                    cpub.count_status(CalibrationAckStatus::RejectedInvalid);
                            }
                            CalibrationAckStatus::CrcMismatch => {}
                        }
                        step_idx += 1;
                        step_started = false;
                        if step_idx == steps.len() {
                            sh.host_done.store(true, Ordering::Release);
                        }
                    }
                }

                if pending_tags.is_none() && (next_tag_us == 0 || host_us >= next_tag_us) {
                    pending_tags = Some((host_us, make_tags_16(tpub.next_seq())));
                    next_tag_us = if next_tag_us == 0 || host_us > next_tag_us + TAG_PERIOD_US * 2 {
                        host_us + TAG_PERIOD_US
                    } else {
                        next_tag_us + TAG_PERIOD_US
                    };
                }

                let _ = port.pump_burst_n(16, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(false),
                        Lane::High => {
                            if let Some((cap_us, ref entries)) = pending_tags
                                && tpub
                                    .publish_entries_wanted(
                                        &mut topics,
                                        link,
                                        (1, 0),
                                        (cap_us, 1_100, DENSE_TAG_FLAG_CLOCK_LOCKED),
                                        cap_us * 1_000,
                                        entries,
                                    )
                                    .unwrap_or(false)
                            {
                                pending_tags = None;
                                return Ok(true);
                            }
                            Ok(false)
                        }
                        Lane::Bulk => {
                            if !step_started {
                                return Ok(false);
                            }
                            let ts_us = now_host_us();
                            Ok(cpub
                                .poll_wanted(
                                    &mut topics,
                                    link,
                                    (0, 0),
                                    now_ms,
                                    ts_us,
                                    ts_us * 1_000,
                                )
                                .unwrap_or(false))
                        }
                    })
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        CalibHostReport {
            port: port.stats(),
            calib_pub: cpub.stats(),
            tag_pub: tpub.stats(),
            steps_completed: step_idx,
            stale_acks_total,
            rejected_invalid_acks_total,
            rollout_converge_lat_us,
            final_cam0_seq,
            final_cam0_crc,
            final_cam1_seq,
            final_cam1_crc,
        }
    })
}

struct PeerState {
    pidx: usize,
    topics: Topics<1>,
    subs: Subscriptions<2>,
    csub: CalibrationSubscriber<4>,
    tsub: DenseTagSubscriber,
    calib_lat_us: Vec<u64>,
    tag_lat_us: Vec<u64>,
    drop_cam1_once: bool,
    simulated_peer_drop: bool,
}

impl PeerState {
    fn new(pidx: usize) -> Self {
        Self {
            pidx,
            topics: Topics::new(&PEER_ACK_TOPICS[pidx]),
            subs: Subscriptions::new(&PEER_SUBS),
            csub: CalibrationSubscriber::new(PEER_NODE_IDS[pidx]),
            tsub: DenseTagSubscriber::new(),
            calib_lat_us: Vec::with_capacity(64),
            tag_lat_us: Vec::with_capacity(256),
            // Peer 1 (Wi-Fi, node 103) simulates dropping its first cam 1 packet so publisher
            // executes selective unicast retry targeting ONLY node 103!
            drop_cam1_once: pidx == 1,
            simulated_peer_drop: false,
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, sh: &Shared) {
        let _ = self.topics.handle(frame);
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic == 0 {
                if let Ok(decoded) = CameraCalibrationFrame::decode_crc_only(s.payload) {
                    if self.drop_cam1_once && decoded.camera_id == 1 && decoded.calib_seq == 1 {
                        self.drop_cam1_once = false;
                        self.simulated_peer_drop = true;
                        return;
                    }
                    if decoded.target_peer_id == 0 || decoded.target_peer_id == self.csub.node_id()
                    {
                        self.calib_lat_us
                            .push(now_host_us().saturating_sub(decoded.timestamp_us));
                    }
                }
                let _ = self.csub.ingest(s.payload);
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                self.tag_lat_us
                    .push(now_host_us().saturating_sub(view.header().capture_ts_us));
                sh.peer_tags_ok[self.pidx].store(self.tsub.stats().frames_ok, Ordering::Release);
            }
        }
    }

    fn into_report(self, port: PortStats) -> PeerCalibReport {
        PeerCalibReport {
            node_id: PEER_NODE_IDS[self.pidx],
            port,
            calib_sub: self.csub.stats(),
            tag_sub: self.tsub.stats(),
            calib_lat_us: self.calib_lat_us,
            tag_lat_us: self.tag_lat_us,
            active_cam0: self.csub.active(0).map(|(f, crc)| (f.calib_seq, crc)),
            active_cam1: self.csub.active(1).map(|(f, crc)| (f.calib_seq, crc)),
            simulated_peer_drop: self.simulated_peer_drop,
        }
    }
}

pub fn spawn_tcp_peer(
    pidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
) -> JoinHandle<PeerCalibReport> {
    spawn(move || {
        let name = match pidx {
            0 => "calib-usbncm-1",
            1 => "calib-wifi-2",
            _ => "calib-wifi-3",
        };
        let mut port =
            SocketPort::<PollTcp, PEER_RX, PEER_TX>::client(PollTcp::connect(addr), name);
        let mut st = PeerState::new(pidx);
        let boot = Instant::now();
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready(&st.topics, 1) && subs_ready(&st.subs) {
                sh.ready[pidx + 1].store(true, Ordering::Release);
            }
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                let hns = now_host_us() * 1_000;
                Ok(st
                    .csub
                    .poll_ack_wanted(&mut st.topics, link, (0, 0), hns)
                    .unwrap_or(false))
            });
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_peer(pidx: usize, master: File, sh: Arc<Shared>) -> JoinHandle<PeerCalibReport> {
    spawn(move || {
        let mut port =
            StreamPort::<PollPty, PEER_RX, PEER_TX, 512>::new(PollPty::new(master), "calib-uart-4");
        let mut st = PeerState::new(pidx);
        let boot = Instant::now();
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready(&st.topics, 1) && subs_ready(&st.subs) {
                sh.ready[pidx + 1].store(true, Ordering::Release);
            }
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                let hns = now_host_us() * 1_000;
                Ok(st
                    .csub
                    .poll_ack_wanted(&mut st.topics, link, (0, 0), hns)
                    .unwrap_or(false))
            });
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}
