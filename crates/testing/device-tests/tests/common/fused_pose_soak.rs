//! Reusable MCU runners for the 5-MCU Mixed-Transport 60 Hz Fused 3D Pose Consensus (`"FP"` v1
//! + `FleetPoseAggregator`) & Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, FLAG_CLOCK_LOCKED,
    FLAG_COPLANAR_CONSENSUS, FLAG_EXTRINSICS_APPLIED, FLAG_LOW_AMBIGUITY, FLAG_MULTI_TAG,
    FUSED_POSE_LEN, FaultSeverity, Field, FieldType, FleetPoseAggregator, FleetPoseConfig,
    FleetPoseStats, FusedPoseObservationFrame, FusedPosePubStats, FusedPosePublisher,
    MCU_FAULT_LEN, McuFaultCode, McuFaultPubStats, McuFaultPublisher, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics, tag_family,
};

use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const PEERS: usize = BOARDS - 1;
pub const HOST_NODE_ID: u32 = 101;
pub const PEER_NODE_IDS: [u32; PEERS] = [102, 103, 104, 105];

pub const TRUE_X_UM: i32 = 2_000_000;
pub const TRUE_Y_UM: i32 = -500_000;
pub const TRUE_Z_UM: i32 = 350_000;
pub const TRUE_QZ_Q15: i16 = 23_170;
pub const TRUE_QW_Q15: i16 = 23_170;

const HOST_RX: usize = 4_096;
const HOST_TX: usize = 2_048;
const PEER_RX: usize = 4_096;
const PEER_TX: usize = 1_024;
const PERIOD_US: u64 = 16_666; // 60 Hz pose observations & concurrent 60 Hz tags.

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

static HOST_TOPICS: [TopicSpec; 1] = [topic("pose.tags.0", 64, 1_024)];
static HOST_SUBS: [SubscribeSpec; PEERS + 1] = [
    SubscribeSpec::new("pose.obs.0"),
    SubscribeSpec::new("pose.obs.1"),
    SubscribeSpec::new("pose.obs.2"),
    SubscribeSpec::new("pose.obs.3"),
    SubscribeSpec::new("pose.fault.3"),
];
static PEER_TOPICS_PLAIN: [[TopicSpec; 1]; 3] = [
    [topic("pose.obs.0", 32, FUSED_POSE_LEN)],
    [topic("pose.obs.1", 32, FUSED_POSE_LEN)],
    [topic("pose.obs.2", 32, FUSED_POSE_LEN)],
];
static PEER3_TOPICS: [TopicSpec; 2] = [
    topic("pose.obs.3", 32, FUSED_POSE_LEN),
    topic("pose.fault.3", 16, MCU_FAULT_LEN),
];
static PEER_SUBS: [SubscribeSpec; 1] = [SubscribeSpec::new("pose.tags.0")];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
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

fn build_peer_obs(pidx: usize, seq: u32, now_us: u64) -> FusedPoseObservationFrame {
    let jitter_um = match pidx {
        0 => 4_000,
        1 => -4_000,
        2 => 2_000,
        _ => -2_000,
    };
    // Peer 1 emits antipodal `-q` on every nominal frame to exercise antipodal quaternion fusion!
    let (qz, qw) = if pidx == 1 {
        (-TRUE_QZ_Q15, -TRUE_QW_Q15)
    } else {
        (TRUE_QZ_Q15, TRUE_QW_Q15)
    };
    let mut obs = FusedPoseObservationFrame {
        peer_id: PEER_NODE_IDS[pidx],
        camera_id: 0,
        frame_seq: seq,
        capture_ts_us: now_us,
        tag_count: 3,
        avg_reproj_upx: 175_000,
        ambiguity_ratio_milli: 38,
        x_um: TRUE_X_UM + jitter_um,
        y_um: TRUE_Y_UM - jitter_um,
        z_um: TRUE_Z_UM + (jitter_um >> 1),
        qx_q15: 0,
        qy_q15: 0,
        qz_q15: qz,
        qw_q15: qw,
        quality_weight: 1_000,
        flags: FLAG_COPLANAR_CONSENSUS
            | FLAG_MULTI_TAG
            | FLAG_CLOCK_LOCKED
            | FLAG_EXTRINSICS_APPLIED
            | FLAG_LOW_AMBIGUITY,
    };

    // Deterministic anomaly injections across the 4 peers:
    if pidx == 0 && (10..=14).contains(&seq) {
        // High-ambiguity single-tag branch flip probe (must be rejected cleanly!).
        obs.tag_count = 1;
        obs.ambiguity_ratio_milli = 780;
        obs.x_um = TRUE_X_UM + 6_500_000;
        obs.y_um = TRUE_Y_UM + 5_000_000;
        obs.flags = FLAG_CLOCK_LOCKED | FLAG_EXTRINSICS_APPLIED;
    } else if pidx == 1 && (18..=22).contains(&seq) {
        // High-weight translational outlier jump (+3.2 m) — median gate must reject cleanly!
        obs.x_um = TRUE_X_UM + 3_200_000;
        obs.quality_weight = 5_000;
    } else if pidx == 2 && (26..=30).contains(&seq) {
        // Stale-timestamp probe (400 ms old > 100 ms sync window) — staleness gate rejects!
        obs.capture_ts_us = now_us.saturating_sub(400_000);
        obs.x_um = TRUE_X_UM - 4_500_000;
    } else if pidx == 3 && (34..=38).contains(&seq) {
        // Faulted peer window (Peer 3 already transmitted Critical McuFaultFrame before seq 34).
        obs.x_um = TRUE_X_UM + 4_000_000;
    }
    obs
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
    pub fusions_ok: AtomicU32,
    pub rej_ambiguous: AtomicU32,
    pub rej_outliers: AtomicU32,
    pub rej_stale: AtomicU32,
    pub rej_faulted: AtomicU32,
    pub fault_cleared: AtomicBool,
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

pub struct FusionHostReport {
    pub port: PortStats,
    pub tag_pub: DenseTagPubStats,
    pub agg: FleetPoseStats,
    pub tcp_obs_lat_us: Vec<u64>,
    pub pty_obs_lat_us: Vec<u64>,
    pub all_obs_lat_us: Vec<u64>,
    pub max_pos_err_um: i32,
    pub max_quat_err_q15: i32,
    pub consensus_bound_violations: u32,
}

pub struct PeerPoseReport {
    pub node_id: u32,
    pub port: PortStats,
    pub pose_pub: FusedPosePubStats,
    pub fault_pub: Option<McuFaultPubStats>,
    pub tag_sub: DenseTagSubStats,
    pub tag_lat_us: Vec<u64>,
}

pub fn spawn_fusion_host(addr: SocketAddr, sh: Arc<Shared>) -> JoinHandle<FusionHostReport> {
    spawn(move || {
        let mut port =
            SocketPort::<PollTcp, HOST_RX, HOST_TX>::client(PollTcp::connect(addr), "pose-host-0");
        let mut topics = Topics::<1>::new(&HOST_TOPICS);
        let mut subs = Subscriptions::<5>::new(&HOST_SUBS);
        let mut tpub = DenseTagPublisher::new(HOST_NODE_ID, 0, 320, 240);
        let mut agg = FleetPoseAggregator::<8>::with_config(FleetPoseConfig {
            sync_window_us: 100_000,
            max_ambiguity_milli: 200,
            max_outlier_um: 250_000,
            min_inliers: 2,
        });

        let mut tcp_obs_lat_us = Vec::with_capacity(256);
        let mut pty_obs_lat_us = Vec::with_capacity(128);
        let mut all_obs_lat_us = Vec::with_capacity(384);
        let mut max_pos_err_um = 0_i32;
        let mut max_quat_err_q15 = 0_i32;
        let mut consensus_bound_violations = 0_u32;

        let mut next_tag_us = 0_u64;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let boot = Instant::now();

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.topic == 4 {
                        if let Ok(fault) = agg.observe_fault_bytes(s.payload)
                            && fault.severity == FaultSeverity::Cleared
                        {
                            sh.fault_cleared.store(true, Ordering::Release);
                        }
                    } else if let Ok(obs) = agg.ingest(s.payload) {
                        let now_us = now_host_us();
                        // Measure transport latency on fresh (non-stale-probe) observations.
                        if obs.capture_ts_us <= now_us
                            && now_us.saturating_sub(obs.capture_ts_us) < 250_000
                        {
                            let lat = now_us.saturating_sub(obs.capture_ts_us);
                            all_obs_lat_us.push(lat);
                            if s.topic < 3 {
                                tcp_obs_lat_us.push(lat);
                            } else {
                                pty_obs_lat_us.push(lat);
                            }
                        }
                        if let Some(c) = agg.fuse(None) {
                            let ex = (c.x_um - TRUE_X_UM).abs();
                            let ey = (c.y_um - TRUE_Y_UM).abs();
                            let ez = (c.z_um - TRUE_Z_UM).abs();
                            let perr = ex.max(ey).max(ez);
                            if perr > max_pos_err_um {
                                max_pos_err_um = perr;
                            }
                            let eq = (i32::from(c.qz_q15.abs()) - i32::from(TRUE_QZ_Q15))
                                .abs()
                                .max((i32::from(c.qw_q15.abs()) - i32::from(TRUE_QW_Q15)).abs());
                            if eq > max_quat_err_q15 {
                                max_quat_err_q15 = eq;
                            }
                            if perr > 50_000 || eq > 50 {
                                consensus_bound_violations += 1;
                            }
                            let st = agg.stats();
                            sh.fusions_ok.store(st.fusions_ok, Ordering::Release);
                            sh.rej_ambiguous
                                .store(st.rejected_ambiguous, Ordering::Release);
                            sh.rej_outliers
                                .store(st.rejected_outliers, Ordering::Release);
                            sh.rej_stale.store(st.rejected_stale, Ordering::Release);
                            sh.rej_faulted.store(st.rejected_faulted, Ordering::Release);
                        }
                    }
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
                if pending_tags.is_none() && (next_tag_us == 0 || host_us >= next_tag_us) {
                    pending_tags = Some((host_us, make_tags_16(tpub.next_seq())));
                    next_tag_us = if next_tag_us == 0 || host_us > next_tag_us + PERIOD_US * 2 {
                        host_us + PERIOD_US
                    } else {
                        next_tag_us + PERIOD_US
                    };
                }
                let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                    if let Some((cap_us, ref entries)) = pending_tags
                        && tpub
                            .publish_entries_wanted(
                                &mut topics,
                                link,
                                (0, 0),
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
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        FusionHostReport {
            port: port.stats(),
            tag_pub: tpub.stats(),
            agg: agg.stats(),
            tcp_obs_lat_us,
            pty_obs_lat_us,
            all_obs_lat_us,
            max_pos_err_um,
            max_quat_err_q15,
            consensus_bound_violations,
        }
    })
}

pub fn spawn_tcp_pose_peer(
    pidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
) -> JoinHandle<PeerPoseReport> {
    spawn(move || {
        let name = match pidx {
            0 => "pose-usbncm-1",
            1 => "pose-wifi-2",
            _ => "pose-wifi-3",
        };
        let mut port =
            SocketPort::<PollTcp, PEER_RX, PEER_TX>::client(PollTcp::connect(addr), name);
        let mut topics = Topics::<1>::new(&PEER_TOPICS_PLAIN[pidx]);
        let mut subs = Subscriptions::<1>::new(&PEER_SUBS);
        let mut ppub = FusedPosePublisher::new(PEER_NODE_IDS[pidx], 0);
        let mut tsub = DenseTagSubscriber::new();
        let mut tag_lat_us = Vec::with_capacity(128);
        let mut next_obs_us = 0_u64;
        let mut pending_obs: Option<FusedPoseObservationFrame> = None;
        let boot = Instant::now();

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok(view) = tsub.decode(s.payload)
                {
                    tag_lat_us.push(now_host_us().saturating_sub(view.header().capture_ts_us));
                    sh.peer_tags_ok[pidx].store(tsub.stats().frames_ok, Ordering::Release);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready(&topics, 1) && subs_ready(&subs) {
                sh.ready[pidx + 1].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let now_us = now_host_us();
                if pending_obs.is_none() && (next_obs_us == 0 || now_us >= next_obs_us) {
                    let seq = ppub.alloc_seq();
                    pending_obs = Some(build_peer_obs(pidx, seq, now_us));
                    next_obs_us = if next_obs_us == 0 || now_us > next_obs_us + PERIOD_US * 2 {
                        now_us + PERIOD_US
                    } else {
                        next_obs_us + PERIOD_US
                    };
                }
                let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                    if let Some(obs) = pending_obs
                        && ppub
                            .publish_wanted(&mut topics, link, (0, 0), obs, now_host_us() * 1_000)
                            .unwrap_or(false)
                    {
                        pending_obs = None;
                        return Ok(true);
                    }
                    Ok(false)
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        PeerPoseReport {
            node_id: PEER_NODE_IDS[pidx],
            port: port.stats(),
            pose_pub: ppub.stats(),
            fault_pub: None,
            tag_sub: tsub.stats(),
            tag_lat_us,
        }
    })
}

pub fn spawn_pty_pose_peer(
    pidx: usize,
    master: File,
    sh: Arc<Shared>,
) -> JoinHandle<PeerPoseReport> {
    spawn(move || {
        let mut port =
            StreamPort::<PollPty, PEER_RX, PEER_TX, 512>::new(PollPty::new(master), "pose-uart-4");
        let mut topics = Topics::<2>::new(&PEER3_TOPICS);
        let mut subs = Subscriptions::<1>::new(&PEER_SUBS);
        let mut ppub = FusedPosePublisher::new(PEER_NODE_IDS[pidx], 0);
        let mut fpub = McuFaultPublisher::new(PEER_NODE_IDS[pidx]);
        let mut pacer = TxPacer::new(4);
        let mut tsub = DenseTagSubscriber::new();
        let mut tag_lat_us = Vec::with_capacity(128);
        let mut next_obs_us = 0_u64;
        let mut pending_obs: Option<FusedPoseObservationFrame> = None;
        let mut fault_raised = false;
        let mut fault_cleared = false;
        let boot = Instant::now();

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok(view) = tsub.decode(s.payload)
                {
                    tag_lat_us.push(now_host_us().saturating_sub(view.header().capture_ts_us));
                    sh.peer_tags_ok[pidx].store(tsub.stats().frames_ok, Ordering::Release);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready(&topics, 1) && subs_ready(&subs) {
                sh.ready[pidx + 1].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let now_us = now_host_us();
                if pending_obs.is_none() && (next_obs_us == 0 || now_us >= next_obs_us) {
                    let seq = ppub.alloc_seq();
                    if seq == 34 && !fault_raised {
                        let _ = fpub.report(
                            McuFaultCode::CsiTimeout,
                            FaultSeverity::Critical,
                            0xDEAD_0105,
                            1,
                            now_us,
                            "csi timeout",
                        );
                        fault_raised = true;
                    } else if seq == 40 && !fault_cleared {
                        let _ = fpub.report_cleared(McuFaultCode::CsiTimeout, now_us, "recovered");
                        fault_cleared = true;
                    }
                    pending_obs = Some(build_peer_obs(pidx, seq, now_us));
                    next_obs_us = if next_obs_us == 0 || now_us > next_obs_us + PERIOD_US * 2 {
                        now_us + PERIOD_US
                    } else {
                        next_obs_us + PERIOD_US
                    };
                }

                let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(fpub
                            .poll(&mut topics, link, (1, 0), now_host_us() * 1_000)
                            .unwrap_or(false)),
                        Lane::High => {
                            if let Some(obs) = pending_obs
                                && ppub
                                    .publish_wanted(
                                        &mut topics,
                                        link,
                                        (0, 0),
                                        obs,
                                        now_host_us() * 1_000,
                                    )
                                    .unwrap_or(false)
                            {
                                pending_obs = None;
                                return Ok(true);
                            }
                            Ok(false)
                        }
                        Lane::Bulk => Ok(false),
                    })
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        PeerPoseReport {
            node_id: PEER_NODE_IDS[pidx],
            port: port.stats(),
            pose_pub: ppub.stats(),
            fault_pub: Some(fpub.stats()),
            tag_sub: tsub.stats(),
            tag_lat_us,
        }
    })
}
