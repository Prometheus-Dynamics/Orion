//! Reusable MCU runners for the 5-MCU Mixed-Transport Deterministic Fleet Coordinator Election
//! & Instant Fault-Triggered Failover (`"EL"`/`"EA"` v1 + `FleetCoordinatorElector` +
//! `McuFaultFrame`) + Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN, CoordinatorLeaseFrame, CoordinatorLeaseState,
    CoordinatorVoteAckFrame, CoordinatorVoteStatus, DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d,
    DenseTagEntry, DenseTagPose, DenseTagPubStats, DenseTagPublisher, DenseTagSubStats,
    DenseTagSubscriber, ElectorConfig, ElectorStats, FaultSeverity, Field, FieldType,
    FleetCoordinatorElector, MCU_FAULT_LEN, McuFaultCode, McuFaultPublisher, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics, tag_family,
};
use orion_wire::election::ELECT_HEALTH_OK;

use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const PEER_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
pub const PRIORITIES: [u16; BOARDS] = [400, 300, 200, 200, 100];

const MCU_RX: usize = 4_096;
const MCU_TX: usize = 2_048;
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

static MCU0_TOPICS: [TopicSpec; 4] = [
    topic("elect.el.0", 32, COORDINATOR_LEASE_LEN),
    topic("elect.ea.0", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("elect.fault.0", 16, MCU_FAULT_LEN),
    topic("elect.tags.0", 64, 1_024),
];
static MCU0_SUBS: [SubscribeSpec; 8] = [
    SubscribeSpec::new("elect.el.1"),
    SubscribeSpec::new("elect.el.2"),
    SubscribeSpec::new("elect.el.3"),
    SubscribeSpec::new("elect.el.4"),
    SubscribeSpec::new("elect.ea.1"),
    SubscribeSpec::new("elect.ea.2"),
    SubscribeSpec::new("elect.ea.3"),
    SubscribeSpec::new("elect.ea.4"),
];

static PEER_TOPICS: [[TopicSpec; 2]; 4] = [
    [
        topic("elect.el.1", 32, COORDINATOR_LEASE_LEN),
        topic("elect.ea.1", 32, COORDINATOR_VOTE_ACK_LEN),
    ],
    [
        topic("elect.el.2", 32, COORDINATOR_LEASE_LEN),
        topic("elect.ea.2", 32, COORDINATOR_VOTE_ACK_LEN),
    ],
    [
        topic("elect.el.3", 32, COORDINATOR_LEASE_LEN),
        topic("elect.ea.3", 32, COORDINATOR_VOTE_ACK_LEN),
    ],
    [
        topic("elect.el.4", 32, COORDINATOR_LEASE_LEN),
        topic("elect.ea.4", 32, COORDINATOR_VOTE_ACK_LEN),
    ],
];

static PEER_SUBS: [[SubscribeSpec; 10]; 4] = [
    [
        SubscribeSpec::new("elect.el.0"),
        SubscribeSpec::new("elect.el.2"),
        SubscribeSpec::new("elect.el.3"),
        SubscribeSpec::new("elect.el.4"),
        SubscribeSpec::new("elect.ea.0"),
        SubscribeSpec::new("elect.ea.2"),
        SubscribeSpec::new("elect.ea.3"),
        SubscribeSpec::new("elect.ea.4"),
        SubscribeSpec::new("elect.fault.0"),
        SubscribeSpec::new("elect.tags.0"),
    ],
    [
        SubscribeSpec::new("elect.el.0"),
        SubscribeSpec::new("elect.el.1"),
        SubscribeSpec::new("elect.el.3"),
        SubscribeSpec::new("elect.el.4"),
        SubscribeSpec::new("elect.ea.0"),
        SubscribeSpec::new("elect.ea.1"),
        SubscribeSpec::new("elect.ea.3"),
        SubscribeSpec::new("elect.ea.4"),
        SubscribeSpec::new("elect.fault.0"),
        SubscribeSpec::new("elect.tags.0"),
    ],
    [
        SubscribeSpec::new("elect.el.0"),
        SubscribeSpec::new("elect.el.1"),
        SubscribeSpec::new("elect.el.2"),
        SubscribeSpec::new("elect.el.4"),
        SubscribeSpec::new("elect.ea.0"),
        SubscribeSpec::new("elect.ea.1"),
        SubscribeSpec::new("elect.ea.2"),
        SubscribeSpec::new("elect.ea.4"),
        SubscribeSpec::new("elect.fault.0"),
        SubscribeSpec::new("elect.tags.0"),
    ],
    [
        SubscribeSpec::new("elect.el.0"),
        SubscribeSpec::new("elect.el.1"),
        SubscribeSpec::new("elect.el.2"),
        SubscribeSpec::new("elect.el.3"),
        SubscribeSpec::new("elect.ea.0"),
        SubscribeSpec::new("elect.ea.1"),
        SubscribeSpec::new("elect.ea.2"),
        SubscribeSpec::new("elect.ea.3"),
        SubscribeSpec::new("elect.fault.0"),
        SubscribeSpec::new("elect.tags.0"),
    ],
];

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

fn topics_ready<const N: usize>(t: &Topics<N>, want_subs: u32) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) == want_subs)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

fn elector_cfg() -> ElectorConfig {
    ElectorConfig {
        lease_ttl_ms: 2_000,
        renew_period_ms: 250,
        claim_retry_ms: 35,
        quorum_size: 3, // Strict 3-of-5 majority quorum.
    }
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub start: AtomicBool,
    pub stop: AtomicBool,
    /// Command from harness to MCU 0: 0=idle, 1=inject fault, 2=clear fault, 3=inject stale claim,
    /// 4=start higher-term rejoin claim.
    pub mcu0_cmd: AtomicU32,
    pub mcu0_cmd_ack: AtomicU32,
    /// Bitmask of MCUs currently holding `CoordinatorRole::Coordinator`.
    pub coord_mask: AtomicU32,
    /// Incremented if two MCUs ever hold `Coordinator` simultaneously.
    pub split_brain_ticks: AtomicU32,
    /// Current `elected_peer_id` reported by each MCU.
    pub elected: [AtomicU32; BOARDS],
    /// Whether each peer has cleared `101` from its faulted list (`seq` counter).
    pub peer_fault_cleared_cnt: [AtomicU32; 4],
    /// Stale-term denials observed by MCU 0.
    pub stale_denials_rx: AtomicU32,
    /// Timestamp when MCU 0 injected a fault (for failover latency).
    pub fault_inject_us: AtomicU64,
    /// Timestamp when MCU 1 promoted to Coordinator after fault.
    pub failover_done_us: AtomicU64,
    /// Timestamp when MCU 0 started higher-term handoff claim.
    pub handoff_start_us: AtomicU64,
    /// Timestamp when MCU 0 promoted back to Coordinator.
    pub handoff_done_us: AtomicU64,
    pub peer_tags_ok: [AtomicU32; 4],
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn update_coord_bit(&self, idx: usize, is_coord: bool) {
        let bit = 1_u32 << idx;
        if is_coord {
            let prev = self.coord_mask.fetch_or(bit, Ordering::AcqRel);
            if (prev & !bit) != 0 {
                self.split_brain_ticks.fetch_add(1, Ordering::AcqRel);
            }
        } else {
            self.coord_mask.fetch_and(!bit, Ordering::AcqRel);
        }
    }

    pub fn all_agree_on(&self, peer_id: u32) -> bool {
        self.elected
            .iter()
            .all(|e| e.load(Ordering::Acquire) == peer_id)
    }

    pub fn healthy_peers_agree_on(&self, peer_id: u32) -> bool {
        self.elected[1..]
            .iter()
            .all(|e| e.load(Ordering::Acquire) == peer_id)
    }

    pub fn min_fault_cleared_cnt(&self) -> u32 {
        self.peer_fault_cleared_cnt
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_tags_ok(&self) -> u32 {
        self.peer_tags_ok
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }
}

pub struct Mcu0Report {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub tag_pub: DenseTagPubStats,
}

pub struct PeerElectReport {
    pub peer_id: u32,
    pub port: PortStats,
    pub elector: ElectorStats,
    pub tag_sub: DenseTagSubStats,
    pub tag_lat_us: Vec<u64>,
}

pub fn spawn_mcu0_primary(addr: SocketAddr, sh: Arc<Shared>) -> JoinHandle<Mcu0Report> {
    spawn(move || {
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "elect-eth-0");
        let mut topics = Topics::<4>::new(&MCU0_TOPICS);
        let mut subs = Subscriptions::<8>::new(&MCU0_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[0], PRIORITIES[0], elector_cfg());
        let mut fpub = McuFaultPublisher::new(PEER_IDS[0]);
        let mut tpub = DenseTagPublisher::new(PEER_IDS[0], 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_stale_probe: Option<CoordinatorLeaseFrame> = None;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut last_cmd_seen = 0_u32;
        let mut fault_seq = 0_u16;
        let boot = Instant::now();

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.topic < 4 {
                        let _ = elector.ingest_lease(s.payload, now_ms);
                    } else {
                        if let Ok(ack) = CoordinatorVoteAckFrame::decode(s.payload)
                            && ack.candidate_id == PEER_IDS[0]
                            && ack.status == CoordinatorVoteStatus::DeniedStaleTerm
                        {
                            sh.stale_denials_rx.fetch_add(1, Ordering::AcqRel);
                        }
                        let was_coord = elector.is_coordinator();
                        let _ = elector.ingest_vote_ack(s.payload, now_ms);
                        if !was_coord && elector.is_coordinator() {
                            sh.handoff_done_us.store(now_host_us(), Ordering::Release);
                        }
                    }
                    sh.update_coord_bit(0, elector.is_coordinator());
                    sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready(&topics, 4) && subs_ready(&subs) {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let host_us = now_host_us();
                let cmd = sh.mcu0_cmd.load(Ordering::Acquire);
                if cmd != last_cmd_seen {
                    last_cmd_seen = cmd;
                    let kind = cmd & 0xFF;
                    match kind {
                        1 => {
                            // Inject Critical fault: step down locally BEFORE publishing fault!
                            fault_seq += 1;
                            sh.fault_inject_us.store(host_us, Ordering::Release);
                            let _ = elector.set_peer_faulted(PEER_IDS[0], true, now_ms, host_us);
                            sh.update_coord_bit(0, elector.is_coordinator());
                            sh.elected[0]
                                .store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                            let _ = fpub.report(
                                McuFaultCode::CsiTimeout,
                                FaultSeverity::Critical,
                                0xDEAD_0101,
                                fault_seq,
                                host_us,
                                "csi0 timeout",
                            );
                        }
                        2 => {
                            // Clear fault cleanly (stay follower until stale probe runs).
                            let _ = elector.set_peer_faulted(PEER_IDS[0], false, now_ms, host_us);
                            let _ =
                                fpub.report_cleared(McuFaultCode::CsiTimeout, host_us, "recovered");
                        }
                        3 => {
                            // Inject stale-term claim (term=1 < active term >= 2).
                            pending_stale_probe = Some(CoordinatorLeaseFrame {
                                candidate_peer_id: PEER_IDS[0],
                                term: 1,
                                priority: PRIORITIES[0],
                                lease_ttl_ms: 2_000,
                                health_flags: ELECT_HEALTH_OK,
                                state: CoordinatorLeaseState::Claim,
                                timestamp_us: host_us,
                            });
                        }
                        4 => {
                            // Start higher-term rejoin / clean step-down handoff!
                            sh.handoff_start_us.store(host_us, Ordering::Release);
                            elector.start_claim(now_ms, host_us);
                        }
                        _ => {}
                    }
                    sh.mcu0_cmd_ack.store(cmd, Ordering::Release);
                }

                let _ = elector.tick(now_ms, host_us);
                sh.update_coord_bit(0, elector.is_coordinator());
                sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);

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
                        Lane::Urgent => {
                            let hns = now_host_us() * 1_000;
                            if fpub.poll(&mut topics, link, (2, 0), hns).unwrap_or(false) {
                                return Ok(true);
                            }
                            if let Some(stale) = pending_stale_probe
                                && link.is_free()
                                && topics.is_open(0)
                            {
                                let mut buf = [0_u8; COORDINATOR_LEASE_LEN];
                                if stale.encode(&mut buf).is_ok()
                                    && topics.publish(link, 0, 0, hns, &buf).is_ok()
                                {
                                    pending_stale_probe = None;
                                    return Ok(true);
                                }
                            }
                            if elector
                                .poll_lease_wanted(&mut topics, link, (0, 0), hns)
                                .unwrap_or(false)
                            {
                                return Ok(true);
                            }
                            Ok(elector
                                .poll_vote_ack_wanted(&mut topics, link, (1, 0), hns)
                                .unwrap_or(false))
                        }
                        Lane::High => {
                            if let Some((cap_us, ref entries)) = pending_tags
                                && tpub
                                    .publish_entries_wanted(
                                        &mut topics,
                                        link,
                                        (3, 0),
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
                        Lane::Bulk => Ok(false),
                    })
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        sh.update_coord_bit(0, false);
        Mcu0Report {
            port: port.stats(),
            elector: elector.stats(),
            tag_pub: tpub.stats(),
        }
    })
}

struct PeerElectState {
    pidx: usize, // 0..4 for MCU 1..4
    topics: Topics<2>,
    subs: Subscriptions<10>,
    elector: FleetCoordinatorElector<8>,
    tsub: DenseTagSubscriber,
    tag_lat_us: Vec<u64>,
}

impl PeerElectState {
    fn new(pidx: usize) -> Self {
        let board_idx = pidx + 1;
        Self {
            pidx,
            topics: Topics::new(&PEER_TOPICS[pidx]),
            subs: Subscriptions::new(&PEER_SUBS[pidx]),
            elector: FleetCoordinatorElector::new(
                PEER_IDS[board_idx],
                PRIORITIES[board_idx],
                elector_cfg(),
            ),
            tsub: DenseTagSubscriber::new(),
            tag_lat_us: Vec::with_capacity(256),
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, now_ms: u32, sh: &Shared) {
        let _ = self.topics.handle(frame);
        let board_idx = self.pidx + 1;
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic < 4 {
                let _ = self.elector.ingest_lease(s.payload, now_ms);
            } else if s.topic < 8 {
                let was_coord = self.elector.is_coordinator();
                let _ = self.elector.ingest_vote_ack(s.payload, now_ms);
                if !was_coord && self.elector.is_coordinator() && board_idx == 1 {
                    sh.failover_done_us.store(now_host_us(), Ordering::Release);
                }
            } else if s.topic == 8 {
                let now_us = now_host_us();
                if let Ok(f) = orion_wire::McuFaultFrame::decode(s.payload) {
                    let _ = self.elector.observe_fault(&f, now_ms, now_us);
                    if f.severity == FaultSeverity::Cleared {
                        sh.peer_fault_cleared_cnt[self.pidx].fetch_add(1, Ordering::AcqRel);
                    }
                }
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                self.tag_lat_us
                    .push(now_host_us().saturating_sub(view.header().capture_ts_us));
                sh.peer_tags_ok[self.pidx].store(self.tsub.stats().frames_ok, Ordering::Release);
            }
            sh.update_coord_bit(board_idx, self.elector.is_coordinator());
            sh.elected[board_idx].store(
                self.elector.elected_peer_id().unwrap_or(0),
                Ordering::Release,
            );
        }
    }

    fn into_report(self, port: PortStats) -> PeerElectReport {
        PeerElectReport {
            peer_id: PEER_IDS[self.pidx + 1],
            port,
            elector: self.elector.stats(),
            tag_sub: self.tsub.stats(),
            tag_lat_us: self.tag_lat_us,
        }
    }
}

pub fn spawn_tcp_elect_peer(
    pidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
) -> JoinHandle<PeerElectReport> {
    spawn(move || {
        let name = match pidx {
            0 => "elect-usbncm-1",
            1 => "elect-wifi-2",
            _ => "elect-wifi-3",
        };
        let mut port = SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), name);
        let mut st = PeerElectState::new(pidx);
        let board_idx = pidx + 1;
        let boot = Instant::now();
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready(&st.topics, 4) && subs_ready(&st.subs) {
                sh.ready[board_idx].store(true, Ordering::Release);
            }
            if sh.start.load(Ordering::Acquire) {
                let _ = st.elector.tick(now_ms, now_host_us());
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .elector
                        .poll_lease_wanted(&mut st.topics, link, (0, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    Ok(st
                        .elector
                        .poll_vote_ack_wanted(&mut st.topics, link, (1, 0), hns)
                        .unwrap_or(false))
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        sh.update_coord_bit(board_idx, false);
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_elect_peer(
    pidx: usize,
    master: File,
    sh: Arc<Shared>,
) -> JoinHandle<PeerElectReport> {
    spawn(move || {
        let mut port =
            StreamPort::<PollPty, MCU_RX, MCU_TX, 512>::new(PollPty::new(master), "elect-uart-4");
        let mut st = PeerElectState::new(pidx);
        let board_idx = pidx + 1;
        let boot = Instant::now();
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready(&st.topics, 4) && subs_ready(&st.subs) {
                sh.ready[board_idx].store(true, Ordering::Release);
            }
            if sh.start.load(Ordering::Acquire) {
                let _ = st.elector.tick(now_ms, now_host_us());
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .elector
                        .poll_lease_wanted(&mut st.topics, link, (0, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    Ok(st
                        .elector
                        .poll_vote_ack_wanted(&mut st.topics, link, (1, 0), hns)
                        .unwrap_or(false))
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        sh.update_coord_bit(board_idx, false);
        st.into_report(port.stats())
    })
}
