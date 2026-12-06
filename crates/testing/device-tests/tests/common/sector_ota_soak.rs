//! Reusable MCU runners for the 5-MCU Mixed-Transport 4-Sector Delta OTA (`"OD"` v1 / `"OA"` v1:
//! `WriteData` + `CopyBase` + `EraseFF`, simulated dropped & tampered chunk selective-ACK retry,
//! and tampered-target-CRC atomic commit refusal) + Concurrent 60 Hz Detections (`Lane::High`) soak.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion::topics::SampleTime;
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, Field, FieldType, MemSectorFlash,
    OTA_ACK_LEN, OTA_CHUNK_MAX_WIRE_LEN, OTA_SECTOR_BYTES, OtaDeltaChunkFrame, OtaDeltaError,
    OtaDeltaEvent, OtaDeltaRxStats, SectorOtaPublisher, SectorOtaSubStats, SectorOtaSubscriber,
    SubscribeSpec, SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics,
    plan_sector_delta, tag_family,
};

use super::clock::ClockHandle;
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const PEERS: usize = BOARDS - 1;
pub const HOST_NODE_ID: u32 = 101;
pub const PEER_NODE_IDS: [u32; PEERS] = [102, 103, 104, 105];
pub const BAD_TARGET_SESSION_ID: u32 = 9_000;

const HOST_RX: usize = 4_096;
const HOST_TX: usize = 2_048;
const PEER_RX: usize = 8_192;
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
    topic("ota.sector.chunks", 64, OTA_CHUNK_MAX_WIRE_LEN),
    topic("ota.sector.tags", 64, 1_024),
];
static HOST_SUBS: [SubscribeSpec; PEERS] = [
    SubscribeSpec::new("ota.sector.ack.0"),
    SubscribeSpec::new("ota.sector.ack.1"),
    SubscribeSpec::new("ota.sector.ack.2"),
    SubscribeSpec::new("ota.sector.ack.3"),
];
static PEER_ACK_TOPICS: [[TopicSpec; 1]; PEERS] = [
    [topic("ota.sector.ack.0", 32, OTA_ACK_LEN)],
    [topic("ota.sector.ack.1", 32, OTA_ACK_LEN)],
    [topic("ota.sector.ack.2", 32, OTA_ACK_LEN)],
    [topic("ota.sector.ack.3", 32, OTA_ACK_LEN)],
];
static PEER_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("ota.sector.chunks"),
    SubscribeSpec::new("ota.sector.tags"),
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

pub fn make_base_image() -> [[u8; OTA_SECTOR_BYTES]; 4] {
    let mut base = [[0_u8; OTA_SECTOR_BYTES]; 4];
    for (s, sec) in base.iter_mut().enumerate() {
        for (i, b) in sec.iter_mut().enumerate() {
            *b = ((s * 31 + i * 11 + 5) & 0xFF) as u8;
        }
    }
    base
}

/// Deterministic 4-sector target for `session_id`:
/// - Sector 0: modified (`WriteData`)
/// - Sector 1: unchanged (`CopyBase`)
/// - Sector 2: erased `0xFF` (`EraseFF`)
/// - Sector 3: modified (`WriteData`)
pub fn make_target_image(
    base: &[[u8; OTA_SECTOR_BYTES]; 4],
    session_id: u32,
) -> [[u8; OTA_SECTOR_BYTES]; 4] {
    let salt = (session_id & 0xFF) as usize;
    let mut target = *base;
    for (i, b) in target[0].iter_mut().enumerate() {
        *b = ((i * 23 + salt * 13 + 0x33) & 0xFF) as u8;
    }
    // Sector 1 stays identical to base[1] -> CopyBase.
    target[2].fill(0xFF); // Sector 2 -> EraseFF.
    for (i, b) in target[3].iter_mut().enumerate() {
        *b = ((i * 47 + salt * 17 + 0xA9) & 0xFF) as u8;
    }
    target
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
    pub peer_commits: [AtomicU32; PEERS],
    pub peer_bad_target_refused: [AtomicU32; PEERS],
    pub peer_tags_ok: [AtomicU32; PEERS],
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn min_commits(&self) -> u32 {
        self.peer_commits
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_bad_target_refused(&self) -> u32 {
        self.peer_bad_target_refused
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

pub struct OtaHostReport {
    pub port: PortStats,
    pub tag_pub: DenseTagPubStats,
    pub valid_sessions_done: u32,
    pub bad_target_rejected_peers: usize,
    pub total_chunks_sent: u32,
    pub total_retransmits: u32,
    pub total_injected_drops: u32,
    pub total_injected_tampers: u32,
    pub acks_bad: u32,
    pub session_commit_lat_us: Vec<u64>,
}

pub struct PeerOtaReport {
    pub node_id: u32,
    pub port: PortStats,
    pub ota_rx: OtaDeltaRxStats,
    pub ota_sub: SectorOtaSubStats,
    pub tag_sub: DenseTagSubStats,
    pub chunk_lat_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
    pub image_mismatches: u32,
    pub committed_session: Option<(u32, u16, u32)>,
    pub flash_aborts: u32,
}

fn build_publisher(
    base: &[[u8; OTA_SECTOR_BYTES]; 4],
    session_id: u32,
    corrupt_target_crc: bool,
) -> (SectorOtaPublisher<4, PEERS>, [[u8; OTA_SECTOR_BYTES]; 4]) {
    let target = make_target_image(base, session_id);
    let mut plan = plan_sector_delta::<4>(base, &target).expect("4-sector plan");
    if corrupt_target_crc {
        plan.target_crc32c ^= 0x55AA_55AA;
    }
    let mut opub =
        SectorOtaPublisher::<4, PEERS>::new(session_id, plan, PEERS, 1_024, 30).expect("publisher");
    if !corrupt_target_crc {
        opub.inject_drop_once(0, 1);
        opub.inject_tamper_once(3, 2);
    }
    (opub, target)
}

pub fn spawn_ota_host(
    addr: SocketAddr,
    valid_sessions: u32,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<OtaHostReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, HOST_RX, HOST_TX>::client(PollTcp::connect(addr), "ota-host-0");
        let mut topics = Topics::<2>::new(&HOST_TOPICS);
        let mut subs = Subscriptions::<PEERS>::new(&HOST_SUBS);
        let mut tpub = DenseTagPublisher::new(HOST_NODE_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let base = make_base_image();
        let mut cur_session_idx = 0_u32;
        let mut in_bad_target_phase = false;
        let (mut opub, mut target) = build_publisher(&base, 1, false);
        let mut session_start_us = 0_u64;

        let mut total_chunks_sent = 0_u32;
        let mut total_retransmits = 0_u32;
        let mut total_injected_drops = 0_u32;
        let mut total_injected_tampers = 0_u32;
        let mut total_acks_bad = 0_u32;
        let mut valid_sessions_done = 0_u32;
        let mut bad_target_rejected_peers = 0_usize;
        let mut session_commit_lat_us = Vec::with_capacity(valid_sessions as usize);

        let mut next_tag_us = 0_u64;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let _ = opub.ingest_ack(s.payload);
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
                let sim_us = clk.now_us();
                let host_us = now_host_us();
                if session_start_us == 0 {
                    session_start_us = host_us;
                }

                // Check session transitions.
                if !in_bad_target_phase && opub.all_committed() {
                    session_commit_lat_us.push(host_us.saturating_sub(session_start_us));
                    let st = opub.stats();
                    total_chunks_sent += st.chunks_sent;
                    total_retransmits += st.retransmits + st.timeout_retransmits;
                    total_injected_drops += st.injected_drops;
                    total_injected_tampers += st.injected_tampers;
                    total_acks_bad += st.acks_bad;
                    valid_sessions_done += 1;
                    cur_session_idx += 1;
                    if cur_session_idx < valid_sessions {
                        let next_sid = cur_session_idx + 1;
                        let (np, nt) = build_publisher(&base, next_sid, false);
                        opub = np;
                        target = nt;
                        session_start_us = host_us;
                    } else {
                        in_bad_target_phase = true;
                        let (np, nt) = build_publisher(&base, BAD_TARGET_SESSION_ID, true);
                        opub = np;
                        target = nt;
                        session_start_us = host_us;
                    }
                } else if in_bad_target_phase
                    && opub.all_finished()
                    && !sh.host_done.load(Ordering::Acquire)
                {
                    let st = opub.stats();
                    total_chunks_sent += st.chunks_sent;
                    total_retransmits += st.retransmits + st.timeout_retransmits;
                    total_acks_bad += st.acks_bad;
                    bad_target_rejected_peers = opub.rejected_peers();
                    sh.host_done.store(true, Ordering::Release);
                }

                if pending_tags.is_none() && (next_tag_us == 0 || sim_us >= next_tag_us) {
                    pending_tags = Some((host_us, make_tags_16(tpub.next_seq())));
                    next_tag_us = if next_tag_us == 0 || sim_us > next_tag_us + TAG_PERIOD_US * 2 {
                        sim_us + TAG_PERIOD_US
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
                            if sh.host_done.load(Ordering::Acquire) {
                                return Ok(false);
                            }
                            let ts_us = now_host_us();
                            Ok(opub
                                .poll_wanted(
                                    &mut topics,
                                    link,
                                    (0, 0),
                                    &target,
                                    now_ms,
                                    ts_us,
                                    ts_us * 1_000,
                                )
                                .unwrap_or(false))
                        }
                    })
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        OtaHostReport {
            port: port.stats(),
            tag_pub: tpub.stats(),
            valid_sessions_done,
            bad_target_rejected_peers,
            total_chunks_sent,
            total_retransmits,
            total_injected_drops,
            total_injected_tampers,
            acks_bad: total_acks_bad,
            session_commit_lat_us,
        }
    })
}

struct PeerState {
    pidx: usize,
    topics: Topics<1>,
    subs: Subscriptions<2>,
    osub: SectorOtaSubscriber<4>,
    tsub: DenseTagSubscriber,
    base: [[u8; OTA_SECTOR_BYTES]; 4],
    flash: MemSectorFlash<4>,
    chunk_lat_us: Vec<u64>,
    tag_lat_us: Vec<u64>,
    image_mismatches: u32,
}

impl PeerState {
    fn new(pidx: usize) -> Self {
        let base = make_base_image();
        Self {
            pidx,
            topics: Topics::new(&PEER_ACK_TOPICS[pidx]),
            subs: Subscriptions::new(&PEER_SUBS),
            osub: SectorOtaSubscriber::new(PEER_NODE_IDS[pidx]),
            tsub: DenseTagSubscriber::new(),
            base,
            flash: MemSectorFlash::new(base),
            chunk_lat_us: Vec::with_capacity(256),
            tag_lat_us: Vec::with_capacity(256),
            image_mismatches: 0,
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, sh: &Shared) {
        let _ = self.topics.handle(frame);
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic == 0 {
                if let Ok(decoded) = OtaDeltaChunkFrame::decode(s.payload) {
                    self.chunk_lat_us
                        .push(now_host_us().saturating_sub(decoded.header.timestamp_us));
                }
                match self.osub.ingest(s.payload, &mut self.flash) {
                    Ok(OtaDeltaEvent::Committed { session_id, .. }) => {
                        let expected = make_target_image(&self.base, session_id);
                        if self.flash.target != expected {
                            self.image_mismatches += 1;
                        }
                        sh.peer_commits[self.pidx]
                            .store(self.osub.rx_stats().commits_ok, Ordering::Release);
                    }
                    Err(OtaDeltaError::BadTargetCrc) => {
                        sh.peer_bad_target_refused[self.pidx]
                            .store(self.osub.rx_stats().bad_target_crc, Ordering::Release);
                    }
                    _ => {}
                }
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                self.tag_lat_us
                    .push(now_host_us().saturating_sub(view.header().capture_ts_us));
                sh.peer_tags_ok[self.pidx].store(self.tsub.stats().frames_ok, Ordering::Release);
            }
        }
    }

    fn into_report(self, port: PortStats) -> PeerOtaReport {
        PeerOtaReport {
            node_id: PEER_NODE_IDS[self.pidx],
            port,
            ota_rx: self.osub.rx_stats(),
            ota_sub: self.osub.sub_stats(),
            tag_sub: self.tsub.stats(),
            chunk_lat_us: self.chunk_lat_us,
            tag_lat_us: self.tag_lat_us,
            image_mismatches: self.image_mismatches,
            committed_session: self.flash.committed,
            flash_aborts: self.flash.aborts,
        }
    }
}

pub fn spawn_tcp_peer(
    pidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<PeerOtaReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = match pidx {
            0 => "ota-usbncm-1",
            1 => "ota-wifi-2",
            _ => "ota-wifi-3",
        };
        let mut port =
            SocketPort::<PollTcp, PEER_RX, PEER_TX>::client(PollTcp::connect(addr), name);
        let mut st = PeerState::new(pidx);
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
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
                    .osub
                    .poll_ack_wanted(&mut st.topics, link, (0, 0), hns)
                    .unwrap_or(false))
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_peer(
    pidx: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<PeerOtaReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            StreamPort::<PollPty, PEER_RX, PEER_TX, 512>::new(PollPty::new(master), "ota-uart-4");
        let mut st = PeerState::new(pidx);
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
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
                    .osub
                    .poll_ack_wanted(&mut st.topics, link, (0, 0), hns)
                    .unwrap_or(false))
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}
