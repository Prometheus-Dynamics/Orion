//! Reusable MCU runners for the 5-MCU Mixed-Transport Term-Gated Synchronized Camera Trigger &
//! Exposure-Lock Pulse (`"TS"`/`"TA"` v1 + `FleetTriggerScheduler` + `TriggerSyncSubscriber`) +
//! Concurrent 60 Hz Detections (`Lane::High`) soak test.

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
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, FLAG_LOCK_EXPOSURE, FLAG_LOCK_GAIN,
    FLAG_STROBE, FaultSeverity, Field, FieldType, FleetTriggerScheduler, MCU_FAULT_LEN,
    McuFaultCode, McuFaultFrame, McuFaultPublisher, SubscribeSpec, SubscriptionHeard,
    SubscriptionState, Subscriptions, TRIGGER_ACK_LEN, TRIGGER_SYNC_LEN, TopicSpec, Topics,
    TriggerAckStatus, TriggerSchedStats, TriggerScheduleConfig, TriggerSubStats, TriggerSyncFrame,
    TriggerSyncSubscriber, tag_family,
};

use super::clock::ClockHandle;
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const COORD_PEER_ID: u32 = 101;
pub const COORD_TERM: u32 = 2;
pub const PEER_IDS: [u32; 4] = [102, 103, 104, 105];
pub const STALE_TRIGGER_SEQ: u32 = 900_001;
pub const LATE_TRIGGER_SEQ: u32 = 900_002;
pub const EXP_INITIAL_US: u32 = 1_200;
pub const GAIN_INITIAL_Q8: u16 = 384;
pub const EXP_UPDATED_US: u32 = 2_400;
pub const GAIN_UPDATED_Q8: u16 = 512;
pub const TRIG_FLAGS: u16 = FLAG_LOCK_EXPOSURE | FLAG_STROBE | FLAG_LOCK_GAIN;

const MCU_RX: usize = 4_096;
const MCU_TX: usize = 2_048;
const TRIG_PERIOD_US: u64 = 33_333; // 30 Hz synchronized triggers.
const TAG_PERIOD_US: u64 = 16_666; // 60 Hz concurrent detections.
const LEAD_TIME_US: u64 = 15_000; // 15 ms future capture lead time.
const MAX_LATE_US: u32 = 2_000; // 2 ms late grace tolerance.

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

static MCU0_TOPICS: [TopicSpec; 3] = [
    topic("trig.sync.0", 64, TRIGGER_SYNC_LEN),
    topic("trig.fault.0", 16, MCU_FAULT_LEN),
    topic("trig.tags.0", 64, 1_024),
];
static MCU0_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new("trig.ack.0"),
    SubscribeSpec::new("trig.ack.1"),
    SubscribeSpec::new("trig.ack.2"),
    SubscribeSpec::new("trig.ack.3"),
];

static PEER_TOPICS: [[TopicSpec; 1]; 4] = [
    [topic("trig.ack.0", 64, TRIGGER_ACK_LEN)],
    [topic("trig.ack.1", 64, TRIGGER_ACK_LEN)],
    [topic("trig.ack.2", 64, TRIGGER_ACK_LEN)],
    [topic("trig.ack.3", 64, TRIGGER_ACK_LEN)],
];
static PEER_SUBS: [SubscribeSpec; 3] = [
    SubscribeSpec::new("trig.sync.0"),
    SubscribeSpec::new("trig.fault.0"),
    SubscribeSpec::new("trig.tags.0"),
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

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub start: AtomicBool,
    pub stop: AtomicBool,
    /// Harness command to MCU 0:
    /// 1 = inject stale-term + late-expired probes,
    /// 2 = inject Critical McuFaultFrame targeting Peer 3 (105),
    /// 3 = clear fault on Peer 3 + switch exposure lock to UPDATED.
    pub mcu0_cmd: AtomicU32,
    pub mcu0_cmd_ack: AtomicU32,
    /// Total 4/4 or 3/4+1faulted converged trigger cycles observed by coordinator.
    pub cycles_done_full: AtomicU32,
    pub cycles_done_faulted: AtomicU32,
    pub acks_stale_rx: AtomicU32,
    pub acks_late_rx: AtomicU32,
    pub acks_faulted_rx: AtomicU32,
    pub peer3_is_faulted: AtomicBool,
    pub peer_tags_ok: [AtomicU32; 4],
    /// How many triggers each peer has heard: the coordinator holds the clock for them.
    pub peer_trigs_heard: [AtomicU32; 4],
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    /// How many triggers every peer has heard.
    pub fn min_trigs_heard(&self) -> u32 {
        self.peer_trigs_heard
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

pub struct Mcu0TrigReport {
    pub port: PortStats,
    pub sched: TriggerSchedStats,
    pub tag_pub: DenseTagPubStats,
    pub inter_cam_skew_us: Vec<u64>,
    pub ack_lat_us: Vec<u64>,
}

pub struct PeerTrigReport {
    pub peer_id: u32,
    pub port: PortStats,
    pub sub: TriggerSubStats,
    pub tag_sub: DenseTagSubStats,
    pub trig_delivery_us: Vec<u64>,
    pub capture_skew_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
    pub final_exposure_lock: (u32, u16, u16),
}

pub fn spawn_mcu0_coordinator(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu0TrigReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "trig-eth-0");
        let mut topics = Topics::<3>::new(&MCU0_TOPICS);
        let mut subs = Subscriptions::<4>::new(&MCU0_SUBS);
        let mut sched = FleetTriggerScheduler::<4>::new(
            COORD_PEER_ID,
            COORD_TERM,
            TriggerScheduleConfig {
                lead_time_us: LEAD_TIME_US,
                exposure_us: EXP_INITIAL_US,
                gain_q8: GAIN_INITIAL_Q8,
                flags: TRIG_FLAGS,
            },
        );
        // Fault publisher impersonates Peer 3 (node 105) so Peer 3 applies the fault gate.
        let mut fpub = McuFaultPublisher::new(PEER_IDS[3]);
        let mut tpub = DenseTagPublisher::new(COORD_PEER_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut inter_cam_skew_us = Vec::with_capacity(256);
        let mut ack_lat_us = Vec::with_capacity(1_024);
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_trig_us = 0_u64;
        let mut next_tag_us = 0_u64;
        let mut last_cmd_seen = 0_u32;
        let mut triggers = 0_u32;
        let mut fault_seq = 0_u16;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok((ack, summary)) = sched.ingest_ack(s.payload)
                {
                    match ack.status {
                        TriggerAckStatus::Captured => {
                            ack_lat_us.push(clk_us.saturating_sub(ack.actual_capture_ts_us));
                        }
                        TriggerAckStatus::StaleTermRejected => {
                            sh.acks_stale_rx.fetch_add(1, Ordering::AcqRel);
                        }
                        TriggerAckStatus::LateDropped => {
                            sh.acks_late_rx.fetch_add(1, Ordering::AcqRel);
                        }
                        TriggerAckStatus::FaultedSkipped => {
                            sh.acks_faulted_rx.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                    if let Some(sum) = summary {
                        let total = sum.captured_peers
                            + sum.late_peers
                            + sum.stale_peers
                            + sum.faulted_peers;
                        if total == 4 && sum.captured_peers == 4 {
                            inter_cam_skew_us.push(u64::from(sum.inter_cam_skew_us));
                            sh.cycles_done_full.fetch_add(1, Ordering::AcqRel);
                        } else if total == 4 && sum.captured_peers == 3 && sum.faulted_peers == 1 {
                            inter_cam_skew_us.push(u64::from(sum.inter_cam_skew_us));
                            sh.cycles_done_faulted.fetch_add(1, Ordering::AcqRel);
                        }
                    }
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
                    match cmd & 0xFF {
                        1 => {
                            // Inject 1 stale-term probe + 1 late/expired probe.
                            sched.schedule_raw(TriggerSyncFrame {
                                coordinator_peer_id: 199,
                                term: COORD_TERM - 1,
                                trigger_seq: STALE_TRIGGER_SEQ,
                                target_capture_ts_us: clk_us.saturating_add(LEAD_TIME_US),
                                exposure_us: EXP_INITIAL_US,
                                gain_q8: GAIN_INITIAL_Q8,
                                flags: TRIG_FLAGS,
                            });
                            sched.schedule_raw(TriggerSyncFrame {
                                coordinator_peer_id: COORD_PEER_ID,
                                term: COORD_TERM,
                                trigger_seq: LATE_TRIGGER_SEQ,
                                target_capture_ts_us: clk_us.saturating_sub(8_000).max(1),
                                exposure_us: EXP_INITIAL_US,
                                gain_q8: GAIN_INITIAL_Q8,
                                flags: TRIG_FLAGS,
                            });
                            triggers += 2;
                        }
                        2 => {
                            fault_seq += 1;
                            let _ = fpub.report(
                                McuFaultCode::CsiTimeout,
                                FaultSeverity::Critical,
                                0xDEAD_0105,
                                fault_seq,
                                host_us,
                                "peer3 csi stall",
                            );
                        }
                        3 => {
                            sched.set_exposure_lock(EXP_UPDATED_US, GAIN_UPDATED_Q8, TRIG_FLAGS);
                            let _ =
                                fpub.report_cleared(McuFaultCode::CsiTimeout, host_us, "recovered");
                        }
                        _ => {}
                    }
                    sh.mcu0_cmd_ack.store(cmd, Ordering::Release);
                }

                if next_trig_us == 0 {
                    next_trig_us = clk_us;
                }
                if clk_us >= next_trig_us {
                    let _ = sched.schedule_next(clk_us);
                    triggers += 1;
                    next_trig_us = clk_us.saturating_add(TRIG_PERIOD_US);
                }

                if next_tag_us == 0 {
                    next_tag_us = clk_us;
                }
                if clk_us >= next_tag_us && pending_tags.is_none() {
                    let seq = tpub.stats().frames_sent.wrapping_add(1);
                    pending_tags = Some((host_us, make_tags_16(seq)));
                    next_tag_us = clk_us.saturating_add(TAG_PERIOD_US);
                }

                // Drain Urgent triggers & faults first, then High-lane 60 Hz tags.
                let _ = port.pump_burst_n(16, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = now_host_us() * 1_000;
                            if sched
                                .poll_trigger_wanted(&mut topics, link, (0, 0), hns)
                                .unwrap_or(false)
                            {
                                return Ok(true);
                            }
                            Ok(fpub.poll(&mut topics, link, (1, 0), hns).unwrap_or(false))
                        }
                        Lane::High => {
                            if let Some((cap_us, ref entries)) = pending_tags
                                && tpub
                                    .publish_entries_wanted(
                                        &mut topics,
                                        link,
                                        (2, 0),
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
            // The comm core that carries a trigger has no turn in the clock's barrier: starved on
            // a loaded machine while the MCUs' threads run, it would have the clock pass the
            // trigger's target while the trigger is still on its way, and a peer rightly drop
            // it as late. So the clock waits until every peer has heard every trigger.
            if sh.min_trigs_heard() >= triggers {
                clk.checkpoint();
            }
            std::thread::sleep(Duration::from_micros(250));
        }

        Mcu0TrigReport {
            port: port.stats(),
            sched: sched.stats(),
            tag_pub: tpub.stats(),
            inter_cam_skew_us,
            ack_lat_us,
        }
    })
}

pub fn spawn_tcp_trig_peer(
    peer_idx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<PeerTrigReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = match peer_idx {
            0 => "trig-ncm-1",
            1 => "trig-wifi-2",
            _ => "trig-wifi-3",
        };
        let mut port = SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), name);
        let mut topics = Topics::<1>::new(&PEER_TOPICS[peer_idx]);
        let mut subs = Subscriptions::<3>::new(&PEER_SUBS);
        let peer_id = PEER_IDS[peer_idx];
        let mut sub = TriggerSyncSubscriber::new(peer_id, MAX_LATE_US);
        sub.set_term_authority(COORD_TERM, Some(COORD_PEER_ID));
        let mut tag_sub = DenseTagSubscriber::new();

        let mut trig_delivery_us = Vec::with_capacity(256);
        let mut capture_skew_us = Vec::with_capacity(256);
        let mut tag_lat_us = Vec::with_capacity(512);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = now_host_us();
                    match s.topic {
                        0 => {
                            if s.time_ns > 0 {
                                trig_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                            }
                            if let Ok(orion_device_topics::TriggerRxOutcome::Captured(ev)) =
                                sub.ingest(s.payload, clk_us)
                            {
                                capture_skew_us.push(u64::from(ev.skew_us.unsigned_abs()));
                            }
                            sh.peer_trigs_heard[peer_idx].fetch_add(1, Ordering::AcqRel);
                        }
                        1 => {
                            if let Ok(fault) = McuFaultFrame::decode(s.payload) {
                                sub.observe_fault(&fault);
                            }
                        }
                        2 => {
                            if let Ok(view) = tag_sub.decode(s.payload) {
                                tag_lat_us.push(rx_us.saturating_sub(view.header().capture_ts_us));
                                sh.peer_tags_ok[peer_idx]
                                    .store(tag_sub.stats().frames_ok, Ordering::Release);
                            }
                        }
                        _ => {}
                    }
                }
            });

            if let Some(ev) = sub.poll_capture(clk_us) {
                capture_skew_us.push(u64::from(ev.skew_us.unsigned_abs()));
            }

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            let ack_ns = now_host_us() * 1_000;
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                Ok(sub
                    .poll_ack_wanted(&mut topics, link, (0, 0), ack_ns)
                    .unwrap_or(false))
            });

            if topics_ready(&topics, 1) && subs_ready(&subs) {
                sh.ready[peer_idx + 1].store(true, Ordering::Release);
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        PeerTrigReport {
            peer_id,
            port: port.stats(),
            sub: sub.stats(),
            tag_sub: tag_sub.stats(),
            trig_delivery_us,
            capture_skew_us,
            tag_lat_us,
            final_exposure_lock: sub.applied_exposure_lock(),
        }
    })
}

pub fn spawn_pty_trig_peer(
    peer_idx: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<PeerTrigReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            StreamPort::<PollPty, MCU_RX, MCU_TX>::new(PollPty::new(master), "trig-uart-4");
        let mut topics = Topics::<1>::new(&PEER_TOPICS[peer_idx]);
        let mut subs = Subscriptions::<3>::new(&PEER_SUBS);
        let peer_id = PEER_IDS[peer_idx];
        let mut sub = TriggerSyncSubscriber::new(peer_id, MAX_LATE_US);
        sub.set_term_authority(COORD_TERM, Some(COORD_PEER_ID));
        let mut tag_sub = DenseTagSubscriber::new();

        let mut trig_delivery_us = Vec::with_capacity(256);
        let mut capture_skew_us = Vec::with_capacity(256);
        let mut tag_lat_us = Vec::with_capacity(512);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = now_host_us();
                    match s.topic {
                        0 => {
                            if s.time_ns > 0 {
                                trig_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                            }
                            if let Ok(orion_device_topics::TriggerRxOutcome::Captured(ev)) =
                                sub.ingest(s.payload, clk_us)
                            {
                                capture_skew_us.push(u64::from(ev.skew_us.unsigned_abs()));
                            }
                            sh.peer_trigs_heard[peer_idx].fetch_add(1, Ordering::AcqRel);
                        }
                        1 => {
                            if let Ok(fault) = McuFaultFrame::decode(s.payload) {
                                sub.observe_fault(&fault);
                                if fault.node_id == peer_id {
                                    sh.peer3_is_faulted.store(
                                        fault.severity != FaultSeverity::Cleared,
                                        Ordering::Release,
                                    );
                                }
                            }
                        }
                        2 => {
                            if let Ok(view) = tag_sub.decode(s.payload) {
                                tag_lat_us.push(rx_us.saturating_sub(view.header().capture_ts_us));
                                sh.peer_tags_ok[peer_idx]
                                    .store(tag_sub.stats().frames_ok, Ordering::Release);
                            }
                        }
                        _ => {}
                    }
                }
            });

            if let Some(ev) = sub.poll_capture(clk_us) {
                capture_skew_us.push(u64::from(ev.skew_us.unsigned_abs()));
            }

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            let ack_ns = now_host_us() * 1_000;
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                Ok(sub
                    .poll_ack_wanted(&mut topics, link, (0, 0), ack_ns)
                    .unwrap_or(false))
            });

            if topics_ready(&topics, 1) && subs_ready(&subs) {
                sh.ready[peer_idx + 1].store(true, Ordering::Release);
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        PeerTrigReport {
            peer_id,
            port: port.stats(),
            sub: sub.stats(),
            tag_sub: tag_sub.stats(),
            trig_delivery_us,
            capture_skew_us,
            tag_lat_us,
            final_exposure_lock: sub.applied_exposure_lock(),
        }
    })
}
