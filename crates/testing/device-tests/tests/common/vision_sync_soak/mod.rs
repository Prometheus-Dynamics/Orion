//! Reusable MCU runners for the 5-MCU Mixed-Transport `FleetVisionSync` (`"VS"`/`"VA"` v1 +
//! `FleetVisionTracker` + `FleetVisionSync`) + Stale-Node Pruning + Out-of-Order/Dup Rejection +
//! Live Coordinator Failover + Concurrent 60 Hz Detections (`Lane::High`) soak test.

mod peers;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion::topics::SampleTime;
use orion_device_core::{Lane, PortStats, SocketPort, TxPacer};
use orion_device_topics::{
    COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN, DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d,
    DenseTagEntry, DenseTagPose, DenseTagPubStats, DenseTagPublisher, DenseTagSubStats,
    ElectorConfig, ElectorStats, FaultSeverity, Field, FieldType, FleetCoordinatorElector,
    FleetVisionTracker, MCU_FAULT_LEN, McuFaultCode, McuFaultPublisher, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics, VISION_SYNC_ACK_LEN,
    VISION_SYNC_LEN, VisionSyncAckFrame, VisionSyncAckStatus, VisionSyncClientStats,
    VisionTrackerStats, tag_family,
};
pub use peers::{spawn_mcu1_runner_up, spawn_pty_follower, spawn_tcp_follower};

use super::PollTcp;
use super::clock::ClockHandle;

pub const BOARDS: usize = 5;
pub const PEER_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
pub const PRIORITIES: [u16; BOARDS] = [400, 300, 200, 200, 100];
pub const STALE_TTL_MS: u32 = 220;

pub const NODE_DET_MAX: [u32; 3] = [4_200, 8_500, 5_100];
pub const NODE_LOOP_MAX: [u32; 3] = [6_400, 10_200, 14_800];
pub const NODE_TAG_MASK: [u32; 3] = [0b0001, 0b0010, 0b0100];
pub const NODE_POSE_VALID: [bool; 3] = [true, true, false];

pub const MCU_RX: usize = 4_096;
pub const MCU_TX: usize = 2_048;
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

static MCU0_TOPICS: [TopicSpec; 5] = [
    topic("vsyn.el.0", 32, COORDINATOR_LEASE_LEN),
    topic("vsyn.ea.0", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("vsyn.fault.0", 16, MCU_FAULT_LEN),
    topic("vsyn.va.0", 32, VISION_SYNC_ACK_LEN),
    topic("vsyn.tags.0", 64, 1_024),
];
static MCU0_SUBS: [SubscribeSpec; 11] = [
    SubscribeSpec::new("vsyn.el.1"),
    SubscribeSpec::new("vsyn.el.2"),
    SubscribeSpec::new("vsyn.el.3"),
    SubscribeSpec::new("vsyn.el.4"),
    SubscribeSpec::new("vsyn.ea.1"),
    SubscribeSpec::new("vsyn.ea.2"),
    SubscribeSpec::new("vsyn.ea.3"),
    SubscribeSpec::new("vsyn.ea.4"),
    SubscribeSpec::new("vsyn.vs.2"),
    SubscribeSpec::new("vsyn.vs.3"),
    SubscribeSpec::new("vsyn.vs.4"),
];

pub static MCU1_TOPICS: [TopicSpec; 3] = [
    topic("vsyn.el.1", 32, COORDINATOR_LEASE_LEN),
    topic("vsyn.ea.1", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("vsyn.va.1", 32, VISION_SYNC_ACK_LEN),
];
pub static MCU1_SUBS: [SubscribeSpec; 13] = [
    SubscribeSpec::new("vsyn.el.0"),
    SubscribeSpec::new("vsyn.el.2"),
    SubscribeSpec::new("vsyn.el.3"),
    SubscribeSpec::new("vsyn.el.4"),
    SubscribeSpec::new("vsyn.ea.0"),
    SubscribeSpec::new("vsyn.ea.2"),
    SubscribeSpec::new("vsyn.ea.3"),
    SubscribeSpec::new("vsyn.ea.4"),
    SubscribeSpec::new("vsyn.fault.0"),
    SubscribeSpec::new("vsyn.tags.0"),
    SubscribeSpec::new("vsyn.vs.2"),
    SubscribeSpec::new("vsyn.vs.3"),
    SubscribeSpec::new("vsyn.vs.4"),
];

pub static FOLLOWER_TOPICS: [[TopicSpec; 3]; 3] = [
    [
        topic("vsyn.el.2", 32, COORDINATOR_LEASE_LEN),
        topic("vsyn.ea.2", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("vsyn.vs.2", 32, VISION_SYNC_LEN),
    ],
    [
        topic("vsyn.el.3", 32, COORDINATOR_LEASE_LEN),
        topic("vsyn.ea.3", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("vsyn.vs.3", 32, VISION_SYNC_LEN),
    ],
    [
        topic("vsyn.el.4", 32, COORDINATOR_LEASE_LEN),
        topic("vsyn.ea.4", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("vsyn.vs.4", 32, VISION_SYNC_LEN),
    ],
];

pub static FOLLOWER_SUBS: [[SubscribeSpec; 12]; 3] = [
    [
        SubscribeSpec::new("vsyn.el.0"),
        SubscribeSpec::new("vsyn.el.1"),
        SubscribeSpec::new("vsyn.el.3"),
        SubscribeSpec::new("vsyn.el.4"),
        SubscribeSpec::new("vsyn.ea.0"),
        SubscribeSpec::new("vsyn.ea.1"),
        SubscribeSpec::new("vsyn.ea.3"),
        SubscribeSpec::new("vsyn.ea.4"),
        SubscribeSpec::new("vsyn.fault.0"),
        SubscribeSpec::new("vsyn.va.0"),
        SubscribeSpec::new("vsyn.va.1"),
        SubscribeSpec::new("vsyn.tags.0"),
    ],
    [
        SubscribeSpec::new("vsyn.el.0"),
        SubscribeSpec::new("vsyn.el.1"),
        SubscribeSpec::new("vsyn.el.2"),
        SubscribeSpec::new("vsyn.el.4"),
        SubscribeSpec::new("vsyn.ea.0"),
        SubscribeSpec::new("vsyn.ea.1"),
        SubscribeSpec::new("vsyn.ea.2"),
        SubscribeSpec::new("vsyn.ea.4"),
        SubscribeSpec::new("vsyn.fault.0"),
        SubscribeSpec::new("vsyn.va.0"),
        SubscribeSpec::new("vsyn.va.1"),
        SubscribeSpec::new("vsyn.tags.0"),
    ],
    [
        SubscribeSpec::new("vsyn.el.0"),
        SubscribeSpec::new("vsyn.el.1"),
        SubscribeSpec::new("vsyn.el.2"),
        SubscribeSpec::new("vsyn.el.3"),
        SubscribeSpec::new("vsyn.ea.0"),
        SubscribeSpec::new("vsyn.ea.1"),
        SubscribeSpec::new("vsyn.ea.2"),
        SubscribeSpec::new("vsyn.ea.3"),
        SubscribeSpec::new("vsyn.fault.0"),
        SubscribeSpec::new("vsyn.va.0"),
        SubscribeSpec::new("vsyn.va.1"),
        SubscribeSpec::new("vsyn.tags.0"),
    ],
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

pub fn elector_cfg() -> ElectorConfig {
    ElectorConfig {
        lease_ttl_ms: 2_000,
        renew_period_ms: 250,
        claim_retry_ms: 35,
        quorum_size: 3,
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

pub fn topics_ready_exact<const N: usize>(t: &Topics<N>, wants: &[u32; N]) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) == wants[i])
}

pub fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub start: AtomicBool,
    pub stop: AtomicBool,
    /// MCU 0 cmd: 1=fault 101 (failover), 2=stale-epoch VA (epoch=1), 3=CRC-tampered VA.
    pub mcu0_cmd: AtomicU32,
    pub mcu0_cmd_ack: AtomicU32,
    /// Follower 0 (peer 103) cmd: 1=inject dup+ooo+tampered VS probes.
    pub f0_cmd: AtomicU32,
    pub f0_cmd_ack: AtomicU32,
    /// Pause Peer 105 VS announcements to test coordinator stale-node pruning.
    pub silence_peer4: AtomicBool,
    pub coord_mask: AtomicU32,
    pub split_brain_ticks: AtomicU32,
    pub elected: [AtomicU32; BOARDS],
    pub fault_inject_us: AtomicU64,
    pub failover_done_us: AtomicU64,
    pub mcu0_active: AtomicU32,
    pub mcu0_pose_valid: AtomicU32,
    pub mcu0_worst_loop: AtomicU32,
    pub mcu0_worst_det: AtomicU32,
    pub mcu0_union_tags: AtomicU32,
    pub mcu0_ooo_dup: AtomicU32,
    pub mcu0_bad_vs: AtomicU32,
    pub mcu0_pruned: AtomicU32,
    pub mcu1_active: AtomicU32,
    pub mcu1_pose_valid: AtomicU32,
    pub mcu1_worst_loop: AtomicU32,
    pub mcu1_worst_det: AtomicU32,
    pub mcu1_announces_ok: AtomicU32,
    pub follower_stale_va: [AtomicU32; 3],
    pub follower_bad_va: [AtomicU32; 3],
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

    pub fn followers_agree_on(&self, peer_id: u32) -> bool {
        self.elected[1..]
            .iter()
            .all(|e| e.load(Ordering::Acquire) == peer_id)
    }

    pub fn min_follower_stale_va(&self) -> u32 {
        self.follower_stale_va
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_follower_bad_va(&self) -> u32 {
        self.follower_bad_va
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

pub struct Mcu0VisionReport {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub tracker: VisionTrackerStats,
    pub tag_pub: DenseTagPubStats,
    pub vs_delivery_us: Vec<u64>,
}

pub struct Mcu1VisionReport {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub tracker: VisionTrackerStats,
    pub tag_sub: DenseTagSubStats,
    pub vs_delivery_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
}

pub struct FollowerVisionReport {
    pub peer_id: u32,
    pub port: PortStats,
    pub elector: ElectorStats,
    pub client: VisionSyncClientStats,
    pub tag_sub: DenseTagSubStats,
    pub vs_va_rtt_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
}

pub fn spawn_mcu0_primary(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu0VisionReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "vsyn-eth-0");
        let mut topics = Topics::<5>::new(&MCU0_TOPICS);
        let mut subs = Subscriptions::<11>::new(&MCU0_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[0], PRIORITIES[0], elector_cfg());
        let mut tracker = FleetVisionTracker::<4>::new(PEER_IDS[0], 1, STALE_TTL_MS);
        let mut fpub = McuFaultPublisher::new(PEER_IDS[0]);
        let mut tpub = DenseTagPublisher::new(PEER_IDS[0], 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_tamper: Option<[u8; VISION_SYNC_ACK_LEN]> = None;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut last_cmd = 0_u32;
        let mut fault_seq = 0_u16;
        let mut vs_delivery_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = now_host_us();
                    if s.topic < 4 {
                        let _ = elector.ingest_lease(s.payload, now_ms);
                    } else if s.topic < 8 {
                        let _ = elector.ingest_vote_ack(s.payload, now_ms);
                    } else if elector.is_coordinator() {
                        match tracker.ingest_announce(s.payload, now_ms) {
                            Ok((_, st, sum)) => {
                                if st == VisionSyncAckStatus::Accepted && s.time_ns > 0 {
                                    vs_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                                }
                                sh.mcu0_active
                                    .store(u32::from(sum.active_nodes), Ordering::Release);
                                sh.mcu0_pose_valid
                                    .store(u32::from(sum.pose_valid_nodes), Ordering::Release);
                                sh.mcu0_worst_loop
                                    .store(sum.worst_loop_max_us, Ordering::Release);
                                sh.mcu0_worst_det
                                    .store(sum.worst_det_max_us, Ordering::Release);
                                sh.mcu0_union_tags
                                    .store(sum.union_tag_mask, Ordering::Release);
                                sh.mcu0_ooo_dup
                                    .store(tracker.stats().rejected_ooo_dup, Ordering::Release);
                            }
                            Err(_) => {
                                sh.mcu0_bad_vs
                                    .store(tracker.stats().bad_frames, Ordering::Release);
                            }
                        }
                    }
                    sh.update_coord_bit(0, elector.is_coordinator());
                    sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    tracker.sync_elector(&elector);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready_exact(&topics, &[4, 4, 4, 3, 4]) && subs_ready(&subs) {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let sim_us = clk.now_us();
                let host_us = now_host_us();
                if elector.is_coordinator() && tracker.prune_stale(now_ms) > 0 {
                    let sum = tracker.summary();
                    sh.mcu0_active
                        .store(u32::from(sum.active_nodes), Ordering::Release);
                    sh.mcu0_pose_valid
                        .store(u32::from(sum.pose_valid_nodes), Ordering::Release);
                    sh.mcu0_worst_loop
                        .store(sum.worst_loop_max_us, Ordering::Release);
                    sh.mcu0_worst_det
                        .store(sum.worst_det_max_us, Ordering::Release);
                    sh.mcu0_union_tags
                        .store(sum.union_tag_mask, Ordering::Release);
                    sh.mcu0_pruned
                        .store(tracker.stats().stale_nodes_pruned, Ordering::Release);
                }

                let cmd = sh.mcu0_cmd.load(Ordering::Acquire);
                if cmd != last_cmd {
                    last_cmd = cmd;
                    match cmd & 0xFF {
                        1 => {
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
                                "coord failover",
                            );
                        }
                        2 => {
                            let _ = tracker.enqueue_raw_ack(VisionSyncAckFrame {
                                coordinator_peer_id: PEER_IDS[0],
                                target_node_id: PEER_IDS[2],
                                epoch: 1,
                                ack_seq: 999,
                                status: VisionSyncAckStatus::Accepted,
                                worst_loop_max_us: 100,
                                worst_det_max_us: 100,
                                active_nodes: 1,
                                pose_valid_nodes: 1,
                            });
                        }
                        3 => {
                            let a = VisionSyncAckFrame {
                                coordinator_peer_id: PEER_IDS[0],
                                target_node_id: PEER_IDS[2],
                                epoch: 1,
                                ack_seq: 998,
                                status: VisionSyncAckStatus::Accepted,
                                worst_loop_max_us: 100,
                                worst_det_max_us: 100,
                                active_nodes: 1,
                                pose_valid_nodes: 1,
                            };
                            let mut raw = [0_u8; VISION_SYNC_ACK_LEN];
                            a.encode(&mut raw).expect("encode");
                            raw[18] ^= 0xA5;
                            pending_tamper = Some(raw);
                        }
                        _ => {}
                    }
                    sh.mcu0_cmd_ack.store(cmd, Ordering::Release);
                }

                let _ = elector.tick(now_ms, host_us);
                sh.update_coord_bit(0, elector.is_coordinator());
                sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                tracker.sync_elector(&elector);

                if pending_tags.is_none() && (next_tag_us == 0 || sim_us >= next_tag_us) {
                    pending_tags = Some((host_us, make_tags_16(tpub.next_seq())));
                    next_tag_us = sim_us + TAG_PERIOD_US;
                }

                let _ = port.pump_burst_n(16, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = now_host_us() * 1_000;
                            if fpub.poll(&mut topics, link, (2, 0), hns).unwrap_or(false) {
                                return Ok(true);
                            }
                            if let Some(raw) = pending_tamper
                                && link.is_free()
                                && topics.is_open(3)
                                && topics.publish(link, 3, 0, hns, &raw).is_ok()
                            {
                                pending_tamper = None;
                                return Ok(true);
                            }
                            if tracker
                                .poll_ack_wanted(&mut topics, link, (3, 0), hns)
                                .unwrap_or(false)
                            {
                                return Ok(true);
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
                                        (4, 0),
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
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        sh.update_coord_bit(0, false);
        Mcu0VisionReport {
            port: port.stats(),
            elector: elector.stats(),
            tracker: tracker.stats(),
            tag_pub: tpub.stats(),
            vs_delivery_us,
        }
    })
}
