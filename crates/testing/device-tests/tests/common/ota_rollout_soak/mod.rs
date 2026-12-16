//! Reusable MCU runners for the 5-MCU Mixed-Transport Staged Canary-then-Fleet OTA Rollout &
//! Trial-Boot Health Consensus (`"OR"`/`"OA"` v1 + `FleetOtaRolloutCoordinator` +
//! `OtaRolloutSubscriber`) + Live Mid-Rollout Coordinator Failover + Concurrent 60 Hz Detections
//! soak test.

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
    FleetOtaRolloutCoordinator, MCU_FAULT_LEN, McuFaultCode, McuFaultPublisher,
    OTA_ROLLOUT_ACK_LEN, OTA_ROLLOUT_LEN, OtaRolloutDirectiveFrame, OtaRolloutPhase,
    RolloutCoordStats, RolloutPhaseEvent, RolloutPlan, RolloutSubStats, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics, tag_family,
};
pub use peers::{spawn_mcu1_runner_up, spawn_pty_follower, spawn_tcp_follower};

use super::PollTcp;
use super::clock::ClockHandle;

pub const BOARDS: usize = 5;
pub const PEER_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
pub const PRIORITIES: [u16; BOARDS] = [400, 300, 200, 200, 100];
pub const INITIAL_RELEASE: u64 = 0xAAAA_0001;
pub const RELEASE_1: u64 = 0xBBBB_0001;
pub const RELEASE_2: u64 = 0xCCCC_0002;
pub const RELEASE_BAD: u64 = 0xDEAD_0003;
pub const CANARY_MASK: u16 = 0b0001; // Peer 103 (Wi-Fi)
pub const FLEET_MASK: u16 = 0b0111; // Peers 103 (Wi-Fi), 104 (Wi-Fi), 105 (USB-UART PTY)
pub const REQ_TICKS: u16 = 4;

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
    topic("otar.el.0", 32, COORDINATOR_LEASE_LEN),
    topic("otar.ea.0", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("otar.fault.0", 16, MCU_FAULT_LEN),
    topic("otar.or.0", 32, OTA_ROLLOUT_LEN),
    topic("otar.tags.0", 64, 1_024),
];
static MCU0_SUBS: [SubscribeSpec; 11] = [
    SubscribeSpec::new("otar.el.1"),
    SubscribeSpec::new("otar.el.2"),
    SubscribeSpec::new("otar.el.3"),
    SubscribeSpec::new("otar.el.4"),
    SubscribeSpec::new("otar.ea.1"),
    SubscribeSpec::new("otar.ea.2"),
    SubscribeSpec::new("otar.ea.3"),
    SubscribeSpec::new("otar.ea.4"),
    SubscribeSpec::new("otar.oa.2"),
    SubscribeSpec::new("otar.oa.3"),
    SubscribeSpec::new("otar.oa.4"),
];

pub static MCU1_TOPICS: [TopicSpec; 3] = [
    topic("otar.el.1", 32, COORDINATOR_LEASE_LEN),
    topic("otar.ea.1", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("otar.or.1", 32, OTA_ROLLOUT_LEN),
];
pub static MCU1_SUBS: [SubscribeSpec; 13] = [
    SubscribeSpec::new("otar.el.0"),
    SubscribeSpec::new("otar.el.2"),
    SubscribeSpec::new("otar.el.3"),
    SubscribeSpec::new("otar.el.4"),
    SubscribeSpec::new("otar.ea.0"),
    SubscribeSpec::new("otar.ea.2"),
    SubscribeSpec::new("otar.ea.3"),
    SubscribeSpec::new("otar.ea.4"),
    SubscribeSpec::new("otar.fault.0"),
    SubscribeSpec::new("otar.tags.0"),
    SubscribeSpec::new("otar.oa.2"),
    SubscribeSpec::new("otar.oa.3"),
    SubscribeSpec::new("otar.oa.4"),
];

pub static FOLLOWER_TOPICS: [[TopicSpec; 3]; 3] = [
    [
        topic("otar.el.2", 32, COORDINATOR_LEASE_LEN),
        topic("otar.ea.2", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("otar.oa.2", 32, OTA_ROLLOUT_ACK_LEN),
    ],
    [
        topic("otar.el.3", 32, COORDINATOR_LEASE_LEN),
        topic("otar.ea.3", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("otar.oa.3", 32, OTA_ROLLOUT_ACK_LEN),
    ],
    [
        topic("otar.el.4", 32, COORDINATOR_LEASE_LEN),
        topic("otar.ea.4", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("otar.oa.4", 32, OTA_ROLLOUT_ACK_LEN),
    ],
];

pub static FOLLOWER_SUBS: [[SubscribeSpec; 12]; 3] = [
    [
        SubscribeSpec::new("otar.el.0"),
        SubscribeSpec::new("otar.el.1"),
        SubscribeSpec::new("otar.el.3"),
        SubscribeSpec::new("otar.el.4"),
        SubscribeSpec::new("otar.ea.0"),
        SubscribeSpec::new("otar.ea.1"),
        SubscribeSpec::new("otar.ea.3"),
        SubscribeSpec::new("otar.ea.4"),
        SubscribeSpec::new("otar.fault.0"),
        SubscribeSpec::new("otar.or.0"),
        SubscribeSpec::new("otar.or.1"),
        SubscribeSpec::new("otar.tags.0"),
    ],
    [
        SubscribeSpec::new("otar.el.0"),
        SubscribeSpec::new("otar.el.1"),
        SubscribeSpec::new("otar.el.2"),
        SubscribeSpec::new("otar.el.4"),
        SubscribeSpec::new("otar.ea.0"),
        SubscribeSpec::new("otar.ea.1"),
        SubscribeSpec::new("otar.ea.2"),
        SubscribeSpec::new("otar.ea.4"),
        SubscribeSpec::new("otar.fault.0"),
        SubscribeSpec::new("otar.or.0"),
        SubscribeSpec::new("otar.or.1"),
        SubscribeSpec::new("otar.tags.0"),
    ],
    [
        SubscribeSpec::new("otar.el.0"),
        SubscribeSpec::new("otar.el.1"),
        SubscribeSpec::new("otar.el.2"),
        SubscribeSpec::new("otar.el.3"),
        SubscribeSpec::new("otar.ea.0"),
        SubscribeSpec::new("otar.ea.1"),
        SubscribeSpec::new("otar.ea.2"),
        SubscribeSpec::new("otar.ea.3"),
        SubscribeSpec::new("otar.fault.0"),
        SubscribeSpec::new("otar.or.0"),
        SubscribeSpec::new("otar.or.1"),
        SubscribeSpec::new("otar.tags.0"),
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

pub fn plan_for(rollout_id: u32, hash: u64) -> RolloutPlan {
    RolloutPlan {
        rollout_id,
        target_release_hash_lo64: hash,
        canary_mask: CANARY_MASK,
        fleet_mask: FLEET_MASK,
        required_healthy_ticks: REQ_TICKS,
        deadline_ms: 8_000,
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
    /// MCU 0 cmd: 1=start Rollout #1 (clean), 2=start Rollout #2 (mid-rollout failover),
    /// 3=fault 101 (failover), 4=stale-epoch OR (epoch=1), 5=CRC-tampered OR,
    /// 6=inject canary 103 camera fault, 7=clear canary 103 camera fault.
    pub mcu0_cmd: AtomicU32,
    pub mcu0_cmd_ack: AtomicU32,
    /// MCU 1 cmd: 1=adopt Rollout #2 in Fleet phase, 2=start bad rollout (next rid),
    /// 3=start clean rollout (next rid).
    pub mcu1_cmd: AtomicU32,
    pub mcu1_cmd_ack: AtomicU32,
    pub mcu1_next_rid: AtomicU32,
    pub hold_canary_ticks: AtomicBool,
    pub hold_non_canary_ticks: AtomicBool,
    pub coord_mask: AtomicU32,
    pub split_brain_ticks: AtomicU32,
    pub elected: [AtomicU32; BOARDS],
    pub fault_inject_us: AtomicU64,
    pub failover_done_us: AtomicU64,
    pub canary_fault_us: AtomicU64,
    pub mcu0_fleet_advances: AtomicU32,
    pub mcu0_commits: AtomicU32,
    pub mcu1_commits: AtomicU32,
    pub mcu1_aborts: AtomicU32,
    pub mcu1_rollback_converged: AtomicU32,
    pub follower_commits: [AtomicU32; 3],
    pub follower_trials: [AtomicU32; 3],
    pub follower_stale_rej: [AtomicU32; 3],
    pub follower_bad_frames: [AtomicU32; 3],
    pub canary_fault_cleared: AtomicU32,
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

    pub fn min_follower_commits(&self) -> u32 {
        self.follower_commits
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_follower_stale(&self) -> u32 {
        self.follower_stale_rej
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_follower_bad(&self) -> u32 {
        self.follower_bad_frames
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

pub struct Mcu0RolloutReport {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub coord: RolloutCoordStats,
    pub tag_pub: DenseTagPubStats,
    pub clean_rollout_us: Vec<u64>,
}

pub struct Mcu1RolloutReport {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub coord: RolloutCoordStats,
    pub tag_sub: DenseTagSubStats,
    pub clean_rollout_us: Vec<u64>,
    pub abort_rollback_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
}

pub struct FollowerRolloutReport {
    pub peer_id: u32,
    pub port: PortStats,
    pub elector: ElectorStats,
    pub sub: RolloutSubStats,
    pub tag_sub: DenseTagSubStats,
    pub or_delivery_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
    pub final_committed_hash: u64,
}

pub fn spawn_mcu0_primary(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu0RolloutReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "otar-eth-0");
        let mut topics = Topics::<5>::new(&MCU0_TOPICS);
        let mut subs = Subscriptions::<11>::new(&MCU0_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[0], PRIORITIES[0], elector_cfg());
        let mut coord = FleetOtaRolloutCoordinator::<4>::new(PEER_IDS[0], 1);
        coord.register_peer(PEER_IDS[2], 0);
        coord.register_peer(PEER_IDS[3], 1);
        coord.register_peer(PEER_IDS[4], 2);
        let mut fpub_self = McuFaultPublisher::new(PEER_IDS[0]);
        let mut fpub_canary = McuFaultPublisher::new(PEER_IDS[2]);
        let mut tpub = DenseTagPublisher::new(PEER_IDS[0], 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_tamper: Option<[u8; OTA_ROLLOUT_LEN]> = None;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut last_cmd = 0_u32;
        let mut fault_seq = 0_u16;
        let mut rollout_start_us = 0_u64;
        let mut clean_rollout_us = Vec::with_capacity(16);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.topic < 4 {
                        let _ = elector.ingest_lease(s.payload, now_ms);
                    } else if s.topic < 8 {
                        let _ = elector.ingest_vote_ack(s.payload, now_ms);
                    } else if let Ok((_, Some(ev))) = coord.ingest_ack(s.payload, now_ms) {
                        match ev {
                            RolloutPhaseEvent::AdvancedToFleet { .. } => {
                                sh.mcu0_fleet_advances.fetch_add(1, Ordering::AcqRel);
                            }
                            RolloutPhaseEvent::Committed { .. } => {
                                if rollout_start_us != 0 {
                                    clean_rollout_us
                                        .push(now_host_us().saturating_sub(rollout_start_us));
                                }
                                sh.mcu0_commits.fetch_add(1, Ordering::AcqRel);
                            }
                            _ => {}
                        }
                    }
                    sh.update_coord_bit(0, elector.is_coordinator());
                    sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    coord.sync_elector(&elector);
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
                let host_us = now_host_us();
                let cmd = sh.mcu0_cmd.load(Ordering::Acquire);
                if cmd != last_cmd {
                    last_cmd = cmd;
                    match cmd & 0xFF {
                        1 => {
                            coord.sync_elector(&elector);
                            rollout_start_us = host_us;
                            let _ = coord
                                .start_rollout(plan_for(1, RELEASE_1), now_ms)
                                .expect("start rollout 1");
                        }
                        2 => {
                            coord.sync_elector(&elector);
                            rollout_start_us = host_us;
                            let _ = coord
                                .start_rollout(plan_for(2, RELEASE_2), now_ms)
                                .expect("start rollout 2");
                        }
                        3 => {
                            fault_seq += 1;
                            sh.fault_inject_us.store(host_us, Ordering::Release);
                            let _ = elector.set_peer_faulted(PEER_IDS[0], true, now_ms, host_us);
                            sh.update_coord_bit(0, elector.is_coordinator());
                            sh.elected[0]
                                .store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                            let _ = fpub_self.report(
                                McuFaultCode::CsiTimeout,
                                FaultSeverity::Critical,
                                0xDEAD_0101,
                                fault_seq,
                                host_us,
                                "coord failover",
                            );
                        }
                        4 => {
                            let _ = coord.enqueue_raw_directive(OtaRolloutDirectiveFrame {
                                coordinator_peer_id: PEER_IDS[0],
                                epoch: 1,
                                rollout_id: 999,
                                target_release_hash_lo64: 0x9999_9999,
                                phase: OtaRolloutPhase::Canary,
                                target_peer_mask: FLEET_MASK,
                                required_healthy_ticks: 2,
                                deadline_ms: 5_000,
                            });
                        }
                        5 => {
                            let d = OtaRolloutDirectiveFrame {
                                coordinator_peer_id: PEER_IDS[0],
                                epoch: 1,
                                rollout_id: 998,
                                target_release_hash_lo64: 0x8888_8888,
                                phase: OtaRolloutPhase::Canary,
                                target_peer_mask: FLEET_MASK,
                                required_healthy_ticks: 2,
                                deadline_ms: 5_000,
                            };
                            let mut raw = [0_u8; OTA_ROLLOUT_LEN];
                            d.encode(&mut raw).expect("encode");
                            raw[17] ^= 0x33;
                            pending_tamper = Some(raw);
                        }
                        6 => {
                            fault_seq += 1;
                            sh.canary_fault_us.store(host_us, Ordering::Release);
                            let _ = fpub_canary.report(
                                McuFaultCode::CsiTimeout,
                                FaultSeverity::Critical,
                                0xDEAD_0103,
                                fault_seq,
                                host_us,
                                "canary csi fault",
                            );
                        }
                        7 => {
                            let _ = fpub_canary.report_cleared(
                                McuFaultCode::CsiTimeout,
                                host_us,
                                "canary recovered",
                            );
                        }
                        _ => {}
                    }
                    sh.mcu0_cmd_ack.store(cmd, Ordering::Release);
                }

                let _ = elector.tick(now_ms, host_us);
                sh.update_coord_bit(0, elector.is_coordinator());
                sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                coord.sync_elector(&elector);

                let clk_us = clk.now_us();
                if pending_tags.is_none() && (next_tag_us == 0 || clk_us >= next_tag_us) {
                    pending_tags = Some((host_us, make_tags_16(tpub.next_seq())));
                    next_tag_us = clk_us + TAG_PERIOD_US;
                }

                let _ = port.pump_burst_n(16, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = now_host_us() * 1_000;
                            if fpub_self
                                .poll(&mut topics, link, (2, 0), hns)
                                .unwrap_or(false)
                                || fpub_canary
                                    .poll(&mut topics, link, (2, 0), hns)
                                    .unwrap_or(false)
                            {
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
                            if coord
                                .poll_directive_wanted(&mut topics, link, (3, 0), hns)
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
        Mcu0RolloutReport {
            port: port.stats(),
            elector: elector.stats(),
            coord: coord.stats(),
            tag_pub: tpub.stats(),
            clean_rollout_us,
        }
    })
}
