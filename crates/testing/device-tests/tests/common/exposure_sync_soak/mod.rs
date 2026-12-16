//! Reusable MCU runners for the 5-MCU Mixed-Transport Fleet-Wide Exposure/Gain & AWB
//! Synchronization (`"EX"`/`"EA"` v1 + `ExposureSyncPublisher` + `ExposureSyncSubscriber`) +
//! Live Coordinator Failover (`FleetCoordinatorElector`) + Concurrent 60 Hz Detections soak test.

mod peers;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion::topics::SampleTime;
use orion_device_core::{Lane, PortStats, SocketPort, TxPacer};
use orion_device_topics::{
    AppliedExposureState, COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN,
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, DenseTagSubStats, EXP_ACK_CLAMP_AWB, EXP_ACK_CLAMP_EXPOSURE,
    EXP_ACK_CLAMP_GAIN, EXP_LOCK_ANTI_FLICKER, EXP_LOCK_AWB, EXP_LOCK_EXPOSURE, EXP_LOCK_GAIN,
    EXPOSURE_ACK_LEN, EXPOSURE_SYNC_LEN, ElectorConfig, ElectorStats, ExposureAckStatus,
    ExposurePubStats, ExposureSubStats, ExposureSyncFrame, ExposureSyncPublisher,
    ExposureSyncSettings, FaultSeverity, Field, FieldType, FleetCoordinatorElector, MCU_FAULT_LEN,
    McuFaultCode, McuFaultPublisher, SubscribeSpec, SubscriptionHeard, SubscriptionState,
    Subscriptions, TopicSpec, Topics, tag_family,
};
pub use peers::{spawn_mcu1_runner_up, spawn_pty_follower, spawn_tcp_follower};

use super::PollTcp;
use super::clock::ClockHandle;

pub const BOARDS: usize = 5;
pub const PEER_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
pub const PRIORITIES: [u16; BOARDS] = [400, 300, 200, 200, 100];
pub const STALE_EXP_SEQ: u32 = 800_001;
pub const EXPECTED_CLAMP_MASK: u16 =
    EXP_ACK_CLAMP_EXPOSURE | EXP_ACK_CLAMP_GAIN | EXP_ACK_CLAMP_AWB;
pub const ALL_LOCKS: u16 = EXP_LOCK_EXPOSURE | EXP_LOCK_GAIN | EXP_LOCK_AWB | EXP_LOCK_ANTI_FLICKER;

pub const FINAL_LOCK_SETTINGS: ExposureSyncSettings = ExposureSyncSettings {
    exposure_us: 1_600,
    gain_q8_8: 288,
    anti_flicker_hz: 60,
    awb_r_q8_8: 272,
    awb_g_q8_8: 256,
    awb_b_q8_8: 280,
    lock_flags: ALL_LOCKS,
};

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

static MCU0_TOPICS: [TopicSpec; 5] = [
    topic("exps.el.0", 32, COORDINATOR_LEASE_LEN),
    topic("exps.ea.0", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("exps.fault.0", 16, MCU_FAULT_LEN),
    topic("exps.ex.0", 32, EXPOSURE_SYNC_LEN),
    topic("exps.tags.0", 64, 1_024),
];
static MCU0_SUBS: [SubscribeSpec; 12] = [
    SubscribeSpec::new("exps.el.1"),
    SubscribeSpec::new("exps.el.2"),
    SubscribeSpec::new("exps.el.3"),
    SubscribeSpec::new("exps.el.4"),
    SubscribeSpec::new("exps.ea.1"),
    SubscribeSpec::new("exps.ea.2"),
    SubscribeSpec::new("exps.ea.3"),
    SubscribeSpec::new("exps.ea.4"),
    SubscribeSpec::new("exps.eack.1"),
    SubscribeSpec::new("exps.eack.2"),
    SubscribeSpec::new("exps.eack.3"),
    SubscribeSpec::new("exps.eack.4"),
];

static MCU1_TOPICS: [TopicSpec; 4] = [
    topic("exps.el.1", 32, COORDINATOR_LEASE_LEN),
    topic("exps.ea.1", 32, COORDINATOR_VOTE_ACK_LEN),
    topic("exps.ex.1", 32, EXPOSURE_SYNC_LEN),
    topic("exps.eack.1", 32, EXPOSURE_ACK_LEN),
];
static MCU1_SUBS: [SubscribeSpec; 14] = [
    SubscribeSpec::new("exps.el.0"),
    SubscribeSpec::new("exps.el.2"),
    SubscribeSpec::new("exps.el.3"),
    SubscribeSpec::new("exps.el.4"),
    SubscribeSpec::new("exps.ea.0"),
    SubscribeSpec::new("exps.ea.2"),
    SubscribeSpec::new("exps.ea.3"),
    SubscribeSpec::new("exps.ea.4"),
    SubscribeSpec::new("exps.fault.0"),
    SubscribeSpec::new("exps.ex.0"),
    SubscribeSpec::new("exps.tags.0"),
    SubscribeSpec::new("exps.eack.2"),
    SubscribeSpec::new("exps.eack.3"),
    SubscribeSpec::new("exps.eack.4"),
];

static FOLLOWER_TOPICS: [[TopicSpec; 3]; 3] = [
    [
        topic("exps.el.2", 32, COORDINATOR_LEASE_LEN),
        topic("exps.ea.2", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("exps.eack.2", 32, EXPOSURE_ACK_LEN),
    ],
    [
        topic("exps.el.3", 32, COORDINATOR_LEASE_LEN),
        topic("exps.ea.3", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("exps.eack.3", 32, EXPOSURE_ACK_LEN),
    ],
    [
        topic("exps.el.4", 32, COORDINATOR_LEASE_LEN),
        topic("exps.ea.4", 32, COORDINATOR_VOTE_ACK_LEN),
        topic("exps.eack.4", 32, EXPOSURE_ACK_LEN),
    ],
];

static FOLLOWER_SUBS: [[SubscribeSpec; 12]; 3] = [
    [
        SubscribeSpec::new("exps.el.0"),
        SubscribeSpec::new("exps.el.1"),
        SubscribeSpec::new("exps.el.3"),
        SubscribeSpec::new("exps.el.4"),
        SubscribeSpec::new("exps.ea.0"),
        SubscribeSpec::new("exps.ea.1"),
        SubscribeSpec::new("exps.ea.3"),
        SubscribeSpec::new("exps.ea.4"),
        SubscribeSpec::new("exps.fault.0"),
        SubscribeSpec::new("exps.ex.0"),
        SubscribeSpec::new("exps.ex.1"),
        SubscribeSpec::new("exps.tags.0"),
    ],
    [
        SubscribeSpec::new("exps.el.0"),
        SubscribeSpec::new("exps.el.1"),
        SubscribeSpec::new("exps.el.2"),
        SubscribeSpec::new("exps.el.4"),
        SubscribeSpec::new("exps.ea.0"),
        SubscribeSpec::new("exps.ea.1"),
        SubscribeSpec::new("exps.ea.2"),
        SubscribeSpec::new("exps.ea.4"),
        SubscribeSpec::new("exps.fault.0"),
        SubscribeSpec::new("exps.ex.0"),
        SubscribeSpec::new("exps.ex.1"),
        SubscribeSpec::new("exps.tags.0"),
    ],
    [
        SubscribeSpec::new("exps.el.0"),
        SubscribeSpec::new("exps.el.1"),
        SubscribeSpec::new("exps.el.2"),
        SubscribeSpec::new("exps.el.3"),
        SubscribeSpec::new("exps.ea.0"),
        SubscribeSpec::new("exps.ea.1"),
        SubscribeSpec::new("exps.ea.2"),
        SubscribeSpec::new("exps.ea.3"),
        SubscribeSpec::new("exps.fault.0"),
        SubscribeSpec::new("exps.ex.0"),
        SubscribeSpec::new("exps.ex.1"),
        SubscribeSpec::new("exps.tags.0"),
    ],
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

fn elector_cfg() -> ElectorConfig {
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

fn topics_ready_exact<const N: usize>(t: &Topics<N>, wants: &[u32; N]) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) == wants[i])
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub start: AtomicBool,
    pub stop: AtomicBool,
    /// MCU 0 command: 1=normal EX, 2=high/clamp EX, 3=tampered EX, 4=fault 101 (failover),
    /// 5=stale-epoch EX (epoch=1), 6=fault peer 105, 7=clear peer 105.
    pub mcu0_cmd: AtomicU32,
    pub mcu0_cmd_ack: AtomicU32,
    /// MCU 1 command (after failover): 1=new-epoch normal EX, 2=final locked EX.
    pub mcu1_cmd: AtomicU32,
    pub mcu1_cmd_ack: AtomicU32,
    pub coord_mask: AtomicU32,
    pub split_brain_ticks: AtomicU32,
    pub elected: [AtomicU32; BOARDS],
    pub fault_inject_us: AtomicU64,
    pub failover_done_us: AtomicU64,
    pub mcu0_full_applied: AtomicU32,
    pub mcu0_clamp_cycles: AtomicU32,
    pub mcu0_stale_acks: AtomicU32,
    pub mcu1_full_applied: AtomicU32,
    pub mcu1_faulted_cycles: AtomicU32,
    pub peer_bad_frames: [AtomicU32; 4],
    pub peer4_faulted: AtomicBool,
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

    pub fn min_bad_frames(&self) -> u32 {
        self.peer_bad_frames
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

pub struct Mcu0ExpReport {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub exp_pub: ExposurePubStats,
    pub tag_pub: DenseTagPubStats,
    pub converge_us: Vec<u64>,
}

pub struct Mcu1ExpReport {
    pub port: PortStats,
    pub elector: ElectorStats,
    pub exp_sub: ExposureSubStats,
    pub exp_pub: ExposurePubStats,
    pub tag_sub: DenseTagSubStats,
    pub ex_delivery_us: Vec<u64>,
    pub converge_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
}

pub struct FollowerExpReport {
    pub peer_id: u32,
    pub port: PortStats,
    pub elector: ElectorStats,
    pub exp_sub: ExposureSubStats,
    pub tag_sub: DenseTagSubStats,
    pub ex_delivery_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
    pub final_applied: AppliedExposureState,
}

pub fn spawn_mcu0_primary(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu0ExpReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "exps-eth-0");
        let mut topics = Topics::<5>::new(&MCU0_TOPICS);
        let mut subs = Subscriptions::<12>::new(&MCU0_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[0], PRIORITIES[0], elector_cfg());
        let mut epub = ExposureSyncPublisher::<4>::new(PEER_IDS[0], 1);
        let mut fpub_self = McuFaultPublisher::new(PEER_IDS[0]);
        let mut fpub_p4 = McuFaultPublisher::new(PEER_IDS[4]);
        let mut tpub = DenseTagPublisher::new(PEER_IDS[0], 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_tamper: Option<[u8; EXPOSURE_SYNC_LEN]> = None;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut last_cmd = 0_u32;
        let mut fault_seq = 0_u16;
        let mut normal_step = 0_u32;
        let mut last_bcast_us = 0_u64;
        let mut last_bcast_seq = 0_u32;
        let mut converge_us = Vec::with_capacity(64);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.topic < 4 {
                        let _ = elector.ingest_lease(s.payload, now_ms);
                    } else if s.topic < 8 {
                        let _ = elector.ingest_vote_ack(s.payload, now_ms);
                    } else if let Ok((ack, sum)) = epub.ingest_ack(s.payload) {
                        if ack.status == ExposureAckStatus::StaleEpochRejected {
                            sh.mcu0_stale_acks.fetch_add(1, Ordering::AcqRel);
                        }
                        if let Some(c) = sum {
                            let tot =
                                c.applied_peers + c.clamped_peers + c.stale_peers + c.faulted_peers;
                            if tot == 4 {
                                if c.seq == last_bcast_seq && last_bcast_us != 0 {
                                    converge_us.push(now_host_us().saturating_sub(last_bcast_us));
                                }
                                if c.applied_peers == 4 {
                                    sh.mcu0_full_applied.fetch_add(1, Ordering::AcqRel);
                                } else if c.applied_peers == 3
                                    && c.clamped_peers == 1
                                    && c.union_clamp_fault_flags == EXPECTED_CLAMP_MASK
                                {
                                    sh.mcu0_clamp_cycles.fetch_add(1, Ordering::AcqRel);
                                }
                            }
                        }
                    }
                    sh.update_coord_bit(0, elector.is_coordinator());
                    sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    epub.sync_elector(&elector);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready_exact(&topics, &[4, 4, 4, 4, 4]) && subs_ready(&subs) {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let host_us = now_host_us();
                let cmd = sh.mcu0_cmd.load(Ordering::Acquire);
                if cmd != last_cmd {
                    last_cmd = cmd;
                    match cmd & 0xFF {
                        1 => {
                            epub.sync_elector(&elector);
                            normal_step += 1;
                            let f = epub
                                .broadcast(ExposureSyncSettings {
                                    exposure_us: 1_200 + (normal_step % 8) * 120,
                                    gain_q8_8: 256 + ((normal_step % 4) as u16) * 32,
                                    anti_flicker_hz: 60,
                                    awb_r_q8_8: 280 + ((normal_step % 4) as u16) * 16,
                                    awb_g_q8_8: 256,
                                    awb_b_q8_8: 270,
                                    lock_flags: ALL_LOCKS,
                                })
                                .expect("normal EX");
                            last_bcast_seq = f.seq;
                            last_bcast_us = host_us;
                        }
                        2 => {
                            epub.sync_elector(&elector);
                            let f = epub
                                .broadcast(ExposureSyncSettings {
                                    exposure_us: 4_500,
                                    gain_q8_8: 1_024,
                                    anti_flicker_hz: 60,
                                    awb_r_q8_8: 512,
                                    awb_g_q8_8: 256,
                                    awb_b_q8_8: 310,
                                    lock_flags: ALL_LOCKS,
                                })
                                .expect("clamp EX");
                            last_bcast_seq = f.seq;
                            last_bcast_us = host_us;
                        }
                        3 => {
                            let valid = ExposureSyncFrame {
                                coordinator_peer_id: PEER_IDS[0],
                                epoch: epub.epoch(),
                                seq: 700_001,
                                exposure_us: 2_000,
                                gain_q8_8: 256,
                                anti_flicker_hz: 60,
                                awb_r_q8_8: 256,
                                awb_g_q8_8: 256,
                                awb_b_q8_8: 256,
                                lock_flags: ALL_LOCKS,
                            };
                            let mut raw = [0_u8; EXPOSURE_SYNC_LEN];
                            valid.encode(&mut raw).expect("encode");
                            raw[19] ^= 0x55; // CRC tamper!
                            pending_tamper = Some(raw);
                        }
                        4 => {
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
                                "coord csi fault",
                            );
                        }
                        5 => {
                            // Stale-epoch EX from deposed 101 in epoch 1!
                            let _ = epub.broadcast_raw(ExposureSyncFrame {
                                coordinator_peer_id: PEER_IDS[0],
                                epoch: 1,
                                seq: STALE_EXP_SEQ,
                                exposure_us: 9_000,
                                gain_q8_8: 512,
                                anti_flicker_hz: 60,
                                awb_r_q8_8: 300,
                                awb_g_q8_8: 256,
                                awb_b_q8_8: 300,
                                lock_flags: ALL_LOCKS,
                            });
                        }
                        6 => {
                            fault_seq += 1;
                            let _ = fpub_p4.report(
                                McuFaultCode::CsiTimeout,
                                FaultSeverity::Critical,
                                0xDEAD_0105,
                                fault_seq,
                                host_us,
                                "peer4 csi stall",
                            );
                        }
                        7 => {
                            let _ = fpub_p4.report_cleared(
                                McuFaultCode::CsiTimeout,
                                host_us,
                                "peer4 recovered",
                            );
                        }
                        _ => {}
                    }
                    sh.mcu0_cmd_ack.store(cmd, Ordering::Release);
                }

                let _ = elector.tick(now_ms, host_us);
                sh.update_coord_bit(0, elector.is_coordinator());
                sh.elected[0].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                epub.sync_elector(&elector);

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
                                || fpub_p4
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
                            if epub
                                .poll_broadcast_wanted(&mut topics, link, (3, 0), hns)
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
        Mcu0ExpReport {
            port: port.stats(),
            elector: elector.stats(),
            exp_pub: epub.stats(),
            tag_pub: tpub.stats(),
            converge_us,
        }
    })
}
