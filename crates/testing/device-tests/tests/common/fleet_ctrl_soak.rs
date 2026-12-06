//! Reusable MCU runners for the 5-MCU Mixed-Transport Fleet Clock Sync (`"TS"` v1) and
//! Fleet Camera/Pipeline Control (`"CC"`/`"CA"` v1) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    CameraPipelineConfig, ClockSyncFilterConfig, FLEET_CTRL_ACK_LEN, FLEET_CTRL_CMD_LEN,
    FiducialDict, Field, FieldType, FleetControlAgent, FleetControlAgentStats, FleetControlCmd,
    FleetControlMaster, FleetControlMasterStats, FleetControlStatus, SubscribeSpec,
    SubscriptionHeard, SubscriptionState, Subscriptions, TIME_SYNC_LEN, TimeSyncClient,
    TimeSyncClientConfig, TimeSyncClientStats, TimeSyncMaster, TimeSyncMasterStats, TopicSpec,
    Topics,
};

use super::clock::ClockHandle;
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const FOLLOWERS: usize = BOARDS - 1;
pub const NODE_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
// Large intentional local clock skews on the 4 follower MCUs (+17 s, -43 s, +91 s, -128 s).
pub const CLOCK_SKEWS_US: [i64; FOLLOWERS] = [17_000_000, -43_000_000, 91_000_000, -128_000_000];

const DEVICE_RX: usize = 2_048;
const DEVICE_TX: usize = 1_024;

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

static MASTER_TOPICS: [TopicSpec; 2] = [
    topic("fleet.ts.rep", 64, TIME_SYNC_LEN),
    topic("fleet.ctrl.cmd", 32, FLEET_CTRL_CMD_LEN),
];
static MASTER_SUBS: [SubscribeSpec; 8] = [
    SubscribeSpec::new("fleet.ts.req.1"),
    SubscribeSpec::new("fleet.ts.req.2"),
    SubscribeSpec::new("fleet.ts.req.3"),
    SubscribeSpec::new("fleet.ts.req.4"),
    SubscribeSpec::new("fleet.ctrl.ack.1"),
    SubscribeSpec::new("fleet.ctrl.ack.2"),
    SubscribeSpec::new("fleet.ctrl.ack.3"),
    SubscribeSpec::new("fleet.ctrl.ack.4"),
];

static FOLLOWER_TOPICS: [[TopicSpec; 2]; FOLLOWERS] = [
    [
        topic("fleet.ts.req.1", 32, TIME_SYNC_LEN),
        topic("fleet.ctrl.ack.1", 32, FLEET_CTRL_ACK_LEN),
    ],
    [
        topic("fleet.ts.req.2", 32, TIME_SYNC_LEN),
        topic("fleet.ctrl.ack.2", 32, FLEET_CTRL_ACK_LEN),
    ],
    [
        topic("fleet.ts.req.3", 32, TIME_SYNC_LEN),
        topic("fleet.ctrl.ack.3", 32, FLEET_CTRL_ACK_LEN),
    ],
    [
        topic("fleet.ts.req.4", 32, TIME_SYNC_LEN),
        topic("fleet.ctrl.ack.4", 32, FLEET_CTRL_ACK_LEN),
    ],
];
static FOLLOWER_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("fleet.ts.rep"),
    SubscribeSpec::new("fleet.ctrl.cmd"),
];

pub fn now_fleet_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

fn ts_client_cfg() -> TimeSyncClientConfig {
    TimeSyncClientConfig {
        fast_period_ms: 20,
        steady_period_ms: 40,
        retry_ms: 60,
        filter: ClockSyncFilterConfig {
            max_rtt_us: 50_000,
            ewma_shift: 2,
            step_threshold_us: 5_000,
            lock_samples: 3,
        },
    }
}

fn topics_ready<const N: usize>(t: &Topics<N>) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) > 0)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Clone, Copy)]
pub enum MasterAction {
    Cmd(FleetControlCmd),
    TamperedRaw([u8; FLEET_CTRL_CMD_LEN]),
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub locked: [AtomicBool; FOLLOWERS],
    pub sync_samples: [AtomicU32; FOLLOWERS],
    pub last_residual_us: [AtomicU64; FOLLOWERS],
    pub stop: AtomicBool,
    pub master_action: Mutex<Option<MasterAction>>,
    pub master_cmd_sent_us: AtomicU64,
    pub master_acked_ok: AtomicU32,
    pub master_acked_dup: AtomicU32,
    pub master_acked_bad_crc: AtomicU32,
    pub master_unicast_ack_seq: AtomicU32,
    pub master_watch_seq: AtomicU32,
    pub master_watch_unicast_node: AtomicU32,
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn all_synced(&self, min_samples: u32) -> bool {
        (0..FOLLOWERS).all(|i| {
            self.locked[i].load(Ordering::Acquire)
                && self.sync_samples[i].load(Ordering::Acquire) >= min_samples
        })
    }

    pub fn dispatch(&self, action: MasterAction) {
        let mut slot = self.master_action.lock().expect("lock");
        assert!(slot.is_none(), "previous master action still pending");
        *slot = Some(action);
    }
}

pub struct MasterReport {
    pub port: PortStats,
    pub ts_master: TimeSyncMasterStats,
    pub fc_master: FleetControlMasterStats,
    pub cmd_ack_lat_us: Vec<u64>,
}

pub struct FollowerReport {
    pub node_id: u32,
    pub port: PortStats,
    pub ts_client: TimeSyncClientStats,
    pub agent: FleetControlAgentStats,
    pub final_cfg: CameraPipelineConfig,
    pub final_offset_us: i64,
    pub min_rtt_us: u32,
    pub rtt_us: Vec<u64>,
    pub residual_us: Vec<u64>,
}

pub fn spawn_master_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<MasterReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            "fleet-master-0",
        );
        let mut topics = Topics::<2>::new(&MASTER_TOPICS);
        let mut subs = Subscriptions::<8>::new(&MASTER_SUBS);
        let mut ts_master = TimeSyncMaster::new(NODE_IDS[0]);
        let mut fc_master = FleetControlMaster::<8>::new();
        let mut cmd_ack_lat_us = Vec::with_capacity(256);
        let mut pending: Option<MasterAction> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.topic < 4 {
                        let rx_us = now_fleet_us();
                        let _ = ts_master.handle_request_bytes(s.payload, rx_us);
                    } else if let Ok(ack) = fc_master.observe_ack_bytes(s.payload) {
                        let sent_us = sh.master_cmd_sent_us.load(Ordering::Acquire);
                        if sent_us > 0 && ack.status != FleetControlStatus::BadCrc {
                            cmd_ack_lat_us.push(now_fleet_us().saturating_sub(sent_us));
                        }
                        let wseq = sh.master_watch_seq.load(Ordering::Acquire);
                        sh.master_acked_ok
                            .store(fc_master.count_acked_ok(wseq) as u32, Ordering::Release);
                        sh.master_acked_dup.store(
                            fc_master.count_acked_with(wseq, FleetControlStatus::AlreadyApplied)
                                as u32,
                            Ordering::Release,
                        );
                        sh.master_acked_bad_crc.store(
                            fc_master.count_acked_with(0, FleetControlStatus::BadCrc) as u32,
                            Ordering::Release,
                        );
                        let unode = sh.master_watch_unicast_node.load(Ordering::Acquire);
                        if unode != 0
                            && let Some(pa) = fc_master.peer_ack(unode)
                            && pa.status == FleetControlStatus::Applied
                        {
                            sh.master_unicast_ack_seq
                                .store(pa.cmd_seq, Ordering::Release);
                        }
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready(&topics) && subs_ready(&subs) {
                sh.ready[0].store(true, Ordering::Release);
            }
            if pending.is_none()
                && let Ok(mut guard) = sh.master_action.try_lock()
            {
                pending = guard.take();
            }

            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                let tx_us = now_fleet_us();
                if ts_master
                    .poll_reply(&mut topics, link, (0, 0), tx_us, tx_us * 1_000)
                    .unwrap_or(false)
                {
                    return Ok(true);
                }
                if let Some(action) = pending {
                    let sent = match action {
                        MasterAction::Cmd(cmd) => {
                            sh.master_cmd_sent_us.store(tx_us, Ordering::Release);
                            fc_master
                                .publish_cmd(&mut topics, link, (1, 0), tx_us * 1_000, cmd)
                                .unwrap_or(false)
                        }
                        MasterAction::TamperedRaw(raw) => {
                            if link.is_free() && topics.is_open(1) {
                                topics.publish(link, 1, 0, tx_us * 1_000, &raw).is_ok()
                            } else {
                                false
                            }
                        }
                    };
                    if sent {
                        pending = None;
                        return Ok(true);
                    }
                }
                Ok(false)
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        MasterReport {
            port: port.stats(),
            ts_master: ts_master.stats(),
            fc_master: fc_master.stats(),
            cmd_ack_lat_us,
        }
    })
}

struct FollowerState {
    fidx: usize,
    node_id: u32,
    skew_us: i64,
    topics: Topics<2>,
    subs: Subscriptions<2>,
    ts_client: TimeSyncClient,
    agent: FleetControlAgent,
    rtt_us: Vec<u64>,
    residual_us: Vec<u64>,
}

impl FollowerState {
    fn new(fidx: usize) -> Self {
        let node_id = NODE_IDS[fidx + 1];
        Self {
            fidx,
            node_id,
            skew_us: CLOCK_SKEWS_US[fidx],
            topics: Topics::new(&FOLLOWER_TOPICS[fidx]),
            subs: Subscriptions::new(&FOLLOWER_SUBS),
            ts_client: TimeSyncClient::with_config(node_id, NODE_IDS[0], ts_client_cfg()),
            agent: FleetControlAgent::new(node_id, CameraPipelineConfig::new()),
            rtt_us: Vec::with_capacity(64),
            residual_us: Vec::with_capacity(64),
        }
    }

    fn local_us(&self) -> u64 {
        now_fleet_us().wrapping_add_signed(self.skew_us)
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, sh: &Shared) {
        let _ = self.topics.handle(frame);
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic == 0 {
                let true_us = now_fleet_us();
                let rx_local = true_us.wrapping_add_signed(self.skew_us);
                if let Ok(Some(sample)) = self.ts_client.observe_reply_bytes(s.payload, rx_local) {
                    self.rtt_us.push(u64::from(sample.rtt_us));
                    if self.ts_client.is_locked()
                        && let Some(est_fleet) = self.ts_client.local_to_fleet_us(rx_local)
                    {
                        let res = est_fleet.abs_diff(true_us);
                        self.residual_us.push(res);
                        sh.last_residual_us[self.fidx].store(res, Ordering::Release);
                    }
                    sh.locked[self.fidx].store(self.ts_client.is_locked(), Ordering::Release);
                    sh.sync_samples[self.fidx]
                        .store(self.ts_client.stats().replies_ok, Ordering::Release);
                }
            } else {
                let _ = self.agent.apply_bytes(s.payload);
            }
        }
    }

    fn pump_tx<const TX: usize>(
        &mut self,
        link: &mut orion_device_core::Link<TX>,
        now_ms: u32,
    ) -> bool {
        let l_us = self.local_us();
        let h_ns = now_fleet_us() * 1_000;
        if self
            .agent
            .poll_ack(&mut self.topics, link, (1, 0), h_ns)
            .unwrap_or(false)
        {
            return true;
        }
        self.ts_client
            .poll_request(&mut self.topics, link, (0, 0), now_ms, l_us, h_ns)
            .unwrap_or(false)
    }

    fn into_report(self, port: PortStats) -> FollowerReport {
        FollowerReport {
            node_id: self.node_id,
            port,
            ts_client: self.ts_client.stats(),
            agent: self.agent.stats(),
            final_cfg: self.agent.config(),
            final_offset_us: self.ts_client.offset_us(),
            min_rtt_us: self.ts_client.filter().min_rtt_us(),
            rtt_us: self.rtt_us,
            residual_us: self.residual_us,
        }
    }
}

pub fn spawn_tcp_follower(
    fidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = match fidx {
            0 => "fleet-usbncm-1",
            1 => "fleet-wifi-2",
            _ => "fleet-wifi-3",
        };
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), name);
        let mut st = FollowerState::new(fidx);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready(&st.topics) && subs_ready(&st.subs) {
                sh.ready[fidx + 1].store(true, Ordering::Release);
            }
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(st.pump_tx(link, now_ms))
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_follower(
    fidx: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            "fleet-uart-4",
        );
        let mut st = FollowerState::new(fidx);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready(&st.topics) && subs_ready(&st.subs) {
                sh.ready[fidx + 1].store(true, Ordering::Release);
            }
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(st.pump_tx(link, now_ms))
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}

pub fn make_wave_cfg(wave: u32) -> CameraPipelineConfig {
    let even = (wave & 1) == 0;
    CameraPipelineConfig {
        exposure_us: if even { 4_500 } else { 3_200 },
        gain_q8: if even { 512 } else { 384 },
        ae_enable: !even,
        dictionary: if even {
            FiducialDict::Tag36h11
        } else {
            FiducialDict::Tag16h5
        },
        tag_size_mm: if even { 165 } else { 150 },
        pipeline_enabled: true,
    }
}
