//! Reusable MCU runners for the 5-MCU Mixed-Transport Fail-Loud Fault Observability (`"FE"` v1),
//! Instant Primary Camera-Host Failover, & Clean Auto-Recovery soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose,
    DenseTagPubStats, DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, FaultSeverity,
    Field, FieldType, FleetFaultSubscriber, FleetHealthStats, MCU_FAULT_LEN, MCU_PEER_BEACON_LEN,
    MESH_CAP_CAMERA, MESH_CAP_DISPLAY, MESH_CAP_VISION, MESH_CAP_WEB_UI, MESH_FLAG_CLOCK_LOCKED,
    MESH_FLAG_PRIMARY_CLAIM, MESH_FLAG_STREAMING, McuFaultCode, McuFaultFrame, McuFaultPubStats,
    McuFaultPublisher, McuPeerBeacon, McuPeerTableConfig, McuPeerTableStats, McuTransportKind,
    MeshBeaconConfig, MeshBeaconPublisher, MeshBeaconSubscriber, SubscribeSpec, SubscriptionHeard,
    SubscriptionState, Subscriptions, TopicSpec, Topics, tag_family,
};

use super::clock::ClockHandle;
use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const NODE_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
pub const LEASE_MS: u32 = 2_000; // Deliberately long so failover is 100% fault-driven!
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_096;
const TAG_PERIOD_US: u64 = 12_500; // 80 Hz dense tag stream.
const BEACON_PERIOD_MS: u32 = 80;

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

static CAM0_TOPICS: [TopicSpec; 3] = [
    topic("fault.beacon.0", 32, MCU_PEER_BEACON_LEN),
    topic("fault.tags.0", 32, DENSE_TAG_BATCH_MAX_LEN),
    topic("fault.events.0", 32, MCU_FAULT_LEN),
];
static CAM1_TOPICS: [TopicSpec; 2] = [
    topic("fault.beacon.1", 32, MCU_PEER_BEACON_LEN),
    topic("fault.tags.1", 32, DENSE_TAG_BATCH_MAX_LEN),
];
static CONS2_TOPICS: [TopicSpec; 1] = [topic("fault.beacon.2", 32, MCU_PEER_BEACON_LEN)];
static CONS3_TOPICS: [TopicSpec; 1] = [topic("fault.beacon.3", 32, MCU_PEER_BEACON_LEN)];
static CONS4_TOPICS: [TopicSpec; 1] = [topic("fault.beacon.4", 32, MCU_PEER_BEACON_LEN)];

static CAM0_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new("fault.beacon.1"),
    SubscribeSpec::new("fault.beacon.2"),
    SubscribeSpec::new("fault.beacon.3"),
    SubscribeSpec::new("fault.beacon.4"),
];
static CAM1_SUBS: [SubscribeSpec; 5] = [
    SubscribeSpec::new("fault.beacon.0"),
    SubscribeSpec::new("fault.beacon.2"),
    SubscribeSpec::new("fault.beacon.3"),
    SubscribeSpec::new("fault.beacon.4"),
    SubscribeSpec::new("fault.events.0"),
];
static CONS2_SUBS: [SubscribeSpec; 7] = [
    SubscribeSpec::new("fault.beacon.0"),
    SubscribeSpec::new("fault.beacon.1"),
    SubscribeSpec::new("fault.beacon.3"),
    SubscribeSpec::new("fault.beacon.4"),
    SubscribeSpec::new("fault.events.0"),
    SubscribeSpec::new("fault.tags.0"),
    SubscribeSpec::new("fault.tags.1"),
];
static CONS3_SUBS: [SubscribeSpec; 7] = [
    SubscribeSpec::new("fault.beacon.0"),
    SubscribeSpec::new("fault.beacon.1"),
    SubscribeSpec::new("fault.beacon.2"),
    SubscribeSpec::new("fault.beacon.4"),
    SubscribeSpec::new("fault.events.0"),
    SubscribeSpec::new("fault.tags.0"),
    SubscribeSpec::new("fault.tags.1"),
];
static CONS4_SUBS: [SubscribeSpec; 7] = [
    SubscribeSpec::new("fault.beacon.0"),
    SubscribeSpec::new("fault.beacon.1"),
    SubscribeSpec::new("fault.beacon.2"),
    SubscribeSpec::new("fault.beacon.3"),
    SubscribeSpec::new("fault.events.0"),
    SubscribeSpec::new("fault.tags.0"),
    SubscribeSpec::new("fault.tags.1"),
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

fn beacon_cfg() -> MeshBeaconConfig {
    MeshBeaconConfig {
        period_ms: BEACON_PERIOD_MS,
        immediate_on_open: true,
    }
}

fn table_cfg() -> McuPeerTableConfig {
    McuPeerTableConfig { lease_ms: LEASE_MS }
}

fn make_peer_beacon(idx: usize) -> McuPeerBeacon {
    match idx {
        0 => McuPeerBeacon::new(
            NODE_IDS[0],
            McuTransportKind::Ethernet,
            [192, 168, 50, 11],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION | MESH_CAP_WEB_UI,
            10,
            1,
        )
        .with_priority(200)
        .with_flags(MESH_FLAG_CLOCK_LOCKED),
        1 => McuPeerBeacon::new(
            NODE_IDS[1],
            McuTransportKind::UsbNcm,
            [10, 42, 0, 12],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            10,
            1,
        )
        .with_priority(150)
        .with_flags(MESH_FLAG_CLOCK_LOCKED),
        2 => McuPeerBeacon::new(
            NODE_IDS[2],
            McuTransportKind::Wifi,
            [192, 168, 50, 13],
            7447,
            MESH_CAP_DISPLAY | MESH_CAP_WEB_UI,
            10,
            1,
        )
        .with_priority(100)
        .with_flags(MESH_FLAG_CLOCK_LOCKED),
        3 => McuPeerBeacon::new(
            NODE_IDS[3],
            McuTransportKind::Wifi,
            [192, 168, 50, 14],
            7447,
            MESH_CAP_VISION | MESH_CAP_DISPLAY,
            10,
            1,
        )
        .with_priority(90)
        .with_flags(MESH_FLAG_CLOCK_LOCKED),
        _ => McuPeerBeacon::new(
            NODE_IDS[4],
            McuTransportKind::UsbUart,
            [0; 4],
            0,
            MESH_CAP_DISPLAY,
            10,
            1,
        )
        .with_priority(50)
        .with_flags(MESH_FLAG_CLOCK_LOCKED),
    }
}

fn make_tags_16(seq: u32, src: u32) -> [DenseTagEntry; 16] {
    let shift = ((seq & 0x1F) as i16) * 2;
    core::array::from_fn(|i| DenseTagEntry {
        tag: DenseTag2d {
            tag_id: (i as u16) + 1,
            family_id: tag_family::TAG_36H11,
            hamming: 0,
            decision_margin_q4: 600,
            corners_q4: [
                100 + shift,
                100,
                160 + shift,
                100,
                160 + shift,
                160,
                100 + shift,
                160,
            ],
        },
        pose: Some(DenseTagPose {
            translation_q12_mm: [((src as i32) * 10 + (i as i32) * 40) << 12, 0, 1_500 << 12],
            quat_q14: [16_384, 0, 0, 0],
            reproj_err_q8: 24,
        }),
    })
}

fn topics_ready<const N: usize>(t: &Topics<N>) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) > 0)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Clone, Copy)]
pub enum FaultCommand {
    InjectCsiAndIspBurst,
    ClearRecovery,
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub peer_count: [AtomicU8; BOARDS],
    pub elected_primary: [AtomicU32; BOARDS],
    pub stream_active: AtomicBool,
    pub stop: AtomicBool,
    pub cam0_cmd: Mutex<Option<FaultCommand>>,
    pub cam0_faulted: AtomicBool,
    pub cons_src0_frames: [AtomicU32; 3],
    pub cons_src1_frames: [AtomicU32; 3],
    pub peer_fault_rx: [AtomicU32; 4], // peers 1..4
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn all_elected(&self, want_primary: u32) -> bool {
        (0..BOARDS).all(|i| {
            self.peer_count[i].load(Ordering::Acquire) == BOARDS as u8
                && self.elected_primary[i].load(Ordering::Acquire) == want_primary
        })
    }

    pub fn peers_elected(&self, want_primary: u32) -> bool {
        (1..BOARDS).all(|i| self.elected_primary[i].load(Ordering::Acquire) == want_primary)
    }

    pub fn min_src0(&self) -> u32 {
        self.cons_src0_frames
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_src1(&self) -> u32 {
        self.cons_src1_frames
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_fault_rx(&self) -> u32 {
        self.peer_fault_rx
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn send_cam0_cmd(&self, cmd: FaultCommand) {
        let mut slot = self.cam0_cmd.lock().expect("lock");
        assert!(slot.is_none(), "previous cam0 command still pending");
        *slot = Some(cmd);
    }
}

pub struct PrimaryCamReport {
    pub port: PortStats,
    pub table: McuPeerTableStats,
    pub tag_pub: DenseTagPubStats,
    pub fault_pub: McuFaultPubStats,
}

pub struct BackupCamReport {
    pub port: PortStats,
    pub table: McuPeerTableStats,
    pub health: FleetHealthStats,
    pub tag_pub: DenseTagPubStats,
    pub fault_lat_us: Vec<u64>,
}

pub struct ConsumerReport {
    pub node_id: u32,
    pub port: PortStats,
    pub table: McuPeerTableStats,
    pub health: FleetHealthStats,
    pub tag_sub: DenseTagSubStats,
    pub fault_lat_us: Vec<u64>,
}

pub fn spawn_primary_cam0(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<PrimaryCamReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            "fault-cam-0",
        );
        let mut topics = Topics::<3>::new(&CAM0_TOPICS);
        let mut subs = Subscriptions::<4>::new(&CAM0_SUBS);
        let mut bpub = MeshBeaconPublisher::with_config(make_peer_beacon(0), beacon_cfg());
        let mut bsub = MeshBeaconSubscriber::<16>::with_config(table_cfg());
        let mut tpub = DenseTagPublisher::new(NODE_IDS[0], 0, 1280, 800);
        let mut fpub = McuFaultPublisher::new(NODE_IDS[0]);
        let mut self_buf = [0_u8; MCU_PEER_BEACON_LEN];
        let mut next_tag_us = 0_u64;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let _ = bsub.observe(s.payload, now_ms, |_| {});
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            let _ = bsub.poll(now_ms, |_| {});
            if topics_ready(&topics) && subs_ready(&subs) {
                sh.ready[0].store(true, Ordering::Release);
            }

            if let Ok(mut guard) = sh.cam0_cmd.try_lock()
                && let Some(cmd) = guard.take()
            {
                let ts = now_host_us();
                match cmd {
                    FaultCommand::InjectCsiAndIspBurst => {
                        sh.cam0_faulted.store(true, Ordering::Release);
                        let _ = bsub.table_mut().set_peer_faulted(NODE_IDS[0], true, |_| {});
                        fpub.report(
                            McuFaultCode::CsiTimeout,
                            FaultSeverity::Critical,
                            0xDEAD_0104,
                            1,
                            ts,
                            "csi0 rx frame timeout",
                        )
                        .expect("report csi");
                        fpub.report(
                            McuFaultCode::IspError,
                            FaultSeverity::Critical,
                            0xDEAD_0208,
                            2,
                            ts,
                            "isp fifo overflow",
                        )
                        .expect("report isp");
                    }
                    FaultCommand::ClearRecovery => {
                        sh.cam0_faulted.store(false, Ordering::Release);
                        let _ = bsub
                            .table_mut()
                            .set_peer_faulted(NODE_IDS[0], false, |_| {});
                        fpub.report_cleared(McuFaultCode::IspError, ts, "csi0 isp recovered")
                            .expect("report clear");
                    }
                }
            }

            let faulted = sh.cam0_faulted.load(Ordering::Acquire);
            let is_primary = !faulted && bsub.is_primary(NODE_IDS[0]);
            let streaming = is_primary && sh.stream_active.load(Ordering::Acquire);
            bpub.set_flags(
                MESH_FLAG_CLOCK_LOCKED
                    | (if is_primary {
                        MESH_FLAG_PRIMARY_CLAIM
                    } else {
                        0
                    })
                    | (if streaming { MESH_FLAG_STREAMING } else { 0 }),
            );

            let clk_us = clk.now_us();
            if streaming && pending_tags.is_none() && (next_tag_us == 0 || clk_us >= next_tag_us) {
                pending_tags = Some((now_host_us(), make_tags_16(tpub.next_seq(), NODE_IDS[0])));
                next_tag_us = clk_us + TAG_PERIOD_US;
            } else if !streaming {
                pending_tags = None;
                next_tag_us = 0;
            }

            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                let hns = now_host_us() * 1_000;
                if fpub.poll(&mut topics, link, (2, 0), hns).unwrap_or(false) {
                    return Ok(true);
                }
                if bpub
                    .poll_wanted(&mut topics, link, (0, 0), now_ms, uptime_s, hns)
                    .unwrap_or(false)
                {
                    let mut own = bpub.template();
                    own.uptime_s = uptime_s;
                    if own.encode(&mut self_buf).is_ok() {
                        let _ = bsub.observe(&self_buf, now_ms, |_| {});
                    }
                    return Ok(true);
                }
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
            });

            sh.peer_count[0].store(bsub.table().len() as u8, Ordering::Release);
            sh.elected_primary[0].store(
                bsub.primary_camera_node_id().unwrap_or(0),
                Ordering::Release,
            );
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        PrimaryCamReport {
            port: port.stats(),
            table: bsub.table_stats(),
            tag_pub: tpub.stats(),
            fault_pub: fpub.stats(),
        }
    })
}

pub fn spawn_backup_cam1(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<BackupCamReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            "fault-cam-1",
        );
        let mut topics = Topics::<2>::new(&CAM1_TOPICS);
        let mut subs = Subscriptions::<5>::new(&CAM1_SUBS);
        let mut bpub = MeshBeaconPublisher::with_config(make_peer_beacon(1), beacon_cfg());
        let mut bsub = MeshBeaconSubscriber::<16>::with_config(table_cfg());
        let mut fsub = FleetFaultSubscriber::<16>::new();
        let mut tpub = DenseTagPublisher::new(NODE_IDS[1], 1, 1280, 800);
        let mut self_buf = [0_u8; MCU_PEER_BEACON_LEN];
        let mut fault_lat_us = Vec::with_capacity(64);
        let mut next_tag_us = 0_u64;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.topic < 4 {
                        let _ = bsub.observe(s.payload, now_ms, |_| {});
                    } else if let Ok(ff) = McuFaultFrame::decode(s.payload) {
                        let lat = now_host_us().saturating_sub(ff.timestamp_us);
                        fault_lat_us.push(lat);
                        let _ = fsub.observe_with_peers(
                            s.payload,
                            now_ms,
                            bsub.table_mut(),
                            |_| {},
                            |_| {},
                        );
                        sh.peer_fault_rx[0].store(fsub.stats().frames_ok, Ordering::Release);
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            let _ = bsub.poll(now_ms, |_| {});
            if topics_ready(&topics) && subs_ready(&subs) {
                sh.ready[1].store(true, Ordering::Release);
            }

            let is_primary = bsub.is_primary(NODE_IDS[1]);
            let streaming = is_primary && sh.stream_active.load(Ordering::Acquire);
            bpub.set_flags(
                MESH_FLAG_CLOCK_LOCKED
                    | (if is_primary {
                        MESH_FLAG_PRIMARY_CLAIM
                    } else {
                        0
                    })
                    | (if streaming { MESH_FLAG_STREAMING } else { 0 }),
            );

            let clk_us = clk.now_us();
            if streaming && pending_tags.is_none() && (next_tag_us == 0 || clk_us >= next_tag_us) {
                pending_tags = Some((now_host_us(), make_tags_16(tpub.next_seq(), NODE_IDS[1])));
                next_tag_us = clk_us + TAG_PERIOD_US;
            } else if !streaming {
                pending_tags = None;
                next_tag_us = 0;
            }

            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                let hns = now_host_us() * 1_000;
                if bpub
                    .poll_wanted(&mut topics, link, (0, 0), now_ms, uptime_s, hns)
                    .unwrap_or(false)
                {
                    let mut own = bpub.template();
                    own.uptime_s = uptime_s;
                    if own.encode(&mut self_buf).is_ok() {
                        let _ = bsub.observe(&self_buf, now_ms, |_| {});
                    }
                    return Ok(true);
                }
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
            });

            sh.peer_count[1].store(bsub.table().len() as u8, Ordering::Release);
            sh.elected_primary[1].store(
                bsub.primary_camera_node_id().unwrap_or(0),
                Ordering::Release,
            );
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        BackupCamReport {
            port: port.stats(),
            table: bsub.table_stats(),
            health: fsub.stats(),
            tag_pub: tpub.stats(),
            fault_lat_us,
        }
    })
}

struct ConsumerState {
    idx: usize,
    cons_slot: usize,
    topics: Topics<1>,
    subs: Subscriptions<7>,
    bpub: MeshBeaconPublisher,
    bsub: MeshBeaconSubscriber<16>,
    fsub: FleetFaultSubscriber<16>,
    tsub: DenseTagSubscriber,
    src0_frames: u32,
    src1_frames: u32,
    fault_lat_us: Vec<u64>,
    self_buf: [u8; MCU_PEER_BEACON_LEN],
}

impl ConsumerState {
    fn new(idx: usize, cons_slot: usize) -> Self {
        let topics_spec = match idx {
            2 => &CONS2_TOPICS,
            3 => &CONS3_TOPICS,
            _ => &CONS4_TOPICS,
        };
        let subs_spec = match idx {
            2 => &CONS2_SUBS,
            3 => &CONS3_SUBS,
            _ => &CONS4_SUBS,
        };
        Self {
            idx,
            cons_slot,
            topics: Topics::new(topics_spec),
            subs: Subscriptions::new(subs_spec),
            bpub: MeshBeaconPublisher::with_config(make_peer_beacon(idx), beacon_cfg()),
            bsub: MeshBeaconSubscriber::<16>::with_config(table_cfg()),
            fsub: FleetFaultSubscriber::<16>::new(),
            tsub: DenseTagSubscriber::new(),
            src0_frames: 0,
            src1_frames: 0,
            fault_lat_us: Vec::with_capacity(64),
            self_buf: [0_u8; MCU_PEER_BEACON_LEN],
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, now_ms: u32, sh: &Shared) {
        let _ = self.topics.handle(frame);
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic < 4 {
                let _ = self.bsub.observe(s.payload, now_ms, |_| {});
            } else if s.topic == 4 {
                if let Ok(ff) = McuFaultFrame::decode(s.payload) {
                    self.fault_lat_us
                        .push(now_host_us().saturating_sub(ff.timestamp_us));
                    let _ = self.fsub.observe_with_peers(
                        s.payload,
                        now_ms,
                        self.bsub.table_mut(),
                        |_| {},
                        |_| {},
                    );
                    sh.peer_fault_rx[self.cons_slot + 1]
                        .store(self.fsub.stats().frames_ok, Ordering::Release);
                }
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                if view.header().source_node_id == NODE_IDS[0] {
                    self.src0_frames += 1;
                } else if view.header().source_node_id == NODE_IDS[1] {
                    self.src1_frames += 1;
                }
            }
        }
    }

    fn publish_self_beacon<const TX: usize>(
        &mut self,
        link: &mut orion_device_core::Link<TX>,
        now_ms: u32,
        uptime_s: u32,
    ) -> bool {
        let hns = now_host_us() * 1_000;
        if self
            .bpub
            .poll_wanted(&mut self.topics, link, (0, 0), now_ms, uptime_s, hns)
            .unwrap_or(false)
        {
            let mut own = self.bpub.template();
            own.uptime_s = uptime_s;
            if own.encode(&mut self.self_buf).is_ok() {
                let _ = self.bsub.observe(&self.self_buf, now_ms, |_| {});
            }
            return true;
        }
        false
    }

    fn update_shared(&self, sh: &Shared) {
        if topics_ready(&self.topics) && subs_ready(&self.subs) {
            sh.ready[self.idx].store(true, Ordering::Release);
        }
        sh.peer_count[self.idx].store(self.bsub.table().len() as u8, Ordering::Release);
        sh.elected_primary[self.idx].store(
            self.bsub.primary_camera_node_id().unwrap_or(0),
            Ordering::Release,
        );
        sh.cons_src0_frames[self.cons_slot].store(self.src0_frames, Ordering::Release);
        sh.cons_src1_frames[self.cons_slot].store(self.src1_frames, Ordering::Release);
    }

    fn into_report(self, port: PortStats) -> ConsumerReport {
        ConsumerReport {
            node_id: NODE_IDS[self.idx],
            port,
            table: self.bsub.table_stats(),
            health: self.fsub.stats(),
            tag_sub: self.tsub.stats(),
            fault_lat_us: self.fault_lat_us,
        }
    }
}

pub fn spawn_tcp_consumer(
    idx: usize,
    cons_slot: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<ConsumerReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = if idx == 2 {
            "fault-cons-2"
        } else {
            "fault-cons-3"
        };
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), name);
        let mut st = ConsumerState::new(idx, cons_slot);
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            let _ = st.bsub.poll(now_ms, |_| {});
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(st.publish_self_beacon(link, now_ms, uptime_s))
            });
            st.update_shared(&sh);
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_consumer(
    idx: usize,
    cons_slot: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<ConsumerReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 512>::new(
            PollPty::new(master),
            "fault-cons-4",
        );
        let mut st = ConsumerState::new(idx, cons_slot);
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            let _ = st.bsub.poll(now_ms, |_| {});
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(st.publish_self_beacon(link, now_ms, uptime_s))
            });
            st.update_shared(&sh);
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}
