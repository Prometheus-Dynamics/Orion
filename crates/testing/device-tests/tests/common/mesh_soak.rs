//! Reusable MCU runners for the 5-MCU Multi-MCU Mesh Discovery, Primary Camera-Host Election,
//! 100 Hz 64-Tag Dense Vision Streaming, & Automatic Failover soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    ClockConfig, ClockSync, DENSE_TAG_BATCH_MAX_LEN, DENSE_TAG_FLAG_CLOCK_LOCKED,
    DENSE_TAG_FLAG_EXPOSURE_VALID, DENSE_TAG_MAX_DETECTIONS, DenseTag2d, DenseTagEntry,
    DenseTagPose, DenseTagPubStats, DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, Field,
    FieldType, MCU_PEER_BEACON_LEN, MESH_CAP_CAMERA, MESH_CAP_DISPLAY, MESH_CAP_VISION,
    MESH_CAP_WEB_UI, MESH_FLAG_CLOCK_LOCKED, MESH_FLAG_PRIMARY_CLAIM, MESH_FLAG_STREAMING,
    McuPeerBeacon, McuPeerTableConfig, McuPeerTableStats, McuTransportKind, MeshBeaconConfig,
    MeshBeaconPubStats, MeshBeaconPublisher, MeshBeaconSubStats, MeshBeaconSubscriber,
    SubscribeSpec, SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, Topics,
    tag_family,
};

use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const NODE_IDS: [u32; BOARDS] = [101, 102, 103, 104, 105];
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_096;
const TAG_PERIOD_US: u64 = 10_000; // 100 Hz full 64-tag + 64-pose frames (3,116 B each).
const BEACON_PERIOD_MS: u32 = 60;
pub const LEASE_MS: u32 = 280;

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

static CAM0_TOPICS: [TopicSpec; 2] = [
    topic("mesh.beacon.0", 32, MCU_PEER_BEACON_LEN),
    topic("mesh.tags.0", 32, DENSE_TAG_BATCH_MAX_LEN),
];
static CAM1_TOPICS: [TopicSpec; 2] = [
    topic("mesh.beacon.1", 32, MCU_PEER_BEACON_LEN),
    topic("mesh.tags.1", 32, DENSE_TAG_BATCH_MAX_LEN),
];
static CONS2_TOPICS: [TopicSpec; 1] = [topic("mesh.beacon.2", 32, MCU_PEER_BEACON_LEN)];
static CONS3_TOPICS: [TopicSpec; 1] = [topic("mesh.beacon.3", 32, MCU_PEER_BEACON_LEN)];
static CONS4_TOPICS: [TopicSpec; 1] = [topic("mesh.beacon.4", 32, MCU_PEER_BEACON_LEN)];

static CAM0_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new("mesh.beacon.1"),
    SubscribeSpec::new("mesh.beacon.2"),
    SubscribeSpec::new("mesh.beacon.3"),
    SubscribeSpec::new("mesh.beacon.4"),
];
static CAM1_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new("mesh.beacon.0"),
    SubscribeSpec::new("mesh.beacon.2"),
    SubscribeSpec::new("mesh.beacon.3"),
    SubscribeSpec::new("mesh.beacon.4"),
];
static CONS2_SUBS: [SubscribeSpec; 6] = [
    SubscribeSpec::new("mesh.beacon.0"),
    SubscribeSpec::new("mesh.beacon.1"),
    SubscribeSpec::new("mesh.beacon.3"),
    SubscribeSpec::new("mesh.beacon.4"),
    SubscribeSpec::new("mesh.tags.0"),
    SubscribeSpec::new("mesh.tags.1"),
];
static CONS3_SUBS: [SubscribeSpec; 6] = [
    SubscribeSpec::new("mesh.beacon.0"),
    SubscribeSpec::new("mesh.beacon.1"),
    SubscribeSpec::new("mesh.beacon.2"),
    SubscribeSpec::new("mesh.beacon.4"),
    SubscribeSpec::new("mesh.tags.0"),
    SubscribeSpec::new("mesh.tags.1"),
];
static CONS4_SUBS: [SubscribeSpec; 6] = [
    SubscribeSpec::new("mesh.beacon.0"),
    SubscribeSpec::new("mesh.beacon.1"),
    SubscribeSpec::new("mesh.beacon.2"),
    SubscribeSpec::new("mesh.beacon.3"),
    SubscribeSpec::new("mesh.tags.0"),
    SubscribeSpec::new("mesh.tags.1"),
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

fn clock_cfg() -> ClockConfig {
    ClockConfig {
        fast_poll_ms: 15,
        poll_ms: 250,
        retry_ms: 60,
        max_rtt_us: 100_000,
        ewma_shift: 2,
        ..ClockConfig::new()
    }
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

fn make_64_tags(seq: u32, source_node_id: u32) -> [DenseTagEntry; DENSE_TAG_MAX_DETECTIONS] {
    let shift = ((seq & 0x3F) as i16) * 2;
    let src_bias = ((source_node_id & 0x0F) as i32) * 10;
    core::array::from_fn(|i| {
        let base_x = 80 + ((i as i16) & 7) * 140 + shift;
        let base_y = 60 + ((i as i16) >> 3) * 90;
        DenseTagEntry {
            tag: DenseTag2d {
                tag_id: (i as u16) + 1,
                family_id: tag_family::TAG_36H11,
                hamming: (i & 1) as u8,
                decision_margin_q4: 512 + (i as u16) * 4,
                corners_q4: [
                    base_x,
                    base_y,
                    base_x + 48,
                    base_y,
                    base_x + 48,
                    base_y + 48,
                    base_x,
                    base_y + 48,
                ],
            },
            pose: Some(DenseTagPose {
                translation_q12_mm: [
                    (src_bias + (i as i32) * 45) << 12,
                    (-300 + (i as i32) * 10) << 12,
                    (1_400 + (i as i32) * 25) << 12,
                ],
                quat_q14: [16_384, 0, 0, 0],
                reproj_err_q8: 28,
            }),
        }
    })
}

fn topics_ready<const N: usize>(clock: &ClockSync, t: &Topics<N>) -> bool {
    clock.is_settled() && (0..N).all(|i| t.is_open(i) && t.subscribers(i) > 0)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub peer_count: [AtomicU8; BOARDS],
    pub elected_primary: [AtomicU32; BOARDS],
    pub stream_active: AtomicBool,
    pub drop_primary: AtomicBool,
    pub stop: AtomicBool,
    pub cons_primary_frames: [AtomicU32; 3],
    pub cons_failover_frames: [AtomicU32; 3],
    pub backup_first_tx_us: AtomicU64,
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn all_discovered_and_elected(&self, want_peers: u8, want_primary: u32) -> bool {
        (0..BOARDS).all(|i| {
            self.peer_count[i].load(Ordering::Acquire) == want_peers
                && self.elected_primary[i].load(Ordering::Acquire) == want_primary
        })
    }

    pub fn survivors_elected(&self, want_peers: u8, want_primary: u32) -> bool {
        (1..BOARDS).all(|i| {
            self.peer_count[i].load(Ordering::Acquire) == want_peers
                && self.elected_primary[i].load(Ordering::Acquire) == want_primary
        })
    }

    pub fn min_primary_frames(&self) -> u32 {
        self.cons_primary_frames
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    pub fn min_failover_frames(&self) -> u32 {
        self.cons_failover_frames
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }
}

pub struct CameraNodeReport {
    pub node_id: u32,
    pub port: PortStats,
    pub beacon_pub: MeshBeaconPubStats,
    pub beacon_sub: MeshBeaconSubStats,
    pub table: McuPeerTableStats,
    pub tag_pub: DenseTagPubStats,
}

pub struct ConsumerNodeReport {
    pub node_id: u32,
    pub port: PortStats,
    pub beacon_pub: MeshBeaconPubStats,
    pub beacon_sub: MeshBeaconSubStats,
    pub table: McuPeerTableStats,
    pub tag_sub: DenseTagSubStats,
    pub primary_frames: u32,
    pub failover_frames: u32,
    pub lat_us: Vec<u64>,
    pub bad_tag_counts: u32,
}

pub fn spawn_camera_mcu(
    idx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
) -> JoinHandle<CameraNodeReport> {
    assert!(idx < 2);
    spawn(move || {
        let name = if idx == 0 { "mesh-cam-0" } else { "mesh-cam-1" };
        let topics_spec = if idx == 0 { &CAM0_TOPICS } else { &CAM1_TOPICS };
        let subs_spec = if idx == 0 { &CAM0_SUBS } else { &CAM1_SUBS };
        let node_id = NODE_IDS[idx];
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), name);
        let mut topics = Topics::<2>::new(topics_spec);
        let mut subs = Subscriptions::<4>::new(subs_spec);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut bpub = MeshBeaconPublisher::with_config(make_peer_beacon(idx), beacon_cfg());
        let mut bsub = MeshBeaconSubscriber::<16>::with_config(table_cfg());
        let mut tpub = DenseTagPublisher::new(node_id, idx as u16, 1280, 800);

        let boot = Instant::now();
        let local_offset_ns = 17_000_000_000_u64 + (idx as u64) * 31_000_000_000;
        let local_ns = || local_offset_ns + boot.elapsed().as_nanos() as u64;
        let mut next_tag_us = 0_u64;
        let mut self_buf = [0_u8; MCU_PEER_BEACON_LEN];
        let mut pending_tags: Option<(u64, u64, [DenseTagEntry; DENSE_TAG_MAX_DETECTIONS])> = None;

        while !sh.stop.load(Ordering::Acquire) {
            if idx == 0 && sh.drop_primary.load(Ordering::Acquire) {
                break;
            }
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = local_ns();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                let _ = clock.handle(frame, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let _ = bsub.observe(s.payload, now_ms, |_| {});
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            let _ = bsub.poll(now_ms, |_| {});

            let is_primary = bsub.is_primary(node_id);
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

            if topics_ready(&clock, &topics) && subs_ready(&subs) {
                sh.ready[idx].store(true, Ordering::Release);
            }

            let hns = clock.to_host_ns(local_ns());
            let host_us = orion_wire::ns_to_us_u64(hns);

            if streaming && pending_tags.is_none() && (next_tag_us == 0 || host_us >= next_tag_us) {
                let seq = tpub.next_seq();
                let real_us = now_host_us();
                pending_tags = Some((real_us, hns, make_64_tags(seq, node_id)));
                next_tag_us = if next_tag_us == 0 || host_us > next_tag_us + TAG_PERIOD_US * 2 {
                    host_us + TAG_PERIOD_US
                } else {
                    next_tag_us + TAG_PERIOD_US
                };
            } else if !streaming {
                next_tag_us = 0;
                pending_tags = None;
            }

            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                if clock.is_settled()
                    && bpub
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
                if let Some((cap_us, t_ns, ref entries)) = pending_tags
                    && tpub
                        .publish_entries_wanted(
                            &mut topics,
                            link,
                            (1, 0),
                            (
                                cap_us,
                                1_850,
                                DENSE_TAG_FLAG_CLOCK_LOCKED | DENSE_TAG_FLAG_EXPOSURE_VALID,
                            ),
                            t_ns,
                            entries,
                        )
                        .unwrap_or(false)
                {
                    if idx == 1 && sh.backup_first_tx_us.load(Ordering::Acquire) == 0 {
                        sh.backup_first_tx_us.store(cap_us, Ordering::Release);
                    }
                    pending_tags = None;
                    return Ok(true);
                }
                Ok(false)
            });

            sh.peer_count[idx].store(bsub.table().len() as u8, Ordering::Release);
            sh.elected_primary[idx].store(
                bsub.primary_camera_node_id().unwrap_or(0),
                Ordering::Release,
            );
            std::thread::sleep(Duration::from_micros(200));
        }

        CameraNodeReport {
            node_id,
            port: port.stats(),
            beacon_pub: bpub.stats(),
            beacon_sub: bsub.stats(),
            table: bsub.table_stats(),
            tag_pub: tpub.stats(),
        }
    })
}

struct ConsumerState {
    topics: Topics<1>,
    subs: Subscriptions<6>,
    clock: ClockSync,
    bpub: MeshBeaconPublisher,
    bsub: MeshBeaconSubscriber<16>,
    tsub: DenseTagSubscriber,
    primary_frames: u32,
    failover_frames: u32,
    bad_tag_counts: u32,
    lat_us: Vec<u64>,
    self_buf: [u8; MCU_PEER_BEACON_LEN],
}

impl ConsumerState {
    fn new(idx: usize) -> Self {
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
            topics: Topics::new(topics_spec),
            subs: Subscriptions::new(subs_spec),
            clock: ClockSync::with_config(clock_cfg()),
            bpub: MeshBeaconPublisher::with_config(make_peer_beacon(idx), beacon_cfg()),
            bsub: MeshBeaconSubscriber::<16>::with_config(table_cfg()),
            tsub: DenseTagSubscriber::new(),
            primary_frames: 0,
            failover_frames: 0,
            bad_tag_counts: 0,
            lat_us: Vec::with_capacity(512),
            self_buf: [0_u8; MCU_PEER_BEACON_LEN],
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, now_ms: u32, lns: u64) {
        let _ = self.topics.handle(frame);
        let _ = self.clock.handle(frame, now_ms, lns);
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic < 4 {
                let _ = self.bsub.observe(s.payload, now_ms, |_| {});
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                if view.tag_count() != DENSE_TAG_MAX_DETECTIONS
                    || view.pose_count() != DENSE_TAG_MAX_DETECTIONS
                {
                    self.bad_tag_counts += 1;
                }
                let src = view.header().source_node_id;
                if src == NODE_IDS[0] {
                    self.primary_frames += 1;
                } else if src == NODE_IDS[1] {
                    self.failover_frames += 1;
                }
                self.lat_us
                    .push(now_host_us().saturating_sub(view.header().capture_ts_us));
            }
        }
    }

    fn publish_self_beacon<const TX: usize>(
        &mut self,
        link: &mut orion_device_core::Link<TX>,
        now_ms: u32,
        uptime_s: u32,
        hns: u64,
    ) -> bool {
        if !self.clock.is_settled() {
            return false;
        }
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

    fn publish_shared(&self, idx: usize, cons_slot: usize, sh: &Shared) {
        if topics_ready(&self.clock, &self.topics) && subs_ready(&self.subs) {
            sh.ready[idx].store(true, Ordering::Release);
        }
        sh.peer_count[idx].store(self.bsub.table().len() as u8, Ordering::Release);
        sh.elected_primary[idx].store(
            self.bsub.primary_camera_node_id().unwrap_or(0),
            Ordering::Release,
        );
        sh.cons_primary_frames[cons_slot].store(self.primary_frames, Ordering::Release);
        sh.cons_failover_frames[cons_slot].store(self.failover_frames, Ordering::Release);
    }

    fn into_report(self, node_id: u32, port: PortStats) -> ConsumerNodeReport {
        ConsumerNodeReport {
            node_id,
            port,
            beacon_pub: self.bpub.stats(),
            beacon_sub: self.bsub.stats(),
            table: self.bsub.table_stats(),
            tag_sub: self.tsub.stats(),
            primary_frames: self.primary_frames,
            failover_frames: self.failover_frames,
            lat_us: self.lat_us,
            bad_tag_counts: self.bad_tag_counts,
        }
    }
}

pub fn spawn_tcp_consumer(
    idx: usize,
    cons_slot: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
) -> JoinHandle<ConsumerNodeReport> {
    spawn(move || {
        let name = if idx == 2 {
            "mesh-cons-2"
        } else {
            "mesh-cons-3"
        };
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), name);
        let mut st = ConsumerState::new(idx);
        let boot = Instant::now();
        let local_offset_ns = 11_000_000_000_u64 + (idx as u64) * 23_000_000_000;
        let local_ns = || local_offset_ns + boot.elapsed().as_nanos() as u64;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = local_ns();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, lns));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
                let _ = st.clock.poll(link, t, lns);
            });
            let _ = st.bsub.poll(now_ms, |_| {});
            let hns = st.clock.to_host_ns(local_ns());
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(st.publish_self_beacon(link, now_ms, uptime_s, hns))
            });
            st.publish_shared(idx, cons_slot, &sh);
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(NODE_IDS[idx], port.stats())
    })
}

pub fn spawn_pty_consumer(
    idx: usize,
    cons_slot: usize,
    master: File,
    sh: Arc<Shared>,
) -> JoinHandle<ConsumerNodeReport> {
    spawn(move || {
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 512>::new(
            PollPty::new(master),
            "mesh-cons-4",
        );
        let mut st = ConsumerState::new(idx);
        let boot = Instant::now();
        let local_offset_ns = 11_000_000_000_u64 + (idx as u64) * 23_000_000_000;
        let local_ns = || local_offset_ns + boot.elapsed().as_nanos() as u64;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = local_ns();
            let uptime_s = 10 + (now_ms / 1_000);
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, lns));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
                let _ = st.clock.poll(link, t, lns);
            });
            let _ = st.bsub.poll(now_ms, |_| {});
            let hns = st.clock.to_host_ns(local_ns());
            let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                Ok(st.publish_self_beacon(link, now_ms, uptime_s, hns))
            });
            st.publish_shared(idx, cons_slot, &sh);
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(NODE_IDS[idx], port.stats())
    })
}
