//! Reusable MCU runners for the 5-MCU Mixed-Transport 30 FPS Chunked Camera Preview (`"PC"` v1:
//! 4 KiB JPEG + 12 KiB BTC4) + Concurrent 60 Hz Detections + Chunk-Loss Recovery soak test.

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
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, Field, FieldType,
    PREVIEW_CHUNK_MAX_WIRE_LEN, PreviewCodec, PreviewPubStats, PreviewPublisher, PreviewRxStats,
    PreviewSubscriber, SubscribeSpec, SubscriptionHeard, SubscriptionState, Subscriptions,
    TopicSpec, Topics, tag_family,
};

use super::{PollPty, PollTcp};

pub const BOARDS: usize = 5;
pub const PEERS: usize = BOARDS - 1;
pub const CAM_NODE_ID: u32 = 101;
pub const PEER_NODE_IDS: [u32; PEERS] = [102, 103, 104, 105];

pub const JPEG_BYTES: usize = 4_096;
pub const BTC4_BYTES: usize = 12_288;
const PREVIEW_MAX_BYTES: usize = 16_384;
const CAM_RX: usize = 4_096;
const CAM_TX: usize = 2_048;
const PEER_RX: usize = 8_192;
const PEER_TX: usize = 1_024;
const PREVIEW_PERIOD_US: u64 = 33_333; // 30 FPS.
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

static CAM_TOPICS: [TopicSpec; 2] = [
    topic("preview.cam0", 128, PREVIEW_CHUNK_MAX_WIRE_LEN),
    topic("preview.tags.0", 64, 1_024),
];
static PEER_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("preview.cam0"),
    SubscribeSpec::new("preview.tags.0"),
];

pub fn now_host_us() -> u64 {
    SampleTime::now().as_nanos() / 1_000
}

fn fill_pattern(buf: &mut [u8], seq: u32, salt: u8) {
    let base = (seq as u8).wrapping_mul(29).wrapping_add(salt);
    for (i, b) in buf.iter_mut().enumerate() {
        *b = base.wrapping_add((i as u8).wrapping_mul(17));
    }
}

fn verify_pattern(bytes: &[u8], seq: u32, salt: u8) -> bool {
    let base = (seq as u8).wrapping_mul(29).wrapping_add(salt);
    bytes
        .iter()
        .enumerate()
        .all(|(i, &b)| b == base.wrapping_add((i as u8).wrapping_mul(17)))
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

fn topics_ready<const N: usize>(t: &Topics<N>) -> bool {
    (0..N).all(|i| t.is_open(i) && t.subscribers(i) == PEERS as u32)
}

fn subs_ready<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

#[derive(Default)]
pub struct Shared {
    pub ready: [AtomicBool; BOARDS],
    pub start: AtomicBool,
    pub stop: AtomicBool,
    pub peer_preview_ok: [AtomicU32; PEERS],
    pub peer_tags_ok: [AtomicU32; PEERS],
    pub peer_stale_drops: [AtomicU32; PEERS],
}

impl Shared {
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|f| f.load(Ordering::Acquire))
    }

    pub fn min_preview_ok(&self) -> u32 {
        self.peer_preview_ok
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

    pub fn min_stale_drops(&self) -> u32 {
        self.peer_stale_drops
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }
}

pub struct CameraHostReport {
    pub port: PortStats,
    pub preview_pub: PreviewPubStats,
    pub tag_pub: DenseTagPubStats,
    pub dropped_chunk_injected: bool,
}

pub struct PeerReceiverReport {
    pub node_id: u32,
    pub port: PortStats,
    pub preview_rx: PreviewRxStats,
    pub tag_sub: DenseTagSubStats,
    pub jpeg_lat_us: Vec<u64>,
    pub btc4_lat_us: Vec<u64>,
    pub tag_lat_us: Vec<u64>,
    pub pattern_mismatches: u32,
}

pub fn spawn_camera_host(
    addr: SocketAddr,
    drop_chunk_frame_seq: u32,
    sh: Arc<Shared>,
) -> JoinHandle<CameraHostReport> {
    spawn(move || {
        let mut port =
            SocketPort::<PollTcp, CAM_RX, CAM_TX>::client(PollTcp::connect(addr), "preview-cam-0");
        let mut topics = Topics::<2>::new(&CAM_TOPICS);
        let mut ppub = PreviewPublisher::<PREVIEW_MAX_BYTES>::new(CAM_NODE_ID, 1_024);
        let mut tpub = DenseTagPublisher::new(CAM_NODE_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);
        let mut jpeg_buf = [0_u8; JPEG_BYTES];
        let mut btc4_buf = [0_u8; BTC4_BYTES];
        let mut next_prev_us = 0_u64;
        let mut next_tag_us = 0_u64;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut dropped_chunk_injected = false;
        let boot = Instant::now();

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
            });
            if topics_ready(&topics) {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let host_us = now_host_us();
                if next_prev_us == 0 || host_us >= next_prev_us {
                    let seq = ppub.next_seq();
                    if (seq & 1) == 1 {
                        fill_pattern(&mut jpeg_buf, seq, 0x22);
                        let _ = ppub.submit(PreviewCodec::JpegGray, 320, 240, host_us, &jpeg_buf);
                    } else {
                        fill_pattern(&mut btc4_buf, seq, 0x77);
                        let _ = ppub.submit(PreviewCodec::Btc4, 320, 240, host_us, &btc4_buf);
                    }
                    next_prev_us =
                        if next_prev_us == 0 || host_us > next_prev_us + PREVIEW_PERIOD_US * 2 {
                            host_us + PREVIEW_PERIOD_US
                        } else {
                            next_prev_us + PREVIEW_PERIOD_US
                        };
                }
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
                            // Inject 1 simulated chunk drop on the designated frame!
                            if !dropped_chunk_injected
                                && ppub.active_cursor() == Some((drop_chunk_frame_seq, 1))
                            {
                                ppub.skip_next_chunk();
                                dropped_chunk_injected = true;
                            }
                            let hns = now_host_us() * 1_000;
                            Ok(ppub
                                .poll_wanted(&mut topics, link, (0, 0), hns)
                                .unwrap_or(false))
                        }
                    })
                });
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        CameraHostReport {
            port: port.stats(),
            preview_pub: ppub.stats(),
            tag_pub: tpub.stats(),
            dropped_chunk_injected,
        }
    })
}

struct PeerState {
    pidx: usize,
    subs: Subscriptions<2>,
    psub: PreviewSubscriber<PREVIEW_MAX_BYTES>,
    tsub: DenseTagSubscriber,
    jpeg_lat_us: Vec<u64>,
    btc4_lat_us: Vec<u64>,
    tag_lat_us: Vec<u64>,
    pattern_mismatches: u32,
}

impl PeerState {
    fn new(pidx: usize) -> Self {
        Self {
            pidx,
            subs: Subscriptions::new(&PEER_SUBS),
            psub: PreviewSubscriber::new(),
            tsub: DenseTagSubscriber::new(),
            jpeg_lat_us: Vec::with_capacity(64),
            btc4_lat_us: Vec::with_capacity(64),
            tag_lat_us: Vec::with_capacity(256),
            pattern_mismatches: 0,
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, sh: &Shared) {
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            if s.topic == 0 {
                if let Ok(Some(img)) = self.psub.ingest(s.payload) {
                    let lat = now_host_us().saturating_sub(img.timestamp_us);
                    match img.codec {
                        PreviewCodec::JpegGray => {
                            if img.bytes.len() != JPEG_BYTES
                                || !verify_pattern(img.bytes, img.frame_seq, 0x22)
                            {
                                self.pattern_mismatches += 1;
                            }
                            self.jpeg_lat_us.push(lat);
                        }
                        PreviewCodec::Btc4 => {
                            if img.bytes.len() != BTC4_BYTES
                                || !verify_pattern(img.bytes, img.frame_seq, 0x77)
                            {
                                self.pattern_mismatches += 1;
                            }
                            self.btc4_lat_us.push(lat);
                        }
                        _ => self.pattern_mismatches += 1,
                    }
                    let st = self.psub.stats();
                    sh.peer_preview_ok[self.pidx].store(st.frames_completed, Ordering::Release);
                    sh.peer_stale_drops[self.pidx]
                        .store(st.stale_frames_dropped, Ordering::Release);
                }
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                self.tag_lat_us
                    .push(now_host_us().saturating_sub(view.header().capture_ts_us));
                sh.peer_tags_ok[self.pidx].store(self.tsub.stats().frames_ok, Ordering::Release);
            }
        }
    }

    fn into_report(self, port: PortStats) -> PeerReceiverReport {
        PeerReceiverReport {
            node_id: PEER_NODE_IDS[self.pidx],
            port,
            preview_rx: self.psub.stats(),
            tag_sub: self.tsub.stats(),
            jpeg_lat_us: self.jpeg_lat_us,
            btc4_lat_us: self.btc4_lat_us,
            tag_lat_us: self.tag_lat_us,
            pattern_mismatches: self.pattern_mismatches,
        }
    }
}

pub fn spawn_tcp_peer(
    pidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
) -> JoinHandle<PeerReceiverReport> {
    spawn(move || {
        let name = match pidx {
            0 => "preview-usbncm-1",
            1 => "preview-wifi-2",
            _ => "preview-wifi-3",
        };
        let mut port =
            SocketPort::<PollTcp, PEER_RX, PEER_TX>::client(PollTcp::connect(addr), name);
        let mut st = PeerState::new(pidx);
        let boot = Instant::now();
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.subs.poll(link, t);
            });
            if subs_ready(&st.subs) {
                sh.ready[pidx + 1].store(true, Ordering::Release);
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_peer(
    pidx: usize,
    master: File,
    sh: Arc<Shared>,
) -> JoinHandle<PeerReceiverReport> {
    spawn(move || {
        let mut port = StreamPort::<PollPty, PEER_RX, PEER_TX, 512>::new(
            PollPty::new(master),
            "preview-uart-4",
        );
        let mut st = PeerState::new(pidx);
        let boot = Instant::now();
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.subs.poll(link, t);
            });
            if subs_ready(&st.subs) {
                sh.ready[pidx + 1].store(true, Ordering::Release);
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        st.into_report(port.stats())
    })
}
