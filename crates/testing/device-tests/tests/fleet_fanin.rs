//! Concurrent 5-board multi-MCU fan-in end to end: 1 TCP `SocketPort` + 4 PTY `StreamPort`s
//! streaming 60 KiB multi-chunk bursts (`15 x 4136 B`) and `PortStats` telemetry simultaneously
//! through ONE `Board` (`Comm` + `Broker` + `BrokerProxy` + `Outbound`), while receiving
//! independent downlink parameter patches.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion::topics::{Field as ClientField, FieldId, Next, OnSubscribe, SampleTime, TopicDecl};
use orion::{Address, Orion};
use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    Field, FieldType, SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, Topics,
};
use orion_stubs::{Board, Options};
use orion_wire::FrameView;

use crate::common::{PollPty, PollTcp, dir, pty};

const BOARDS: usize = 5;
const CHUNK_HDR_LEN: usize = 40;
const CHUNK_BODY_LEN: usize = 4096;
const CHUNK_LEN: usize = CHUNK_HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_FRAME: usize = 15;
const FRAME_PAYLOAD_BYTES: usize = CHUNKS_PER_FRAME * CHUNK_LEN;
const STATS_LEN: usize = 44;
const DEVICE_RX: usize = 4200;
const DEVICE_TX: usize = 4200;
const WARMUP_FRAME_ID: u32 = u32::MAX;

static CHUNK_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static STATS_FIELDS: [Field; 1] = [Field::new("stats", FieldType::Bytes, "")];

static BOARD_TOPICS: [[TopicSpec; 2]; BOARDS] = [
    board_topics("mcu.0.chunks", "mcu.0.stats"),
    board_topics("mcu.1.chunks", "mcu.1.stats"),
    board_topics("mcu.2.chunks", "mcu.2.stats"),
    board_topics("mcu.3.chunks", "mcu.3.stats"),
    board_topics("mcu.4.chunks", "mcu.4.stats"),
];

static BOARD_SUBS: [[SubscribeSpec; 1]; BOARDS] = [
    [SubscribeSpec::new("host.cfg.0")],
    [SubscribeSpec::new("host.cfg.1")],
    [SubscribeSpec::new("host.cfg.2")],
    [SubscribeSpec::new("host.cfg.3")],
    [SubscribeSpec::new("host.cfg.4")],
];

const BOARD_NAMES: [&str; BOARDS] = [
    "mcu-0-tcp",
    "mcu-1-ser",
    "mcu-2-ser",
    "mcu-3-ser",
    "mcu-4-ser",
];

const fn board_topics(chunks: &'static str, stats: &'static str) -> [TopicSpec; 2] {
    [
        TopicSpec {
            name: chunks,
            fields: &CHUNK_FIELDS,
            history: 256,
            expiry_ms: 0,
            max_payload: CHUNK_LEN as u32,
        },
        TopicSpec {
            name: stats,
            fields: &STATS_FIELDS,
            history: 32,
            expiry_ms: 0,
            max_payload: 64,
        },
    ]
}

fn encode_chunk_hdr(bid: u32, fid: u32, cidx: u32, param: u32, tx_ns: u64) -> [u8; CHUNK_HDR_LEN] {
    let mut hdr = [0_u8; CHUNK_HDR_LEN];
    hdr[0..4].copy_from_slice(&bid.to_le_bytes());
    hdr[4..8].copy_from_slice(&fid.to_le_bytes());
    hdr[8..12].copy_from_slice(&cidx.to_le_bytes());
    hdr[12..16].copy_from_slice(&param.to_le_bytes());
    hdr[16..24].copy_from_slice(&tx_ns.to_le_bytes());
    hdr[24..28].copy_from_slice(b"FAN5");
    hdr
}

fn u32_le(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(bytes[off..off + 4].try_into().expect("u32"))
}

fn decode_stats_sample(payload: &[u8]) -> (u32, u32) {
    assert_eq!(payload.len(), STATS_LEN);
    (
        u32_le(payload, 12),
        u32_le(payload, 32) + u32_le(payload, 36) + u32_le(payload, 40),
    )
}

fn encode_stats(frames_sent: u32, param_val: u32, s: PortStats) -> [u8; STATS_LEN] {
    let mut out = [0_u8; STATS_LEN];
    out[0..4].copy_from_slice(&frames_sent.to_le_bytes());
    out[4..8].copy_from_slice(&param_val.to_le_bytes());
    out[8..12].copy_from_slice(&s.rx_frames.to_le_bytes());
    out[12..16].copy_from_slice(&s.tx_frames.to_le_bytes());
    out[16..24].copy_from_slice(&s.rx_bytes.to_le_bytes());
    out[24..32].copy_from_slice(&s.tx_bytes.to_le_bytes());
    out[32..36].copy_from_slice(&s.rx_errors.to_le_bytes());
    out[36..40].copy_from_slice(&s.tx_errors.to_le_bytes());
    out[40..44].copy_from_slice(&s.busy_drops.to_le_bytes());
    out
}

fn decode_cfg(payload: &[u8]) -> Option<(u32, u32)> {
    (payload.len() >= 8).then(|| (u32_le(payload, 0), u32_le(payload, 4)))
}

fn encode_cfg(seq: u32, val: u32) -> [u8; 8] {
    let mut buf = [0_u8; 8];
    buf[0..4].copy_from_slice(&seq.to_le_bytes());
    buf[4..8].copy_from_slice(&val.to_le_bytes());
    buf
}

fn fill_chunk_body(board_id: u32, frame_id: u32, chunk_idx: u32, out: &mut [u8; CHUNK_BODY_LEN]) {
    let tag = ((board_id.wrapping_mul(31) ^ frame_id.wrapping_mul(17) ^ chunk_idx) & 0xFF) as u8;
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = (i as u8).wrapping_add(tag);
    }
}

#[derive(Default)]
struct CfgState {
    current_param: u32,
    last_seq: u32,
    patches_seen: u32,
}

impl CfgState {
    fn handle_frame(
        &mut self,
        topics: &mut Topics<2>,
        subs: &mut Subscriptions<1>,
        frame: &FrameView<'_>,
    ) {
        topics.handle(frame);
        if let SubscriptionHeard::Sample(sample) = subs.handle(frame)
            && sample.topic == 0
            && let Some((seq, val)) = decode_cfg(sample.payload)
            && seq > self.last_seq
        {
            self.last_seq = seq;
            self.current_param = val;
            self.patches_seen += 1;
        }
    }
}

struct McuReport {
    board_id: usize,
    transport: &'static str,
    stats: PortStats,
    final_param: u32,
    patches_seen: u32,
}

struct HostBoardReport {
    board_id: usize,
    frames_received: usize,
    chunks_received: usize,
    stats: StatsAcc,
    params_observed: Vec<u32>,
    elapsed: Duration,
    latencies_us: Vec<u64>,
}

enum Transport {
    Tcp(SocketAddr),
    Pty(File),
}

#[derive(Clone)]
struct RunSync {
    epoch: Instant,
    go: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
    frames: u32,
}

fn run_mcu(
    board_id: usize,
    transport: Transport,
    sync: RunSync,
    patch_gate: Arc<AtomicU32>,
    stall_after_warmup: bool,
) -> McuReport {
    let RunSync {
        epoch,
        go,
        done,
        frames: frames_to_send,
    } = sync;
    let mut topics = Topics::<2>::new(&BOARD_TOPICS[board_id]);
    let mut subs = Subscriptions::<1>::new(&BOARD_SUBS[board_id]);
    let mut cfg = CfgState::default();
    let mut body = [0_u8; CHUNK_BODY_LEN];

    macro_rules! run_loop {
        ($port:expr, $kind_label:expr) => {{
            let mut port = $port;
            let started = Instant::now();
            let mut last_warmup = Instant::now();
            let warmup_body = [0xA5_u8; CHUNK_BODY_LEN];

            macro_rules! step_io {
                () => {{
                    let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
                    let r = port.pump_read(|_, f| cfg.handle_frame(&mut topics, &mut subs, f));
                    while port.next_event().is_some() {}
                    let w = port.poll_and_write(now, |l, t| {
                        topics.poll(l, t);
                        subs.poll(l, t);
                    });
                    (r.is_ok() && w.is_ok())
                }};
            }

            // Phase 1: connect, register topics & downlink subscription, emit warmup samples
            // until host confirms all shared-memory rings are attached and sets `go`.
            while !go.load(Ordering::Acquire) {
                assert!(step_io!(), "mcu warmup io");
                if topics.subscribers(0) > 0
                    && topics.subscribers(1) > 0
                    && cfg.patches_seen > 0
                    && last_warmup.elapsed() >= Duration::from_millis(2)
                {
                    let hdr =
                        encode_chunk_hdr(board_id as u32, WARMUP_FRAME_ID, 0, cfg.current_param, 0);
                    let _ = topics.publish_parts(port.link(), 0, 0, 0, &[&hdr, &warmup_body]);
                    port.pump_write().expect("warmup write");
                    last_warmup = Instant::now();
                } else {
                    std::thread::sleep(Duration::from_micros(200));
                }
            }

            if stall_after_warmup {
                while !done.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(2));
                }
                return McuReport {
                    board_id,
                    transport: $kind_label,
                    stats: port.stats(),
                    final_param: cfg.current_param,
                    patches_seen: cfg.patches_seen,
                };
            }

            // Phase 2: stream `frames_to_send` 60 KiB bursts concurrently while pumping RX for
            // independent mid-stream downlink parameter patches and publishing PortStats.
            for frame_id in 0..frames_to_send {
                assert!(step_io!(), "mcu stream io");
                let want_seq = patch_gate.load(Ordering::Acquire);
                if want_seq > cfg.last_seq {
                    let wait_start = Instant::now();
                    while cfg.last_seq < want_seq && wait_start.elapsed() < Duration::from_secs(5) {
                        assert!(step_io!(), "mcu stream io");
                        if cfg.last_seq < want_seq {
                            std::thread::sleep(Duration::from_micros(100));
                        }
                    }
                }

                let tx_ns = epoch.elapsed().as_nanos() as u64;
                let mut chunk_idx = 0_u32;
                let snap = port.stats();
                let mut sent_stats = false;
                port.pump_burst(|link| -> Result<bool, ()> {
                    if (chunk_idx as usize) < CHUNKS_PER_FRAME {
                        let hdr = encode_chunk_hdr(
                            board_id as u32,
                            frame_id,
                            chunk_idx,
                            cfg.current_param,
                            tx_ns,
                        );
                        fill_chunk_body(board_id as u32, frame_id, chunk_idx, &mut body);
                        topics
                            .publish_parts(link, 0, 0, tx_ns, &[&hdr, &body])
                            .expect("publish chunk");
                        chunk_idx += 1;
                        return Ok(true);
                    }
                    if !sent_stats {
                        let stats_bytes = encode_stats(frame_id + 1, cfg.current_param, snap);
                        topics
                            .publish(link, 1, 0, tx_ns, &stats_bytes)
                            .expect("publish stats");
                        sent_stats = true;
                        return Ok(true);
                    }
                    Ok(false)
                })
                .expect("mcu pump_burst");
            }

            // Phase 3: stay alive pumping RX until host finishes reading all frames (no TCP RST).
            while !done.load(Ordering::Acquire) {
                let _ = step_io!();
                std::thread::sleep(Duration::from_millis(1));
            }
            McuReport {
                board_id,
                transport: $kind_label,
                stats: port.stats(),
                final_param: cfg.current_param,
                patches_seen: cfg.patches_seen,
            }
        }};
    }

    match transport {
        Transport::Tcp(addr) => run_loop!(
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
                PollTcp::connect(addr),
                BOARD_NAMES[board_id]
            ),
            "TCP"
        ),
        Transport::Pty(file) => run_loop!(
            StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 2048>::new(
                PollPty::new(file),
                BOARD_NAMES[board_id]
            ),
            "PTY"
        ),
    }
}

#[derive(Default)]
struct StatsAcc {
    count: usize,
    last_tx: u32,
    last_err: u32,
}

impl StatsAcc {
    fn drain(&mut self, board_id: usize, sub: &mut orion::topics::Subscriber) -> bool {
        let mut got = false;
        loop {
            match sub.next() {
                Next::Sample(s) => {
                    got = true;
                    self.count += 1;
                    (self.last_tx, self.last_err) = decode_stats_sample(s.payload);
                }
                Next::Empty => return got,
                Next::Skipped(n) => panic!("board {board_id} stats ring skipped {n}"),
            }
        }
    }
}

fn spawn_host_consumer(
    board_id: usize,
    addr: Address,
    sync: RunSync,
    verify_every_byte: bool,
    warm_ready: Arc<AtomicBool>,
    frames_seen: Arc<AtomicU32>,
) -> std::thread::JoinHandle<HostBoardReport> {
    std::thread::spawn(move || {
        let RunSync {
            epoch,
            go,
            frames: frames_per_board,
            ..
        } = sync;
        let client = Orion::connect(&addr, &format!("fleet-rx-{board_id}")).expect("rx connect");
        let mut sub_chunks = client
            .subscribe(BOARD_TOPICS[board_id][0].name)
            .expect("sub chunks");
        let mut sub_stats = client
            .subscribe(BOARD_TOPICS[board_id][1].name)
            .expect("sub stats");

        let warmup_deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match sub_chunks.next() {
                Next::Sample(s) if u32_le(s.payload, 4) == WARMUP_FRAME_ID => {
                    warm_ready.store(true, Ordering::Release);
                    break;
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => {
                    assert!(
                        Instant::now() < warmup_deadline,
                        "board {board_id} warmup timeout"
                    );
                    let _ = sub_chunks.wait(Duration::from_millis(5));
                }
            }
        }
        while !go.load(Ordering::Acquire) {
            while let Next::Sample(s) = sub_chunks.next() {
                assert_eq!(
                    u32_le(s.payload, 4),
                    WARMUP_FRAME_ID,
                    "real frame before go"
                );
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        let t0 = Instant::now();
        let (mut expected_frame, mut expected_chunk, mut chunks_received) = (0_u32, 0_u32, 0_usize);
        let mut stats = StatsAcc::default();
        let mut params_observed = Vec::new();
        let mut latencies_us = Vec::with_capacity(frames_per_board as usize);
        let deadline = Instant::now() + Duration::from_secs(30);

        while expected_frame < frames_per_board {
            let mut progressed = false;
            loop {
                let sample = match sub_chunks.next() {
                    Next::Sample(sample) => sample,
                    Next::Empty => break,
                    Next::Skipped(n) => {
                        panic!("board {board_id} chunk ring skipped {n} samples")
                    }
                };
                progressed = true;
                assert_eq!(sample.payload.len(), CHUNK_LEN);
                let (bid, fid) = (u32_le(sample.payload, 0), u32_le(sample.payload, 4));
                if fid == WARMUP_FRAME_ID {
                    continue;
                }
                let (cidx, param) = (u32_le(sample.payload, 8), u32_le(sample.payload, 12));
                let tx_ns = u64::from_le_bytes(sample.payload[16..24].try_into().expect("ts"));
                assert_eq!(
                    (bid, fid, cidx, &sample.payload[24..28]),
                    (
                        board_id as u32,
                        expected_frame,
                        expected_chunk,
                        &b"FAN5"[..]
                    )
                );
                if params_observed.last().copied() != Some(param) {
                    params_observed.push(param);
                }
                if verify_every_byte {
                    let tag = ((bid.wrapping_mul(31) ^ fid.wrapping_mul(17) ^ cidx) & 0xFF) as u8;
                    assert!(
                        sample.payload[CHUNK_HDR_LEN..]
                            .iter()
                            .enumerate()
                            .all(|(pos, &b)| b == (pos as u8).wrapping_add(tag)),
                        "board {board_id} frame {fid} chunk {cidx} payload mismatch"
                    );
                }

                chunks_received += 1;
                expected_chunk += 1;
                if expected_chunk as usize == CHUNKS_PER_FRAME {
                    let now_ns = epoch.elapsed().as_nanos() as u64;
                    latencies_us.push(now_ns.saturating_sub(tx_ns) / 1_000);
                    expected_chunk = 0;
                    expected_frame += 1;
                    frames_seen.store(expected_frame, Ordering::Release);
                }
            }

            progressed |= stats.drain(board_id, &mut sub_stats);
            if expected_frame < frames_per_board && !progressed {
                assert!(
                    Instant::now() < deadline,
                    "board {board_id} stalled at frame {expected_frame}/{frames_per_board}"
                );
                let _ = sub_chunks.wait(Duration::from_millis(2));
            }
        }
        let elapsed = t0.elapsed();
        let tail = Instant::now() + Duration::from_millis(200);
        while stats.count < frames_per_board as usize && Instant::now() < tail {
            if !stats.drain(board_id, &mut sub_stats) {
                let _ = sub_stats.wait(Duration::from_millis(2));
            }
        }
        HostBoardReport {
            board_id,
            frames_received: expected_frame as usize,
            chunks_received,
            stats,
            params_observed,
            elapsed,
            latencies_us,
        }
    })
}

fn run_fleet_scenario(
    name: &str,
    frames_per_board: u32,
    verify_every_byte: bool,
    gate_midstream_patch: bool,
    stalled_board: Option<usize>,
) -> (Vec<McuReport>, Vec<HostBoardReport>, Duration) {
    let dir = dir(name);
    let mut pty_files = Vec::with_capacity(BOARDS - 1);
    let mut pty_paths = Vec::with_capacity(BOARDS - 1);
    for _ in 1..BOARDS {
        let (file, path) = pty();
        pty_files.push(file);
        pty_paths.push(path);
    }
    let board = Board::start_with(
        &dir,
        Options {
            links: pty_paths,
            ..Options::default()
        },
    );
    let addr = Address::Local(board.socket().to_owned());
    let host_ctrl = Orion::connect(&addr, "fleet-ctrl").expect("ctrl connect");
    let cfg_fields = [ClientField {
        name: "cfg",
        ty: orion::topics::FieldType::Bytes,
        unit: "",
        type_name: "",
    }];
    let mut cfg_pubs: Vec<_> = (0..BOARDS)
        .map(|i| {
            let mut pub_h = host_ctrl
                .declare(&TopicDecl {
                    name: BOARD_SUBS[i][0].topic,
                    fields: &cfg_fields,
                    history: 16,
                    expiry_ms: 0,
                    max_payload: 1024,
                    on_subscribe: OnSubscribe::Latest,
                })
                .expect("declare cfg");
            pub_h
                .publish(
                    FieldId(0),
                    SampleTime::now(),
                    &encode_cfg(1, 100 + i as u32),
                )
                .expect("publish init cfg");
            pub_h
        })
        .collect();

    let sync = RunSync {
        epoch: Instant::now(),
        go: Arc::new(AtomicBool::new(false)),
        done: Arc::new(AtomicBool::new(false)),
        frames: frames_per_board,
    };
    let patch_gates: Vec<_> = (0..BOARDS).map(|_| Arc::new(AtomicU32::new(1))).collect();
    let warm_ready: Vec<_> = (0..BOARDS)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    let frames_seen: Vec<_> = (0..BOARDS).map(|_| Arc::new(AtomicU32::new(0))).collect();

    let host_handles: Vec<_> = (0..BOARDS)
        .map(|i| {
            let mut s = sync.clone();
            if stalled_board == Some(i) {
                s.frames = 0;
            }
            spawn_host_consumer(
                i,
                addr.clone(),
                s,
                verify_every_byte,
                warm_ready[i].clone(),
                frames_seen[i].clone(),
            )
        })
        .collect();

    let transports = std::iter::once(Transport::Tcp(board.network()))
        .chain(pty_files.into_iter().map(Transport::Pty));
    let mcu_handles: Vec<_> = transports
        .enumerate()
        .map(|(board_id, transport)| {
            let (s, gate) = (sync.clone(), patch_gates[board_id].clone());
            std::thread::spawn(move || {
                run_mcu(
                    board_id,
                    transport,
                    s,
                    gate,
                    stalled_board == Some(board_id),
                )
            })
        })
        .collect();

    let ready_deadline = Instant::now() + Duration::from_secs(15);
    while !warm_ready.iter().all(|w| w.load(Ordering::Acquire)) {
        assert!(
            Instant::now() < ready_deadline,
            "not all 5 boards warmed up"
        );
        std::thread::sleep(Duration::from_millis(2));
    }

    let wall_start = Instant::now();
    sync.go.store(true, Ordering::Release);

    // If a board is intentionally stalled, flood its downlink topic with 200 x 1 KiB samples
    // (> OutboundLimits::default().max_bytes = 128 KiB) to verify Outbound drops only for the
    // stalled subscriber without delaying the other 4 boards.
    if let Some(bad) = stalled_board {
        let flood = [0xEE_u8; 1024];
        for _ in 0..200 {
            cfg_pubs[bad]
                .publish(FieldId(0), SampleTime::now(), &flood)
                .expect("flood stalled cfg");
        }
    }

    let mid1 = (frames_per_board / 3).max(1);
    let mid2 = ((frames_per_board * 2) / 3)
        .max(mid1 + 1)
        .min(frames_per_board - 1);
    let mut sent_stage = [1_u32; BOARDS];
    let patch_deadline = Instant::now() + Duration::from_secs(30);
    while (0..BOARDS)
        .filter(|&i| stalled_board != Some(i))
        .any(|i| frames_seen[i].load(Ordering::Acquire) < frames_per_board)
    {
        for i in 0..BOARDS {
            if stalled_board == Some(i) {
                continue;
            }
            let progress = frames_seen[i].load(Ordering::Acquire);
            let next_stage = match (sent_stage[i], progress) {
                (1, p) if p >= mid1 => Some((2_u32, 200 + i as u32)),
                (2, p) if p >= mid2 => Some((3_u32, 300 + i as u32)),
                _ => None,
            };
            if let Some((seq, val)) = next_stage {
                let msg = encode_cfg(seq, val);
                cfg_pubs[i]
                    .publish(FieldId(0), SampleTime::now(), &msg)
                    .expect("publish cfg");
                if gate_midstream_patch {
                    patch_gates[i].store(seq, Ordering::Release);
                }
                sent_stage[i] = seq;
            }
        }
        assert!(Instant::now() < patch_deadline, "fleet run timed out");
        std::thread::sleep(Duration::from_micros(250));
    }

    let host_reports: Vec<_> = host_handles
        .into_iter()
        .map(|h| h.join().expect("host thread"))
        .collect();
    let wall_elapsed = wall_start.elapsed();

    sync.done.store(true, Ordering::Release);
    let mcu_reports: Vec<_> = mcu_handles
        .into_iter()
        .map(|h| h.join().expect("mcu thread"))
        .collect();

    (mcu_reports, host_reports, wall_elapsed)
}

fn assert_healthy_board(i: usize, frames_per_board: u32, mcu: &McuReport, host: &HostBoardReport) {
    assert_eq!((mcu.board_id, host.board_id), (i, i));
    assert_eq!(host.frames_received, frames_per_board as usize);
    assert_eq!(
        host.chunks_received,
        frames_per_board as usize * CHUNKS_PER_FRAME
    );
    assert_eq!(
        host.params_observed,
        [100 + i as u32, 200 + i as u32, 300 + i as u32]
    );
    assert_eq!((mcu.final_param, mcu.patches_seen), (300 + i as u32, 3));
    assert_eq!(
        (
            mcu.stats.rx_errors,
            mcu.stats.tx_errors,
            mcu.stats.busy_drops
        ),
        (0, 0, 0)
    );
}

#[test]
fn five_boards_concurrent_fanin_with_telemetry_and_independent_downlink_patches() {
    let frames_per_board = 20_u32;
    let (mcu_reports, host_reports, _wall) =
        run_fleet_scenario("fleet-5-e2e", frames_per_board, true, true, None);
    for i in 0..BOARDS {
        assert_healthy_board(i, frames_per_board, &mcu_reports[i], &host_reports[i]);
        assert!(host_reports[i].stats.count >= frames_per_board as usize / 2);
        assert!(host_reports[i].stats.last_tx > 0);
        assert_eq!(host_reports[i].stats.last_err, 0);
        assert!(mcu_reports[i].stats.tx_frames >= frames_per_board * (CHUNKS_PER_FRAME as u32 + 1));
    }
}

#[test]
fn stalled_board_does_not_block_other_four_boards_or_downlink() {
    let frames_per_board = 15_u32;
    let stalled = 2_usize;
    let (mcu_reports, host_reports, wall) =
        run_fleet_scenario("fleet-5-hol", frames_per_board, false, true, Some(stalled));
    assert!(
        wall < Duration::from_secs(5),
        "stalled board slowed healthy boards: {wall:?}"
    );
    for i in (0..BOARDS).filter(|&i| i != stalled) {
        assert_healthy_board(i, frames_per_board, &mcu_reports[i], &host_reports[i]);
    }
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    sorted
        .get((((sorted.len().saturating_sub(1)) as f64 * pct).round()) as usize)
        .copied()
        .unwrap_or(0)
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_boards_concurrent_fanin() {
    let frames_per_board = 200_u32;
    let (mcu_reports, host_reports, wall) =
        run_fleet_scenario("fleet-5-bench", frames_per_board, false, false, None);

    let total_frames = (frames_per_board as usize) * BOARDS;
    let total_bytes = total_frames * FRAME_PAYLOAD_BYTES;
    let agg_mib_s = (total_bytes as f64 / (1024.0 * 1024.0)) / wall.as_secs_f64();
    let agg_fps = total_frames as f64 / wall.as_secs_f64();

    let mut pty_times = Vec::new();
    let mut all_times = Vec::new();
    for i in 0..BOARDS {
        let (mcu, host) = (&mcu_reports[i], &host_reports[i]);
        assert_eq!(host.frames_received, frames_per_board as usize);
        assert_eq!(
            (
                mcu.stats.rx_errors,
                mcu.stats.tx_errors,
                mcu.stats.busy_drops
            ),
            (0, 0, 0)
        );
        assert!(mcu.patches_seen >= 2);
        let mut lats = host.latencies_us.clone();
        lats.sort_unstable();
        let secs = host.elapsed.as_secs_f64();
        let mib_s = (host.frames_received * FRAME_PAYLOAD_BYTES) as f64 / (1024.0 * 1024.0 * secs);
        all_times.push(secs);
        if i > 0 {
            pty_times.push(secs);
        }
        println!(
            "  board {i} ({}): {:.1} MiB/s ({:.0} fps), {:.1} ms, lat p50={}us p95={}us max={}us, patches={}, stats_rx={}, tx_frames={}, err=0",
            mcu.transport,
            mib_s,
            host.frames_received as f64 / secs,
            secs * 1e3,
            percentile(&lats, 0.50),
            percentile(&lats, 0.95),
            lats.last().copied().unwrap_or(0),
            mcu.patches_seen,
            host.stats.count,
            mcu.stats.tx_frames,
        );
    }

    let pty_min = pty_times.iter().copied().fold(f64::INFINITY, f64::min);
    let pty_max = pty_times.iter().copied().fold(0.0_f64, f64::max);
    let all_min = all_times.iter().copied().fold(f64::INFINITY, f64::min);
    let all_max = all_times.iter().copied().fold(0.0_f64, f64::max);
    println!(
        "5-board aggregate ({total_frames} frames = {:.1} MiB): {:.1} MiB/s ({:.0} fps) in {:.1} ms | PTY fairness max/min={:.2}x | overall max/min={:.2}x",
        total_bytes as f64 / (1024.0 * 1024.0),
        agg_mib_s,
        agg_fps,
        wall.as_secs_f64() * 1e3,
        pty_max / pty_min,
        all_max / all_min,
    );
}
