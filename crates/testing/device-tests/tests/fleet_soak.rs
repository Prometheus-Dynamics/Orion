//! Full 5-board concurrent mixed-workload soak test and release benchmark:
//! 1 TCP `SocketPort` + 4 PTY `StreamPort`s running simultaneously through one real comm core
//! and real node logic (`Broker`, `DeviceGateway`, `Relay`, `ActionList`, `Sinks`), combining
//! periodic 64 B latest-value telemetry ([`LatestQueue`]), continuous 60 KiB bursts
//! ([`TxPacer`] + `pump_burst_n`), concurrent Action RPCs across all 5 boards, and concurrent
//! live firmware update (`orion-device-firmware`) on Board 1 over PTY `StreamPort`.

use std::fs::File;
use std::io::Cursor;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use orion::files::FileState;
use orion::topics::Next;
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Admits, Heard as ActionHeard, Outcome as DeviceOutcome, Policy, Request,
    Target as DeviceTarget,
};
use orion_device_core::{Lane, Link, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_firmware::{Firmware, Heard as FwHeard};
use orion_device_topics::{Field, FieldType, LatestQueue, TopicSpec, Topics};
use orion_stubs::Board;
use orion_wire::FrameView;

use crate::common::clock::{ClockHandle, SteppedClock, UsableTimer};
use crate::common::{
    Logic, MemFlash, PollPty, PollTcp, dir, invoke_u32_action, make_test_image, percentile, pty,
    settings, u32_le, until, verify_boot_and_confirm,
};

const BOARDS: usize = 5;
const OTA_BOARD: usize = 1;
const OTA_PREFIX: &str = "devices/mcu-1/firmware/";
const OTA_PATH: &str = "devices/mcu-1/firmware/app.bin";
const SLOT_CAPACITY: usize = 320 * 1024;
const CHUNK_HDR_LEN: usize = 40;
const CHUNK_BODY_LEN: usize = 4096;
const CHUNK_LEN: usize = CHUNK_HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_FRAME: usize = 15;
const FRAME_PAYLOAD_BYTES: usize = CHUNKS_PER_FRAME * CHUNK_LEN;
const TELEM_LEN: usize = 64;
const DEVICE_RX: usize = 8192;
const DEVICE_TX: usize = 4200;
const RPC_QUEUE_CAP: usize = 8;

static CHUNK_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static TELEM_FIELDS: [Field; 1] = [Field::new("telem", FieldType::Bytes, "")];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

const fn topic_pair(chunks: &'static str, telem: &'static str) -> [TopicSpec; 2] {
    [
        TopicSpec {
            name: chunks,
            fields: &CHUNK_FIELDS,
            history: 256,
            expiry_ms: 0,
            max_payload: CHUNK_LEN as u32,
        },
        TopicSpec {
            name: telem,
            fields: &TELEM_FIELDS,
            history: 32,
            expiry_ms: 0,
            max_payload: TELEM_LEN as u32,
        },
    ]
}

const fn action_pair(res: &'static str) -> [ActionSpec; 2] {
    [
        ActionSpec {
            name: "set_mode",
            target: DeviceTarget::Resource(res),
            policy: Policy::new(Admits::LOCAL),
            description: "Updates the active mode encoded in chunk headers",
        },
        ActionSpec {
            name: "step_cal",
            target: DeviceTarget::Resource(res),
            policy: Policy::new(Admits::LOCAL),
            description: "Advances calibration counter and returns the new value",
        },
    ]
}

static BOARD_TOPICS: [[TopicSpec; 2]; BOARDS] = [
    topic_pair("mcu.0.chunks", "mcu.0.telem"),
    topic_pair("mcu.1.chunks", "mcu.1.telem"),
    topic_pair("mcu.2.chunks", "mcu.2.telem"),
    topic_pair("mcu.3.chunks", "mcu.3.telem"),
    topic_pair("mcu.4.chunks", "mcu.4.telem"),
];

static BOARD_ACTIONS: [[ActionSpec; 2]; BOARDS] = [
    action_pair("mcu-0"),
    action_pair("mcu-1"),
    action_pair("mcu-2"),
    action_pair("mcu-3"),
    action_pair("mcu-4"),
];

fn encode_hdr(bid: u32, fid: u32, cidx: u32, mode: u32, cal: u32) -> [u8; CHUNK_HDR_LEN] {
    let mut h = [0_u8; CHUNK_HDR_LEN];
    for (i, v) in [bid, fid, cidx, mode, cal].into_iter().enumerate() {
        h[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    h[24..28].copy_from_slice(b"SOAK");
    h
}

fn encode_telem(bid: u32, seq: u32, mode: u32, cal: u32, s: PortStats) -> [u8; TELEM_LEN] {
    let mut out = [0_u8; TELEM_LEN];
    let vals = [
        bid,
        seq,
        mode,
        cal,
        s.tx_frames,
        s.rx_frames,
        s.rx_errors,
        s.tx_errors,
        s.busy_drops,
    ];
    for (i, v) in vals.into_iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    out[36..40].copy_from_slice(b"TELM");
    out
}

fn fill_body(bid: u32, fid: u32, cidx: u32, out: &mut [u8; CHUNK_BODY_LEN]) {
    let tag = ((bid.wrapping_mul(37) ^ fid.wrapping_mul(17) ^ cidx.wrapping_mul(13)) & 0xFF) as u8;
    for (i, b) in out.iter_mut().enumerate() {
        *b = (i as u8).wrapping_add(tag);
    }
}

#[derive(Clone, Copy)]
struct PendingRpc {
    call: u64,
    action: u8,
    arg: u32,
    sent_progress: bool,
}

struct MixedMcu {
    bid: usize,
    topics: Topics<2>,
    actions: Actions<2>,
    latest: LatestQueue<2, 128>,
    pacer: TxPacer,
    firmware: Option<Firmware<MemFlash>>,
    ota_committed: Option<(u8, MemFlash)>,
    queue: [Option<PendingRpc>; RPC_QUEUE_CAP],
    q_head: usize,
    q_len: usize,
    mode: u32,
    cal: u32,
    rpcs_done: u32,
    telem_seq: u32,
    frame_id: u32,
    body: [u8; CHUNK_BODY_LEN],
}

impl MixedMcu {
    fn new(bid: usize, enable_ota: bool) -> Self {
        Self {
            bid,
            topics: Topics::new(&BOARD_TOPICS[bid]),
            actions: Actions::new(&BOARD_ACTIONS[bid]),
            latest: LatestQueue::new(),
            pacer: TxPacer::new(4),
            firmware: enable_ota.then(|| Firmware::new(OTA_PREFIX, MemFlash::new(SLOT_CAPACITY))),
            ota_committed: None,
            queue: [None; RPC_QUEUE_CAP],
            q_head: 0,
            q_len: 0,
            mode: 0,
            cal: 0,
            rpcs_done: 0,
            telem_seq: 0,
            frame_id: 0,
            body: [0_u8; CHUNK_BODY_LEN],
        }
    }

    fn ready(&self) -> bool {
        self.topics.subscribers(0) > 0
            && self.topics.subscribers(1) > 0
            && self.actions.state(0) == Some(Request::Answered)
            && self.actions.state(1) == Some(Request::Answered)
            && self.firmware.as_ref().is_none_or(Firmware::ready)
    }

    fn on_frame(&mut self, frame: &FrameView<'_>) {
        self.topics.handle(frame);
        if let Some(fw) = self.firmware.as_mut()
            && let FwHeard::Committed { slot } = fw.handle(frame)
        {
            self.ota_committed = Some((slot, fw.slots().flash().clone()));
        }
        if let ActionHeard::Run {
            action, call, args, ..
        } = self.actions.handle(frame)
        {
            assert!(self.q_len < RPC_QUEUE_CAP, "RPC queue overflow");
            let arg = if args.len() >= 4 { u32_le(args, 0) } else { 0 };
            self.queue[(self.q_head + self.q_len) % RPC_QUEUE_CAP] = Some(PendingRpc {
                call,
                action: action as u8,
                arg,
                sent_progress: false,
            });
            self.q_len += 1;
        }
    }

    fn stage_telem(&mut self, tx_ns: u64, stats: PortStats) {
        self.telem_seq = self.telem_seq.wrapping_add(1);
        let p = encode_telem(self.bid as u32, self.telem_seq, self.mode, self.cal, stats);
        let _ = self.latest.push(1, 0, tx_ns, &p);
    }

    fn step_urgent(&mut self, link: &mut Link<DEVICE_TX>, now_ms: u32) -> bool {
        if !link.is_free() {
            return false;
        }
        if let Some(fw) = self.firmware.as_mut() {
            fw.poll(link, now_ms);
            if !link.is_free() {
                return true;
            }
        }
        let Some(mut rpc) = (self.q_len > 0).then(|| self.queue[self.q_head]).flatten() else {
            return false;
        };
        if !rpc.sent_progress {
            let msg = if rpc.action == 0 {
                "applying"
            } else {
                "stepping"
            };
            if self.actions.progress(link, rpc.call, 50, msg).is_ok() {
                rpc.sent_progress = true;
                self.queue[self.q_head] = Some(rpc);
                return true;
            }
            return false;
        }
        let val = if rpc.action == 0 {
            self.mode = rpc.arg;
            self.mode
        } else {
            self.cal = self.cal.wrapping_add(1);
            self.cal
        };
        if self
            .actions
            .finish(
                link,
                rpc.call,
                DeviceOutcome::Succeeded,
                &val.to_le_bytes(),
                "",
            )
            .is_ok()
        {
            self.queue[self.q_head] = None;
            self.q_head = (self.q_head + 1) % RPC_QUEUE_CAP;
            self.q_len -= 1;
            self.rpcs_done += 1;
            return true;
        }
        false
    }

    fn poll(&mut self, link: &mut Link<DEVICE_TX>, now_ms: u32) {
        self.topics.poll(link, now_ms);
        self.actions.poll(link, now_ms);
        if let Some(fw) = self.firmware.as_mut() {
            fw.poll(link, now_ms);
        }
        let _ = self.step_urgent(link, now_ms);
        let _ = self.latest.flush_wanted(&mut self.topics, link);
    }

    fn step_burst(
        &mut self,
        link: &mut Link<DEVICE_TX>,
        now_ms: u32,
        fid: u32,
        chunk_idx: &mut usize,
        tx_ns: u64,
    ) -> Result<bool, ()> {
        let bid = self.bid as u32;
        let mut pacer = self.pacer;
        let res = pacer.schedule_one(link, |lane, link| match lane {
            Lane::Urgent => Ok(self.step_urgent(link, now_ms)),
            Lane::High => Ok(self
                .latest
                .flush_wanted(&mut self.topics, link)
                .unwrap_or(false)),
            Lane::Bulk => {
                if *chunk_idx >= CHUNKS_PER_FRAME {
                    return Ok(false);
                }
                let cidx = *chunk_idx as u32;
                let hdr = encode_hdr(bid, fid, cidx, self.mode, self.cal);
                fill_body(bid, fid, cidx, &mut self.body);
                self.topics
                    .publish_parts(link, 0, 0, tx_ns, &[&hdr, &self.body])
                    .expect("publish burst chunk");
                *chunk_idx += 1;
                Ok(true)
            }
        });
        self.pacer = pacer;
        res
    }

    fn step_control_or_telem(&mut self, link: &mut Link<DEVICE_TX>, now_ms: u32) -> bool {
        self.step_urgent(link, now_ms)
            || self
                .latest
                .flush_wanted(&mut self.topics, link)
                .unwrap_or(false)
    }
}

struct McuReport {
    bid: usize,
    frames_sent: u32,
    telem_sent: u32,
    telem_coalesced: u32,
    rpcs_done: u32,
    mode: u32,
    cal: u32,
    stats: PortStats,
    ota_committed: Option<(u8, MemFlash)>,
}

enum Transport {
    Tcp(SocketAddr),
    Pty(File),
}

macro_rules! drive_mcu_loop {
    ($port:expr, $mcu:expr, $stop:expr, $go:expr, $ready:expr, $target:expr, $clock_h:expr) => {{
        let mut clk = $clock_h.register();
        let mut last_poll_ms = u32::MAX;
        while !$stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let _ = $port.pump_until_idle(|_, frame| $mcu.on_frame(frame));
            if now_ms != last_poll_ms || $mcu.q_len > 0 || !$mcu.ready() {
                last_poll_ms = now_ms;
                let _ = $port.poll_and_write(now_ms, |link, now| $mcu.poll(link, now));
            }
            while $port.next_event().is_some() {}
            if !$mcu.ready() {
                clk.checkpoint();
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            $ready.store(true, Ordering::Release);
            let tx_ns = clk.now_us() * 1_000;
            $mcu.stage_telem(tx_ns, $port.stats());
            if $go.load(Ordering::Acquire) && $mcu.frame_id < $target {
                let fid = $mcu.frame_id;
                let mut chunk_idx = 0_usize;
                while chunk_idx < CHUNKS_PER_FRAME && !$stop.load(Ordering::Relaxed) {
                    let now_s = clk.now_ms();
                    let _ = $port.pump_until_idle(|_, frame| $mcu.on_frame(frame));
                    let _ = $port
                        .pump_burst_n(5, |link| {
                            $mcu.step_burst(link, now_s, fid, &mut chunk_idx, tx_ns)
                        })
                        .expect("pump_burst_n");
                    clk.checkpoint();
                }
                $mcu.frame_id += 1;
            } else {
                let _ = $port.pump_until_idle(|_, frame| $mcu.on_frame(frame));
                let _ = $port.pump_burst_n(4, |link| -> Result<bool, ()> {
                    Ok($mcu.step_control_or_telem(link, now_ms))
                });
                clk.checkpoint();
                std::thread::sleep(Duration::from_micros(200));
            }
        }
        McuReport {
            bid: $mcu.bid,
            frames_sent: $mcu.frame_id,
            telem_sent: $mcu.latest.stats().sent,
            telem_coalesced: $mcu.latest.stats().coalesced,
            rpcs_done: $mcu.rpcs_done,
            mode: $mcu.mode,
            cal: $mcu.cal,
            stats: $port.stats(),
            ota_committed: $mcu.ota_committed,
        }
    }};
}

fn run_mcu(
    bid: usize,
    transport: Transport,
    stop: Arc<AtomicBool>,
    go: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    target: u32,
    clock_h: ClockHandle,
) -> McuReport {
    let mut mcu = MixedMcu::new(bid, bid == OTA_BOARD);
    match transport {
        Transport::Tcp(addr) => {
            let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
                PollTcp::connect(addr),
                BOARD_NAMES[bid],
            );
            drive_mcu_loop!(port, mcu, stop, go, ready, target, clock_h)
        }
        Transport::Pty(master) => {
            let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 2048>::new(
                PollPty::new(master),
                BOARD_NAMES[bid],
            );
            drive_mcu_loop!(port, mcu, stop, go, ready, target, clock_h)
        }
    }
}

struct SubReport {
    bid: usize,
    elapsed: Duration,
    frames_rx: u32,
    telem_rx: u32,
    max_mode: u32,
    max_cal: u32,
}

fn run_sub(
    bid: usize,
    path: PathBuf,
    ready: Arc<AtomicBool>,
    frames: u32,
    verify_body: bool,
) -> SubReport {
    let client = Orion::connect(&Address::Local(path), &format!("soak-sub-{bid}")).expect("sub");
    let mut chunk_sub = client.subscribe(BOARD_TOPICS[bid][0].name).expect("chunks");
    let mut telem_sub = client.subscribe(BOARD_TOPICS[bid][1].name).expect("telem");
    ready.store(true, Ordering::Release);

    let (mut t0, mut exp_fid, mut exp_cidx) = (None, 0_u32, 0_u32);
    let mut expected_body = [0_u8; CHUNK_BODY_LEN];
    let (mut telem_rx, mut last_seq, mut max_mode, mut max_cal) = (0, 0, 0, 0);
    let mut bound = UsableTimer::new(Duration::from_secs(45));

    while exp_fid < frames {
        bound.assert_within(&format!("board {bid} timeout at {exp_fid}/{frames}"));
        let _ = chunk_sub.wait(Duration::from_millis(20));
        loop {
            match chunk_sub.next() {
                Next::Sample(s) => {
                    assert_eq!(s.payload.len(), CHUNK_LEN);
                    t0.get_or_insert_with(Instant::now);
                    let (got_bid, fid, cidx) = (
                        u32_le(s.payload, 0),
                        u32_le(s.payload, 4),
                        u32_le(s.payload, 8),
                    );
                    max_mode = max_mode.max(u32_le(s.payload, 12));
                    max_cal = max_cal.max(u32_le(s.payload, 16));
                    assert_eq!((got_bid, &s.payload[24..28]), (bid as u32, &b"SOAK"[..]));
                    assert_eq!((fid, cidx), (exp_fid, exp_cidx), "board {bid} chunk order");
                    if verify_body {
                        fill_body(got_bid, fid, cidx, &mut expected_body);
                        assert_eq!(&s.payload[CHUNK_HDR_LEN..], &expected_body[..]);
                    }
                    exp_cidx += 1;
                    if exp_cidx as usize == CHUNKS_PER_FRAME {
                        exp_cidx = 0;
                        exp_fid += 1;
                        if exp_fid >= frames {
                            break;
                        }
                    }
                }
                Next::Skipped(n) => panic!("board {bid} skipped {n} burst chunks"),
                Next::Empty => break,
            }
        }
        loop {
            match telem_sub.next() {
                Next::Sample(s) => {
                    assert_eq!(
                        (s.payload.len(), u32_le(s.payload, 0)),
                        (TELEM_LEN, bid as u32)
                    );
                    assert_eq!(&s.payload[36..40], b"TELM");
                    let seq = u32_le(s.payload, 4);
                    assert!(seq > last_seq, "board {bid} telemetry out of order");
                    last_seq = seq;
                    if t0.is_some() {
                        telem_rx += 1;
                    }
                }
                Next::Skipped(_) => {}
                Next::Empty => break,
            }
        }
    }
    SubReport {
        bid,
        elapsed: t0.expect("started").elapsed(),
        frames_rx: exp_fid,
        telem_rx,
        max_mode,
        max_cal,
    }
}

fn run_rpc_driver(
    path: PathBuf,
    ready: Arc<AtomicBool>,
    go: Arc<AtomicBool>,
    rpcs: u32,
    measure_usable: bool,
) -> Vec<u64> {
    let host = Orion::connect(&Address::Local(path), "soak-rpc").expect("rpc");
    ready.store(true, Ordering::Release);
    while !go.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_micros(100));
    }
    let mut latencies = Vec::with_capacity(rpcs as usize);
    let (mut mode, mut cal) = ([0_u32; BOARDS], [0_u32; BOARDS]);
    for i in 0..rpcs {
        let bid = ((i / 2) as usize) % BOARDS;
        let mut usable = measure_usable.then(|| UsableTimer::new(Duration::from_secs(5)));
        let lat = if i % 2 == 0 {
            mode[bid] += 1;
            let (got, lat) = invoke_u32_action(
                &host,
                BOARD_NAMES[bid],
                "set_mode",
                &mode[bid].to_le_bytes(),
                "applying",
            );
            assert_eq!(got, mode[bid]);
            lat
        } else {
            cal[bid] += 1;
            let (got, lat) =
                invoke_u32_action(&host, BOARD_NAMES[bid], "step_cal", &[], "stepping");
            assert_eq!(got, cal[bid]);
            lat
        };
        let us = usable.as_mut().map_or(lat, UsableTimer::usable).as_micros() as u64;
        latencies.push(us);
    }
    latencies
}

struct SoakOutcome {
    wall: Duration,
    subs: Vec<SubReport>,
    mcus: Vec<McuReport>,
    rpc_latencies_us: Vec<u64>,
    ota_elapsed: Duration,
    teardown: Duration,
}

fn run_mixed_soak(
    name: &str,
    frames: u32,
    rpcs: u32,
    ota_bytes: usize,
    verify_body: bool,
) -> SoakOutcome {
    let scratch = dir(name);
    let (mut masters, mut slaves) = (
        Vec::with_capacity(BOARDS - 1),
        Vec::with_capacity(BOARDS - 1),
    );
    for _ in 1..BOARDS {
        let (m, s) = pty();
        masters.push(m);
        slaves.push(s);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &slaves);
    let logic = Logic::start(settings(scratch.path()));
    let sock_path = board.socket().to_owned();
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let stop = Arc::new(AtomicBool::new(false));
    let go = Arc::new(AtomicBool::new(false));
    let sub_ready: Vec<_> = (0..BOARDS)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    let mcu_ready: Vec<_> = (0..BOARDS)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();

    let sub_threads: Vec<_> = (0..BOARDS)
        .map(|bid| {
            let (p, sr) = (sock_path.clone(), sub_ready[bid].clone());
            std::thread::spawn(move || run_sub(bid, p, sr, frames, verify_body))
        })
        .collect();
    until("all 5 host subscribers attached", || {
        sub_ready
            .iter()
            .all(|r| r.load(Ordering::Acquire))
            .then_some(())
    });

    let mut transports = Vec::with_capacity(BOARDS);
    transports.push(Transport::Tcp(board.network()));
    transports.extend(masters.into_iter().map(Transport::Pty));
    let mcu_threads: Vec<_> = transports
        .into_iter()
        .enumerate()
        .map(|(bid, tr)| {
            let (s, g, r, ch) = (
                stop.clone(),
                go.clone(),
                mcu_ready[bid].clone(),
                sim_clk.handle(),
            );
            std::thread::spawn(move || run_mcu(bid, tr, s, g, r, frames, ch))
        })
        .collect();
    until(
        "all 5 MCUs ready with topics, actions, and OTA sink",
        || {
            mcu_ready
                .iter()
                .all(|r| r.load(Ordering::Acquire))
                .then_some(())
        },
    );

    let (rpc_ready, ota_ready) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (rr, rg, rsock) = (rpc_ready.clone(), go.clone(), sock_path.clone());
    let rpc_thread = std::thread::spawn(move || run_rpc_driver(rsock, rr, rg, rpcs, verify_body));

    let ota_image = make_test_image(ota_bytes, 0x5A);
    let (ota_img, or_bg, og) = (ota_image.clone(), ota_ready.clone(), go.clone());
    let ota_thread = std::thread::spawn(move || {
        let host = Orion::connect(&Address::Local(sock_path), "soak-ota").expect("ota");
        or_bg.store(true, Ordering::Release);
        while !og.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_micros(100));
        }
        let t0 = Instant::now();
        let pushed = host
            .files()
            .push(OTA_PATH, &mut Cursor::new(&ota_img), |_, _| {})
            .expect("concurrent OTA push");
        assert_eq!(pushed.state, FileState::Committed, "{}", pushed.detail);
        assert_eq!(pushed.received, ota_img.len() as u64);
        t0.elapsed()
    });

    until("RPC and OTA host workers connected", || {
        (rpc_ready.load(Ordering::Acquire) && ota_ready.load(Ordering::Acquire)).then_some(())
    });

    let wall_start = Instant::now();
    go.store(true, Ordering::Release);

    let subs: Vec<_> = sub_threads
        .into_iter()
        .map(|h| h.join().expect("sub"))
        .collect();
    let rpc_latencies_us = rpc_thread.join().expect("rpc");
    let ota_elapsed = ota_thread.join().expect("ota");
    let wall = wall_start.elapsed();

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    stop.store(true, Ordering::Relaxed);
    let mcus: Vec<_> = mcu_threads
        .into_iter()
        .map(|h| h.join().expect("mcu"))
        .collect();
    drop(sim_clk);
    drop(logic);
    board.stop();
    let teardown = td.elapsed();

    let mut ota_flash = None;
    for (sub, mcu) in subs.iter().zip(&mcus) {
        let (bid, ms) = (mcu.bid, mcu.stats);
        assert_eq!(
            (sub.bid, sub.frames_rx, mcu.frames_sent),
            (bid, frames, frames)
        );
        assert!(
            sub.telem_rx >= 4,
            "board {bid} telemetry starved: {}",
            sub.telem_rx
        );
        assert!(mcu.telem_sent >= sub.telem_rx);
        assert!(mcu.mode >= 1 && mcu.cal >= 1, "board {bid} missed RPCs");
        assert_eq!((ms.rx_errors, ms.tx_errors, ms.busy_drops), (0, 0, 0));
        if bid == OTA_BOARD {
            let (slot, flash) = mcu.ota_committed.clone().expect("OTA board must commit");
            assert_eq!(slot, 1);
            ota_flash = Some(flash);
        }
    }
    assert!(
        subs.iter().any(|s| s.max_mode >= 1 && s.max_cal >= 1),
        "chunk headers must reflect live RPCs"
    );
    assert_eq!(mcus.iter().map(|m| m.rpcs_done).sum::<u32>(), rpcs);
    verify_boot_and_confirm(ota_flash.expect("ota flash"), &ota_image, OTA_PREFIX);
    td.assert_within("mixed soak teardown");

    SoakOutcome {
        wall,
        subs,
        mcus,
        rpc_latencies_us,
        ota_elapsed,
        teardown,
    }
}

#[test]
fn five_boards_mixed_workload_soak_bursts_telemetry_rpcs_and_ota() {
    let mut out = run_mixed_soak("mixed-soak", 30, 30, 64 * 1024, true);
    out.rpc_latencies_us.sort_unstable();
    let p99_us = percentile(&out.rpc_latencies_us, 99);
    assert!(p99_us < 250_000, "Action RPC p99 too high: {p99_us}us");
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_boards_mixed_workload() {
    let (frames, rpcs, ota_bytes) = (150_u32, 100_u32, 256 * 1024);
    let mut out = run_mixed_soak("bench-mixed-soak", frames, rpcs, ota_bytes, false);
    out.rpc_latencies_us.sort_unstable();

    let total_mib =
        (f64::from(frames) * BOARDS as f64 * FRAME_PAYLOAD_BYTES as f64) / (1024.0 * 1024.0);
    let wall_s = out.wall.as_secs_f64();
    let ota_mib = ota_bytes as f64 / (1024.0 * 1024.0);
    let (p50, p95, p99, max) = (
        percentile(&out.rpc_latencies_us, 50),
        percentile(&out.rpc_latencies_us, 95),
        percentile(&out.rpc_latencies_us, 99),
        *out.rpc_latencies_us.last().unwrap_or(&0),
    );
    eprintln!(
        "5-board mixed soak: {BOARDS}x{frames}x60KiB ({total_mib:.2} MiB) in {wall_s:.3}s => {:.2} MiB/s ({:.1} agg fps) | {rpcs} RPCs: p50={p50}us p95={p95}us p99={p99}us max={max}us | OTA {ota_mib:.2} MiB in {:.3}s ({:.2} MiB/s) | teardown={:.1}ms",
        total_mib / wall_s,
        f64::from(frames * BOARDS as u32) / wall_s,
        out.ota_elapsed.as_secs_f64(),
        ota_mib / out.ota_elapsed.as_secs_f64(),
        out.teardown.as_secs_f64() * 1000.0,
    );
    for (sub, mcu) in out.subs.iter().zip(&out.mcus) {
        let b_mib = (f64::from(sub.frames_rx) * FRAME_PAYLOAD_BYTES as f64) / (1024.0 * 1024.0);
        let b_s = sub.elapsed.as_secs_f64();
        let kind = if sub.bid == 0 {
            "TCP"
        } else if sub.bid == OTA_BOARD {
            "PTY+OTA"
        } else {
            "PTY"
        };
        eprintln!(
            "  board {} ({kind}): {:.2} MiB/s ({:.1} fps), telem_rx={} (sent={}, coalesced={}), rpcs={}, port_err={} busy_drops={}",
            sub.bid,
            b_mib / b_s,
            f64::from(sub.frames_rx) / b_s,
            sub.telem_rx,
            mcu.telem_sent,
            mcu.telem_coalesced,
            mcu.rpcs_done,
            mcu.stats.rx_errors + mcu.stats.tx_errors,
            mcu.stats.busy_drops,
        );
    }
}
