//! 5-board slow-consumer / stalled-subscriber backpressure soak and batched telemetry test.
//!
//! Runs 5 simultaneous MCUs (1 TCP `SocketPort` + 4 PTY `StreamPort`s) through one real comm
//! core (`Broker`, `Outbound`, `DeviceGateway`, `Relay`) and real node logic while injecting
//! three concurrent stalled subscribers:
//! 1. Stalled local shm subscriber on Board 0 (maps ring live, stalls -> overrun -> recovery).
//! 2. Stalled `orion` network subscriber on Board 1 (`orion+tcp://` -> `Outbound` -> mirror).
//! 3. Stalled raw-TCP socket subscriber on Board 2 (fills kernel TCP window -> `Outbound` cap).

use std::collections::VecDeque;
use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::spawn;
use std::time::{Duration, Instant};

use orion::topics::{Next, Status};
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Heard as ActionHeard, Outcome as DeviceOutcome, Request,
};
use orion_device_core::{Lane, Link, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    BatchError, BatchReader, Field, FieldType, SampleBatch, SubscribeSpec, SubscriptionState,
    Subscriptions, TopicSpec, TopicStatus, Topics,
};
use orion_stubs::Board;
use orion_wire::FrameView;

use crate::common::clock::{ClockHandle, SteppedClock, UsableTimer};
use crate::common::{
    Logic, PollPty, PollTcp, dir, invoke_u32_action, percentile, pty, settings, u32_le, until,
};

const BOARDS: usize = 5;
const CHUNK_HDR_LEN: usize = 40;
const CHUNK_BODY_LEN: usize = 4096;
const CHUNK_LEN: usize = CHUNK_HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_FRAME: usize = 15;
const FRAME_PAYLOAD_BYTES: usize = CHUNKS_PER_FRAME * CHUNK_LEN;
const BATCH_CAP: usize = 1024;
const BATCH_REC_LEN: usize = 52;
const RECORDS_PER_BATCH: usize = 16;
const DEVICE_RX: usize = 8192;
const DEVICE_TX: usize = 4200;

static CHUNK_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static BATCH_FIELDS: [Field; 1] = [Field::new("batch", FieldType::Bytes, "")];
static STALL_SUB_SPEC: [SubscribeSpec; 1] = [SubscribeSpec::new("mcu.2.chunks")];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

const fn tp(chunks: &'static str, batch: &'static str) -> [TopicSpec; 2] {
    [
        TopicSpec {
            name: chunks,
            fields: &CHUNK_FIELDS,
            history: 256,
            expiry_ms: 0,
            max_payload: CHUNK_LEN as u32,
        },
        TopicSpec {
            name: batch,
            fields: &BATCH_FIELDS,
            history: 64,
            expiry_ms: 0,
            max_payload: BATCH_CAP as u32,
        },
    ]
}

const fn ap(res: &'static str) -> [ActionSpec; 2] {
    [
        ActionSpec::on_resource("set_mode", res, "m"),
        ActionSpec::on_resource("step_cal", res, "c"),
    ]
}

static BOARD_TOPICS: [[TopicSpec; 2]; BOARDS] = [
    tp("mcu.0.chunks", "mcu.0.batch"),
    tp("mcu.1.chunks", "mcu.1.batch"),
    tp("mcu.2.chunks", "mcu.2.batch"),
    tp("mcu.3.chunks", "mcu.3.batch"),
    tp("mcu.4.chunks", "mcu.4.batch"),
];

static BOARD_ACTIONS: [[ActionSpec; 2]; BOARDS] = [
    ap("mcu-0"),
    ap("mcu-1"),
    ap("mcu-2"),
    ap("mcu-3"),
    ap("mcu-4"),
];

fn flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

fn encode_u32s<const N: usize>(vals: &[u32], tag: &[u8; 4], tag_off: usize) -> [u8; N] {
    let mut out = [0_u8; N];
    for (i, v) in vals.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    out[tag_off..tag_off + 4].copy_from_slice(tag);
    out
}

fn encode_batch_rec(bid: u32, seq: u32, mode: u32, cal: u32, s: PortStats) -> [u8; BATCH_REC_LEN] {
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
    let mut out = encode_u32s(&vals, b"BTCH", 36);
    for (k, b) in out[40..].iter_mut().enumerate() {
        *b = (seq as u8).wrapping_add(k as u8);
    }
    out
}

fn fill_body(bid: u32, fid: u32, cidx: u32, out: &mut [u8; CHUNK_BODY_LEN]) {
    let tag = ((bid.wrapping_mul(31) ^ fid.wrapping_mul(17) ^ cidx.wrapping_mul(7)) & 0xFF) as u8;
    for (i, b) in out.iter_mut().enumerate() {
        *b = (i as u8).wrapping_add(tag);
    }
}

struct BackpressureMcu {
    bid: usize,
    topics: Topics<2>,
    actions: Actions<2>,
    batch: SampleBatch<BATCH_CAP>,
    queue: VecDeque<(u64, u8, u32, bool)>,
    mode: u32,
    cal: u32,
    rpcs_done: u32,
    rec_seq: u32,
    frame_id: u32,
    next_chunk: usize,
    live_chunks: bool,
    body: [u8; CHUNK_BODY_LEN],
}

impl BackpressureMcu {
    fn new(bid: usize) -> Self {
        Self {
            bid,
            topics: Topics::new(&BOARD_TOPICS[bid]),
            actions: Actions::new(&BOARD_ACTIONS[bid]),
            batch: SampleBatch::new(),
            queue: VecDeque::new(),
            mode: 0,
            cal: 0,
            rpcs_done: 0,
            rec_seq: 0,
            frame_id: 0,
            next_chunk: 0,
            live_chunks: false,
            body: [0_u8; CHUNK_BODY_LEN],
        }
    }

    fn ready(&self, exp_c: u32, exp_b: u32) -> bool {
        self.topics.subscribers(0) >= exp_c
            && self.topics.subscribers(1) >= exp_b
            && self.actions.state(0) == Some(Request::Answered)
            && self.actions.state(1) == Some(Request::Answered)
    }

    fn on_frame(&mut self, frame: &FrameView<'_>) {
        self.topics.handle(frame);
        if let ActionHeard::Run {
            action, call, args, ..
        } = self.actions.handle(frame)
        {
            let arg = if args.len() >= 4 { u32_le(args, 0) } else { 0 };
            self.queue.push_back((call, action as u8, arg, false));
        }
    }

    fn step_urgent(&mut self, link: &mut Link<DEVICE_TX>) -> bool {
        let Some((call, act, arg, progressed)) = self.queue.front_mut() else {
            return false;
        };
        if !link.is_free() {
            return false;
        }
        if !*progressed {
            let msg = if *act == 0 { "applying" } else { "stepping" };
            if self.actions.progress(link, *call, 50, msg).is_ok() {
                *progressed = true;
                return true;
            }
            return false;
        }
        let (call, act, arg) = (*call, *act, *arg);
        let out = if act == 0 {
            self.mode = arg;
            self.mode
        } else {
            self.cal += 1;
            self.cal
        };
        if self
            .actions
            .finish(link, call, DeviceOutcome::Succeeded, &out.to_le_bytes(), "")
            .is_ok()
        {
            self.queue.pop_front();
            self.rpcs_done += 1;
            return true;
        }
        false
    }

    fn fill_telemetry_batch(&mut self, stats: PortStats) {
        while self.batch.count() < RECORDS_PER_BATCH as u16 {
            self.rec_seq += 1;
            let rec = encode_batch_rec(self.bid as u32, self.rec_seq, self.mode, self.cal, stats);
            let tag = (self.rec_seq % 4) as u16;
            let dt_us = (self.rec_seq % RECORDS_PER_BATCH as u32) * 250;
            match self.batch.push(tag, dt_us, &rec) {
                Ok(()) => {}
                Err(BatchError::Full) => break,
                Err(err) => panic!("board {} batch push error: {err:?}", self.bid),
            }
        }
    }

    fn step_lane(
        &mut self,
        lane: Lane,
        link: &mut Link<DEVICE_TX>,
        now_ns: u64,
        min_f: u32,
    ) -> bool {
        match lane {
            Lane::Urgent => self.step_urgent(link),
            Lane::High => self
                .batch
                .flush_wanted(&mut self.topics, link, 1, 0, now_ns)
                .unwrap_or(false),
            Lane::Bulk if self.live_chunks => {
                let (bid, fid, cidx) = (self.bid as u32, self.frame_id, self.next_chunk as u32);
                let hdr: [u8; CHUNK_HDR_LEN] =
                    encode_u32s(&[bid, fid, cidx, self.mode, self.cal], b"BKPR", 24);
                fill_body(bid, fid, cidx, &mut self.body);
                self.topics
                    .publish_parts(link, 0, 0, now_ns, &[&hdr, &self.body])
                    .expect("publish chunk");
                self.next_chunk += 1;
                if self.next_chunk >= CHUNKS_PER_FRAME {
                    self.next_chunk = 0;
                    self.frame_id += 1;
                    if self.frame_id >= min_f {
                        self.live_chunks = false;
                    }
                }
                true
            }
            Lane::Bulk => false,
        }
    }
}

enum Transport {
    Tcp(SocketAddr),
    Pty(File),
}

type McuReport = (usize, u32, u32, u32, PortStats);
type SubReport = (usize, u32, u32, u32);

macro_rules! drive_port {
    ($port:expr, $mcu:expr, $stop:expr, $go:expr, $ready:expr, $exp:expr, $min_f:expr, $clk_h:expr) => {{
        let mut clk = $clk_h.register();
        let mut pacer = TxPacer::new(4);
        let mut last_poll_ms = u32::MAX;
        let (exp_c, exp_b) = $exp;
        while !$stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            $port.pump_until_idle(|_, f| $mcu.on_frame(f)).expect("rx");
            if now_ms != last_poll_ms || !$ready.load(Ordering::Acquire) {
                last_poll_ms = now_ms;
                let _ = $port.poll_and_write(now_ms, |link, t| {
                    $mcu.topics.poll(link, t);
                    $mcu.actions.poll(link, t);
                });
            }
            if !$ready.load(Ordering::Acquire) && $mcu.ready(exp_c, exp_b) {
                $ready.store(true, Ordering::Release);
            }
            if !$go.load(Ordering::Acquire) {
                clk.checkpoint();
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            if !$mcu.live_chunks && $mcu.frame_id < $min_f {
                ($mcu.live_chunks, $mcu.next_chunk) = (true, 0);
            }
            if $mcu.batch.is_empty() {
                $mcu.fill_telemetry_batch($port.stats());
            }
            let now_ns = clk.now_us() * 1_000;
            let n = if $mcu.frame_id < $min_f { 5 } else { 2 };
            let _ = $port.pump_burst_n(n, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |l, lk| Ok($mcu.step_lane(l, lk, now_ns, $min_f)))
            });
            clk.checkpoint();
            if !$mcu.live_chunks {
                std::thread::sleep(Duration::from_millis(2));
                ($mcu.live_chunks, $mcu.next_chunk) = (true, 0);
            }
        }
        (
            $mcu.bid,
            $mcu.batch.stats().batches_sent,
            $mcu.batch.stats().records,
            $mcu.rpcs_done,
            $port.stats(),
        )
    }};
}

fn run_mcu(
    bid: usize,
    transport: Transport,
    (stop, go, ready): (Arc<AtomicBool>, Arc<AtomicBool>, Arc<AtomicBool>),
    exp_subs: (u32, u32),
    min_frames: u32,
    clk_h: ClockHandle,
) -> McuReport {
    let mut mcu = BackpressureMcu::new(bid);
    match transport {
        Transport::Tcp(addr) => {
            let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
                PollTcp::connect(addr),
                BOARD_NAMES[bid],
            );
            drive_port!(port, mcu, stop, go, ready, exp_subs, min_frames, clk_h)
        }
        Transport::Pty(master) => {
            let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 512>::new(
                PollPty::new(master),
                BOARD_NAMES[bid],
            );
            drive_port!(port, mcu, stop, go, ready, exp_subs, min_frames, clk_h)
        }
    }
}

fn verify_batch_payload(bid: usize, wire: &[u8], last_seq: &mut u32) -> u32 {
    let (base, end) = (wire.as_ptr() as usize, wire.as_ptr() as usize + wire.len());
    let reader = BatchReader::new(wire).expect("valid batch header");
    assert!(reader.declared() > 0, "board {bid} empty batch");
    let mut count = 0_u32;
    for rec in reader {
        let rec = rec.expect("valid batch record");
        let p = rec.payload.as_ptr() as usize;
        assert!(p >= base && p + rec.payload.len() <= end, "zero-copy");
        assert_eq!(rec.payload.len(), BATCH_REC_LEN);
        assert_eq!(
            (u32_le(rec.payload, 0), &rec.payload[36..40]),
            (bid as u32, &b"BTCH"[..])
        );
        let seq = u32_le(rec.payload, 4);
        assert!(seq > *last_seq, "board {bid} batch record out of order");
        assert_eq!(
            (rec.tag, rec.dt_us),
            ((seq % 4) as u16, (seq % RECORDS_PER_BATCH as u32) * 250)
        );
        for (k, &b) in rec.payload[40..].iter().enumerate() {
            assert_eq!(b, (seq as u8).wrapping_add(k as u8));
        }
        *last_seq = seq;
        count += 1;
    }
    count
}

fn run_healthy_local_sub(
    bid: usize,
    path: PathBuf,
    ready: Arc<AtomicBool>,
    frames: u32,
    verify_body: bool,
) -> SubReport {
    let host = Orion::connect(&Address::Local(path), &format!("healthy-sub-{bid}")).expect("sub");
    let mut chunk_sub = host
        .subscribe(&format!("mcu.{bid}.chunks"))
        .expect("chunks");
    let mut batch_sub = host.subscribe(&format!("mcu.{bid}.batch")).expect("batch");
    ready.store(true, Ordering::Release);

    let (mut exp_fid, mut exp_cidx) = (0_u32, 0_u32);
    let mut expected_body = [0_u8; CHUNK_BODY_LEN];
    let (mut batches_rx, mut records_rx, mut last_seq) = (0_u32, 0_u32, 0_u32);
    let mut bound = UsableTimer::new(Duration::from_secs(45));

    while exp_fid < frames {
        bound.assert_within(&format!("healthy {bid} timeout"));
        let _ = chunk_sub.wait(Duration::from_millis(20));
        loop {
            match chunk_sub.next() {
                Next::Sample(s) => {
                    assert_eq!(s.payload.len(), CHUNK_LEN);
                    let (got_bid, fid, cidx) = (
                        u32_le(s.payload, 0),
                        u32_le(s.payload, 4),
                        u32_le(s.payload, 8),
                    );
                    assert_eq!((got_bid, &s.payload[24..28]), (bid as u32, &b"BKPR"[..]));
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
                Next::Skipped(n) => panic!("healthy board {bid} skipped {n} burst chunks"),
                Next::Empty => break,
            }
        }
        drain_batches(
            bid,
            &mut batch_sub,
            &mut last_seq,
            &mut batches_rx,
            &mut records_rx,
        );
    }
    (bid, exp_fid, batches_rx, records_rx)
}

fn drain_batches(
    bid: usize,
    sub: &mut orion::topics::Subscriber,
    last_seq: &mut u32,
    batches: &mut u32,
    records: &mut u32,
) {
    loop {
        match sub.next() {
            Next::Sample(s) => {
                *records += verify_batch_payload(bid, s.payload, last_seq);
                *batches += 1;
            }
            Next::Skipped(_) => {}
            Next::Empty => break,
        }
    }
}

fn run_healthy_net_sub(
    bid: usize,
    net_addr: Address,
    ready: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
) -> (u32, u32) {
    let host = Orion::connect(&net_addr, "healthy-net-sub").expect("healthy net");
    let mut sub = host
        .subscribe(&format!("mcu.{bid}.batch"))
        .expect("net sub");
    ready.store(true, Ordering::Release);
    let (mut batches, mut records, mut last_seq) = (0, 0, 0);
    while !done.load(Ordering::Acquire) {
        let _ = sub.wait(Duration::from_millis(20));
        drain_batches(bid, &mut sub, &mut last_seq, &mut batches, &mut records);
    }
    (batches, records)
}

fn run_stalled_orion_sub(
    bid: usize,
    addr: Address,
    name: &'static str,
    live: Arc<AtomicBool>,
    wake: Arc<AtomicBool>,
) -> (u64, u32) {
    let host = Orion::connect(&addr, name).expect("stalled connect");
    let mut sub = host
        .subscribe(&format!("mcu.{bid}.chunks"))
        .expect("stalled");
    until(name, || {
        let _ = sub.wait(Duration::from_millis(10));
        (sub.status() == Status::Live).then_some(())
    });
    live.store(true, Ordering::Release);
    while !wake.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(10));
    }
    let (mut skipped, mut recovered, mut bound) =
        (0_u64, 0_u32, UsableTimer::new(Duration::from_secs(10)));
    while recovered < 5 {
        bound.assert_within(&format!("{name} failed to recover after stall"));
        let _ = sub.wait(Duration::from_millis(20));
        while recovered < 5 {
            match sub.next() {
                Next::Skipped(n) => skipped += n,
                Next::Sample(s) => {
                    assert_eq!(
                        (s.payload.len(), u32_le(s.payload, 0), &s.payload[24..28]),
                        (CHUNK_LEN, bid as u32, &b"BKPR"[..])
                    );
                    recovered += 1;
                }
                Next::Empty => break,
            }
        }
    }
    (skipped, recovered)
}

fn run_stalled_raw_tcp_sub(
    addr: SocketAddr,
    ready: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    clk_h: ClockHandle,
) {
    let mut clk = clk_h.register();
    let mut port =
        SocketPort::<PollTcp, 16384, 512>::client(PollTcp::connect(addr), "stalled-raw-tcp");
    let mut subs = Subscriptions::<1>::new(&STALL_SUB_SPEC);
    until("stalled raw TCP live", || {
        let _ = port.pump_until_idle(|_, frame| {
            let _ = subs.handle(frame);
        });
        let _ = port.poll_and_write(clk.now_ms(), |l, t| subs.poll(l, t));
        clk.checkpoint();
        matches!(
            subs.state(0),
            Some(SubscriptionState::Subscribed {
                status: TopicStatus::Live,
                ..
            })
        )
        .then_some(())
    });
    drop(clk);
    ready.store(true, Ordering::Release);
    while !stop.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn run_rpc_driver(
    path: PathBuf,
    ready: Arc<AtomicBool>,
    go: Arc<AtomicBool>,
    rpcs: u32,
    measure_usable: bool,
) -> Vec<u64> {
    let host = Orion::connect(&Address::Local(path), "bkpr-rpc").expect("rpc");
    ready.store(true, Ordering::Release);
    while !go.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_micros(100));
    }
    let (mut latencies, mut mode, mut cal) = (
        Vec::with_capacity(rpcs as usize),
        [0_u32; BOARDS],
        [0_u32; BOARDS],
    );
    for i in 0..rpcs {
        let bid = ((i / 2) as usize) % BOARDS;
        let (name, arg, prog, want) = if i % 2 == 0 {
            mode[bid] += 1;
            (
                "set_mode",
                mode[bid].to_le_bytes().to_vec(),
                "applying",
                mode[bid],
            )
        } else {
            cal[bid] += 1;
            ("step_cal", Vec::new(), "stepping", cal[bid])
        };
        let mut usable = measure_usable.then(|| UsableTimer::new(Duration::from_secs(5)));
        let (got, lat) = invoke_u32_action(&host, BOARD_NAMES[bid], name, &arg, prog);
        assert_eq!(got, want);
        let us = usable.as_mut().map_or(lat, UsableTimer::usable).as_micros() as u64;
        latencies.push(us);
    }
    latencies
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map_or(0, |pages| pages * 4)
}

struct BackpressureOutcome {
    wall: Duration,
    subs: Vec<SubReport>,
    mcus: Vec<McuReport>,
    healthy_net: (u32, u32),
    stalled_shm: (u64, u32),
    stalled_net: (u64, u32),
    rpc_latencies_us: Vec<u64>,
    rss_delta_kib: i64,
    teardown: Duration,
}

fn run_backpressure_soak(
    name: &str,
    frames: u32,
    rpcs: u32,
    verify_body: bool,
) -> BackpressureOutcome {
    let scratch = dir(name);
    let (masters, slaves): (Vec<_>, Vec<_>) = (1..BOARDS).map(|_| pty()).unzip();
    let mut board = Board::start_for_node_with_links(scratch.path(), &slaves);
    let logic = Logic::start(settings(scratch.path()));
    let sock_path = board.socket().to_owned();
    let net_sock = board.network();
    let net_addr: Address = format!("orion+tcp://{net_sock}").parse().expect("net addr");
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let (stop, go, wake, net_done) = (flag(), flag(), flag(), flag());
    let sub_rdy: Vec<_> = (0..BOARDS).map(|_| flag()).collect();
    let mcu_rdy: Vec<_> = (0..BOARDS).map(|_| flag()).collect();
    let (st_shm_r, st_net_r, st_raw_r, ok_net_r, rpc_r) = (flag(), flag(), flag(), flag(), flag());
    let all_set = |fs: &[Arc<AtomicBool>]| fs.iter().all(|f| f.load(Ordering::Acquire));

    let sub_ts: Vec<_> = (0..BOARDS)
        .map(|bid| {
            let (p, r) = (sock_path.clone(), sub_rdy[bid].clone());
            spawn(move || run_healthy_local_sub(bid, p, r, frames, verify_body))
        })
        .collect();
    let (a, r, d) = (net_addr.clone(), ok_net_r.clone(), net_done.clone());
    let ok_net_t = spawn(move || run_healthy_net_sub(3, a, r, d));
    let (loc, r, w) = (
        Address::Local(sock_path.clone()),
        st_shm_r.clone(),
        wake.clone(),
    );
    let st_shm_t = spawn(move || run_stalled_orion_sub(0, loc, "stalled-shm-0", r, w));
    let (a, r, w) = (net_addr, st_net_r.clone(), wake.clone());
    let st_net_t = spawn(move || run_stalled_orion_sub(1, a, "stalled-net-1", r, w));
    until("healthy subs", || {
        (all_set(&sub_rdy) && ok_net_r.load(Ordering::Acquire)).then_some(())
    });

    let mut transports = vec![Transport::Tcp(net_sock)];
    transports.extend(masters.into_iter().map(Transport::Pty));
    let mcu_ts: Vec<_> = transports
        .into_iter()
        .enumerate()
        .map(|(bid, tr)| {
            let exp = match bid {
                0 | 1 => (2, 1),
                3 => (1, 2),
                _ => (1, 1),
            };
            let flags = (stop.clone(), go.clone(), mcu_rdy[bid].clone());
            let ch = sim_clk.handle();
            spawn(move || run_mcu(bid, tr, flags, exp, frames, ch))
        })
        .collect();
    until("all 5 MCUs ready", || all_set(&mcu_rdy).then_some(()));

    let (r, s, ch) = (st_raw_r.clone(), stop.clone(), sim_clk.handle());
    let st_raw_t = spawn(move || run_stalled_raw_tcp_sub(net_sock, r, s, ch));
    let (p, r, g) = (sock_path, rpc_r.clone(), go.clone());
    let rpc_t = spawn(move || run_rpc_driver(p, r, g, rpcs, verify_body));
    let gate = [st_shm_r, st_net_r, st_raw_r, rpc_r];
    until("stalled live and rpc ready", || {
        all_set(&gate).then_some(())
    });

    let rss_before = rss_kib();
    let t_start = Instant::now();
    go.store(true, Ordering::Release);

    let subs: Vec<_> = sub_ts.into_iter().map(|t| t.join().expect("sub")).collect();
    let mut rpc_latencies_us = rpc_t.join().expect("rpc");
    let (wall, rss_after) = (t_start.elapsed(), rss_kib());
    rpc_latencies_us.sort_unstable();

    wake.store(true, Ordering::Release);
    let stalled_shm = st_shm_t.join().expect("stalled shm");
    let stalled_net = st_net_t.join().expect("stalled net");
    net_done.store(true, Ordering::Release);
    let healthy_net = ok_net_t.join().expect("healthy net");

    stop.store(true, Ordering::Release);
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    st_raw_t.join().expect("stalled raw tcp");
    let mcus: Vec<_> = mcu_ts.into_iter().map(|t| t.join().expect("mcu")).collect();
    drop(sim_clk);
    drop(logic);
    board.stop();
    let teardown = td.elapsed();
    td.assert_within("backpressure teardown");

    BackpressureOutcome {
        wall,
        subs,
        mcus,
        healthy_net,
        stalled_shm,
        stalled_net,
        rpc_latencies_us,
        rss_delta_kib: rss_after as i64 - rss_before as i64,
        teardown,
    }
}

#[test]
fn five_board_slow_consumer_backpressure_and_batched_telemetry_soak() {
    let (frames, rpcs) = (25, 30);
    let o = run_backpressure_soak("bkpr-soak", frames, rpcs, true);
    assert_eq!(o.subs.len(), BOARDS);
    assert_eq!(o.mcus.len(), BOARDS);
    assert_eq!(o.rpc_latencies_us.len(), rpcs as usize);
    for (&(_, frx, brx, rrx), &(bid, btx, rtx, rpcs_done, s)) in o.subs.iter().zip(&o.mcus) {
        assert_eq!(frx, frames);
        assert!(brx >= 5 && rrx >= brx * 8 && btx >= 5 && rtx >= 64 && rpcs_done >= 2);
        assert_eq!(
            (s.rx_errors, s.tx_errors, s.busy_drops),
            (0, 0, 0),
            "b{bid}"
        );
    }
    assert!(
        o.stalled_shm.0 > 0 && o.stalled_shm.1 >= 5,
        "{:?}",
        o.stalled_shm
    );
    assert!(o.stalled_net.1 >= 5, "{:?}", o.stalled_net);
    assert!(
        o.healthy_net.0 >= 5 && o.healthy_net.1 >= 64,
        "{:?}",
        o.healthy_net
    );
    assert!(percentile(&o.rpc_latencies_us, 99) < 500_000);
    assert!(o.rss_delta_kib < 64 * 1024, "{} KiB", o.rss_delta_kib);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_slow_consumer_backpressure_soak() {
    let (frames, rpcs) = (100, 100);
    let out = run_backpressure_soak("bkpr-bench", frames, rpcs, false);
    let total_bytes = (BOARDS as f64) * (frames as f64) * (FRAME_PAYLOAD_BYTES as f64);
    let agg_mibs = total_bytes / (1024.0 * 1024.0) / out.wall.as_secs_f64();
    let (p50, p99, max_us) = (
        percentile(&out.rpc_latencies_us, 50),
        percentile(&out.rpc_latencies_us, 99),
        out.rpc_latencies_us.last().copied().unwrap_or(0),
    );
    let total_batches: u32 = out.subs.iter().map(|s| s.2).sum();
    let total_recs: u32 = out.subs.iter().map(|s| s.3).sum();

    eprintln!(
        "\n=== 5-Board Slow-Consumer Backpressure Soak (1 TCP + 4 PTY, 3 Stalled Consumers) ==="
    );
    eprintln!(
        "  wall={:.3} s | aggregate={agg_mibs:.2} MiB/s | batches={total_batches} ({total_recs} recs) | healthy_net=({} batches, {} recs)",
        out.wall.as_secs_f64(),
        out.healthy_net.0,
        out.healthy_net.1
    );
    eprintln!(
        "  RPCs={rpcs} (p50={p50} us, p99={p99} us, max={max_us} us) | stalled_shm=(skipped={}, recov={}) | stalled_net=(skipped={}, recov={})",
        out.stalled_shm.0, out.stalled_shm.1, out.stalled_net.0, out.stalled_net.1
    );
    eprintln!(
        "  RSS delta={} KiB | teardown={:.1} ms",
        out.rss_delta_kib,
        out.teardown.as_secs_f64() * 1e3
    );
}
