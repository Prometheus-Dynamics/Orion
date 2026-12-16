//! Bidirectional concurrent Action RPC + 60 KiB multi-chunk Topic burst streaming end to end
//! over BOTH `SocketPort` (`orion+tcp`) and `StreamPort` (PTY / `StreamCarrier`).
//!
//! Verifies that invoking live remote Action RPCs (`set_mode`, `trigger_cal`, each returning
//! progress + result) while an MCU continuously pipelines 60 KiB (`15 x 4136 B`) bursts:
//! - completes every RPC with exact return values and low p99 latency,
//! - reflects updated `mode` live in subsequent burst chunk headers,
//! - delivers 100% of burst chunks with zero skips, zero corrupt bytes, and zero `PortStats`
//!   errors (`rx_errors == 0`, `tx_errors == 0`, `busy_drops == 0`).

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion::actions::{ActionCall, Outcome as ClientOutcome, Target as ClientTarget, Update};
use orion::topics::Next;
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Admits, Heard as ActionHeard, Outcome as DeviceOutcome, Policy, Request,
    Target as DeviceTarget,
};
use orion_device_core::{Link, PortStats, SocketPort, StreamPort};
use orion_device_topics::{Field, FieldType, TopicSpec, Topics};
use orion_stubs::{Board, Options};
use orion_wire::FrameView;

use crate::common::{PollPty, PollTcp, dir, pty, until};

const CHUNK_HDR_LEN: usize = 40;
const CHUNK_BODY_LEN: usize = 4096;
const CHUNK_LEN: usize = CHUNK_HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_FRAME: usize = 15;
const FRAME_PAYLOAD_BYTES: usize = CHUNKS_PER_FRAME * CHUNK_LEN;
const DEVICE_RX: usize = 4200;
const DEVICE_TX: usize = 4200;
const WARMUP_FRAME_ID: u32 = u32::MAX;
const RPC_QUEUE_CAP: usize = 8;

static CHUNK_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];

static MCU_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: "burst.chunks",
    fields: &CHUNK_FIELDS,
    history: 256,
    expiry_ms: 0,
    max_payload: CHUNK_LEN as u32,
}];

static MCU_ACTIONS: [ActionSpec; 2] = [
    ActionSpec {
        name: "set_mode",
        target: DeviceTarget::Resource("burst-mcu"),
        policy: Policy::new(Admits::LOCAL),
        description: "Updates the active burst mode encoded in chunk headers",
    },
    ActionSpec {
        name: "trigger_cal",
        target: DeviceTarget::Resource("burst-mcu"),
        policy: Policy::new(Admits::LOCAL),
        description: "Runs a live calibration step and returns the cumulative count",
    },
];

fn encode_chunk_hdr(fid: u32, cidx: u32, mode: u32, cal: u32, tx_ns: u64) -> [u8; CHUNK_HDR_LEN] {
    let mut hdr = [0_u8; CHUNK_HDR_LEN];
    hdr[0..4].copy_from_slice(&fid.to_le_bytes());
    hdr[4..8].copy_from_slice(&cidx.to_le_bytes());
    hdr[8..12].copy_from_slice(&mode.to_le_bytes());
    hdr[12..16].copy_from_slice(&cal.to_le_bytes());
    hdr[16..24].copy_from_slice(&tx_ns.to_le_bytes());
    hdr[24..28].copy_from_slice(b"ACTB");
    hdr
}

fn fill_chunk_body(frame_id: u32, chunk_idx: u32, out: &mut [u8; CHUNK_BODY_LEN]) {
    let tag = ((frame_id.wrapping_mul(17) ^ chunk_idx.wrapping_mul(31)) & 0xFF) as u8;
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = (i as u8).wrapping_add(tag);
    }
}

fn u32_le(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(bytes[off..off + 4].try_into().expect("u32"))
}

#[derive(Clone, Copy)]
struct PendingRpc {
    call: u64,
    action: u8,
    arg: u32,
    sent_progress: bool,
}

/// Fixed-capacity zero-alloc MCU state: streams 60 KiB bursts while servicing queued Action RPCs
/// with priority over the next chunk so `busy_drops` stays strictly zero.
struct BurstActionMcu {
    topics: Topics<1>,
    actions: Actions<2>,
    queue: [Option<PendingRpc>; RPC_QUEUE_CAP],
    q_head: usize,
    q_len: usize,
    mode: u32,
    cal_count: u32,
    rpcs_done: u32,
    frame_id: u32,
    body: [u8; CHUNK_BODY_LEN],
}

impl BurstActionMcu {
    fn new() -> Self {
        Self {
            topics: Topics::new(&MCU_TOPICS),
            actions: Actions::new(&MCU_ACTIONS),
            queue: [None; RPC_QUEUE_CAP],
            q_head: 0,
            q_len: 0,
            mode: 0,
            cal_count: 0,
            rpcs_done: 0,
            frame_id: 0,
            body: [0_u8; CHUNK_BODY_LEN],
        }
    }

    fn ready(&self) -> bool {
        self.topics.subscribers(0) > 0
            && self.actions.state(0) == Some(Request::Answered)
            && self.actions.state(1) == Some(Request::Answered)
    }

    fn enqueue(&mut self, rpc: PendingRpc) {
        assert!(self.q_len < RPC_QUEUE_CAP, "pending RPC queue overflow");
        let slot = (self.q_head + self.q_len) % RPC_QUEUE_CAP;
        self.queue[slot] = Some(rpc);
        self.q_len += 1;
    }

    fn on_frame(&mut self, frame: &FrameView<'_>) {
        self.topics.handle(frame);
        match self.actions.handle(frame) {
            ActionHeard::Run {
                action, call, args, ..
            } => {
                let arg = if args.len() >= 4 { u32_le(args, 0) } else { 0 };
                self.enqueue(PendingRpc {
                    call,
                    action: action as u8,
                    arg,
                    sent_progress: false,
                });
            }
            ActionHeard::Cancel { .. }
            | ActionHeard::Registered { .. }
            | ActionHeard::Refused { .. }
            | ActionHeard::CallerGone { .. }
            | ActionHeard::Other => {}
        }
    }

    /// Emits one queued RPC frame (`progress` or `finish`) if `link.is_free()`. Returns `true`
    /// when a frame was staged into `link`.
    fn step_rpc(&mut self, link: &mut Link<DEVICE_TX>) -> bool {
        if self.q_len == 0 || !link.is_free() {
            return false;
        }
        let Some(mut rpc) = self.queue[self.q_head] else {
            return false;
        };
        if !rpc.sent_progress {
            let msg = if rpc.action == 0 {
                "applying"
            } else {
                "calibrating"
            };
            if self.actions.progress(link, rpc.call, 50, msg).is_ok() {
                rpc.sent_progress = true;
                self.queue[self.q_head] = Some(rpc);
                return true;
            }
            return false;
        }
        let reply_val = if rpc.action == 0 {
            self.mode = rpc.arg;
            self.mode
        } else {
            self.cal_count = self.cal_count.wrapping_add(1);
            self.cal_count
        };
        let reply = reply_val.to_le_bytes();
        if self
            .actions
            .finish(link, rpc.call, DeviceOutcome::Succeeded, &reply, "")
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
        let _ = self.step_rpc(link);
    }

    /// Stages either the next pending RPC frame or the next chunk in the current 60 KiB burst.
    fn next_burst_frame(
        &mut self,
        link: &mut Link<DEVICE_TX>,
        chunk_idx: &mut usize,
        fid: u32,
        tx_ns: u64,
    ) -> bool {
        if self.step_rpc(link) {
            return true;
        }
        if *chunk_idx >= CHUNKS_PER_FRAME {
            return false;
        }
        let cidx = *chunk_idx as u32;
        let hdr = encode_chunk_hdr(fid, cidx, self.mode, self.cal_count, tx_ns);
        fill_chunk_body(fid, cidx, &mut self.body);
        self.topics
            .publish_parts(link, 0, 0, tx_ns, &[&hdr, &self.body])
            .expect("publish burst chunk");
        *chunk_idx += 1;
        true
    }
}

struct McuSummary {
    frames_sent: u32,
    rpcs_done: u32,
    stats: PortStats,
}

enum Transport {
    Tcp(SocketAddr),
    Pty(File),
}

fn run_mcu_socket(
    addr: SocketAddr,
    stop: &AtomicBool,
    counting: &AtomicBool,
    target_frames: u32,
    ready_flag: &AtomicBool,
) -> McuSummary {
    let mut port =
        SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "burst-mcu");
    let mut mcu = BurstActionMcu::new();
    let started = Instant::now();
    let mut last_poll_ms = u32::MAX;

    while !stop.load(Ordering::Relaxed) {
        let now_ms = started.elapsed().as_millis() as u32;
        let _ = port.pump_until_idle(|_, frame| mcu.on_frame(frame));
        if now_ms != last_poll_ms || mcu.q_len > 0 || !mcu.ready() {
            last_poll_ms = now_ms;
            let _ = port.poll_and_write(now_ms, |link, now| mcu.poll(link, now));
        }
        while port.next_event().is_some() {}

        if mcu.ready() {
            ready_flag.store(true, Ordering::Release);
            let is_counting = counting.load(Ordering::Acquire);
            if !is_counting {
                // Keep sending a lightweight warmup chunk periodically until counting starts,
                // while servicing any warmup RPCs with zero delay.
                let tx_ns = started.elapsed().as_nanos() as u64;
                let mut c = 0;
                let _ = port.pump_burst(|link| -> Result<bool, ()> {
                    if mcu.step_rpc(link) {
                        return Ok(true);
                    }
                    if c == 0 {
                        let hdr =
                            encode_chunk_hdr(WARMUP_FRAME_ID, 0, mcu.mode, mcu.cal_count, tx_ns);
                        fill_chunk_body(WARMUP_FRAME_ID, 0, &mut mcu.body);
                        mcu.topics
                            .publish_parts(link, 0, 0, tx_ns, &[&hdr, &mcu.body])
                            .expect("warmup");
                        c = 1;
                        return Ok(true);
                    }
                    Ok(false)
                });
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            if mcu.frame_id < target_frames {
                let fid = mcu.frame_id;
                let tx_ns = started.elapsed().as_nanos() as u64;
                let mut chunk_idx = 0;
                // Pipeline all 15 chunks (60 KiB) in one burst, yielding immediately after each
                // 5-chunk slice to `pump_until_idle` so incoming Action RPCs see sub-ms latency.
                while chunk_idx < CHUNKS_PER_FRAME && !stop.load(Ordering::Relaxed) {
                    let slice_end = (chunk_idx + 5).min(CHUNKS_PER_FRAME);
                    port.pump_burst(|link| -> Result<bool, ()> {
                        if mcu.step_rpc(link) {
                            return Ok(true);
                        }
                        if chunk_idx >= slice_end {
                            return Ok(false);
                        }
                        Ok(mcu.next_burst_frame(link, &mut chunk_idx, fid, tx_ns))
                    })
                    .expect("socket pump_burst");
                    let _ = port.pump_until_idle(|_, frame| mcu.on_frame(frame));
                }
                mcu.frame_id += 1;
            } else {
                // Keep servicing trailing RPCs cleanly until host signals stop.
                std::thread::sleep(Duration::from_micros(200));
            }
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    McuSummary {
        frames_sent: mcu.frame_id,
        rpcs_done: mcu.rpcs_done,
        stats: port.stats(),
    }
}

fn run_mcu_stream(
    master: File,
    stop: &AtomicBool,
    counting: &AtomicBool,
    target_frames: u32,
    ready_flag: &AtomicBool,
) -> McuSummary {
    let mut port =
        StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 512>::new(PollPty::new(master), "burst-mcu");
    let mut mcu = BurstActionMcu::new();
    let started = Instant::now();
    let mut last_poll_ms = u32::MAX;

    while !stop.load(Ordering::Relaxed) {
        let now_ms = started.elapsed().as_millis() as u32;
        let _ = port.pump_until_idle(|_, frame| mcu.on_frame(frame));
        if now_ms != last_poll_ms || mcu.q_len > 0 || !mcu.ready() {
            last_poll_ms = now_ms;
            let _ = port.poll_and_write(now_ms, |link, now| mcu.poll(link, now));
        }
        while port.next_event().is_some() {}

        if mcu.ready() {
            ready_flag.store(true, Ordering::Release);
            let is_counting = counting.load(Ordering::Acquire);
            if !is_counting {
                let tx_ns = started.elapsed().as_nanos() as u64;
                let mut c = 0;
                let _ = port.pump_burst(|link| -> Result<bool, ()> {
                    if mcu.step_rpc(link) {
                        return Ok(true);
                    }
                    if c == 0 {
                        let hdr =
                            encode_chunk_hdr(WARMUP_FRAME_ID, 0, mcu.mode, mcu.cal_count, tx_ns);
                        fill_chunk_body(WARMUP_FRAME_ID, 0, &mut mcu.body);
                        mcu.topics
                            .publish_parts(link, 0, 0, tx_ns, &[&hdr, &mcu.body])
                            .expect("warmup");
                        c = 1;
                        return Ok(true);
                    }
                    Ok(false)
                });
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            if mcu.frame_id < target_frames {
                let fid = mcu.frame_id;
                let tx_ns = started.elapsed().as_nanos() as u64;
                let mut chunk_idx = 0;
                while chunk_idx < CHUNKS_PER_FRAME && !stop.load(Ordering::Relaxed) {
                    let slice_end = (chunk_idx + 5).min(CHUNKS_PER_FRAME);
                    port.pump_burst(|link| -> Result<bool, ()> {
                        if mcu.step_rpc(link) {
                            return Ok(true);
                        }
                        if chunk_idx >= slice_end {
                            return Ok(false);
                        }
                        Ok(mcu.next_burst_frame(link, &mut chunk_idx, fid, tx_ns))
                    })
                    .expect("stream pump_burst");
                    let _ = port.pump_until_idle(|_, frame| mcu.on_frame(frame));
                }
                mcu.frame_id += 1;
            } else {
                std::thread::sleep(Duration::from_micros(200));
            }
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    McuSummary {
        frames_sent: mcu.frame_id,
        rpcs_done: mcu.rpcs_done,
        stats: port.stats(),
    }
}

fn invoke_rpc(host: &Orion, name: &str, args: &[u8], expected_msg: &str) -> (u32, Duration) {
    let t0 = Instant::now();
    let mut handle = host
        .run(&ActionCall {
            name,
            target: ClientTarget::Resource("burst-mcu".parse().expect("resource")),
            args,
            deadline_ms: 10_000,
            detached: false,
        })
        .expect("run action");
    let mut saw_progress = false;
    let deadline = t0 + Duration::from_secs(10);
    let finished = loop {
        assert!(Instant::now() < deadline, "timed out waiting for {name}");
        match handle.wait(Duration::from_secs(1)).expect("action wait") {
            Some(Update::Doing(doing)) => {
                if doing.percent == 50 && doing.message == expected_msg {
                    saw_progress = true;
                }
            }
            Some(Update::Finished(done)) => break done,
            None => {}
        }
    };
    let elapsed = t0.elapsed();
    assert!(
        saw_progress,
        "expected Update::Doing({expected_msg}) for {name}"
    );
    assert_eq!(finished.outcome, ClientOutcome::Succeeded);
    assert_eq!(finished.output.len(), 4);
    (u32_le(&finished.output, 0), elapsed)
}

struct ScenarioStats {
    burst_elapsed: Duration,
    frames_rx: u32,
    rpc_latencies_us: Vec<u64>,
    mcu: McuSummary,
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) * pct) / 100;
    sorted[idx]
}

fn run_concurrent_scenario(
    name: &str,
    use_stream: bool,
    target_frames: u32,
    rpc_calls: u32,
) -> ScenarioStats {
    let scratch = dir(name);
    let (board, transport) = if use_stream {
        let (master, slave) = pty();
        let board = Board::start_with(
            scratch.path(),
            Options {
                links: vec![slave],
                ..Options::default()
            },
        );
        (board, Transport::Pty(master))
    } else {
        let board = Board::start_with(scratch.path(), Options::default());
        let addr = board.network();
        (board, Transport::Tcp(addr))
    };

    let sock_path = board.socket().to_owned();
    let sub_client = Orion::connect(&Address::Local(sock_path.clone()), "burst-sub").expect("sub");
    let mut sub = sub_client.subscribe("burst.chunks").expect("subscribe");

    let stop = Arc::new(AtomicBool::new(false));
    let counting = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(AtomicBool::new(false));

    let mcu_stop = stop.clone();
    let mcu_counting = counting.clone();
    let mcu_ready = ready.clone();
    let mcu_thread = std::thread::spawn(move || match transport {
        Transport::Tcp(addr) => {
            run_mcu_socket(addr, &mcu_stop, &mcu_counting, target_frames, &mcu_ready)
        }
        Transport::Pty(master) => {
            run_mcu_stream(master, &mcu_stop, &mcu_counting, target_frames, &mcu_ready)
        }
    });

    // Wait until MCU sees both topic demand and both registered actions.
    until("MCU ready with topic demand and registered actions", || {
        ready.load(Ordering::Acquire).then_some(())
    });

    // Drain at least one warmup chunk so the broker path is primed before starting timed bursts.
    until("initial warmup chunk", || {
        let _ = sub.wait(Duration::from_millis(50));
        loop {
            match sub.next() {
                Next::Sample(s) if s.payload.len() == CHUNK_LEN => {
                    if u32_le(s.payload, 0) == WARMUP_FRAME_ID {
                        return Some(());
                    }
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => return None,
            }
        }
    });

    // Prime action routing with one initial `set_mode(1)` before timed burst starts.
    let (init_mode, _) = invoke_rpc(&sub_client, "set_mode", &1_u32.to_le_bytes(), "applying");
    assert_eq!(init_mode, 1);

    let frames_rx_atomic = Arc::new(AtomicU32::new(0));
    let max_mode_seen = Arc::new(AtomicU32::new(0));
    let max_cal_seen = Arc::new(AtomicU32::new(0));

    // Spawn a dedicated RPC client thread that fires alternating `set_mode` and `trigger_cal`
    // Action RPCs concurrently while this thread drains continuous 60 KiB bursts!
    let rpc_ready = Arc::new(AtomicBool::new(false));
    let rpc_ready_bg = rpc_ready.clone();
    let rpc_go = counting.clone();
    let rpc_sock = sock_path;
    let rpc_thread = std::thread::spawn(move || {
        let rpc_client = Orion::connect(&Address::Local(rpc_sock), "burst-rpc").expect("rpc");
        rpc_ready_bg.store(true, Ordering::Release);
        while !rpc_go.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_micros(100));
        }
        let mut rpc_latencies_us = Vec::with_capacity(rpc_calls as usize);
        let mut expected_mode = 1_u32;
        let mut expected_cal = 0_u32;
        for i in 0..rpc_calls {
            if i % 2 == 0 {
                expected_mode += 1;
                let (got, lat) = invoke_rpc(
                    &rpc_client,
                    "set_mode",
                    &expected_mode.to_le_bytes(),
                    "applying",
                );
                assert_eq!(got, expected_mode);
                rpc_latencies_us.push(lat.as_micros() as u64);
            } else {
                expected_cal += 1;
                let (got, lat) = invoke_rpc(&rpc_client, "trigger_cal", &[], "calibrating");
                assert_eq!(got, expected_cal);
                rpc_latencies_us.push(lat.as_micros() as u64);
            }
        }
        drop(rpc_client);
        rpc_latencies_us
    });

    until("RPC client connected", || {
        rpc_ready.load(Ordering::Acquire).then_some(())
    });

    let burst_start = Instant::now();
    counting.store(true, Ordering::Release);

    let mut expected_fid = 0_u32;
    let mut expected_cidx = 0_u32;
    let mut expected_body = [0_u8; CHUNK_BODY_LEN];
    let deadline = Instant::now() + Duration::from_secs(30);

    while expected_fid < target_frames {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for frame {expected_fid}/{target_frames} chunk {expected_cidx}"
        );
        let _ = sub.wait(Duration::from_millis(50));
        loop {
            match sub.next() {
                Next::Sample(sample) => {
                    assert_eq!(sample.payload.len(), CHUNK_LEN);
                    let fid = u32_le(sample.payload, 0);
                    if fid == WARMUP_FRAME_ID {
                        continue;
                    }
                    let cidx = u32_le(sample.payload, 4);
                    let mode = u32_le(sample.payload, 8);
                    let cal = u32_le(sample.payload, 12);
                    assert_eq!(&sample.payload[24..28], b"ACTB", "chunk magic");
                    assert_eq!(
                        (fid, cidx),
                        (expected_fid, expected_cidx),
                        "out-of-order or dropped chunk"
                    );
                    fill_chunk_body(fid, cidx, &mut expected_body);
                    assert_eq!(
                        &sample.payload[CHUNK_HDR_LEN..],
                        &expected_body[..],
                        "corrupt chunk body at fid={fid} cidx={cidx}"
                    );
                    max_mode_seen.fetch_max(mode, Ordering::Relaxed);
                    max_cal_seen.fetch_max(cal, Ordering::Relaxed);
                    expected_cidx += 1;
                    if expected_cidx as usize == CHUNKS_PER_FRAME {
                        expected_cidx = 0;
                        expected_fid += 1;
                        frames_rx_atomic.store(expected_fid, Ordering::Release);
                        if expected_fid >= target_frames {
                            break;
                        }
                    }
                }
                Next::Skipped(n) => panic!("subscriber skipped {n} burst chunks"),
                Next::Empty => break,
            }
        }
    }
    let burst_elapsed = burst_start.elapsed();
    let rpc_latencies_us = rpc_thread.join().expect("rpc thread");
    stop.store(true, Ordering::Relaxed);
    let mcu = mcu_thread.join().expect("mcu thread");

    assert_eq!(frames_rx_atomic.load(Ordering::Acquire), target_frames);
    assert_eq!(mcu.frames_sent, target_frames);
    assert_eq!(mcu.rpcs_done, rpc_calls + 1);
    assert!(
        max_mode_seen.load(Ordering::Relaxed) >= 2,
        "chunk headers must reflect live set_mode RPC updates mid-burst"
    );
    assert!(
        max_cal_seen.load(Ordering::Relaxed) >= 1,
        "chunk headers must reflect live trigger_cal RPC updates mid-burst"
    );
    assert_eq!(mcu.stats.rx_errors, 0, "zero RX errors");
    assert_eq!(mcu.stats.tx_errors, 0, "zero TX errors");
    assert_eq!(mcu.stats.busy_drops, 0, "zero busy drops");

    drop(sub_client);
    drop(board);

    ScenarioStats {
        burst_elapsed,
        frames_rx: target_frames,
        rpc_latencies_us,
        mcu,
    }
}

#[test]
fn socket_port_concurrent_action_rpc_during_60k_bursts() {
    let stats = run_concurrent_scenario("act-burst-tcp", false, 40, 12);
    assert_eq!(stats.frames_rx, 40);
    assert_eq!(stats.rpc_latencies_us.len(), 12);
}

#[test]
fn stream_port_concurrent_action_rpc_during_60k_bursts() {
    let stats = run_concurrent_scenario("act-burst-pty", true, 25, 10);
    assert_eq!(stats.frames_rx, 25);
    assert_eq!(stats.rpc_latencies_us.len(), 10);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_concurrent_action_rpc_latency_under_60k_bursts() {
    for (label, use_stream, frames, rpcs) in [
        ("SocketPort (orion+tcp)", false, 300_u32, 60_u32),
        ("StreamPort (PTY COBS) ", true, 150_u32, 40_u32),
    ] {
        let mut res = run_concurrent_scenario(
            if use_stream {
                "bench-act-pty"
            } else {
                "bench-act-tcp"
            },
            use_stream,
            frames,
            rpcs,
        );
        res.rpc_latencies_us.sort_unstable();
        let secs = res.burst_elapsed.as_secs_f64();
        let total_mib = (f64::from(res.frames_rx) * FRAME_PAYLOAD_BYTES as f64) / (1024.0 * 1024.0);
        let mib_s = total_mib / secs;
        let fps = f64::from(res.frames_rx) / secs;
        let p50 = percentile(&res.rpc_latencies_us, 50);
        let p95 = percentile(&res.rpc_latencies_us, 95);
        let p99 = percentile(&res.rpc_latencies_us, 99);
        let max = *res.rpc_latencies_us.last().unwrap_or(&0);
        eprintln!(
            "{label}: {frames}x60KiB ({total_mib:.2} MiB) in {secs:.3}s => {mib_s:.2} MiB/s ({fps:.1} fps) | {rpcs} concurrent RPCs: p50={p50}us p95={p95}us p99={p99}us max={max}us | port_err={} busy_drops={}",
            res.mcu.stats.rx_errors + res.mcu.stats.tx_errors,
            res.mcu.stats.busy_drops,
        );
    }
}
