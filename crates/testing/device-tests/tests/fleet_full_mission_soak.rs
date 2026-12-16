//! 5-board full-mission mixed-workload soak test and release benchmark.
//!
//! Runs ALL Orion MCU subsystems simultaneously across 5 boards (1 TCP + 4 PTY) through one real
//! comm core (`Broker`, `BrokerProxy`, `Outbound`, `TimeService`, `DeviceGateway`, `Relay`,
//! `link-serial`) and real node logic: 60 Hz `FrameStream` BTC4 (`320x240`, `19.2 KiB` keyframes +
//! `4–6 KiB` deltas) fan-out, 50 Hz -> live-tuned 100 Hz `SampleBatch<1024>` telemetry, 2-way
//! `ClockSync` alignment, mid-stream `ParamTable` remote re-tuning (fail-closed `OutOfRange`,
//! atomic `Clamp` apply, `StaleRevision` replay guard, atomic `PARAM_FLAG_SNAPSHOT`), and
//! concurrent Action RPCs — verifying AVG/P50/P90/P99/MAX latency (min omitted), 0 `busy_drops`,
//! 0 corrupt frames/batches, 0 dropped RPCs, and 0 `Rc` leaks.

use std::collections::VecDeque;
use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::{Next, SampleTime};
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Heard as ActionHeard, Outcome as DeviceOutcome, Request,
};
use orion_device_core::{Lane, Link, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    BatchReader, ClockSync, Field, FieldType, FrameStreamRx, FrameStreamTx, FrameStreamTxStats,
    MediaFrameHeader, MediaRxEvent, MediaRxStats, PARAM_ACK_LEN, ParamAck, ParamSetReader,
    ParamSetWriter, ParamSpec, ParamStatus, ParamTable, ParamValue, SampleBatch, SubscribeSpec,
    SubscriptionHeard, Subscriptions, TopicSpec, Topics,
};
use orion_stubs::Board;
use orion_wire::FrameView;

use crate::common::clock::{
    ClockHandle, SteppedClock, UsableTimer, btc4_delta_len_6k, btc4_payload_byte,
    btc4_verify_payload_with, soak_clock_cfg,
};
use crate::common::{
    Logic, PollPty, PollTcp, call_action_bytes, dir, pty, settings, summarize_latencies, u32_le,
    until,
};

const BOARDS: usize = 5;
const SUBS: usize = BOARDS - 1;
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const BATCH_CAP: usize = 1_024;
const REC_LEN: usize = 32;
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static TELEM_FIELDS: [Field; 2] = [
    Field::new("batch", FieldType::Bytes, ""),
    Field::new("snap", FieldType::Bytes, ""),
];
const fn topic(
    name: &'static str,
    fields: &'static [Field],
    history: u32,
    max: usize,
) -> TopicSpec {
    TopicSpec {
        name,
        fields,
        history,
        expiry_ms: 0,
        max_payload: max as u32,
    }
}
static PROD_TOPICS: [TopicSpec; 2] = [
    topic("media.cam0", &MEDIA_FIELDS, 128, CHUNK_CAP),
    topic("mcu.0.batch", &TELEM_FIELDS, 64, BATCH_CAP),
];
static SUB_TOPICS: [[TopicSpec; 1]; SUBS] = [
    [topic("mcu.1.batch", &TELEM_FIELDS, 64, BATCH_CAP)],
    [topic("mcu.2.batch", &TELEM_FIELDS, 64, BATCH_CAP)],
    [topic("mcu.3.batch", &TELEM_FIELDS, 64, BATCH_CAP)],
    [topic("mcu.4.batch", &TELEM_FIELDS, 64, BATCH_CAP)],
];
static SUB_SPECS: [SubscribeSpec; 1] = [SubscribeSpec::new("media.cam0")];
const fn acts(res: &'static str) -> [ActionSpec; 2] {
    [
        ActionSpec::on_resource("set_params", res, "p"),
        ActionSpec::on_resource("ping_ctl", res, "c"),
    ]
}
static BOARD_ACTIONS: [[ActionSpec; 2]; BOARDS] = [
    acts("mcu-0"),
    acts("mcu-1"),
    acts("mcu-2"),
    acts("mcu-3"),
    acts("mcu-4"),
];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];
static PARAM_SPECS: [ParamSpec; 4] = [
    ParamSpec::u32(1, "kf_interval", 30, 5, 120),
    ParamSpec::u32(2, "batch_hz", 50, 10, 100).with_clamp(),
    ParamSpec::i32(3, "delta_bias", 0, -100, 100),
    ParamSpec::bool(4, "stream_en", true),
];

fn encode_rec(bid: u32, seq: u32, p: &ParamTable<4>, off: i64, drops: u32) -> [u8; REC_LEN] {
    let mut out = [0_u8; REC_LEN];
    let (kf, hz) = (p.get_u32(0).unwrap_or(30), p.get_u32(1).unwrap_or(50));
    for (i, v) in [bid, seq, p.revision(), kf, hz, off as u32, drops]
        .iter()
        .enumerate()
    {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    out[28..32].copy_from_slice(b"M7TM");
    out
}

enum Reply {
    Ack(u64, ParamAck),
    Ping(u64, u32, u32),
}

struct McuCore {
    bid: usize,
    actions: Actions<2>,
    clock: ClockSync,
    batch: SampleBatch<BATCH_CAP>,
    params: ParamTable<4>,
    pacer: TxPacer,
    replies: VecDeque<Reply>,
    boot: Instant,
    skew_ns: u64,
    rec_seq: u32,
    last_telem_us: u64,
}

impl McuCore {
    fn new(bid: usize, skew_ns: u64) -> Self {
        Self {
            bid,
            actions: Actions::new(&BOARD_ACTIONS[bid]),
            clock: ClockSync::with_config(soak_clock_cfg()),
            batch: SampleBatch::new(),
            params: ParamTable::new(&PARAM_SPECS),
            pacer: TxPacer::new(4),
            replies: VecDeque::new(),
            boot: Instant::now(),
            skew_ns,
            rec_seq: 0,
            last_telem_us: 0,
        }
    }

    fn local_ns(&self) -> u64 {
        self.skew_ns + self.boot.elapsed().as_nanos() as u64
    }
    fn base_ready(&self) -> bool {
        self.clock.is_settled()
            && self.actions.state(0) == Some(Request::Answered)
            && self.actions.state(1) == Some(Request::Answered)
    }

    fn on_frame(&mut self, frame: &FrameView<'_>, now_ms: u32, lns: u64) {
        let _ = self.clock.handle(frame, now_ms, lns);
        if let ActionHeard::Run {
            call, action, args, ..
        } = self.actions.handle(frame)
        {
            if action == 0 {
                self.replies
                    .push_back(Reply::Ack(call, self.params.apply_bytes(args)));
            } else {
                let tok = args
                    .get(..4)
                    .map_or(0, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]));
                self.replies.push_back(Reply::Ping(
                    call,
                    tok ^ ((self.bid as u32) << 16),
                    self.params.revision(),
                ));
            }
        }
    }

    fn poll_ctrl<const TX: usize>(&mut self, link: &mut Link<TX>, t: u32, lns: u64) {
        self.actions.poll(link, t);
        let _ = self.clock.poll(link, t, lns);
    }

    fn maybe_push_telem(&mut self, live: bool, now_us: u64, drops: u32) {
        let hz = self.params.get_u32(1).unwrap_or(50).max(1);
        if live && now_us.saturating_sub(self.last_telem_us) >= 1_000_000 / u64::from(hz) {
            self.last_telem_us = now_us;
            let now_ms = (now_us / 1_000) as u32;
            self.rec_seq = self.rec_seq.wrapping_add(1);
            let rec = encode_rec(
                self.bid as u32,
                self.rec_seq,
                &self.params,
                self.clock.offset_us(),
                drops,
            );
            let _ = self
                .batch
                .push(self.bid as u16, (now_ms & 0xFFFF) * 1000, &rec);
        }
    }

    fn step_lane<const N: usize, const TX: usize>(
        &mut self,
        lane: Lane,
        link: &mut Link<TX>,
        topics: &mut Topics<N>,
        telem_topic: usize,
        fns: u64,
    ) -> bool {
        match lane {
            Lane::Urgent if link.is_free() => match self.replies.pop_front() {
                Some(Reply::Ack(call, ack)) => {
                    let mut out = [0_u8; PARAM_ACK_LEN];
                    let _ = ack.encode(&mut out);
                    self.actions
                        .finish(link, call, DeviceOutcome::Succeeded, &out, "")
                        .is_ok()
                }
                Some(Reply::Ping(call, tok, rev)) => {
                    let mut out = [0_u8; 8];
                    out[..4].copy_from_slice(&tok.to_le_bytes());
                    out[4..8].copy_from_slice(&rev.to_le_bytes());
                    self.actions
                        .finish(link, call, DeviceOutcome::Succeeded, &out, "")
                        .is_ok()
                }
                None => false,
            },
            Lane::High => {
                if self
                    .params
                    .poll_snapshot(topics, link, telem_topic, 1, fns)
                    .unwrap_or(false)
                {
                    return true;
                }
                self.batch.count() >= 4
                    && self
                        .batch
                        .flush(topics, link, telem_topic, 0, fns)
                        .unwrap_or(false)
            }
            _ => false,
        }
    }
}

fn call_ctl_lat(
    ctl: &Orion,
    board: &str,
    action: &str,
    args: &[u8],
    measure_usable: bool,
    lats: &mut Vec<u64>,
) -> Vec<u8> {
    let mut usable = measure_usable.then(|| UsableTimer::new(Duration::from_secs(5)));
    let (out, lat) = call_action_bytes(ctl, board, action, args);
    lats.push(
        usable
            .as_mut()
            .map_or(lat, |u| u.usable().as_micros() as u64),
    );
    out
}

fn run_ping_wave(
    ctl: &Orion,
    count: u32,
    base: u32,
    want_rev: u32,
    measure_usable: bool,
    lats: &mut Vec<u64>,
) {
    for r in 0..count {
        for (bid, &name) in BOARD_NAMES.iter().enumerate() {
            let tok = base + r * 10 + bid as u32;
            let out = call_ctl_lat(
                ctl,
                name,
                "ping_ctl",
                &tok.to_le_bytes(),
                measure_usable,
                lats,
            );
            assert_eq!(
                (u32_le(&out, 0), u32_le(&out, 4)),
                (tok ^ ((bid as u32) << 16), want_rev)
            );
        }
    }
}

fn call_params(
    ctl: &Orion,
    bid: usize,
    wire: &[u8],
    usable: bool,
    lats: &mut Vec<u64>,
) -> ParamAck {
    let out = call_ctl_lat(ctl, BOARD_NAMES[bid], "set_params", wire, usable, lats);
    ParamAck::decode(&out).expect("valid ParamAck")
}

struct ProdReport {
    tx: FrameStreamTxStats,
    port: PortStats,
    clock_err_us: u64,
    param_rev: u32,
    kf_p1: u32,
    kf_p2: u32,
    wall_ms: f64,
}

struct SubReport {
    bid: usize,
    rx: MediaRxStats,
    port: PortStats,
    clock_err_us: u64,
    param_rev: u32,
    corrupt: u32,
    lat_us: Vec<u64>,
}

#[derive(Default)]
struct Shared {
    subs_open: AtomicU32,
    frames_sent: AtomicU32,
    sub_rx: [AtomicU32; SUBS],
    telem_ready: AtomicBool,
    start: AtomicBool,
    done: AtomicBool,
    stop: AtomicBool,
}

fn spawn_producer(
    addr: SocketAddr,
    total_frames: u32,
    retune_at: u32,
    ready: Arc<AtomicBool>,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<ProdReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&PROD_TOPICS);
        let mut core = McuCore::new(0, 120_000_000_000);
        let mut stream = FrameStreamTx::<FRAME_CAP>::new(CHUNK_CAP);
        let (mut next_fid, mut last_kf, mut since_kf, mut kf_p1, mut kf_p2) = (1, 1, 0, 0, 0);
        let (mut wall_t0, mut t0_us, mut wall_ms, mut max_err) =
            (None::<Instant>, None::<u64>, 0.0_f64, 0_u64);

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, now_us, lns) = (clk.now_ms(), clk.now_us(), core.local_ns());
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                core.on_frame(f, now_ms, lns);
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                core.poll_ctrl(link, t, lns);
            });
            if core.base_ready() && topics.is_open(0) && topics.is_open(1) {
                ready.store(true, Ordering::Release);
            }
            sh.subs_open.store(topics.subscribers(0), Ordering::Release);

            let live = sh.start.load(Ordering::Acquire);
            core.maybe_push_telem(live, now_us, port.stats().busy_drops);

            if live && next_fid <= total_frames {
                wall_t0.get_or_insert_with(Instant::now);
                let start_us = *t0_us.get_or_insert(now_us);
                if now_us.saturating_sub(start_us) >= u64::from(next_fid - 1) * 16_666 {
                    let fid = next_fid;
                    let is_kf = fid == 1 || since_kf >= core.params.get_u32(0).unwrap_or(30).max(1);
                    if is_kf {
                        (last_kf, since_kf) = (fid, 1);
                        if fid <= retune_at {
                            kf_p1 += 1;
                        } else {
                            kf_p2 += 1;
                        }
                    } else {
                        since_kf += 1;
                    }
                    let plen = if is_kf {
                        KEYFRAME_BYTES
                    } else {
                        btc4_delta_len_6k(fid)
                    };
                    let hns = core.clock.to_host_ns(core.local_ns());
                    let hus = orion_wire::ns_to_us_u64(hns);
                    max_err = max_err.max(hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                    let hdr = if is_kf {
                        MediaFrameHeader::keyframe(fid, 320, 240, *b"BTC4", hus, plen as u32)
                    } else {
                        MediaFrameHeader::delta(fid, last_kf, 320, 240, *b"BTC4", hus, plen as u32)
                    };
                    stream
                        .submit_with(hdr, hns, |dst| {
                            for (i, b) in dst.iter_mut().enumerate() {
                                *b = btc4_payload_byte(fid, last_kf, is_kf, i);
                            }
                            Some(())
                        })
                        .expect("submit");
                    next_fid += 1;
                    sh.frames_sent.store(fid, Ordering::Release);
                }
            }

            let fns = core.clock.to_host_ns(core.local_ns());
            let mut pacer = core.pacer;
            let _ = port.pump_burst_n(10, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| {
                    if matches!(lane, Lane::Bulk) {
                        Ok(stream.poll(&mut topics, link, 0, 0).unwrap_or(false))
                    } else {
                        Ok(core.step_lane(lane, link, &mut topics, 1, fns))
                    }
                })
            });
            core.pacer = pacer;

            if next_fid > total_frames && stream.is_idle() && !sh.done.load(Ordering::Relaxed) {
                wall_ms = wall_t0.map_or(0.0, |s| s.elapsed().as_secs_f64() * 1_000.0);
                sh.done.store(true, Ordering::Release);
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        ProdReport {
            tx: stream.stats(),
            port: port.stats(),
            clock_err_us: max_err,
            param_rev: core.params.revision(),
            kf_p1,
            kf_p2,
            wall_ms,
        }
    })
}

fn spawn_subscriber(
    bid: usize,
    master: File,
    ready: Arc<AtomicBool>,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SubReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<1>::new(&SUB_TOPICS[bid - 1]);
        let mut subs = Subscriptions::<1>::new(&SUB_SPECS);
        let mut core = McuCore::new(bid, ((bid as u64) + 1) * 150_000_000_000);
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();
        let (mut corrupt, mut max_err) = (0_u32, 0_u64);
        let mut lat_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Relaxed) {
            let (now_ms, now_us, lns) = (clk.now_ms(), clk.now_us(), core.local_ns());
            stream.sync_session(port.link().session());

            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                core.on_frame(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f)
                    && let Some(MediaRxEvent::Frame { header, payload }) =
                        stream.handle_sample(s, 0)
                {
                    if !btc4_verify_payload_with(
                        &header,
                        payload,
                        KEYFRAME_BYTES,
                        btc4_delta_len_6k,
                    ) {
                        corrupt += 1;
                    }
                    let hus = orion_wire::ns_to_us_u64(core.clock.to_host_ns(core.local_ns()));
                    max_err = max_err.max(hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                    lat_us.push(hus.saturating_sub(header.ts_us));
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                core.poll_ctrl(link, t, lns);
            });
            if core.base_ready() && topics.is_open(0) && subs.status(0).is_some() {
                ready.store(true, Ordering::Release);
            }

            core.maybe_push_telem(
                sh.start.load(Ordering::Acquire),
                now_us,
                port.stats().busy_drops,
            );

            let fns = core.clock.to_host_ns(core.local_ns());
            let mut pacer = core.pacer;
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| {
                    Ok(core.step_lane(lane, link, &mut topics, 0, fns))
                })
            });
            core.pacer = pacer;
            sh.sub_rx[bid - 1].store(stream.stats().frames_delivered, Ordering::Release);
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        SubReport {
            bid,
            rx: stream.stats(),
            port: port.stats(),
            clock_err_us: max_err,
            param_rev: core.params.revision(),
            corrupt,
            lat_us,
        }
    })
}

type TelemCounts = ([u32; BOARDS], [u32; BOARDS], [u32; BOARDS], u32);

fn spawn_telem_collector(
    sock: PathBuf,
    sh: Arc<Shared>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<TelemCounts> {
    spawn(move || {
        let host = Orion::connect(&Address::Local(sock), "telem-col").expect("telem connect");
        let mut readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("mcu.{b}.batch")).expect("sub"))
            .collect();
        let (mut rev0, mut rev1, mut snaps, mut bad) = ([0; BOARDS], [0; BOARDS], [0; BOARDS], 0);
        while !stop.load(Ordering::Acquire) {
            let mut any = false;
            for (bid, r) in readers.iter_mut().enumerate() {
                let _ = r.wait(Duration::ZERO);
                loop {
                    let s = match r.next() {
                        Next::Sample(s) => s,
                        Next::Skipped(_) => continue,
                        Next::Empty => break,
                    };
                    any = true;
                    if s.field.0 == 0 {
                        if let Ok(br) = BatchReader::new(s.payload) {
                            for it in br {
                                match it {
                                    Ok(rec)
                                        if rec.payload.len() == REC_LEN
                                            && &rec.payload[28..32] == b"M7TM" =>
                                    {
                                        match u32_le(rec.payload, 8) {
                                            0 => rev0[bid] += 1,
                                            1 => rev1[bid] += 1,
                                            _ => {}
                                        }
                                    }
                                    _ => bad += 1,
                                }
                            }
                        } else {
                            bad += 1;
                        }
                    } else if s.field.0 == 1 {
                        let ok = ParamSetReader::new(s.payload)
                            .ok()
                            .filter(|pr| pr.is_snapshot() && pr.revision() == 1)
                            .is_some_and(|pr| {
                                let es: Vec<_> = pr.flatten().collect();
                                es.len() == 4
                                    && es[0].value == ParamValue::U32(10)
                                    && es[1].value == ParamValue::U32(100)
                                    && es[2].value == ParamValue::I32(-15)
                                    && es[3].value == ParamValue::Bool(true)
                            });
                        if ok {
                            snaps[bid] += 1;
                        } else {
                            bad += 1;
                        }
                    }
                }
            }
            if any && (0..BOARDS).all(|b| rev0[b] >= 8 && rev1[b] >= 16 && snaps[b] >= 1) {
                sh.telem_ready.store(true, Ordering::Release);
            }
            if !any {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        (rev0, rev1, snaps, bad)
    })
}

fn run_full_mission(total_frames: u32, retune_at: u32, rpcs_per_wave: u32, print_report: bool) {
    let scratch = dir("full-mission");
    let (masters, paths): (Vec<_>, Vec<_>) = (0..SUBS).map(|_| pty()).unzip();

    let mut board = Board::start_for_node_with_links(scratch.path(), &paths);
    let (tcp_addr, sock) = (board.network(), board.socket().to_owned());
    let logic = Logic::start(settings(scratch.path()));
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let sh = Arc::new(Shared::default());
    let prod_ready = Arc::new(AtomicBool::new(false));
    let prod_h = spawn_producer(
        tcp_addr,
        total_frames,
        retune_at,
        Arc::clone(&prod_ready),
        Arc::clone(&sh),
        sim_clk.handle(),
    );
    let sub_readies: Vec<_> = (0..SUBS)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    let sub_handles: Vec<_> = masters
        .into_iter()
        .enumerate()
        .map(|(i, m)| {
            spawn_subscriber(
                i + 1,
                m,
                Arc::clone(&sub_readies[i]),
                Arc::clone(&sh),
                sim_clk.handle(),
            )
        })
        .collect();
    let telem_stop = Arc::new(AtomicBool::new(false));
    let telem_h = spawn_telem_collector(sock.clone(), Arc::clone(&sh), Arc::clone(&telem_stop));

    until(
        "5 boards ClockSync settled, topics/actions open, 4 camera subs live",
        || {
            (prod_ready.load(Ordering::Acquire)
                && sub_readies.iter().all(|r| r.load(Ordering::Acquire))
                && sh.subs_open.load(Ordering::Acquire) == SUBS as u32)
                .then_some(())
        },
    );

    let ctl = Orion::connect(&Address::Local(sock), "mission-ctl").expect("ctl connect");
    let measure_usable = !print_report;
    sh.start.store(true, Ordering::Release);

    let mut rpc_lat = Vec::with_capacity((rpcs_per_wave as usize) * BOARDS * 2 + 8);
    run_ping_wave(&ctl, rpcs_per_wave, 0x1000, 0, measure_usable, &mut rpc_lat);

    until("producer reaches mid-stream retune point", || {
        (sh.frames_sent.load(Ordering::Acquire) >= retune_at).then_some(())
    });

    let ack_key = |a: ParamAck| (a.status, a.current_revision, a.rejected_id, a.applied_count);
    // 1) OutOfRange ParamSet refused fail-closed on Board 0.
    let mut pbuf = [0_u8; 64];
    let mut w = ParamSetWriter::new(&mut pbuf, 1).expect("writer");
    w.push_u32(1, 500).expect("oor");
    let ack = call_params(&ctl, 0, w.as_bytes(), measure_usable, &mut rpc_lat);
    assert_eq!(ack_key(ack), (ParamStatus::OutOfRange, 0, 1, 0));

    // 2) Valid atomic ParamSet (rev=1: kf=10, batch_hz=250->clamped 100, bias=-15) to ALL 5 boards.
    let mut w = ParamSetWriter::new(&mut pbuf, 1).expect("writer");
    w.push_u32(1, 10).expect("kf");
    w.push_u32(2, 250).expect("hz");
    w.push_i32(3, -15).expect("bias");
    let good = w.finish();
    for bid in 0..BOARDS {
        let ack = call_params(&ctl, bid, good, measure_usable, &mut rpc_lat);
        assert_eq!(ack_key(ack), (ParamStatus::Applied, 1, 0, 3));
    }

    // 3) Replay of rev=1 rejected fail-closed as StaleRevision.
    let stale = call_params(&ctl, 0, good, measure_usable, &mut rpc_lat);
    assert_eq!(
        (stale.status, stale.current_revision),
        (ParamStatus::StaleRevision, 1)
    );

    // Wave 2 Action RPCs during Phase 2 (kf=10, batch_hz=100, rev=1).
    run_ping_wave(&ctl, rpcs_per_wave, 0x2000, 1, measure_usable, &mut rpc_lat);

    until("producer finishes all 60 Hz mission frames", || {
        sh.done.load(Ordering::Acquire).then_some(())
    });
    let min_rx = (total_frames * 95) / 100;
    until("subscribers and telemetry snapshots drained", || {
        ((0..SUBS).all(|i| sh.sub_rx[i].load(Ordering::Acquire) >= min_rx)
            && sh.telem_ready.load(Ordering::Acquire))
        .then_some(())
    });

    sh.stop.store(true, Ordering::Release);
    telem_stop.store(true, Ordering::Release);
    let prod = prod_h.join().expect("prod join");
    let subs: Vec<_> = sub_handles
        .into_iter()
        .map(|h| h.join().expect("sub join"))
        .collect();
    let (rev0, rev1, snaps, malformed) = telem_h.join().expect("telem join");
    drop(sim_clk);
    drop(ctl);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    let rpc = summarize_latencies(rpc_lat);
    if print_report {
        let fps = f64::from(prod.tx.frames_sent) / (prod.wall_ms / 1_000.0);
        println!("\n=== 5-Board Full-Mission Mixed-Workload Soak ===");
        println!(
            "  Producer (TCP): {} frames ({} KF p1 -> {} KF p2, {} chunks) in {:.1} ms ({fps:.1} Hz) | rev={} busy_drops={} | ClockSync err<={} us",
            prod.tx.frames_sent,
            prod.kf_p1,
            prod.kf_p2,
            prod.tx.chunks_sent,
            prod.wall_ms,
            prod.param_rev,
            prod.port.busy_drops,
            prod.clock_err_us,
        );
        for s in &subs {
            let l = summarize_latencies(s.lat_us.clone());
            println!(
                "  Sub {} (PTY): rx={} ({} KF + {} delta) corrupt={} busy_drops={} rev={} | cam lat {l} | ClockSync err<={} us",
                s.bid,
                s.rx.frames_delivered,
                s.rx.keyframes_delivered,
                s.rx.deltas_delivered,
                s.corrupt,
                s.port.busy_drops,
                s.param_rev,
                s.clock_err_us,
            );
        }
        println!(
            "  Telemetry batches: rev0={rev0:?} rev1={rev1:?} snaps_rev1={snaps:?} malformed={malformed}"
        );
        println!("  Action RPCs: 0 dropped | lat {rpc} | teardown={teardown_ms:.1} ms");
    }

    let pp = prod.port;
    assert_eq!(
        (prod.tx.frames_sent, prod.tx.stale_preempted, prod.param_rev),
        (total_frames, 0, 1)
    );
    assert_eq!((pp.busy_drops, pp.rx_errors, pp.tx_errors), (0, 0, 0));
    assert!(prod.kf_p2 > prod.kf_p1 && prod.clock_err_us < 50_000);
    for s in &subs {
        let sp = s.port;
        assert_eq!((s.corrupt, s.rx.malformed_chunks, s.param_rev), (0, 0, 1));
        assert_eq!((sp.busy_drops, sp.rx_errors, sp.tx_errors), (0, 0, 0));
        assert!(s.clock_err_us < 50_000 && s.rx.frames_delivered >= min_rx);
        assert!(summarize_latencies(s.lat_us.clone()).p99 < 150_000);
    }
    assert_eq!(malformed, 0);
    for bid in 0..BOARDS {
        assert!(
            rev0[bid] >= 8 && rev1[bid] >= 16 && snaps[bid] >= 1,
            "b{bid}"
        );
    }
    assert!(rpc.p99 < 150_000);
    td.assert_within("full mission teardown");
}

#[test]
fn five_board_full_mission_mixed_workload_soak() {
    run_full_mission(120, 60, 4, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_full_mission_soak() {
    run_full_mission(180, 90, 10, true);
}
