//! Realistic 900 KiB/s USB-FS wire-budget 5-board soak test and release benchmark.
//!
//! Enforces a 900 KiB/s token-bucket byte-rate limiter (matching real 12 Mbps ESP32 USB-Serial-JTAG)
//! on 3 PTY subscribers and an overloaded 140 KiB/s budget on Sub 4 across real `Board`/`CommCore`
//! and `Logic` while running 60 Hz BTC4 `FrameStream`, 50 Hz `SampleBatch`, `ClockSync`, and
//! `HealthBeacon` (`HealthReporter` -> `PeerHealthMonitor<5>`). Verifies sustainable FPS,
//! AVG/P50/P90/P99/MAX latency (min omitted), clean `OTHERS_DEPEND` shedding, 0 runaway buffering,
//! 0 corrupt, 0 `busy_drops`, and 0 `Rc` leaks.

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use embedded_io::{ErrorType, Read as ERead, ReadReady, Write as EWrite};
use orion::topics::{Next, SampleTime};
use orion::{Address, Orion};
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    BatchReader, ClockConfig, ClockSync, Field, FieldType, FrameStreamRx, FrameStreamTx,
    FrameStreamTxStats, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_DEGRADED, HEALTH_FLAG_STREAMING,
    HealthBeacon, HealthReportConfig, HealthReporter, MediaFrameHeader, MediaRxEvent, MediaRxStats,
    PeerHealthConfig, PeerHealthMonitor, PeerHealthState, SampleBatch, SubscribeSpec,
    SubscriptionHeard, Subscriptions, TopicSpec, Topics, health_reset,
};
use orion_stubs::Board;

use crate::common::{
    IoErr, Logic, PollPty, PollTcp, dir, pty, settings, summarize_latencies, u32_le, until,
};

const BOARDS: usize = 5;
const SUBS: usize = BOARDS - 1;
const USBFS_RATE_BPS: u64 = 900 * 1024; // 900 KiB/s (~12 Mbps USB-FS effective wire budget)
const OVERLOAD_RATE_BPS: u64 = 140 * 1024; // 140 KiB/s (< 315 KiB/s 60 Hz stream -> triggers shedding)
const OVERLOAD_SUB_IDX: usize = 3; // Sub 4 (0-indexed among the 4 PTY subscribers)
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const BATCH_CAP: usize = 1_024;
const REC_LEN: usize = 24;
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static TELEM_FIELDS: [Field; 2] = [
    Field::new("batch", FieldType::Bytes, ""),
    Field::new("health", FieldType::Bytes, ""),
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
    topic("mcu.0.telem", &TELEM_FIELDS, 64, BATCH_CAP),
];
static SUB_TOPICS: [[TopicSpec; 1]; SUBS] = [
    [topic("mcu.1.telem", &TELEM_FIELDS, 64, BATCH_CAP)],
    [topic("mcu.2.telem", &TELEM_FIELDS, 64, BATCH_CAP)],
    [topic("mcu.3.telem", &TELEM_FIELDS, 64, BATCH_CAP)],
    [topic("mcu.4.telem", &TELEM_FIELDS, 64, BATCH_CAP)],
];
static SUB_SPECS: [SubscribeSpec; 1] = [SubscribeSpec::new("media.cam0")];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

struct TokenBucket {
    rate_bps: u64,
    burst: u64,
    tokens: u64,
    last: Instant,
    total_bytes: u64,
}

impl TokenBucket {
    fn new(rate_bps: u64, burst: u64) -> Self {
        Self {
            rate_bps,
            burst,
            tokens: burst,
            last: Instant::now(),
            total_bytes: 0,
        }
    }
    fn available(&mut self) -> usize {
        let elapsed_us = self.last.elapsed().as_micros() as u64;
        if elapsed_us > 0 {
            let add = (elapsed_us * self.rate_bps) / 1_000_000;
            if add > 0 {
                self.tokens = (self.tokens + add).min(self.burst);
                self.last = Instant::now();
            }
        }
        self.tokens as usize
    }
    fn consume(&mut self, n: usize) {
        self.tokens = self.tokens.saturating_sub(n as u64);
        self.total_bytes = self.total_bytes.wrapping_add(n as u64);
    }
}

/// Non-blocking PTY wrapper enforcing symmetric USB-FS byte-rate token buckets on RX and TX.
struct ThrottledPty {
    inner: PollPty,
    rx: TokenBucket,
    tx: TokenBucket,
    rx_counter: Arc<AtomicU64>,
}
impl ThrottledPty {
    fn new(master: File, rate_bps: u64, burst: u64, rx_counter: Arc<AtomicU64>) -> Self {
        Self {
            inner: PollPty::new(master),
            rx: TokenBucket::new(rate_bps, burst),
            tx: TokenBucket::new(rate_bps, burst),
            rx_counter,
        }
    }
}

impl ErrorType for ThrottledPty {
    type Error = IoErr;
}

impl ReadReady for ThrottledPty {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        if self.rx.available() == 0 {
            return Ok(false);
        }
        self.inner.read_ready()
    }
}

impl ERead for ThrottledPty {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        let cap = self.rx.available().min(buf.len()).max(1);
        let n = self.inner.read(&mut buf[..cap])?;
        self.rx.consume(n);
        self.rx_counter.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

impl EWrite for ThrottledPty {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        let mut avail = self.tx.available();
        while avail == 0 {
            std::thread::sleep(Duration::from_micros(100));
            avail = self.tx.available();
        }
        let cap = avail.min(buf.len());
        let n = self.inner.write(&buf[..cap])?;
        self.tx.consume(n);
        Ok(n)
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.inner.flush()
    }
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

fn make_beacon(
    now_ms: u32,
    free_ram_kb: u16,
    cpu_permille: u16,
    drops: u32,
    locked: bool,
    live: bool,
    degraded: bool,
) -> HealthBeacon {
    HealthBeacon {
        uptime_ms: now_ms,
        reset_reason: health_reset::POWER_ON,
        boot_count: 1,
        free_ram_kb,
        cpu_permille,
        temp_cdeg: 3_650,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if live { HEALTH_FLAG_STREAMING } else { 0 })
            | (if degraded { HEALTH_FLAG_DEGRADED } else { 0 }),
    }
}

fn delta_len(fid: u32) -> usize {
    4_096 + ((fid as usize % 3) * 512) // 4_096..=5_120 B (4-5 KiB)
}

fn payload_byte(fid: u32, kf_id: u32, is_kf: bool, off: usize) -> u8 {
    let seed = fid
        .wrapping_mul(31)
        .wrapping_add(kf_id.wrapping_mul(17))
        .wrapping_add(if is_kf { 0xA5 } else { 0x3C });
    (off as u8).wrapping_mul(13).wrapping_add(seed as u8)
}

fn verify_payload(h: &MediaFrameHeader, payload: &[u8]) -> bool {
    let want = if h.is_keyframe() {
        KEYFRAME_BYTES
    } else {
        delta_len(h.frame_id)
    };
    h.width == 320
        && h.height == 240
        && h.fourcc == *b"BTC4"
        && payload.len() == want
        && payload
            .iter()
            .enumerate()
            .all(|(i, &b)| b == payload_byte(h.frame_id, h.keyframe_id, h.is_keyframe(), i))
}

fn encode_rec(bid: u32, seq: u32, drops: u32, off_lo: u32) -> [u8; REC_LEN] {
    let mut out = [0_u8; REC_LEN];
    for (i, v) in [bid, seq, drops, off_lo, 0x5553_4246_u32]
        .iter()
        .enumerate()
    {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    out[20..24].copy_from_slice(b"USBF");
    out
}

struct Shared {
    subs_open: AtomicU32,
    start: AtomicBool,
    done: AtomicBool,
    stop: AtomicBool,
}

struct ProdReport {
    tx: FrameStreamTxStats,
    port: PortStats,
    beacons: u32,
    clock_err_us: u64,
    wall_ms: f64,
}

struct SubReport {
    bid: usize,
    rate_bps: u64,
    rx: MediaRxStats,
    port: PortStats,
    beacons: u32,
    rx_bytes: u64,
    clock_err_us: u64,
    corrupt: u32,
    lat_us: Vec<u64>,
}

fn spawn_producer(
    addr: SocketAddr,
    total_frames: u32,
    kf_interval: u32,
    ready: Arc<AtomicBool>,
    sh: Arc<Shared>,
) -> JoinHandle<ProdReport> {
    spawn(move || {
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&PROD_TOPICS);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamTx::<FRAME_CAP>::new(CHUNK_CAP);
        let mut batch = SampleBatch::<BATCH_CAP>::new();
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 250,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let local_ns = || 120_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_fid, mut last_kf, mut rec_seq) = (1_u32, 1_u32, 0_u32);
        let (mut t0, mut wall_ms, mut max_err) = (None::<Instant>, 0.0_f64, 0_u64);
        let mut last_telem = Instant::now();

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = local_ns();
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if clock.is_settled() && topics.is_open(0) && topics.is_open(1) {
                ready.store(true, Ordering::Release);
            }
            sh.subs_open.store(topics.subscribers(0), Ordering::Release);

            let live = sh.start.load(Ordering::Acquire);
            if live && last_telem.elapsed() >= Duration::from_millis(20) {
                last_telem = Instant::now();
                rec_seq = rec_seq.wrapping_add(1);
                let rec = encode_rec(
                    0,
                    rec_seq,
                    port.stats().busy_drops,
                    clock.offset_us() as u32,
                );
                let _ = batch.push(0, (now_ms & 0xFFFF) * 1000, &rec);
            }

            if live && next_fid <= total_frames {
                let start_t = *t0.get_or_insert_with(Instant::now);
                if start_t.elapsed().as_micros() as u64 >= u64::from(next_fid - 1) * 16_666 {
                    let fid = next_fid;
                    let is_kf = (fid - 1).is_multiple_of(kf_interval);
                    if is_kf {
                        last_kf = fid;
                    }
                    let plen = if is_kf {
                        KEYFRAME_BYTES
                    } else {
                        delta_len(fid)
                    };
                    let hns = clock.to_host_ns(local_ns());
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
                                *b = payload_byte(fid, last_kf, is_kf, i);
                            }
                            Some(())
                        })
                        .expect("submit");
                    next_fid += 1;
                }
            }

            let fns = clock.to_host_ns(local_ns());
            let drops = port.stats().busy_drops;
            let locked = clock.is_locked();
            let _ = port.pump_burst_n(10, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(health
                        .poll(&mut topics, link, (1, 1), now_ms, fns, || {
                            make_beacon(now_ms, 320, 450, drops, locked, live, false)
                        })
                        .unwrap_or(false)),
                    Lane::High => Ok(batch.count() >= 4
                        && batch.flush(&mut topics, link, 1, 0, fns).unwrap_or(false)),
                    Lane::Bulk => Ok(stream.poll(&mut topics, link, 0, 0).unwrap_or(false)),
                })
            });

            if next_fid > total_frames && stream.is_idle() && !sh.done.load(Ordering::Relaxed) {
                wall_ms = t0.map_or(0.0, |s| s.elapsed().as_secs_f64() * 1_000.0);
                sh.done.store(true, Ordering::Release);
            }
            std::thread::sleep(Duration::from_micros(200));
        }

        ProdReport {
            tx: stream.stats(),
            port: port.stats(),
            beacons: health.stats().beacons_sent,
            clock_err_us: max_err,
            wall_ms,
        }
    })
}

fn spawn_subscriber(
    bid: usize,
    master: File,
    rate_bps: u64,
    ready: Arc<AtomicBool>,
    sh: Arc<Shared>,
) -> JoinHandle<SubReport> {
    spawn(move || {
        let burst = if rate_bps >= USBFS_RATE_BPS {
            8_192
        } else {
            4_096
        };
        let rx_counter = Arc::new(AtomicU64::new(0));
        let mut port = StreamPort::<ThrottledPty, DEVICE_RX, DEVICE_TX, 256>::new(
            ThrottledPty::new(master, rate_bps, burst, Arc::clone(&rx_counter)),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<1>::new(&SUB_TOPICS[bid - 1]);
        let mut subs = Subscriptions::<1>::new(&SUB_SPECS);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();
        let mut batch = SampleBatch::<BATCH_CAP>::new();
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 250,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let skew_ns = ((bid as u64) + 1) * 150_000_000_000;
        let local_ns = || skew_ns + boot.elapsed().as_nanos() as u64;
        let (mut corrupt, mut max_err, mut rec_seq) = (0_u32, 0_u64, 0_u32);
        let mut lat_us = Vec::with_capacity(256);
        let mut last_telem = Instant::now();

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = local_ns();
            stream.sync_session(port.link().session());

            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f)
                    && let Some(MediaRxEvent::Frame { header, payload }) =
                        stream.handle_sample(s, 0)
                {
                    if !verify_payload(&header, payload) {
                        corrupt += 1;
                    }
                    let hus = orion_wire::ns_to_us_u64(clock.to_host_ns(local_ns()));
                    max_err = max_err.max(hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                    lat_us.push(hus.saturating_sub(header.ts_us));
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if clock.is_settled() && topics.is_open(0) && subs.status(0).is_some() {
                ready.store(true, Ordering::Release);
            }

            let live = sh.start.load(Ordering::Acquire);
            if live && last_telem.elapsed() >= Duration::from_millis(20) {
                last_telem = Instant::now();
                rec_seq = rec_seq.wrapping_add(1);
                let drops = port.stats().busy_drops + stream.stats().stale_frames_dropped;
                let rec = encode_rec(bid as u32, rec_seq, drops, clock.offset_us() as u32);
                let _ = batch.push(bid as u16, (now_ms & 0xFFFF) * 1000, &rec);
            }

            let fns = clock.to_host_ns(local_ns());
            let rx_s = stream.stats();
            let drops = port.stats().busy_drops + rx_s.stale_frames_dropped;
            let degraded = rx_s.gap_resyncs > 0 || rx_s.stale_frames_dropped > 0;
            let locked = clock.is_locked();
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(health
                        .poll(&mut topics, link, (0, 1), now_ms, fns, || {
                            make_beacon(
                                now_ms,
                                240,
                                if degraded { 820 } else { 380 },
                                drops,
                                locked,
                                live,
                                degraded,
                            )
                        })
                        .unwrap_or(false)),
                    Lane::High => Ok(batch.count() >= 4
                        && batch.flush(&mut topics, link, 0, 0, fns).unwrap_or(false)),
                    Lane::Bulk => Ok(false),
                })
            });
            std::thread::sleep(Duration::from_micros(200));
        }

        SubReport {
            bid,
            rate_bps,
            rx: stream.stats(),
            port: port.stats(),
            beacons: health.stats().beacons_sent,
            rx_bytes: rx_counter.load(Ordering::Relaxed),
            clock_err_us: max_err,
            corrupt,
            lat_us,
        }
    })
}

struct MonitorReport {
    telem_recs: [u32; BOARDS],
    heartbeats: [u32; BOARDS],
    all_online: bool,
    malformed: u32,
}

fn spawn_monitor(sock: PathBuf, stop: Arc<AtomicBool>) -> JoinHandle<MonitorReport> {
    spawn(move || {
        let host = Orion::connect(&Address::Local(sock), "usbfs-mon").expect("mon connect");
        let mut readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("mcu.{b}.telem")).expect("sub"))
            .collect();
        let mut hmon = PeerHealthMonitor::<BOARDS>::with_config(PeerHealthConfig {
            stale_ms: 1_500,
            dead_ms: 4_500,
        });
        let started = Instant::now();
        let (mut recs, mut malformed) = ([0_u32; BOARDS], 0_u32);

        while !stop.load(Ordering::Acquire) {
            let now_ms = started.elapsed().as_millis() as u32;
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
                                            && &rec.payload[20..24] == b"USBF"
                                            && u32_le(rec.payload, 0) == bid as u32 =>
                                    {
                                        recs[bid] += 1;
                                    }
                                    _ => malformed += 1,
                                }
                            }
                        } else {
                            malformed += 1;
                        }
                    } else if s.field.0 == 1 && hmon.observe_bytes(bid, now_ms, s.payload).is_err()
                    {
                        malformed += 1;
                    }
                }
            }
            if !any {
                std::thread::sleep(Duration::from_millis(2));
            }
        }

        let now_ms = started.elapsed().as_millis() as u32;
        hmon.poll_all(now_ms, |_| {});
        let mut heartbeats = [0_u32; BOARDS];
        for (bid, slot) in heartbeats.iter_mut().enumerate() {
            *slot = hmon.snapshot(bid, now_ms).map_or(0, |s| s.heartbeats);
        }
        let all_online = hmon.count_in_state(PeerHealthState::Online) == BOARDS;
        MonitorReport {
            telem_recs: recs,
            heartbeats,
            all_online,
            malformed,
        }
    })
}

fn run_usbfs_soak(total_frames: u32, kf_interval: u32, print_report: bool) {
    let scratch = dir("usbfs-budget");
    let (mut masters, mut paths) = (Vec::with_capacity(SUBS), Vec::with_capacity(SUBS));
    for _ in 0..SUBS {
        let (m, p) = pty();
        masters.push(m);
        paths.push(p);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &paths);
    let (tcp_addr, sock) = (board.network(), board.socket().to_owned());
    let logic = Logic::start(settings(scratch.path()));

    let sh = Arc::new(Shared {
        subs_open: AtomicU32::new(0),
        start: AtomicBool::new(false),
        done: AtomicBool::new(false),
        stop: AtomicBool::new(false),
    });
    let prod_ready = Arc::new(AtomicBool::new(false));
    let prod_h = spawn_producer(
        tcp_addr,
        total_frames,
        kf_interval,
        Arc::clone(&prod_ready),
        Arc::clone(&sh),
    );

    let mut sub_readies = Vec::with_capacity(SUBS);
    let mut sub_handles = Vec::with_capacity(SUBS);
    for (i, master) in masters.into_iter().enumerate() {
        let rate = if i == OVERLOAD_SUB_IDX {
            OVERLOAD_RATE_BPS
        } else {
            USBFS_RATE_BPS
        };
        let r = Arc::new(AtomicBool::new(false));
        sub_readies.push(Arc::clone(&r));
        sub_handles.push(spawn_subscriber(i + 1, master, rate, r, Arc::clone(&sh)));
    }
    let mon_stop = Arc::new(AtomicBool::new(false));
    let mon_h = spawn_monitor(sock, Arc::clone(&mon_stop));

    until(
        "5 boards ClockSync settled, topics open, 4 USB-FS PTY subs live",
        || {
            (prod_ready.load(Ordering::Acquire)
                && sub_readies.iter().all(|r| r.load(Ordering::Acquire))
                && sh.subs_open.load(Ordering::Acquire) == SUBS as u32)
                .then_some(())
        },
    );

    sh.start.store(true, Ordering::Release);
    until("producer finishes all 60 Hz frames", || {
        sh.done.load(Ordering::Acquire).then_some(())
    });
    std::thread::sleep(Duration::from_millis(160));

    sh.stop.store(true, Ordering::Release);
    mon_stop.store(true, Ordering::Release);
    let prod = prod_h.join().expect("prod join");
    let subs: Vec<_> = sub_handles
        .into_iter()
        .map(|h| h.join().expect("sub join"))
        .collect();
    let mon = mon_h.join().expect("mon join");

    let td0 = Instant::now();
    drop(logic);
    board.stop();
    let teardown_ms = td0.elapsed().as_secs_f64() * 1_000.0;

    let wall_s = (prod.wall_ms / 1_000.0).max(0.001);
    if print_report {
        println!("\n=== 5-Board 900 KiB/s USB-FS Wire-Budget Soak ===");
        println!(
            "  Producer (TCP): {} frames ({} KF + {} delta, {} chunks) in {:.1} ms ({:.1} Hz) | busy_drops={} beacons={} | ClockSync err<={} us",
            prod.tx.frames_sent,
            prod.tx.keyframes_sent,
            prod.tx.deltas_sent,
            prod.tx.chunks_sent,
            prod.wall_ms,
            f64::from(prod.tx.frames_sent) / wall_s,
            prod.port.busy_drops,
            prod.beacons,
            prod.clock_err_us,
        );
        for s in &subs {
            let l = summarize_latencies(s.lat_us.clone());
            let fps = f64::from(s.rx.frames_delivered) / wall_s;
            let kib_s = (s.rx_bytes as f64 / 1024.0) / wall_s;
            let role = if s.bid == OVERLOAD_SUB_IDX + 1 {
                "overload"
            } else {
                "900KiB/s"
            };
            println!(
                "  Sub {} ({}, cap={} KiB/s): rx={} ({:.1} Hz, {} KF + {} delta, {:.0} KiB/s) | corrupt={} busy_drops={} beacons={} | lat {} | ClockSync err<={} us",
                s.bid,
                role,
                s.rate_bps / 1024,
                s.rx.frames_delivered,
                fps,
                s.rx.keyframes_delivered,
                s.rx.deltas_delivered,
                kib_s,
                s.corrupt,
                s.port.busy_drops,
                s.beacons,
                l,
                s.clock_err_us,
            );
        }
        println!(
            "  HealthMonitor: all_online={} heartbeats={:?} telem_recs={:?} malformed={} | teardown={:.1} ms",
            mon.all_online, mon.heartbeats, mon.telem_recs, mon.malformed, teardown_ms,
        );
    }

    assert_eq!(
        (prod.tx.frames_sent, prod.tx.stale_preempted),
        (total_frames, 0)
    );
    assert_eq!(
        (
            prod.port.busy_drops,
            prod.port.rx_errors,
            prod.port.tx_errors
        ),
        (0, 0, 0)
    );
    assert!(prod.clock_err_us < 50_000);

    let min_healthy = (total_frames * 95) / 100;
    for s in &subs {
        assert_eq!((s.corrupt, s.rx.malformed_chunks), (0, 0));
        assert_eq!(
            (s.port.busy_drops, s.port.rx_errors, s.port.tx_errors),
            (0, 0, 0)
        );
        let l = summarize_latencies(s.lat_us.clone());
        if s.bid == OVERLOAD_SUB_IDX + 1 {
            // Overloaded link MUST shed frames via OTHERS_DEPEND without runaway queue or corruption.
            assert!(
                s.rx.frames_delivered < total_frames,
                "overloaded sub {} did not shed ({}/{})",
                s.bid,
                s.rx.frames_delivered,
                total_frames
            );
            assert!(
                s.rx.keyframes_delivered >= 2 && s.rx.frames_delivered >= 15,
                "overloaded sub {} failed to deliver keyframes/frames (kf={}, total={})",
                s.bid,
                s.rx.keyframes_delivered,
                s.rx.frames_delivered
            );
            // Bounded by Outbound's 128 KiB cap (~1.0 s at 140 KiB/s), proving 0 runaway buffering.
            assert!(
                l.max < 1_800_000,
                "overloaded sub {} runaway latency MAX={} us",
                s.bid,
                l.max
            );
        } else {
            // 900 KiB/s USB-FS links MUST sustain full 60 Hz with tight bounded latency.
            assert!(
                s.rx.frames_delivered >= min_healthy,
                "900 KiB/s sub {} dropped too many ({}/{})",
                s.bid,
                s.rx.frames_delivered,
                total_frames
            );
            assert!(l.p99 < 150_000, "900 KiB/s sub {} P99 {} us", s.bid, l.p99);
            assert!(s.clock_err_us < 50_000);
        }
    }

    assert!(mon.all_online && mon.malformed == 0);
    for bid in 0..BOARDS {
        assert!(
            mon.heartbeats[bid] >= 4,
            "board {bid} hb={}",
            mon.heartbeats[bid]
        );
        assert!(
            mon.telem_recs[bid] >= 20,
            "board {bid} telem={}",
            mon.telem_recs[bid]
        );
    }
    assert!(teardown_ms < 2_000.0);
}

#[test]
fn five_board_900kib_usbfs_budget_and_health_soak() {
    // 150 frames at 60 Hz (~2.5 s), keyframe every 25 frames (6 keyframes).
    run_usbfs_soak(150, 25, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_usbfs_budget_soak() {
    // 210 frames at 60 Hz (~3.5 s), keyframe every 30 frames (7 keyframes).
    run_usbfs_soak(210, 30, true);
}
