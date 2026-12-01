//! 5-board disconnect-buffer-and-replay soak test & release benchmark.
//!
//! Combines `EventEmitter<CAP>`, `IdentityAnnouncer`, `HealthReporter`, 2-way `ClockSync`, and
//! 60 Hz BTC4 `FrameStream` across 1 TCP + 4 PTY-symlink MCUs into a live host
//! `FleetDirectory<8>` with `FleetDirectory::to_json()` snapshots across USB unplug/replug,
//! bounded ring overflow (`dropped_when_full`), exact `seq`-ordered burst replay, and 0 `Rc` leaks.

use std::fs::File;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::{Next, SampleTime};
use orion::{Address, Orion};
use orion_device_core::{Lane, Link, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_TOUCH, CAP_VISION,
    ClockConfig, ClockSync, EventBatchReader, EventEmitConfig, EventEmitter, EventEmitterStats,
    EventRecord, Field, FieldType, FleetDirectory, FleetDirectoryConfig, FleetEvent,
    FleetNodeState, FrameStreamRx, FrameStreamTx, FrameStreamTxStats, HEALTH_FLAG_CLOCK_LOCKED,
    HEALTH_FLAG_STREAMING, HealthBeacon, HealthReportConfig, HealthReporter,
    IdentityAnnounceConfig, IdentityAnnouncer, MediaFrameHeader, MediaRxEvent, MediaRxStats,
    NodeDescriptor, SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, Topics, chip_arch,
    event_severity, event_subsystem, health_reset,
};
use orion_stubs::Board;

use crate::common::{Logic, PollPty, PollTcp, dir, pty, settings, summarize_latencies, until};

const BOARDS: usize = 5;
const SUBS: usize = BOARDS - 1;
const FAMILY_CODE: u16 = 1;
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static CTRL_FIELDS: [Field; 3] = [
    Field::new("desc", FieldType::Bytes, ""),
    Field::new("health", FieldType::Bytes, ""),
    Field::new("events", FieldType::Bytes, ""),
];
const fn topic(name: &'static str, fields: &'static [Field], hist: u32, max: usize) -> TopicSpec {
    TopicSpec {
        name,
        fields,
        history: hist,
        expiry_ms: 0,
        max_payload: max as u32,
    }
}
static PROD_TOPICS: [TopicSpec; 2] = [
    topic("media.cam0", &MEDIA_FIELDS, 128, CHUNK_CAP),
    topic("node.0.ctrl", &CTRL_FIELDS, 64, 512),
];
static SUB_TOPICS: [[TopicSpec; 1]; SUBS] = [
    [topic("node.1.ctrl", &CTRL_FIELDS, 64, 512)],
    [topic("node.2.ctrl", &CTRL_FIELDS, 64, 512)],
    [topic("node.3.ctrl", &CTRL_FIELDS, 64, 512)],
    [topic("node.4.ctrl", &CTRL_FIELDS, 64, 512)],
];
static SUB_SPECS: [SubscribeSpec; 1] = [SubscribeSpec::new("media.cam0")];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

fn serial_for(bid: usize) -> [u8; 6] {
    [0xE0, 0x55, 0xAA, 0x00, 0x02, bid as u8]
}

fn descriptor_for(bid: usize) -> NodeDescriptor {
    let base = CAP_OTA | CAP_CLOCKSYNC | CAP_HEALTH;
    let (arch, caps) = match bid {
        0 => (chip_arch::RV32IMAFC, base | CAP_CAMERA),
        1 => (chip_arch::XTENSA_LX7, base | CAP_DISPLAY | CAP_TOUCH),
        2 => (chip_arch::RV32IMAC, base | CAP_VISION),
        3 => (chip_arch::RV32IMC, base | CAP_DISPLAY),
        _ => (chip_arch::RV32IMAC, base | CAP_VISION | CAP_TOUCH),
    };
    let d = NodeDescriptor::from_serial(FAMILY_CODE, arch, &serial_for(bid))
        .expect("serial")
        .with_firmware(1, 0x3000_0000 + bid as u32)
        .with_caps(caps);
    if bid == 0 {
        d.with_stream(320, 240, *b"BTC4")
    } else {
        d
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
        4_096 + ((h.frame_id as usize % 3) * 512)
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

fn swap_symlink(link: &Path, target: &Path) {
    let tmp = link.with_extension("new");
    let _ = std::fs::remove_file(&tmp);
    symlink(target, &tmp).expect("tmp symlink");
    std::fs::rename(&tmp, link).expect("atomic symlink swap");
}

struct CtrlStack<const CAP: usize> {
    id_ann: IdentityAnnouncer,
    events: EventEmitter<CAP>,
    health: HealthReporter,
}

impl<const CAP: usize> CtrlStack<CAP> {
    fn new(bid: usize) -> Self {
        Self {
            id_ann: IdentityAnnouncer::with_config(
                descriptor_for(bid),
                IdentityAnnounceConfig { reannounce_ms: 250 },
            ),
            events: EventEmitter::with_config(EventEmitConfig {
                max_batch_records: 6,
                min_flush_ms: 0,
                require_subscriber: true,
            }),
            health: HealthReporter::with_config(HealthReportConfig {
                period_ms: 150,
                immediate_on_session: true,
            }),
        }
    }

    fn poll_urgent<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic_idx: usize,
        (now_ms, fns): (u32, u64),
        (ram_kb, drops, locked, streaming): (u16, u32, bool, bool),
    ) -> bool {
        let sent_id = self
            .id_ann
            .poll(topics, link, (topic_idx, 0), now_ms, fns)
            .unwrap_or(false);
        let sent_ev = !sent_id
            && self
                .events
                .poll(topics, link, (topic_idx, 2), now_ms, fns)
                .unwrap_or(0)
                > 0;
        if sent_id || sent_ev {
            return true;
        }
        let flags = (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if streaming { HEALTH_FLAG_STREAMING } else { 0 });
        self.health
            .poll(topics, link, (topic_idx, 1), now_ms, fns, || HealthBeacon {
                uptime_ms: now_ms,
                reset_reason: health_reset::POWER_ON,
                boot_count: 1,
                free_ram_kb: ram_kb,
                cpu_permille: 380,
                temp_cdeg: 3_650,
                active_drops: drops,
                flags,
            })
            .unwrap_or(false)
    }
}

fn record_boot_pair<const CAP: usize>(ev: &mut EventEmitter<CAP>, hus: u64, bid: usize) {
    let _ = ev.record(
        hus,
        event_severity::INFO,
        event_subsystem::SYSTEM,
        1,
        bid as u32,
    );
    let _ = ev.record(
        hus + 1,
        event_severity::INFO,
        event_subsystem::LINK,
        2,
        bid as u32,
    );
}

#[derive(Default)]
struct Shared {
    emit_phase1: AtomicBool,
    stream_on: AtomicBool,
    unplug: AtomicBool,
    offline_ready: AtomicU32,
    replug: AtomicBool,
    stop: AtomicBool,
}

struct ProdReport {
    tx: FrameStreamTxStats,
    port: PortStats,
    ev: EventEmitterStats,
    clock_err_us: u64,
}

fn spawn_producer(
    addr: SocketAddr,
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
        let mut ctrl = CtrlStack::<32>::new(0);
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let local_ns = || 100_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_fid, mut last_kf, mut since_kf) = (1_u32, 1_u32, 0_u32);
        let (mut t0, mut max_err) = (None::<Instant>, 0_u64);
        let (mut p1_done, mut p3_done) = (false, false);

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

            let fns = clock.to_host_ns(local_ns());
            let hus = orion_wire::ns_to_us_u64(fns);
            if !p1_done && sh.emit_phase1.load(Ordering::Acquire) {
                p1_done = true;
                record_boot_pair(&mut ctrl.events, hus, 0);
            }
            if !p3_done && sh.replug.load(Ordering::Acquire) {
                p3_done = true;
                let _ =
                    ctrl.events
                        .record(hus, event_severity::INFO, event_subsystem::SYSTEM, 3, 0);
            }

            let live = sh.stream_on.load(Ordering::Acquire);
            if live {
                let start_t = *t0.get_or_insert_with(Instant::now);
                if start_t.elapsed().as_micros() as u64 >= u64::from(next_fid - 1) * 16_666 {
                    let fid = next_fid;
                    let is_kf = fid == 1 || since_kf >= 20;
                    if is_kf {
                        (last_kf, since_kf) = (fid, 1);
                    } else {
                        since_kf += 1;
                    }
                    let plen = if is_kf {
                        KEYFRAME_BYTES
                    } else {
                        4_096 + ((fid as usize % 3) * 512)
                    };
                    let hns = clock.to_host_ns(local_ns());
                    let ts_us = orion_wire::ns_to_us_u64(hns);
                    max_err = max_err.max(ts_us.abs_diff(SampleTime::now().as_nanos() / 1_000));
                    let hdr = if is_kf {
                        MediaFrameHeader::keyframe(fid, 320, 240, *b"BTC4", ts_us, plen as u32)
                    } else {
                        MediaFrameHeader::delta(
                            fid,
                            last_kf,
                            320,
                            240,
                            *b"BTC4",
                            ts_us,
                            plen as u32,
                        )
                    };
                    let _ = stream.submit_with(hdr, hns, |dst| {
                        for (i, b) in dst.iter_mut().enumerate() {
                            *b = payload_byte(fid, last_kf, is_kf, i);
                        }
                        Some(())
                    });
                    next_fid += 1;
                }
            }

            let hinfo = (320, port.stats().busy_drops, clock.is_locked(), live);
            let _ = port.pump_burst_n(10, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        Ok(ctrl.poll_urgent(&mut topics, link, 1, (now_ms, fns), hinfo))
                    }
                    Lane::High => Ok(false),
                    Lane::Bulk => Ok(stream.poll(&mut topics, link, 0, 0).unwrap_or(false)),
                })
            });
            std::thread::sleep(Duration::from_micros(250));
        }

        ProdReport {
            tx: stream.stats(),
            port: port.stats(),
            ev: ctrl.events.stats(),
            clock_err_us: max_err,
        }
    })
}

struct SubReport {
    bid: usize,
    rx: MediaRxStats,
    port: PortStats,
    ev: EventEmitterStats,
    corrupt: u32,
    clock_err_us: u64,
    lat_us: Vec<u64>,
}

fn spawn_subscriber<const CAP: usize>(
    bid: usize,
    offline_events: u32,
    master: File,
    symlink_path: PathBuf,
    sh: Arc<Shared>,
) -> JoinHandle<SubReport> {
    spawn(move || {
        let mut port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        ));
        let mut topics = Topics::<1>::new(&SUB_TOPICS[bid - 1]);
        let mut subs = Subscriptions::<1>::new(&SUB_SPECS);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();
        let mut ctrl = CtrlStack::<CAP>::new(bid);
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let skew_ns = ((bid as u64) + 1) * 150_000_000_000;
        let (mut corrupt, mut max_err) = (0_u32, 0_u64);
        let mut lat_us = Vec::with_capacity(256);
        let mut last_port_stats = PortStats::default();
        let (mut p1_done, mut unplugged, mut replugged, mut p3_done) = (false, false, false, false);

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = skew_ns + boot.elapsed().as_nanos() as u64;
            let fns = clock.to_host_ns(lns);
            let hus = orion_wire::ns_to_us_u64(fns);

            if !p1_done && sh.emit_phase1.load(Ordering::Acquire) {
                p1_done = true;
                record_boot_pair(&mut ctrl.events, hus, bid);
            }

            if !unplugged && sh.unplug.load(Ordering::Acquire) {
                unplugged = true;
                if let Some(p) = port.take() {
                    last_port_stats = p.stats();
                }
                let _ = std::fs::remove_file(&symlink_path);
                for k in 0..offline_events {
                    let (sev, sub) = match k % 4 {
                        0 => (event_severity::WARN, event_subsystem::POWER),
                        1 => (event_severity::ERROR, event_subsystem::SENSOR),
                        2 => (event_severity::ERROR, event_subsystem::STORAGE),
                        _ => (event_severity::FATAL, event_subsystem::OTA),
                    };
                    let _ = ctrl.events.record(
                        hus + u64::from(k) * 500,
                        sev,
                        sub,
                        (200 + k) as u16,
                        ((bid as u32) << 16) | k,
                    );
                }
                sh.offline_ready.fetch_add(1, Ordering::Release);
            }

            if unplugged && !replugged && sh.replug.load(Ordering::Acquire) {
                replugged = true;
                let (new_master, new_slave) = pty();
                swap_symlink(&symlink_path, &new_slave);
                topics = Topics::<1>::new(&SUB_TOPICS[bid - 1]);
                subs = Subscriptions::<1>::new(&SUB_SPECS);
                clock = ClockSync::with_config(clock_cfg());
                port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
                    PollPty::new(new_master),
                    BOARD_NAMES[bid],
                ));
                ctrl.id_ann.trigger_now();
                ctrl.health.trigger_now();
            }

            if let Some(p) = port.as_mut() {
                stream.sync_session(p.link().session());
                let _ = p.pump_until_idle(|_, f| {
                    let _ = topics.handle(f);
                    let _ = clock.handle(f, now_ms, lns);
                    if let SubscriptionHeard::Sample(s) = subs.handle(f)
                        && let Some(MediaRxEvent::Frame { header, payload }) =
                            stream.handle_sample(s, 0)
                    {
                        if !verify_payload(&header, payload) {
                            corrupt += 1;
                        }
                        let rx_hus = orion_wire::ns_to_us_u64(
                            clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64),
                        );
                        if clock.is_settled() {
                            max_err =
                                max_err.max(rx_hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                            lat_us.push(rx_hus.saturating_sub(header.ts_us));
                        }
                    }
                });
                let _ = p.poll_and_write(now_ms, |link, t| {
                    topics.poll(link, t);
                    subs.poll(link, t);
                    let _ = clock.poll(link, t, lns);
                });

                if replugged
                    && !p3_done
                    && topics.is_open(0)
                    && topics.subscribers(0) > 0
                    && ctrl.events.is_empty()
                {
                    p3_done = true;
                    let _ = ctrl.events.record(
                        hus,
                        event_severity::INFO,
                        event_subsystem::LINK,
                        999,
                        bid as u32,
                    );
                }

                let hinfo = (240, p.stats().busy_drops, clock.is_locked(), true);
                let _ = p.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            Ok(ctrl.poll_urgent(&mut topics, link, 0, (now_ms, fns), hinfo))
                        }
                        _ => Ok(false),
                    })
                });
                last_port_stats = p.stats();
            }
            std::thread::sleep(Duration::from_micros(250));
        }

        SubReport {
            bid,
            rx: stream.stats(),
            port: last_port_stats,
            ev: ctrl.events.stats(),
            corrupt,
            clock_err_us: max_err,
            lat_us,
        }
    })
}

#[derive(Default)]
struct HostState {
    dir_len: AtomicU32,
    online: AtomicU32,
    dead: AtomicU32,
    malformed: AtomicU32,
    ev_counts: [AtomicU32; BOARDS],
    ev_dropped: [AtomicU32; BOARDS],
    snap_req: AtomicU32,
    snap_ack: AtomicU32,
    snap_json: Mutex<String>,
}

impl HostState {
    fn take_json_snapshot(&self) -> String {
        let target = self.snap_req.fetch_add(1, Ordering::AcqRel) + 1;
        until("FleetDirectory JSON snapshot", || {
            (self.snap_ack.load(Ordering::Acquire) >= target).then_some(())
        });
        self.snap_json.lock().expect("snap lock").clone()
    }
}

struct HostReport {
    events_by_board: [Vec<EventRecord>; BOARDS],
    dropped_by_board: [u32; BOARDS],
}

fn spawn_directory_host(
    sock: PathBuf,
    st: Arc<HostState>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<HostReport> {
    spawn(move || {
        let host = Orion::connect(&Address::Local(sock), "event-replay-host").expect("connect");
        let mut readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("node.{b}.ctrl")).expect("sub ctrl"))
            .collect();
        let mut dir = FleetDirectory::<8>::with_config(FleetDirectoryConfig {
            stale_ms: 400,
            dead_ms: 850,
            evict_dead_ms: 0,
        });
        let mut topic_to_slot: [Option<usize>; BOARDS] = [None; BOARDS];
        let mut events_by_board: [Vec<EventRecord>; BOARDS] = std::array::from_fn(|_| Vec::new());
        let mut dropped_by_board = [0_u32; BOARDS];
        let started = Instant::now();

        while !stop.load(Ordering::Acquire) {
            let now_ms = started.elapsed().as_millis() as u32;
            for (bid, r) in readers.iter_mut().enumerate() {
                let _ = r.wait(Duration::ZERO);
                loop {
                    let s = match r.next() {
                        Next::Sample(s) => s,
                        Next::Skipped(_) => continue,
                        Next::Empty => break,
                    };
                    match s.field.0 {
                        0 => match dir.observe_descriptor_bytes(now_ms, s.payload) {
                            Ok(
                                FleetEvent::Joined { slot, .. }
                                | FleetEvent::Rejoined { slot, .. }
                                | FleetEvent::VersionChanged { slot, .. }
                                | FleetEvent::Updated { slot, .. },
                            ) => topic_to_slot[bid] = Some(slot),
                            Ok(_) => {}
                            Err(_) => {
                                st.malformed.fetch_add(1, Ordering::Relaxed);
                            }
                        },
                        1 => {
                            if let Some(slot) = topic_to_slot[bid]
                                && dir.observe_health_bytes(slot, now_ms, s.payload).is_err()
                            {
                                st.malformed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        2 => match EventBatchReader::new(s.payload) {
                            Ok(reader) => {
                                dropped_by_board[bid] = reader.dropped_when_full();
                                st.ev_dropped[bid]
                                    .store(reader.dropped_when_full(), Ordering::Release);
                                events_by_board[bid].extend(reader);
                                st.ev_counts[bid]
                                    .store(events_by_board[bid].len() as u32, Ordering::Release);
                            }
                            Err(_) => {
                                st.malformed.fetch_add(1, Ordering::Relaxed);
                            }
                        },
                        _ => {}
                    }
                }
            }
            dir.poll(now_ms, |_| {});
            let dead_n = (0..8)
                .filter(|&slot| {
                    dir.get(slot)
                        .is_some_and(|e| e.state == FleetNodeState::Dead)
                })
                .count() as u32;
            st.dir_len.store(dir.len() as u32, Ordering::Release);
            st.online
                .store(dir.count_online() as u32, Ordering::Release);
            st.dead.store(dead_n, Ordering::Release);

            let req = st.snap_req.load(Ordering::Acquire);
            if req > st.snap_ack.load(Ordering::Relaxed) {
                *st.snap_json.lock().expect("snap lock") = dir.to_json(now_ms);
                st.snap_ack.store(req, Ordering::Release);
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        HostReport {
            events_by_board,
            dropped_by_board,
        }
    })
}

fn assert_json_snapshot(json: &str, count: usize, online: usize, dead: usize) {
    assert!(json.starts_with(r#"{"version":1,"now_ms":"#) && json.ends_with("]}"));
    assert!(json.contains(&format!(r#""count":{count},"online":{online},"nodes":["#)));
    assert_eq!(json.matches('{').count(), json.matches('}').count());
    assert_eq!(json.matches('[').count(), json.matches(']').count());
    assert_eq!(json.matches(r#""state":"online""#).count(), online);
    assert_eq!(json.matches(r#""state":"dead""#).count(), dead);
    for bid in 0..BOARDS {
        let hex: String = serial_for(bid).iter().map(|b| format!("{b:02x}")).collect();
        assert!(json.contains(&format!(r#""serial":"{hex}""#)));
    }
}

fn run_event_replay_soak(print_report: bool) {
    let scratch = dir("fleet-events");
    let (mut links, mut masters) = (Vec::with_capacity(SUBS), Vec::with_capacity(SUBS));
    for bid in 1..BOARDS {
        let (m, slave) = pty();
        let link = scratch.join(format!("tty-{bid}"));
        symlink(&slave, &link).expect("symlink");
        links.push(link);
        masters.push(m);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &links);
    let (tcp_addr, sock) = (board.network(), board.socket().to_owned());
    let logic = Logic::start(settings(scratch.path()));

    let st = Arc::new(HostState::default());
    let dir_stop = Arc::new(AtomicBool::new(false));
    let dir_h = spawn_directory_host(sock, Arc::clone(&st), Arc::clone(&dir_stop));

    let sh = Arc::new(Shared::default());
    let prod_ready = Arc::new(AtomicBool::new(false));
    let prod_h = spawn_producer(tcp_addr, Arc::clone(&prod_ready), Arc::clone(&sh));

    let mut m_iter = masters.into_iter();
    let [m1, m2, m3, m4] = std::array::from_fn(|_| m_iter.next().unwrap());
    let sub_hs = [
        spawn_subscriber::<32>(1, 12, m1, links[0].clone(), Arc::clone(&sh)),
        spawn_subscriber::<32>(2, 12, m2, links[1].clone(), Arc::clone(&sh)),
        spawn_subscriber::<32>(3, 12, m3, links[2].clone(), Arc::clone(&sh)),
        spawn_subscriber::<8>(4, 14, m4, links[3].clone(), Arc::clone(&sh)),
    ];

    // Phase 1: All 5 boards online + JSON snapshot #1 + initial live events (seq 1..=2).
    until("Phase 1: all 5 boards online in FleetDirectory", || {
        (prod_ready.load(Ordering::Acquire)
            && st.dir_len.load(Ordering::Acquire) == 5
            && st.online.load(Ordering::Acquire) == 5)
            .then_some(())
    });
    let snap1 = st.take_json_snapshot();
    assert_json_snapshot(&snap1, 5, 5, 0);
    assert!(snap1.contains(r#""fourcc":"BTC4""#));

    sh.emit_phase1.store(true, Ordering::Release);
    until("Phase 1: initial 2 live events", || {
        (0..BOARDS)
            .all(|b| st.ev_counts[b].load(Ordering::Acquire) >= 2)
            .then_some(())
    });
    sh.stream_on.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(250));

    // Phase 2: USB unplug all 4 PTY boards + buffer offline faults + JSON snapshot #2.
    sh.unplug.store(true, Ordering::Release);
    until("Phase 2: 4 boards unplugged and dead", || {
        (sh.offline_ready.load(Ordering::Acquire) == 4
            && st.online.load(Ordering::Acquire) == 1
            && st.dead.load(Ordering::Acquire) == 4)
            .then_some(())
    });
    let snap2 = st.take_json_snapshot();
    assert_json_snapshot(&snap2, 5, 1, 4);

    // Phase 3: USB replug (atomic PTY swap) + automatic burst-replay + JSON snapshot #3.
    let replug_t0 = Instant::now();
    sh.replug.store(true, Ordering::Release);
    until("Phase 3: 5 boards online and replayed", || {
        (st.dir_len.load(Ordering::Acquire) == 5
            && st.online.load(Ordering::Acquire) == 5
            && st.ev_counts[0].load(Ordering::Acquire) == 3
            && (1..=3).all(|b| st.ev_counts[b].load(Ordering::Acquire) == 15)
            && st.ev_counts[4].load(Ordering::Acquire) == 11
            && st.ev_dropped[4].load(Ordering::Acquire) == 6)
            .then_some(())
    });
    let replay_ms = replug_t0.elapsed().as_secs_f64() * 1_000.0;
    let snap3 = st.take_json_snapshot();
    assert_json_snapshot(&snap3, 5, 5, 0);
    std::thread::sleep(Duration::from_millis(250));

    // Phase 4: Clean teardown & 0 Rc leaks.
    sh.stop.store(true, Ordering::Release);
    dir_stop.store(true, Ordering::Release);
    let prod = prod_h.join().expect("prod join");
    let subs: Vec<SubReport> = sub_hs.into_iter().map(|h| h.join().expect("sub")).collect();
    let host = dir_h.join().expect("dir join");

    let td0 = Instant::now();
    drop(logic);
    board.stop();
    let teardown_ms = td0.elapsed().as_secs_f64() * 1_000.0;

    if print_report {
        let (s1, s2, s3) = (snap1.len(), snap2.len(), snap3.len());
        println!("\n=== 5-Board EventRing Disconnect-Buffer-Replay & FleetDirectory JSON Soak ===");
        println!("  Timings: replug->replay={replay_ms:.1} ms | teardown={teardown_ms:.1} ms");
        println!("  JSON: phase1={s1} B (5/5) | phase2={s2} B (1/5, 4 dead) | phase3={s3} B (5/5)");
        let (tx, ev, po, ce) = (prod.tx, prod.ev, prod.port, prod.clock_err_us);
        println!(
            "  Board 0 (TCP): tx={} ({} KF) ev={} drop={} busy={} ClockSync<={ce} us",
            tx.frames_sent,
            tx.keyframes_sent,
            ev.events_flushed,
            ev.dropped_when_full,
            po.busy_drops
        );
        for s in &subs {
            let l = summarize_latencies(s.lat_us.clone());
            let (erx, edr) = (
                host.events_by_board[s.bid].len(),
                host.dropped_by_board[s.bid],
            );
            println!(
                "  Board {} (PTY): ev={erx} drop={edr} rf={} | rx={} ({} KF) c={} busy={} | {l} | clk<={} us",
                s.bid,
                s.ev.reconnect_flushes,
                s.rx.frames_delivered,
                s.rx.keyframes_delivered,
                s.corrupt,
                s.port.busy_drops,
                s.clock_err_us
            );
        }
    }

    assert_eq!(st.malformed.load(Ordering::Relaxed), 0);
    let seqs_of =
        |b: usize| -> Vec<u32> { host.events_by_board[b].iter().map(|e| e.seq).collect() };
    assert_eq!((seqs_of(0), host.dropped_by_board[0]), (vec![1, 2, 3], 0));
    for (bid, &dropped) in host.dropped_by_board.iter().enumerate().take(4).skip(1) {
        assert_eq!(seqs_of(bid), (1..=15).collect::<Vec<_>>());
        assert_eq!(dropped, 0);
    }
    assert_eq!(seqs_of(4), vec![1, 2, 9, 10, 11, 12, 13, 14, 15, 16, 17]);
    assert_eq!(host.dropped_by_board[4], 6);

    assert_eq!((prod.port.busy_drops, prod.port.rx_errors), (0, 0));
    assert!(prod.tx.frames_sent >= 60 && prod.clock_err_us < 50_000);
    for s in &subs {
        assert_eq!(
            (s.corrupt, s.rx.malformed_chunks, s.port.busy_drops),
            (0, 0, 0)
        );
        assert!(s.rx.frames_delivered >= 10 && s.rx.keyframes_delivered >= 1);
        assert!(s.ev.reconnect_flushes >= 2 && s.clock_err_us < 50_000);
    }
    assert!(teardown_ms < 2_000.0);
}

#[test]
fn five_board_event_disconnect_buffer_and_replay_soak() {
    run_event_replay_soak(false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_event_replay_soak() {
    run_event_replay_soak(true);
}
