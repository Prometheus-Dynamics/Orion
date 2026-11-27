//! 5-board dynamic fleet discovery, OTA version-change, and leave soak test & release benchmark.
//!
//! Combines `IdentityAnnouncer` (`NodeDescriptor`), `HealthReporter` (`HealthBeacon`), 2-way
//! `ClockSync`, `ParamTable`, and 60 Hz BTC4 `FrameStream` across 1 TCP + 4 PTY-symlink MCUs
//! through real `Board`/`CommCore` and `Logic` into a live host `FleetDirectory<8>`, verifying
//! Wave 1/2 dynamic joins by hardware serial, live `ParamTable` re-tune, in-place OTA `v1->v2`
//! `VersionChanged` + PTY symlink swap, dynamic leave auto-eviction (0 stale entries), and 0 `Rc`
//! leaks.

use std::collections::VecDeque;
use std::fs::File;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::{Next, SampleTime};
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Heard as ActionHeard, Outcome as DeviceOutcome, Request,
};
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_PARAMS, CAP_TOUCH, CAP_VISION,
    ClockConfig, ClockSync, Field, FieldType, FleetDirectory, FleetDirectoryConfig, FleetEvent,
    FleetNodeState, FrameStreamRx, FrameStreamTx, FrameStreamTxStats, HEALTH_FLAG_CLOCK_LOCKED,
    HEALTH_FLAG_STREAMING, HealthBeacon, HealthReportConfig, HealthReporter,
    IdentityAnnounceConfig, IdentityAnnouncer, MediaFrameHeader, MediaRxEvent, MediaRxStats,
    NodeDescriptor, PARAM_ACK_LEN, ParamAck, ParamSetWriter, ParamSpec, ParamStatus, ParamTable,
    SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, Topics, chip_arch, health_reset,
};
use orion_stubs::Board;

use crate::common::{
    Logic, PollPty, PollTcp, call_action_bytes, dir, pty, settings, summarize_latencies, until,
};

const BOARDS: usize = 5;
const SUBS: usize = BOARDS - 1;
const FAMILY_CODE: u16 = 1;
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static CTRL_FIELDS: [Field; 2] = [
    Field::new("desc", FieldType::Bytes, ""),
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
    topic("node.0.ctrl", &CTRL_FIELDS, 32, 128),
];
static SUB_TOPICS: [[TopicSpec; 1]; SUBS] = [
    [topic("node.1.ctrl", &CTRL_FIELDS, 32, 128)],
    [topic("node.2.ctrl", &CTRL_FIELDS, 32, 128)],
    [topic("node.3.ctrl", &CTRL_FIELDS, 32, 128)],
    [topic("node.4.ctrl", &CTRL_FIELDS, 32, 128)],
];
static SUB_SPECS: [SubscribeSpec; 1] = [SubscribeSpec::new("media.cam0")];
static PROD_ACTIONS: [ActionSpec; 1] = [ActionSpec::on_resource("set_params", "mcu-0", "p")];
static PARAM_SPECS: [ParamSpec; 2] = [
    ParamSpec::u32(1, "kf_interval", 25, 5, 120),
    ParamSpec::bool(2, "stream_en", true),
];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

fn serial_for(bid: usize) -> [u8; 6] {
    [0xD0, 0x55, 0xAA, 0x00, 0x01, bid as u8]
}

fn descriptor_for(bid: usize, fw_ver: u32, hash: u32) -> NodeDescriptor {
    let base = CAP_OTA | CAP_PARAMS | CAP_CLOCKSYNC | CAP_HEALTH;
    let (arch, caps) = match bid {
        0 => (chip_arch::RV32IMAFC, base | CAP_CAMERA),
        1 => (chip_arch::XTENSA_LX7, base | CAP_DISPLAY | CAP_TOUCH),
        2 => (chip_arch::RV32IMAC, base | CAP_VISION),
        3 => (chip_arch::RV32IMC, base | CAP_DISPLAY),
        _ => (chip_arch::RV32IMAC, base | CAP_VISION | CAP_TOUCH),
    };
    let d = NodeDescriptor::from_serial(FAMILY_CODE, arch, &serial_for(bid))
        .expect("serial")
        .with_firmware(fw_ver, hash)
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

fn delta_len(fid: u32) -> usize {
    4_096 + ((fid as usize % 3) * 512)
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

fn swap_symlink(link: &Path, target: &Path) {
    let tmp = link.with_extension("new");
    let _ = std::fs::remove_file(&tmp);
    symlink(target, &tmp).expect("tmp symlink");
    std::fs::rename(&tmp, link).expect("atomic symlink swap");
}

struct ProdReport {
    tx: FrameStreamTxStats,
    port: PortStats,
    param_rev: u32,
    clock_err_us: u64,
}

fn spawn_producer(
    addr: SocketAddr,
    ready: Arc<AtomicBool>,
    stream_on: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<ProdReport> {
    spawn(move || {
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&PROD_TOPICS);
        let mut actions = Actions::<1>::new(&PROD_ACTIONS);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamTx::<FRAME_CAP>::new(CHUNK_CAP);
        let mut params = ParamTable::new(&PARAM_SPECS);
        let mut id_ann = IdentityAnnouncer::with_config(
            descriptor_for(0, 1, 0x1000_0001),
            IdentityAnnounceConfig { reannounce_ms: 250 },
        );
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 150,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);
        let mut acks: VecDeque<(u64, ParamAck)> = VecDeque::new();

        let boot = Instant::now();
        let local_ns = || 120_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_fid, mut last_kf, mut since_kf) = (1_u32, 1_u32, 0_u32);
        let (mut t0, mut max_err) = (None::<Instant>, 0_u64);

        while !stop.load(Ordering::Relaxed) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = local_ns();
            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let ActionHeard::Run { call, args, .. } = actions.handle(f) {
                    acks.push_back((call, params.apply_bytes(args)));
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                actions.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });
            if clock.is_settled()
                && topics.is_open(0)
                && topics.is_open(1)
                && actions.state(0) == Some(Request::Answered)
            {
                ready.store(true, Ordering::Release);
            }

            let live = stream_on.load(Ordering::Acquire);
            if live {
                let start_t = *t0.get_or_insert_with(Instant::now);
                if start_t.elapsed().as_micros() as u64 >= u64::from(next_fid - 1) * 16_666 {
                    let fid = next_fid;
                    let is_kf = fid == 1 || since_kf >= params.get_u32(0).unwrap_or(25).max(1);
                    if is_kf {
                        (last_kf, since_kf) = (fid, 1);
                    } else {
                        since_kf += 1;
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
                    let _ = stream.submit_with(hdr, hns, |dst| {
                        for (i, b) in dst.iter_mut().enumerate() {
                            *b = payload_byte(fid, last_kf, is_kf, i);
                        }
                        Some(())
                    });
                    next_fid += 1;
                }
            }

            let fns = clock.to_host_ns(local_ns());
            let drops = port.stats().busy_drops;
            let locked = clock.is_locked();
            let _ = port.pump_burst_n(10, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        if link.is_free()
                            && let Some((call, ack)) = acks.pop_front()
                        {
                            let mut out = [0_u8; PARAM_ACK_LEN];
                            let _ = ack.encode(&mut out);
                            return Ok(actions
                                .finish(link, call, DeviceOutcome::Succeeded, &out, "")
                                .is_ok());
                        }
                        if id_ann
                            .poll(&mut topics, link, (1, 0), now_ms, fns)
                            .unwrap_or(false)
                        {
                            return Ok(true);
                        }
                        Ok(health
                            .poll(&mut topics, link, (1, 1), now_ms, fns, || HealthBeacon {
                                uptime_ms: now_ms,
                                reset_reason: health_reset::POWER_ON,
                                boot_count: 1,
                                free_ram_kb: 320,
                                cpu_permille: 420,
                                temp_cdeg: 3_700,
                                active_drops: drops,
                                flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
                                    | (if live { HEALTH_FLAG_STREAMING } else { 0 }),
                            })
                            .unwrap_or(false))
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
            param_rev: params.revision(),
            clock_err_us: max_err,
        }
    })
}

struct SubReport {
    bid: usize,
    rx: MediaRxStats,
    port: PortStats,
    fw_ver: u32,
    corrupt: u32,
    clock_err_us: u64,
    lat_us: Vec<u64>,
}

fn spawn_subscriber(
    bid: usize,
    master: File,
    symlink_path: PathBuf,
    upgrade_v2: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<SubReport> {
    spawn(move || {
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<1>::new(&SUB_TOPICS[bid - 1]);
        let mut subs = Subscriptions::<1>::new(&SUB_SPECS);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();
        let mut id_ann = IdentityAnnouncer::with_config(
            descriptor_for(bid, 1, 0x1000_0000 + bid as u32),
            IdentityAnnounceConfig { reannounce_ms: 250 },
        );
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 150,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);

        let mut boot = Instant::now();
        let skew_ns = ((bid as u64) + 1) * 150_000_000_000;
        let (mut fw_ver, mut boot_count, mut reset_reason) = (1_u32, 1_u16, health_reset::POWER_ON);
        let (mut corrupt, mut max_err) = (0_u32, 0_u64);
        let mut lat_us = Vec::with_capacity(256);

        while !stop.load(Ordering::Relaxed) {
            // Simulated in-place OTA upgrade + reboot + PTY symlink re-enumeration!
            if fw_ver == 1 && upgrade_v2.load(Ordering::Acquire) {
                fw_ver = 2;
                boot_count = 2;
                reset_reason = health_reset::OTA;
                boot = Instant::now();
                let (new_master, new_slave) = pty();
                swap_symlink(&symlink_path, &new_slave);
                port.replace_port(PollPty::new(new_master));
                id_ann.set_firmware(2, 0x2000_0000 + bid as u32);
                health.trigger_now();
            }

            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = skew_ns + boot.elapsed().as_nanos() as u64;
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
                    let hus = orion_wire::ns_to_us_u64(
                        clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64),
                    );
                    if clock.is_settled() {
                        max_err = max_err.max(hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                        lat_us.push(hus.saturating_sub(header.ts_us));
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });

            let fns = clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64);
            let drops = port.stats().busy_drops;
            let locked = clock.is_locked();
            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        if id_ann
                            .poll(&mut topics, link, (0, 0), now_ms, fns)
                            .unwrap_or(false)
                        {
                            return Ok(true);
                        }
                        Ok(health
                            .poll(&mut topics, link, (0, 1), now_ms, fns, || HealthBeacon {
                                uptime_ms: now_ms,
                                reset_reason,
                                boot_count,
                                free_ram_kb: 240,
                                cpu_permille: 360,
                                temp_cdeg: 3_620,
                                active_drops: drops,
                                flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
                                    | HEALTH_FLAG_STREAMING,
                            })
                            .unwrap_or(false))
                    }
                    _ => Ok(false),
                })
            });
            std::thread::sleep(Duration::from_micros(250));
        }

        SubReport {
            bid,
            rx: stream.stats(),
            port: port.stats(),
            fw_ver,
            corrupt,
            clock_err_us: max_err,
            lat_us,
        }
    })
}

#[derive(Default)]
struct DirCounters {
    dir_len: AtomicU32,
    online: AtomicU32,
    joined: AtomicU32,
    version_changes: AtomicU32,
    reboots: AtomicU32,
    stale: AtomicU32,
    dead: AtomicU32,
    evicted: AtomicU32,
    cam_caps: AtomicU32,
    display_caps: AtomicU32,
    vision_caps: AtomicU32,
    malformed: AtomicU32,
}

type DirSnapshot = (Vec<(usize, u32, FleetNodeState)>, u32);

fn spawn_directory_host(
    sock: PathBuf,
    cnt: Arc<DirCounters>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<DirSnapshot> {
    spawn(move || {
        let host = Orion::connect(&Address::Local(sock), "fleet-dir").expect("dir connect");
        let mut readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("node.{b}.ctrl")).expect("sub ctrl"))
            .collect();
        let mut dir = FleetDirectory::<8>::with_config(FleetDirectoryConfig {
            stale_ms: 450,
            dead_ms: 900,
            evict_dead_ms: 1_200,
        });
        let mut topic_to_slot: [Option<usize>; BOARDS] = [None; BOARDS];
        let started = Instant::now();

        let record_event = |ev: FleetEvent, cnt: &DirCounters| match ev {
            FleetEvent::Joined { .. } => {
                cnt.joined.fetch_add(1, Ordering::Relaxed);
            }
            FleetEvent::VersionChanged { .. } => {
                cnt.version_changes.fetch_add(1, Ordering::Relaxed);
            }
            FleetEvent::Rebooted { .. } => {
                cnt.reboots.fetch_add(1, Ordering::Relaxed);
            }
            FleetEvent::StateChanged {
                to: FleetNodeState::Stale,
                ..
            } => {
                cnt.stale.fetch_add(1, Ordering::Relaxed);
            }
            FleetEvent::StateChanged {
                to: FleetNodeState::Dead,
                ..
            } => {
                cnt.dead.fetch_add(1, Ordering::Relaxed);
            }
            FleetEvent::Removed { .. } => {
                cnt.evicted.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        };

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
                    if s.field.0 == 0 {
                        match dir.observe_descriptor_bytes(now_ms, s.payload) {
                            Ok(ev) => {
                                let slot = match ev {
                                    FleetEvent::Joined { slot, .. }
                                    | FleetEvent::Rejoined { slot, .. }
                                    | FleetEvent::VersionChanged { slot, .. }
                                    | FleetEvent::Updated { slot, .. } => Some(slot),
                                    _ => None,
                                };
                                if let Some(sl) = slot {
                                    topic_to_slot[bid] = Some(sl);
                                }
                                record_event(ev, &cnt);
                            }
                            Err(_) => {
                                cnt.malformed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    } else if s.field.0 == 1
                        && let Some(slot) = topic_to_slot[bid]
                    {
                        match dir.observe_health_bytes(slot, now_ms, s.payload) {
                            Ok(ev) => record_event(ev, &cnt),
                            Err(_) => {
                                cnt.malformed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
            dir.poll(now_ms, |ev| {
                if let FleetEvent::Removed { slot, .. } = ev {
                    for s in &mut topic_to_slot {
                        if *s == Some(slot) {
                            *s = None;
                        }
                    }
                }
                record_event(ev, &cnt);
            });
            cnt.dir_len.store(dir.len() as u32, Ordering::Release);
            cnt.online
                .store(dir.count_online() as u32, Ordering::Release);
            cnt.cam_caps
                .store(dir.count_with_cap(CAP_CAMERA) as u32, Ordering::Release);
            cnt.display_caps
                .store(dir.count_with_cap(CAP_DISPLAY) as u32, Ordering::Release);
            cnt.vision_caps
                .store(dir.count_with_cap(CAP_VISION) as u32, Ordering::Release);
            std::thread::sleep(Duration::from_millis(5));
        }

        let mut remaining = Vec::new();
        for bid in 0..BOARDS {
            if let Some(slot) = dir.find_by_serial(FAMILY_CODE, &serial_for(bid))
                && let Some(e) = dir.get(slot)
            {
                remaining.push((bid, e.descriptor.firmware_version, e.state));
            }
        }
        (remaining, dir.len() as u32)
    })
}

fn run_directory_soak(print_report: bool) {
    let scratch = dir("fleet-dir");
    let mut links = Vec::with_capacity(SUBS);
    let mut masters = Vec::with_capacity(SUBS);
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

    let cnt = Arc::new(DirCounters::default());
    let dir_stop = Arc::new(AtomicBool::new(false));
    let dir_h = spawn_directory_host(sock.clone(), Arc::clone(&cnt), Arc::clone(&dir_stop));

    let prod_ready = Arc::new(AtomicBool::new(false));
    let stream_on = Arc::new(AtomicBool::new(false));
    let prod_stop = Arc::new(AtomicBool::new(false));
    let prod_h = spawn_producer(
        tcp_addr,
        Arc::clone(&prod_ready),
        Arc::clone(&stream_on),
        Arc::clone(&prod_stop),
    );

    let sub_stops: Vec<_> = (0..SUBS)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    let sub_upgrades: Vec<_> = (0..SUBS)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    let mut m_iter = masters.into_iter();
    let [m1, m2, m3, m4] = std::array::from_fn(|_| m_iter.next().unwrap());

    // Wave 1: Boards 0, 1, 2 join dynamically.
    let s1_h = spawn_subscriber(
        1,
        m1,
        links[0].clone(),
        Arc::clone(&sub_upgrades[0]),
        Arc::clone(&sub_stops[0]),
    );
    let s2_h = spawn_subscriber(
        2,
        m2,
        links[1].clone(),
        Arc::clone(&sub_upgrades[1]),
        Arc::clone(&sub_stops[1]),
    );
    until("Wave 1 (3 boards) discovered by hardware serial", || {
        (prod_ready.load(Ordering::Acquire)
            && cnt.dir_len.load(Ordering::Acquire) == 3
            && cnt.online.load(Ordering::Acquire) == 3
            && cnt.cam_caps.load(Ordering::Acquire) == 1
            && cnt.display_caps.load(Ordering::Acquire) == 1
            && cnt.vision_caps.load(Ordering::Acquire) == 1)
            .then_some(())
    });

    // Start 60 Hz BTC4 streaming!
    stream_on.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(250));

    // Wave 2: Boards 3 & 4 join dynamically mid-stream!
    let s3_h = spawn_subscriber(
        3,
        m3,
        links[2].clone(),
        Arc::clone(&sub_upgrades[2]),
        Arc::clone(&sub_stops[2]),
    );
    let s4_h = spawn_subscriber(
        4,
        m4,
        links[3].clone(),
        Arc::clone(&sub_upgrades[3]),
        Arc::clone(&sub_stops[3]),
    );
    until("Wave 2 (all 5 boards) online in FleetDirectory", || {
        (cnt.dir_len.load(Ordering::Acquire) == 5
            && cnt.online.load(Ordering::Acquire) == 5
            && cnt.joined.load(Ordering::Acquire) == 5)
            .then_some(())
    });
    std::thread::sleep(Duration::from_millis(450));

    // Wave 3: Live ParamTable re-tune on Board 0 + OTA v1->v2 upgrade & PTY swap on Boards 1 & 2!
    let ctl = Orion::connect(&Address::Local(sock), "dir-ctl").expect("ctl");
    let mut pbuf = [0_u8; 32];
    let mut w = ParamSetWriter::new(&mut pbuf, 1).expect("pw");
    w.push_u32(1, 10).expect("kf=10");
    let (out, _) = call_action_bytes(&ctl, "mcu-0", "set_params", w.as_bytes());
    let ack = ParamAck::decode(&out).expect("ack");
    assert_eq!(
        (ack.status, ack.current_revision),
        (ParamStatus::Applied, 1)
    );
    drop(ctl);

    let ota_t0 = Instant::now();
    sub_upgrades[0].store(true, Ordering::Release);
    sub_upgrades[1].store(true, Ordering::Release);
    until(
        "Boards 1 & 2 OTA v1->v2 VersionChanged in place (still 5 entries)",
        || {
            (cnt.version_changes.load(Ordering::Acquire) >= 2
                && cnt.reboots.load(Ordering::Acquire) >= 2
                && cnt.dir_len.load(Ordering::Acquire) == 5)
                .then_some(())
        },
    );
    let ota_discover_ms = ota_t0.elapsed().as_secs_f64() * 1_000.0;

    // Wave 4: Boards 3 & 4 leave -> Stale -> Dead -> auto-evicted (0 stale entries)!
    let leave_t0 = Instant::now();
    sub_stops[2].store(true, Ordering::Release);
    sub_stops[3].store(true, Ordering::Release);
    let r3 = s3_h.join().expect("s3 join");
    let r4 = s4_h.join().expect("s4 join");
    until(
        "Boards 3 & 4 auto-evicted (len=3, online=3, evicted=2)",
        || {
            (cnt.evicted.load(Ordering::Acquire) == 2
                && cnt.dir_len.load(Ordering::Acquire) == 3
                && cnt.online.load(Ordering::Acquire) == 3)
                .then_some(())
        },
    );
    let evict_ms = leave_t0.elapsed().as_secs_f64() * 1_000.0;

    // Stop remaining Boards 0, 1, 2 and directory host.
    prod_stop.store(true, Ordering::Release);
    sub_stops[0].store(true, Ordering::Release);
    sub_stops[1].store(true, Ordering::Release);
    dir_stop.store(true, Ordering::Release);

    let prod = prod_h.join().expect("prod join");
    let r1 = s1_h.join().expect("s1 join");
    let r2 = s2_h.join().expect("s2 join");
    let (remaining, final_len) = dir_h.join().expect("dir join");

    let td0 = Instant::now();
    drop(logic);
    board.stop();
    let teardown_ms = td0.elapsed().as_secs_f64() * 1_000.0;

    if print_report {
        println!("\n=== 5-Board FleetDirectory Dynamic Join / OTA-v2 / Leave Soak ===");
        println!(
            "  Directory: joined={} ver_changes={} reboots={} stale={} dead={} evicted={} final_len={} malformed={}",
            cnt.joined.load(Ordering::Relaxed),
            cnt.version_changes.load(Ordering::Relaxed),
            cnt.reboots.load(Ordering::Relaxed),
            cnt.stale.load(Ordering::Relaxed),
            cnt.dead.load(Ordering::Relaxed),
            cnt.evicted.load(Ordering::Relaxed),
            final_len,
            cnt.malformed.load(Ordering::Relaxed),
        );
        println!(
            "  Timings: OTA-v2+PTY-swap discovery={ota_discover_ms:.1} ms | leave->evict={evict_ms:.1} ms | teardown={teardown_ms:.1} ms"
        );
        println!(
            "  Producer: tx={} frames ({} KF) rev={} busy_drops={} ClockSync err<={} us",
            prod.tx.frames_sent,
            prod.tx.keyframes_sent,
            prod.param_rev,
            prod.port.busy_drops,
            prod.clock_err_us
        );
        for s in [&r1, &r2, &r3, &r4] {
            let l = summarize_latencies(s.lat_us.clone());
            println!(
                "  Sub {} (fw v{}): rx={} ({} KF) corrupt={} busy_drops={} | lat {} | ClockSync err<={} us",
                s.bid,
                s.fw_ver,
                s.rx.frames_delivered,
                s.rx.keyframes_delivered,
                s.corrupt,
                s.port.busy_drops,
                l,
                s.clock_err_us
            );
        }
    }

    assert_eq!(cnt.malformed.load(Ordering::Relaxed), 0);
    assert_eq!(final_len, 3, "0 stale entries remaining after 2 leaves");
    assert_eq!(
        remaining,
        vec![
            (0, 1, FleetNodeState::Online),
            (1, 2, FleetNodeState::Online),
            (2, 2, FleetNodeState::Online),
        ]
    );
    assert_eq!(
        (prod.param_rev, prod.port.busy_drops, prod.port.rx_errors),
        (1, 0, 0)
    );
    assert!(prod.tx.frames_sent >= 60 && prod.clock_err_us < 50_000);
    for s in [&r1, &r2, &r3, &r4] {
        assert_eq!(
            (s.corrupt, s.rx.malformed_chunks, s.port.busy_drops),
            (0, 0, 0)
        );
        assert!(s.rx.frames_delivered >= 10 && s.rx.keyframes_delivered >= 1);
        assert!(s.clock_err_us < 50_000);
    }
    assert_eq!((r1.fw_ver, r2.fw_ver, r3.fw_ver, r4.fw_ver), (2, 2, 1, 1));
    assert!(teardown_ms < 2_000.0);
}

#[test]
fn five_board_fleet_directory_dynamic_join_ota_version_and_leave_soak() {
    run_directory_soak(false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_fleet_directory_soak() {
    run_directory_soak(true);
}
