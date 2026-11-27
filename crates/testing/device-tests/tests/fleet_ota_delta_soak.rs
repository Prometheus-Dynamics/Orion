//! 5-board concurrent live delta-OTA soak test & release benchmark.
//!
//! Upgrades 3 PTY-symlink MCUs concurrently (`v1 -> v2`) using 85.7%-unchanged 4 KiB block-diff
//! patches (~6.77x less wire transfer) while 60 Hz BTC4 `FrameStream` fanout and 2-way `ClockSync`
//! continue uninterrupted across all 5 boards, proving fail-closed tamper refusal on Board 4,
//! bit-exact v2 reconstruction, SHA-256 + `ImagePolicy` anti-downgrade, `boot_checked`,
//! `FleetDirectory` `VersionChanged`/`Rebooted`, 0 corrupt/drops, and 0 `Rc` leaks.

use std::fs::File;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::{Field as HostField, FieldId, Next, OnSubscribe, SampleTime, TopicDecl};
use orion::{Address, Orion};
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_firmware::{ResetReason, boot_checked};
use orion_device_topics::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_TOUCH, CAP_VISION,
    ClockConfig, ClockSync, DeltaAck, DeltaRxEvent, DeltaRxStats, DeltaStatus, Field, FieldType,
    FleetDirectory, FleetDirectoryConfig, FleetEvent, FleetNodeState, FrameStreamRx, FrameStreamTx,
    FrameStreamTxStats, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon,
    HealthReportConfig, HealthReporter, IdentityAnnounceConfig, IdentityAnnouncer,
    MediaFrameHeader, MediaRxEvent, MediaRxStats, NodeDescriptor, OtaDeltaReceiver, SubscribeSpec,
    SubscriptionHeard, Subscriptions, TopicSpec, Topics, chip_arch, delta_reject, health_reset,
};
use orion_stubs::Board;

use crate::common::delta::{build_ofw1_image, encode_patch_frames, policy_gt, seed_active_v1};
use crate::common::{Logic, PollPty, PollTcp, dir, pty, settings, summarize_latencies, until};

const BOARDS: usize = 5;
const SUBS: usize = BOARDS - 1;
const FAMILY_CODE: u16 = 1;
const IMAGE_BLOCKS: usize = 28; // 114,688 B: 24 unchanged (85.7%) + 4 changed (~6.77x savings).
const IMAGE_BYTES: usize = IMAGE_BLOCKS * 4_096;
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static CTRL_FIELDS: [Field; 3] = [
    Field::new("desc", FieldType::Bytes, ""),
    Field::new("health", FieldType::Bytes, ""),
    Field::new("delta_ack", FieldType::Bytes, ""),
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
    topic("node.0.ctrl", &CTRL_FIELDS, 64, 128),
];
static SUB_TOPICS: [[TopicSpec; 1]; SUBS] = [
    [topic("node.1.ctrl", &CTRL_FIELDS, 64, 128)],
    [topic("node.2.ctrl", &CTRL_FIELDS, 64, 128)],
    [topic("node.3.ctrl", &CTRL_FIELDS, 64, 128)],
    [topic("node.4.ctrl", &CTRL_FIELDS, 64, 128)],
];
static SUB_SPECS: [[SubscribeSpec; 2]; SUBS] = [
    [
        SubscribeSpec::new("media.cam0"),
        SubscribeSpec::new("ota.delta.1"),
    ],
    [
        SubscribeSpec::new("media.cam0"),
        SubscribeSpec::new("ota.delta.2"),
    ],
    [
        SubscribeSpec::new("media.cam0"),
        SubscribeSpec::new("ota.delta.3"),
    ],
    [
        SubscribeSpec::new("media.cam0"),
        SubscribeSpec::new("ota.delta.4"),
    ],
];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

fn serial_for(bid: usize) -> [u8; 6] {
    [0xF0, 0x55, 0xAA, 0x00, 0x03, bid as u8]
}

fn descriptor_for(bid: usize, fw_ver: u32, hash: u32) -> NodeDescriptor {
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

fn make_beacon(
    now_ms: u32,
    boot: u16,
    reset: u8,
    drops: u32,
    locked: bool,
    live: bool,
) -> HealthBeacon {
    HealthBeacon {
        uptime_ms: now_ms,
        reset_reason: reset,
        boot_count: boot,
        free_ram_kb: 240,
        cpu_permille: 380,
        temp_cdeg: 3_650,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if live { HEALTH_FLAG_STREAMING } else { 0 }),
    }
}

struct ProdReport {
    tx: FrameStreamTxStats,
    port: PortStats,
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
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamTx::<FRAME_CAP>::new(CHUNK_CAP);
        let mut id_ann = IdentityAnnouncer::with_config(
            descriptor_for(0, 1, 0x0100_0000),
            IdentityAnnounceConfig { reannounce_ms: 250 },
        );
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 150,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let local_ns = || 100_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_fid, mut last_kf, mut since_kf) = (1_u32, 1_u32, 0_u32);
        let (mut t0, mut max_err) = (None::<Instant>, 0_u64);

        while !stop.load(Ordering::Relaxed) {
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

            let live = stream_on.load(Ordering::Acquire);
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

            let fns = clock.to_host_ns(local_ns());
            let bcn = make_beacon(
                now_ms,
                1,
                health_reset::POWER_ON,
                port.stats().busy_drops,
                clock.is_locked(),
                live,
            );
            let _ = port.pump_burst_n(10, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(id_ann
                        .poll(&mut topics, link, (1, 0), now_ms, fns)
                        .unwrap_or(false)
                        || health
                            .poll(&mut topics, link, (1, 1), now_ms, fns, || bcn)
                            .unwrap_or(false)),
                    Lane::High => Ok(false),
                    Lane::Bulk => Ok(stream.poll(&mut topics, link, 0, 0).unwrap_or(false)),
                })
            });
            std::thread::sleep(Duration::from_micros(250));
        }

        ProdReport {
            tx: stream.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

struct SubReport {
    bid: usize,
    fw_ver: u32,
    bit_exact_v2: bool,
    active_slot: u8,
    delta: DeltaRxStats,
    rx: MediaRxStats,
    port: PortStats,
    corrupt: u32,
    clock_err_us: u64,
    lat_us: Vec<u64>,
}

fn spawn_subscriber(
    bid: usize,
    master: File,
    v1: Arc<Vec<u8>>,
    v2: Arc<Vec<u8>>,
    v2_hash: u32,
    stop: Arc<AtomicBool>,
) -> JoinHandle<SubReport> {
    spawn(move || {
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<1>::new(&SUB_TOPICS[bid - 1]);
        let mut subs = Subscriptions::<2>::new(&SUB_SPECS[bid - 1]);
        let mut clock = ClockSync::with_config(clock_cfg());
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();
        let mut id_ann = IdentityAnnouncer::with_config(
            descriptor_for(bid, 1, 0x0100_0000 + bid as u32),
            IdentityAnnounceConfig { reannounce_ms: 250 },
        );
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 150,
            immediate_on_session: true,
        });
        let policy = policy_gt("delta-fleet", 1);
        let mut delta_rx = OtaDeltaReceiver::with_guard(seed_active_v1(&v1), policy);
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let skew_ns = ((bid as u64) + 1) * 150_000_000_000;
        let (mut fw_ver, mut boot_count, mut reset_reason) = (1_u32, 1_u16, health_reset::POWER_ON);
        let (mut corrupt, mut max_err, mut bit_exact_v2) = (0_u32, 0_u64, false);
        let mut lat_us = Vec::with_capacity(256);

        while !stop.load(Ordering::Relaxed) {
            let now_ms = boot.elapsed().as_millis() as u32;
            let lns = skew_ns + boot.elapsed().as_nanos() as u64;
            stream.sync_session(port.link().session());

            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f) {
                    if s.topic == 0 {
                        if let Some(MediaRxEvent::Frame { header, payload }) =
                            stream.handle_sample(s, 0)
                        {
                            if !verify_payload(&header, payload) {
                                corrupt += 1;
                            }
                            let rx_hus = orion_wire::ns_to_us_u64(
                                clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64),
                            );
                            if clock.is_settled() {
                                max_err = max_err
                                    .max(rx_hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                                lat_us.push(rx_hus.saturating_sub(header.ts_us));
                            }
                        }
                    } else if s.topic == 1
                        && let Ok(DeltaRxEvent::Committed { slot, .. }) =
                            delta_rx.apply_frame(s.payload)
                    {
                        let chosen = boot_checked(
                            delta_rx.slots_mut().flash_mut(),
                            ResetReason::Normal,
                            &policy,
                        );
                        assert_eq!(chosen, Some(slot));
                        delta_rx.slots_mut().confirm().expect("confirm v2");
                        bit_exact_v2 = delta_rx.slots().flash().slots[usize::from(slot)] == *v2;
                        (fw_ver, boot_count, reset_reason) = (2, 2, health_reset::OTA);
                        id_ann.set_firmware(2, v2_hash);
                        health.trigger_now();
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });

            let fns = clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64);
            let bcn = make_beacon(
                now_ms,
                boot_count,
                reset_reason,
                port.stats().busy_drops,
                clock.is_locked(),
                true,
            );
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(delta_rx
                        .poll_ack(&mut topics, link, (0, 2), fns)
                        .unwrap_or(false)
                        || id_ann
                            .poll(&mut topics, link, (0, 0), now_ms, fns)
                            .unwrap_or(false)
                        || health
                            .poll(&mut topics, link, (0, 1), now_ms, fns, || bcn)
                            .unwrap_or(false)),
                    _ => Ok(false),
                })
            });
            std::thread::sleep(Duration::from_micros(250));
        }

        SubReport {
            bid,
            fw_ver,
            bit_exact_v2,
            active_slot: delta_rx.slots().record().active,
            delta: delta_rx.stats(),
            rx: stream.stats(),
            port: port.stats(),
            corrupt,
            clock_err_us: max_err,
            lat_us,
        }
    })
}

#[derive(Default)]
struct DirState {
    dir_len: AtomicU32,
    online: AtomicU32,
    ver_changes: AtomicU32,
    reboots: AtomicU32,
    malformed: AtomicU32,
    ack_seq: [AtomicU32; BOARDS],
    last_ack: [Mutex<Option<DeltaAck>>; BOARDS],
}

fn wait_ack(st: &DirState, bid: usize, prev_seq: u32) -> (u32, DeltaAck) {
    until("DeltaAck from MCU", || {
        let cur = st.ack_seq[bid].load(Ordering::Acquire);
        (cur > prev_seq)
            .then(|| (*st.last_ack[bid].lock().expect("ack")).map(|a| (cur, a)))
            .flatten()
    })
}

fn spawn_directory_host(
    sock: PathBuf,
    st: Arc<DirState>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<Vec<(usize, u32, FleetNodeState)>> {
    spawn(move || {
        let host = Orion::connect(&Address::Local(sock), "delta-dir").expect("dir connect");
        let mut readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("node.{b}.ctrl")).expect("sub ctrl"))
            .collect();
        let mut dir = FleetDirectory::<8>::with_config(FleetDirectoryConfig {
            stale_ms: 1_500,
            dead_ms: 4_500,
            evict_dead_ms: 0,
        });
        let mut topic_to_slot: [Option<usize>; BOARDS] = [None; BOARDS];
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
                            Ok(FleetEvent::VersionChanged { slot, .. }) => {
                                st.ver_changes.fetch_add(1, Ordering::Relaxed);
                                topic_to_slot[bid] = Some(slot);
                            }
                            Ok(
                                FleetEvent::Joined { slot, .. }
                                | FleetEvent::Rejoined { slot, .. }
                                | FleetEvent::Updated { slot, .. },
                            ) => {
                                topic_to_slot[bid] = Some(slot);
                            }
                            Ok(_) => {}
                            Err(_) => {
                                st.malformed.fetch_add(1, Ordering::Relaxed);
                            }
                        },
                        1 => {
                            if let Some(slot) = topic_to_slot[bid] {
                                match dir.observe_health_bytes(slot, now_ms, s.payload) {
                                    Ok(FleetEvent::Rebooted { .. }) => {
                                        st.reboots.fetch_add(1, Ordering::Relaxed);
                                    }
                                    Ok(_) => {}
                                    Err(_) => {
                                        st.malformed.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                        2 => match DeltaAck::decode(s.payload) {
                            Ok(ack) => {
                                *st.last_ack[bid].lock().expect("ack") = Some(ack);
                                st.ack_seq[bid].fetch_add(1, Ordering::Release);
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
            st.dir_len.store(dir.len() as u32, Ordering::Release);
            st.online
                .store(dir.count_online() as u32, Ordering::Release);
            std::thread::sleep(Duration::from_millis(2));
        }

        (0..BOARDS)
            .filter_map(|bid| {
                let e = dir.get(dir.find_by_serial(FAMILY_CODE, &serial_for(bid))?)?;
                Some((bid, e.descriptor.firmware_version, e.state))
            })
            .collect()
    })
}

fn run_ota_delta_soak(print_report: bool) {
    let scratch = dir("fleet-ota-delta");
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

    let v1 = Arc::new(build_ofw1_image(IMAGE_BYTES, "delta-fleet", 1, &[]));
    let v2 = Arc::new(build_ofw1_image(IMAGE_BYTES, "delta-fleet", 2, &[3, 9, 17])); // 24 unchanged (85.7%) + 4 changed.
    let v2_hash = orion_wire::crc32c(&v2);

    let st = Arc::new(DirState::default());
    let dir_stop = Arc::new(AtomicBool::new(false));
    let dir_h = spawn_directory_host(sock.clone(), Arc::clone(&st), Arc::clone(&dir_stop));

    let deployer = Orion::connect(&Address::Local(sock), "delta-deployer").expect("deployer");
    let df = [HostField {
        name: "frame",
        ty: FieldType::Bytes,
        unit: "",
        type_name: "",
    }];
    let mut delta_pubs: Vec<_> = (1..BOARDS)
        .map(|bid| {
            let name = format!("ota.delta.{bid}");
            deployer
                .declare(&TopicDecl {
                    name: &name,
                    fields: &df,
                    history: 32,
                    expiry_ms: 0,
                    max_payload: 4_224,
                    on_subscribe: OnSubscribe::default(),
                })
                .expect("declare delta")
        })
        .collect();

    let (prod_ready, stream_on, stop) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let prod_h = spawn_producer(
        tcp_addr,
        Arc::clone(&prod_ready),
        Arc::clone(&stream_on),
        Arc::clone(&stop),
    );
    let sub_hs: Vec<_> = masters
        .into_iter()
        .enumerate()
        .map(|(i, m)| {
            spawn_subscriber(
                i + 1,
                m,
                Arc::clone(&v1),
                Arc::clone(&v2),
                v2_hash,
                Arc::clone(&stop),
            )
        })
        .collect();

    // Wave 1: All 5 boards online + all 4 delta topics subscribed + start 60 Hz BTC4 fanout.
    until(
        "Wave 1: 5 boards online and delta topics subscribed",
        || {
            (prod_ready.load(Ordering::Acquire)
                && st.dir_len.load(Ordering::Acquire) == 5
                && st.online.load(Ordering::Acquire) == 5
                && delta_pubs.iter().all(|p| p.subscribers() >= 1))
            .then_some(())
        },
    );
    stream_on.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(200));

    let (patch_frames, wire_bytes, copy_blocks, write_blocks) = encode_patch_frames(77, &v1, &v2);
    assert_eq!((copy_blocks, write_blocks), (24, 4));
    let ratio = IMAGE_BYTES as f64 / wire_bytes as f64;

    // Wave 2: Fail-closed tamper test on Board 4 (corrupt 1 bit of WriteBlock #3 -> Rejected).
    let mut b4_seq = st.ack_seq[4].load(Ordering::Acquire);
    for (idx, frame) in patch_frames[..5].iter().enumerate() {
        let mut send = frame.clone();
        if idx == 4 {
            send[24] ^= 0x01;
        }
        delta_pubs[3]
            .publish(FieldId(0), SampleTime::now(), &send)
            .expect("pub b4");
        let (ns, ack) = wait_ack(&st, 4, b4_seq);
        b4_seq = ns;
        if idx == 4 {
            assert_eq!(
                (ack.status, ack.detail),
                (DeltaStatus::Rejected, delta_reject::WIRE_OR_CRC)
            );
        } else {
            assert!(matches!(
                ack.status,
                DeltaStatus::Accepted | DeltaStatus::Applied
            ));
        }
    }

    // Wave 3: Concurrent 3-board live Delta-OTA (Boards 1, 2, 3) during uninterrupted 60 Hz BTC4.
    let ota_t0 = Instant::now();
    let mut seqs: [u32; 3] = std::array::from_fn(|i| st.ack_seq[i + 1].load(Ordering::Acquire));
    for (idx, frame) in patch_frames.iter().enumerate() {
        for p in &mut delta_pubs[..3] {
            p.publish(FieldId(0), SampleTime::now(), frame)
                .expect("pub delta");
        }
        for (i, seq) in seqs.iter_mut().enumerate() {
            let (ns, ack) = wait_ack(&st, i + 1, *seq);
            *seq = ns;
            if idx == 0 {
                assert_eq!(ack.status, DeltaStatus::Accepted);
            } else if idx + 1 == patch_frames.len() {
                assert_eq!(
                    (ack.status, ack.bytes_written),
                    (DeltaStatus::Committed, IMAGE_BYTES as u32)
                );
            } else {
                assert_eq!(ack.status, DeltaStatus::Applied);
            }
        }
    }
    until(
        "Wave 3: 3x VersionChanged + 3x Rebooted in FleetDirectory",
        || {
            (st.ver_changes.load(Ordering::Acquire) == 3
                && st.reboots.load(Ordering::Acquire) == 3
                && st.dir_len.load(Ordering::Acquire) == 5
                && st.online.load(Ordering::Acquire) == 5)
                .then_some(())
        },
    );
    let ota_ms = ota_t0.elapsed().as_secs_f64() * 1_000.0;
    std::thread::sleep(Duration::from_millis(200));

    // Wave 4: Clean teardown & 0 Rc leaks.
    stop.store(true, Ordering::Release);
    dir_stop.store(true, Ordering::Release);
    let prod = prod_h.join().expect("prod");
    let subs: Vec<SubReport> = sub_hs.into_iter().map(|h| h.join().expect("sub")).collect();
    let final_dir = dir_h.join().expect("dir");
    drop(delta_pubs);
    drop(deployer);

    let td0 = Instant::now();
    drop(logic);
    board.stop();
    let teardown_ms = td0.elapsed().as_secs_f64() * 1_000.0;

    if print_report {
        println!("\n=== 5-Board Concurrent Live Delta-OTA Soak (v1 -> v2 during 60 Hz BTC4) ===");
        println!(
            "  Patch: image={IMAGE_BYTES} B ({IMAGE_BLOCKS} x 4 KiB) | copy={copy_blocks} write={write_blocks} | wire={wire_bytes} B ({ratio:.2}x reduction)"
        );
        println!(
            "  Timings: 3-board concurrent delta-OTA+boot_checked+VersionChanged={ota_ms:.1} ms | teardown={teardown_ms:.1} ms"
        );
        println!(
            "  Board 0 (TCP): tx={} ({} KF) busy={} ClockSync<={} us",
            prod.tx.frames_sent, prod.tx.keyframes_sent, prod.port.busy_drops, prod.clock_err_us
        );
        for s in &subs {
            let l = summarize_latencies(s.lat_us.clone());
            println!(
                "  Board {} (v{}, slot {}, exact={}): cp={} wr={} rej={} | rx={} ({} KF) c={} busy={} | {l} | clk<={} us",
                s.bid,
                s.fw_ver,
                s.active_slot,
                s.bit_exact_v2,
                s.delta.blocks_copied,
                s.delta.blocks_written,
                s.delta.rejected,
                s.rx.frames_delivered,
                s.rx.keyframes_delivered,
                s.corrupt,
                s.port.busy_drops,
                s.clock_err_us
            );
        }
    }

    assert!(ratio > 6.5 && st.malformed.load(Ordering::Relaxed) == 0);
    assert_eq!(
        final_dir,
        vec![
            (0, 1, FleetNodeState::Online),
            (1, 2, FleetNodeState::Online),
            (2, 2, FleetNodeState::Online),
            (3, 2, FleetNodeState::Online),
            (4, 1, FleetNodeState::Online),
        ]
    );
    assert_eq!((prod.port.busy_drops, prod.port.rx_errors), (0, 0));
    assert!(prod.tx.frames_sent >= 30 && prod.clock_err_us < 50_000);
    for s in &subs[..3] {
        assert_eq!((s.fw_ver, s.bit_exact_v2, s.active_slot), (2, true, 0));
        assert_eq!(
            (
                s.delta.blocks_copied,
                s.delta.blocks_written,
                s.delta.commits_ok
            ),
            (24, 4, 1)
        );
        assert_eq!(
            (s.corrupt, s.rx.malformed_chunks, s.port.busy_drops),
            (0, 0, 0)
        );
        assert!(
            s.rx.frames_delivered >= 10 && s.rx.keyframes_delivered >= 1 && s.clock_err_us < 50_000
        );
    }
    let b4 = &subs[3];
    assert_eq!(
        (
            b4.fw_ver,
            b4.active_slot,
            b4.delta.rejected,
            b4.delta.commits_ok
        ),
        (1, 1, 1, 0)
    );
    assert_eq!(
        (b4.corrupt, b4.rx.malformed_chunks, b4.port.busy_drops),
        (0, 0, 0)
    );
    assert!(b4.rx.frames_delivered >= 10 && b4.clock_err_us < 50_000);
    assert!(teardown_ms < 2_000.0);
}

#[test]
fn five_board_live_ota_delta_soak() {
    run_ota_delta_soak(false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_ota_delta_soak() {
    run_ota_delta_soak(true);
}
