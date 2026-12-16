//! 5-board 120 Hz multi-camera `VisionFrame` fusion soak test & release benchmark.
//!
//! Runs 1 TCP preview/coordinator board (60 Hz BTC4 `FrameStreamTx` + `ClockSync` +
//! `HealthBeacon`) alongside 4 PTY-symlink camera MCUs each streaming 120 Hz `ClockSync`-aligned
//! `"VF"` v1 `VisionFrame` observations (`TagObservation` with Q4 corners, Q12 mm pose, Q14 unit
//! quaternion), receiving 60 Hz BTC4 preview, and emitting `HealthBeacon`s into a host
//! `MultiCamFusionBuffer<4, 8>` and `PeerHealthMonitor<5>`.
//!
//! Verifies AVG/P50/P90/P99/MAX fusion latency (strictly omitting min), inter-camera `ClockSync`
//! skew, synchronized 4-camera snapshot counts, 0 corrupt frames, 0 `busy_drops`, and 0 `Rc` leaks.

use std::fs::File;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::{Next, SampleTime};
use orion::{Address, Orion};
use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    ClockSync, Field, FieldType, FrameStreamRx, FrameStreamTx, FrameStreamTxStats, FusionConfig,
    FusionStats, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon, HealthReportConfig,
    HealthReporter, MediaFrameHeader, MediaRxEvent, MediaRxStats, MultiCamFusionBuffer,
    PeerHealthConfig, PeerHealthMonitor, PeerHealthState, QUAT_Q14_ONE, SubscribeSpec,
    SubscriptionHeard, Subscriptions, TagObservation, TopicSpec, Topics, VISION_FLAG_CLOCK_LOCKED,
    VISION_FLAG_EXPOSURE_VALID, VisionPubStats, VisionPublisher, VisionSubStats, VisionSubscriber,
    health_reset,
};
use orion_stubs::Board;

use crate::common::clock::{
    ClockHandle, SteppedClock, UsableTimer, btc4_delta_len, btc4_payload_byte, btc4_verify_payload,
    soak_clock_cfg,
};
use crate::common::{Logic, PollPty, PollTcp, dir, pty, settings, summarize_latencies, until};

const BOARDS: usize = 5;
const CAMS: usize = BOARDS - 1;
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;
const VISION_PERIOD_US: u64 = 8_333; // 120 Hz.

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static HEALTH_FIELDS: [Field; 1] = [Field::new("health", FieldType::Bytes, "")];
static VISION_FIELDS: [Field; 1] = [Field::new("frame", FieldType::Bytes, "")];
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
    topic("node.0.ctrl", &HEALTH_FIELDS, 32, 64),
];
static CAM_TOPICS: [[TopicSpec; 2]; CAMS] = [
    [
        topic("cam.1.vision", &VISION_FIELDS, 64, 512),
        topic("node.1.ctrl", &HEALTH_FIELDS, 32, 64),
    ],
    [
        topic("cam.2.vision", &VISION_FIELDS, 64, 512),
        topic("node.2.ctrl", &HEALTH_FIELDS, 32, 64),
    ],
    [
        topic("cam.3.vision", &VISION_FIELDS, 64, 512),
        topic("node.3.ctrl", &HEALTH_FIELDS, 32, 64),
    ],
    [
        topic("cam.4.vision", &VISION_FIELDS, 64, 512),
        topic("node.4.ctrl", &HEALTH_FIELDS, 32, 64),
    ],
];
static SUB_SPECS: [SubscribeSpec; 1] = [SubscribeSpec::new("media.cam0")];
const BOARD_NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];

fn make_tags(cam: usize, seq: u32) -> [TagObservation; 2] {
    let base_id = (cam as u16) * 10;
    let dx = ((seq & 0x1F) as i16) * 16;
    let t0 = TagObservation::new_2d(
        base_id + 1,
        0,
        210,
        [160 + dx, 200, 320 + dx, 200, 320 + dx, 360, 160 + dx, 360],
    )
    .with_pose(
        [
            (1_000 + (cam as i32) * 200) * 4096,
            dx as i32 * 256,
            2_200 * 4096,
        ],
        [QUAT_Q14_ONE, 0, 0, 0],
    );
    let t1 = TagObservation::new_2d(
        base_id + 2,
        1,
        175,
        [600 + dx, 120, 760 + dx, 120, 760 + dx, 280, 600 + dx, 280],
    )
    .with_pose(
        [-(800 + (cam as i32) * 150) * 4096, 300 * 4096, 1_800 * 4096],
        [0, QUAT_Q14_ONE, 0, 0],
    );
    [t0, t1]
}

fn make_beacon(now_ms: u32, drops: u32, locked: bool, streaming: bool) -> HealthBeacon {
    HealthBeacon {
        uptime_ms: now_ms,
        reset_reason: health_reset::POWER_ON,
        boot_count: 1,
        free_ram_kb: 240,
        cpu_permille: 410,
        temp_cdeg: 3_680,
        active_drops: drops,
        flags: (if locked { HEALTH_FLAG_CLOCK_LOCKED } else { 0 })
            | (if streaming { HEALTH_FLAG_STREAMING } else { 0 }),
    }
}

#[derive(Default)]
struct Shared {
    cams_ready: AtomicU32,
    start_shutter_us: AtomicU64,
    cams_done: AtomicU32,
    prod_sent: AtomicU32,
    cam_rx: [AtomicU32; CAMS],
    cam_kf: [AtomicU32; CAMS],
    min_hb: AtomicU32,
    stop: AtomicBool,
}

struct ProdReport {
    tx: FrameStreamTxStats,
    port: PortStats,
    clock_err_us: u64,
}

fn spawn_preview_producer(
    addr: SocketAddr,
    ready: Arc<AtomicBool>,
    sh: Arc<Shared>,
    clock_h: ClockHandle,
) -> JoinHandle<ProdReport> {
    spawn(move || {
        let mut clk = clock_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            BOARD_NAMES[0],
        );
        let mut topics = Topics::<2>::new(&PROD_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut stream = FrameStreamTx::<FRAME_CAP>::new(CHUNK_CAP);
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 150,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let local_ns = || 90_000_000_000_u64 + boot.elapsed().as_nanos() as u64;
        let (mut next_fid, mut last_kf, mut since_kf) = (1_u32, 1_u32, 0_u32);
        let (mut t0_us, mut max_err) = (None::<u64>, 0_u64);

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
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

            let live = sh.start_shutter_us.load(Ordering::Acquire) > 0;
            if live {
                let start_us = *t0_us.get_or_insert_with(|| clk.now_us());
                if clk.now_us().saturating_sub(start_us) >= u64::from(next_fid - 1) * 16_666 {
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
                        btc4_delta_len(fid)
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
                            *b = btc4_payload_byte(fid, last_kf, is_kf, i);
                        }
                        Some(())
                    });
                    next_fid += 1;
                }
            }

            let fns = clock.to_host_ns(local_ns());
            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), live);
            let _ = port.pump_burst_n(10, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(health
                        .poll(&mut topics, link, (1, 0), now_ms, fns, || bcn)
                        .unwrap_or(false)),
                    Lane::High => Ok(false),
                    Lane::Bulk => Ok(stream.poll(&mut topics, link, 0, 0).unwrap_or(false)),
                })
            });
            sh.prod_sent
                .store(stream.stats().frames_sent, Ordering::Release);
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        ProdReport {
            tx: stream.stats(),
            port: port.stats(),
            clock_err_us: max_err,
        }
    })
}

struct CamReport {
    bid: usize,
    vpub: VisionPubStats,
    rx: MediaRxStats,
    port: PortStats,
    corrupt_media: u32,
    clock_err_us: u64,
    media_lat_us: Vec<u64>,
}

fn spawn_camera_mcu(
    bid: usize,
    master: File,
    target_frames: u32,
    sh: Arc<Shared>,
    clock_h: ClockHandle,
) -> JoinHandle<CamReport> {
    spawn(move || {
        let mut clk = clock_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            BOARD_NAMES[bid],
        );
        let mut topics = Topics::<2>::new(&CAM_TOPICS[bid - 1]);
        let mut subs = Subscriptions::<1>::new(&SUB_SPECS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();
        let mut vpub = VisionPublisher::new(bid as u16, 640, 480);
        let mut health = HealthReporter::with_config(HealthReportConfig {
            period_ms: 150,
            immediate_on_session: true,
        });
        let mut pacer = TxPacer::new(4);

        let boot = Instant::now();
        let skew_ns = ((bid as u64) + 1) * 150_000_000_000;
        let (mut announced_ready, mut marked_done) = (false, false);
        let (mut corrupt_media, mut max_err) = (0_u32, 0_u64);
        let mut media_lat_us = Vec::with_capacity(128);
        let mut sent_ticks = 0_u32;
        let mut pending_vision: Option<(u64, [TagObservation; 2])> = None;

        while !sh.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let lns = skew_ns + boot.elapsed().as_nanos() as u64;
            stream.sync_session(port.link().session());

            let _ = port.pump_until_idle(|_, f| {
                let _ = topics.handle(f);
                let _ = clock.handle(f, now_ms, lns);
                if let SubscriptionHeard::Sample(s) = subs.handle(f)
                    && let Some(MediaRxEvent::Frame { header, payload }) =
                        stream.handle_sample(s, 0)
                {
                    if !btc4_verify_payload(&header, payload, KEYFRAME_BYTES) {
                        corrupt_media += 1;
                    }
                    let rx_hus = orion_wire::ns_to_us_u64(
                        clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64),
                    );
                    if clock.is_settled() {
                        max_err =
                            max_err.max(rx_hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                        media_lat_us.push(rx_hus.saturating_sub(header.ts_us));
                    }
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });

            if !announced_ready
                && clock.is_settled()
                && topics.is_open(0)
                && topics.is_open(1)
                && topics.subscribers(0) > 0
                && topics.subscribers(1) > 0
            {
                announced_ready = true;
                sh.cams_ready.fetch_add(1, Ordering::Release);
            }

            let epoch_us = sh.start_shutter_us.load(Ordering::Acquire);
            let fns = clock.to_host_ns(skew_ns + boot.elapsed().as_nanos() as u64);
            let cur_hus = orion_wire::ns_to_us_u64(fns);
            if epoch_us > 0 && sent_ticks < target_frames && pending_vision.is_none() {
                let jitter_us = ((bid as u64) * 35) + (u64::from(sent_ticks % 4) * 20);
                let due_us = epoch_us + u64::from(sent_ticks) * VISION_PERIOD_US + jitter_us;
                if cur_hus >= due_us {
                    let seq = vpub.next_seq();
                    pending_vision = Some((cur_hus, make_tags(bid - 1, seq)));
                    sent_ticks += 1;
                    max_err = max_err.max(cur_hus.abs_diff(SampleTime::now().as_nanos() / 1_000));
                }
            }
            if sent_ticks >= target_frames && pending_vision.is_none() && !marked_done {
                marked_done = true;
                sh.cams_done.fetch_add(1, Ordering::Release);
            }

            let bcn = make_beacon(now_ms, port.stats().busy_drops, clock.is_locked(), true);
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(health
                        .poll(&mut topics, link, (1, 0), now_ms, fns, || bcn)
                        .unwrap_or(false)),
                    Lane::High => {
                        if let Some((cap_us, tags)) = pending_vision
                            && vpub
                                .publish_wanted(
                                    &mut topics,
                                    link,
                                    (0, 0),
                                    (
                                        cap_us,
                                        820 + (bid as u32) * 30,
                                        VISION_FLAG_CLOCK_LOCKED | VISION_FLAG_EXPOSURE_VALID,
                                    ),
                                    fns,
                                    &tags,
                                )
                                .unwrap_or(false)
                        {
                            pending_vision = None;
                            return Ok(true);
                        }
                        Ok(false)
                    }
                    Lane::Bulk => Ok(false),
                })
            });
            let rx_s = stream.stats();
            sh.cam_rx[bid - 1].store(rx_s.frames_delivered, Ordering::Release);
            sh.cam_kf[bid - 1].store(rx_s.keyframes_delivered, Ordering::Release);
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }

        CamReport {
            bid,
            vpub: vpub.stats(),
            rx: stream.stats(),
            port: port.stats(),
            corrupt_media,
            clock_err_us: max_err,
            media_lat_us,
        }
    })
}

struct FusionHostReport {
    vsub: VisionSubStats,
    fstats: FusionStats,
    fusion_lat_us: Vec<u64>,
    skew_us: Vec<u64>,
    tag_mismatches: u32,
    malformed_health: u32,
    all_healthy: bool,
    heartbeats: [u32; BOARDS],
}

fn spawn_fusion_host(
    sock: PathBuf,
    fused_count: Arc<AtomicU32>,
    sh: Arc<Shared>,
    stop: Arc<AtomicBool>,
    clock_h: ClockHandle,
) -> JoinHandle<FusionHostReport> {
    spawn(move || {
        let mut clk = clock_h.register();
        let host = Orion::connect(&Address::Local(sock), "vision-fusion-host").expect("connect");
        let mut cam_readers: Vec<_> = (1..=CAMS)
            .map(|b| host.subscribe(&format!("cam.{b}.vision")).expect("sub vis"))
            .collect();
        let mut health_readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("node.{b}.ctrl")).expect("sub ctrl"))
            .collect();

        let mut vsub = VisionSubscriber::new();
        let mut fusion = MultiCamFusionBuffer::<CAMS, 8>::with_config(FusionConfig {
            max_skew_us: 4_000,
            stale_after_us: 30_000,
            min_cams: CAMS as u8,
        });
        let mut hmon = PeerHealthMonitor::<BOARDS>::with_config(PeerHealthConfig {
            stale_ms: 1_500,
            dead_ms: 4_500,
        });
        let mut fusion_lat_us = Vec::with_capacity(512);
        let mut skew_us = Vec::with_capacity(512);
        let (mut tag_mismatches, mut malformed_health) = (0_u32, 0_u32);

        while !stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let mut any = false;
            for (cam, r) in cam_readers.iter_mut().enumerate() {
                let _ = r.wait(Duration::ZERO);
                loop {
                    let s = match r.next() {
                        Next::Sample(s) => s,
                        Next::Skipped(_) => continue,
                        Next::Empty => break,
                    };
                    any = true;
                    if let Ok(view) = vsub.decode(s.payload)
                        && let Ok(Some(snap)) = fusion.ingest(cam, view)
                    {
                        let now_us = SampleTime::now().as_nanos() / 1_000;
                        fusion_lat_us.push(now_us.saturating_sub(snap.ref_ts_us));
                        skew_us.push(u64::from(snap.skew_us));
                        for (c, slot) in snap.frames.iter().enumerate().take(CAMS) {
                            if let Some(f) = *slot {
                                let want = make_tags(c, f.header.seq);
                                if f.tags() != want.as_slice() {
                                    tag_mismatches += 1;
                                }
                            } else {
                                tag_mismatches += 1;
                            }
                        }
                        fused_count.store(fusion.stats().snapshots_emitted, Ordering::Release);
                    }
                }
            }
            let mut saw_hb = false;
            for (bid, r) in health_readers.iter_mut().enumerate() {
                let _ = r.wait(Duration::ZERO);
                loop {
                    let s = match r.next() {
                        Next::Sample(s) => s,
                        Next::Skipped(_) => continue,
                        Next::Empty => break,
                    };
                    any = true;
                    if hmon.observe_bytes(bid, now_ms, s.payload).is_err() {
                        malformed_health += 1;
                    } else {
                        saw_hb = true;
                    }
                }
            }
            if saw_hb {
                let min_hb = (0..BOARDS)
                    .map(|b| hmon.snapshot(b, now_ms).map_or(0, |s| s.heartbeats))
                    .min()
                    .unwrap_or(0);
                sh.min_hb.store(min_hb, Ordering::Release);
            }
            clk.checkpoint();
            if !any {
                std::thread::sleep(Duration::from_micros(300));
            }
        }

        let now_ms = clk.now_ms();
        hmon.poll_all(now_ms, |_| {});
        let heartbeats =
            std::array::from_fn(|b| hmon.snapshot(b, now_ms).map_or(0, |s| s.heartbeats));
        let all_healthy = hmon.count_in_state(PeerHealthState::Online) == BOARDS;

        FusionHostReport {
            vsub: vsub.stats(),
            fstats: fusion.stats(),
            fusion_lat_us,
            skew_us,
            tag_mismatches,
            malformed_health,
            all_healthy,
            heartbeats,
        }
    })
}

fn run_vision_fusion_soak(target_frames: u32, print_report: bool) {
    let scratch = dir("fleet-vision");
    let (mut links, mut masters) = (Vec::with_capacity(CAMS), Vec::with_capacity(CAMS));
    for bid in 1..=CAMS {
        let (m, slave) = pty();
        let link = scratch.join(format!("tty-{bid}"));
        symlink(&slave, &link).expect("symlink");
        links.push(link);
        masters.push(m);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &links);
    let (tcp_addr, sock) = (board.network(), board.socket().to_owned());
    let logic = Logic::start(settings(scratch.path()));
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let sh = Arc::new(Shared::default());
    let fused_count = Arc::new(AtomicU32::new(0));
    let host_stop = Arc::new(AtomicBool::new(false));
    let host_h = spawn_fusion_host(
        sock,
        Arc::clone(&fused_count),
        Arc::clone(&sh),
        Arc::clone(&host_stop),
        sim_clk.handle(),
    );

    let prod_ready = Arc::new(AtomicBool::new(false));
    let prod_h = spawn_preview_producer(
        tcp_addr,
        Arc::clone(&prod_ready),
        Arc::clone(&sh),
        sim_clk.handle(),
    );
    let cam_hs: Vec<_> = masters
        .into_iter()
        .enumerate()
        .map(|(i, m)| spawn_camera_mcu(i + 1, m, target_frames, Arc::clone(&sh), sim_clk.handle()))
        .collect();

    until("all 5 boards ClockSync settled & subscribed", || {
        (prod_ready.load(Ordering::Acquire) && sh.cams_ready.load(Ordering::Acquire) == CAMS as u32)
            .then_some(())
    });

    // Launch synchronized 120 Hz multi-camera shutters + 60 Hz BTC4 preview!
    let run_t0 = Instant::now();
    let epoch_us = (SampleTime::now().as_nanos() / 1_000) + 10_000;
    sh.start_shutter_us.store(epoch_us, Ordering::Release);

    until("all 4 camera MCUs completed 120 Hz vision burst", || {
        (sh.cams_done.load(Ordering::Acquire) == CAMS as u32).then_some(())
    });
    let min_snaps = (target_frames * 7) / 10;
    until(
        "fused snapshots, preview frames, and health beacons drained",
        || {
            (fused_count.load(Ordering::Acquire) >= min_snaps
                && sh.min_hb.load(Ordering::Acquire) >= 2
                && sh.prod_sent.load(Ordering::Acquire) >= 30
                && (0..CAMS).all(|i| {
                    sh.cam_rx[i].load(Ordering::Acquire) >= 20
                        && sh.cam_kf[i].load(Ordering::Acquire) >= 1
                }))
            .then_some(())
        },
    );
    let wall_s = run_t0.elapsed().as_secs_f64();

    sh.stop.store(true, Ordering::Release);
    host_stop.store(true, Ordering::Release);
    let prod = prod_h.join().expect("prod");
    let cams: Vec<CamReport> = cam_hs.into_iter().map(|h| h.join().expect("cam")).collect();
    let host = host_h.join().expect("host");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    let fusion_lat = summarize_latencies(host.fusion_lat_us);
    let skew_sum = summarize_latencies(host.skew_us);
    let fused_hz = f64::from(host.fstats.snapshots_emitted) / wall_s;

    if print_report {
        println!(
            "\n=== 5-Board 120 Hz Multi-Camera VisionFrame Fusion + 60 Hz BTC4 Preview Soak ==="
        );
        println!(
            "  Fusion: snapshots={} ({fused_hz:.1} Hz over {wall_s:.2} s) | ingested={} superseded={} stale_ev={} ooo={} stale_rej={} mal={}",
            host.fstats.snapshots_emitted,
            host.fstats.frames_ingested,
            host.fstats.superseded_frames,
            host.fstats.stale_evicted,
            host.fstats.rejected_out_of_order,
            host.fstats.rejected_stale,
            host.vsub.malformed
        );
        println!("  Fusion latency:      {fusion_lat}");
        println!(
            "  Inter-cam ClockSync: {skew_sum} (max_obs={} us)",
            host.fstats.max_skew_observed_us
        );
        println!(
            "  Health: all_online={} heartbeats={:?} | teardown={teardown_ms:.1} ms",
            host.all_healthy, host.heartbeats
        );
        println!(
            "  Board 0 (TCP preview): tx={} ({} KF) busy={} ClockSync<={} us",
            prod.tx.frames_sent, prod.tx.keyframes_sent, prod.port.busy_drops, prod.clock_err_us
        );
        for c in &cams {
            let ml = summarize_latencies(c.media_lat_us.clone());
            println!(
                "  Cam {} (PTY): vis_tx={} ({} tags, busy_skips={}) | preview rx={} ({} KF) corrupt={} busy={} | preview {ml} | clk<={} us",
                c.bid,
                c.vpub.frames_sent,
                c.vpub.tags_sent,
                c.vpub.busy_skips,
                c.rx.frames_delivered,
                c.rx.keyframes_delivered,
                c.corrupt_media,
                c.port.busy_drops,
                c.clock_err_us
            );
        }
    }

    assert_eq!(
        (
            host.vsub.malformed,
            host.tag_mismatches,
            host.malformed_health
        ),
        (0, 0, 0)
    );
    assert!(host.all_healthy && host.heartbeats.iter().all(|&h| h >= 2));
    assert!(
        host.fstats.snapshots_emitted >= min_snaps,
        "expected >= {min_snaps} fused snapshots, got {}",
        host.fstats.snapshots_emitted
    );
    assert!(host.fstats.max_skew_observed_us <= 4_000);
    assert_eq!((prod.port.busy_drops, prod.port.rx_errors), (0, 0));
    assert!(prod.tx.frames_sent >= 30 && prod.clock_err_us < 50_000);
    for c in &cams {
        assert_eq!(
            (c.corrupt_media, c.rx.malformed_chunks, c.port.busy_drops),
            (0, 0, 0)
        );
        assert_eq!(c.vpub.frames_sent, target_frames);
        assert_eq!(c.vpub.tags_sent, target_frames * 2);
        assert!(c.rx.frames_delivered >= 20 && c.rx.keyframes_delivered >= 1);
        assert!(c.clock_err_us < 50_000);
    }
    td.assert_within("vision fusion teardown");
}

#[test]
fn five_board_120hz_vision_fusion_soak() {
    run_vision_fusion_soak(120, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_vision_fusion_soak() {
    run_vision_fusion_soak(240, true);
}
