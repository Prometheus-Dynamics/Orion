//! 5-board OTA-reboot + PTY re-enumeration + 2-way `ClockSync` re-lock + `SampleBatch` continuity
//! soak test and release benchmark.
//!
//! Runs 5 simultaneous MCUs (1 TCP `SocketPort` + 4 PTY `StreamPort`s) through one real comm core
//! (`Broker`, `TimeService`, `DeviceGateway`, `Relay`) and real node logic (`ActionList`, `Sinks`):
//! - All 5 MCUs run native 2-way `ClockSync` (`TIME_REQUEST` / `TIME_REPLY`) against `TimeService`
//!   from distinct skewed local monotonic clock epochs and stamp `SampleBatch<1024>` frames with
//!   `clock.to_host_ns(local_ns)`.
//! - Board 1 rejects an `OFW1` downgrade image fail-closed without interrupting live traffic.
//! - Boards 0 (TCP), 1 (PTY), and 2 (PTY) receive concurrent `OFW1` v2 `ImageGuard` OTA updates,
//!   reboot through `boot_checked`, re-enumerate (new TCP / swapped PTY symlinks) with fresh `0 ns`
//!   local clocks, confirm their trial slots, automatically re-lock `ClockSync`, resume
//!   `SampleBatch` streaming, and serve 100% of post-boot Action RPCs with 0 drops.
//! - Control Boards 3 and 4 stream continuously throughout with 0 errors and 0 `Rc` leaks.

use std::collections::VecDeque;
use std::fs::File;
use std::io::Cursor;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::files::FileState;
use orion::topics::{Next, SampleTime};
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Heard as ActionHeard, Outcome as DeviceOutcome, Request,
};
use orion_device_core::{Lane, Link, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_firmware::{
    CheckedHeard, GuardRefused, GuardedFirmware, HEADER_LEN, HeaderLocation, Heard as FwHeard,
    ImageHeader, ImagePolicy, ResetReason, TargetId, VersionCheck, boot_checked,
};
use orion_device_topics::{
    BatchError, BatchReader, ClockConfig, ClockSync, Field, FieldType, SampleBatch, TopicSpec,
    Topics,
};
use orion_stubs::Board;
use orion_wire::FrameView;

use crate::common::{
    Logic, MemFlash, PollPty, PollTcp, dir, invoke_u32_action, make_test_image, percentile, pty,
    settings, u32_le, until,
};

const BOARDS: usize = 5;
const OTA_BOARDS: [usize; 3] = [0, 1, 2];
const SLOT_CAPACITY: usize = 256 * 1024;
const TARGET_NAME: &str = "orion-mcu";
const BATCH_CAP: usize = 1024;
const REC_LEN: usize = 40;
const RECS_PER_BATCH: usize = 12;
const DEVICE_RX: usize = 8192;
const DEVICE_TX: usize = 2048;

const NAMES: [&str; BOARDS] = ["mcu-0", "mcu-1", "mcu-2", "mcu-3", "mcu-4"];
const OTA_PREFIXES: [&str; 3] = [
    "devices/mcu-0/fw/",
    "devices/mcu-1/fw/",
    "devices/mcu-2/fw/",
];

static BATCH_FIELDS: [Field; 1] = [Field::new("batch", FieldType::Bytes, "")];

const fn batch_spec(name: &'static str) -> [TopicSpec; 1] {
    [TopicSpec {
        name,
        fields: &BATCH_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: BATCH_CAP as u32,
    }]
}

static BOARD_TOPICS: [[TopicSpec; 1]; BOARDS] = [
    batch_spec("mcu.0.batch"),
    batch_spec("mcu.1.batch"),
    batch_spec("mcu.2.batch"),
    batch_spec("mcu.3.batch"),
    batch_spec("mcu.4.batch"),
];

static BOARD_ACTIONS: [[ActionSpec; 1]; BOARDS] = [
    [ActionSpec::on_resource("step_cal", "mcu-0", "cal")],
    [ActionSpec::on_resource("step_cal", "mcu-1", "cal")],
    [ActionSpec::on_resource("step_cal", "mcu-2", "cal")],
    [ActionSpec::on_resource("step_cal", "mcu-3", "cal")],
    [ActionSpec::on_resource("step_cal", "mcu-4", "cal")],
];

fn policy_for(current_ver: u32) -> ImagePolicy {
    ImagePolicy::new(
        HeaderLocation::Trailer,
        TargetId::from_name(TARGET_NAME).expect("target id"),
        1,
        VersionCheck::GreaterThan(current_ver),
    )
}

fn make_guarded_ota(body_len: usize, version: u32, seed: u32) -> Vec<u8> {
    let mut img = make_test_image(body_len, seed);
    let hdr = ImageHeader::new(
        TargetId::from_name(TARGET_NAME).expect("target"),
        1,
        2,
        version,
        (img.len() + HEADER_LEN) as u32,
    );
    img.extend_from_slice(&hdr.encode());
    img
}

fn swap_symlink(link: &Path, new_target: &Path) {
    let tmp = link.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    symlink(new_target, &tmp).expect("symlink tmp");
    std::fs::rename(&tmp, link).expect("atomic swap");
}

fn encode_rec(
    bid: u32,
    fw_ver: u32,
    epoch: u32,
    seq: u32,
    offset_us: i64,
    rtt_us: u32,
) -> [u8; REC_LEN] {
    let mut out = [0_u8; REC_LEN];
    for (i, v) in [bid, fw_ver, epoch, seq, rtt_us].into_iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    out[20..28].copy_from_slice(&offset_us.to_le_bytes());
    out[28..32].copy_from_slice(b"CLKS");
    for (k, b) in out[32..].iter_mut().enumerate() {
        *b = (seq as u8).wrapping_add(k as u8);
    }
    out
}

struct McuState {
    bid: usize,
    fw_ver: u32,
    epoch: u32,
    local_bias_ns: u64,
    topics: Topics<1>,
    actions: Actions<1>,
    clock: ClockSync,
    batch: SampleBatch<BATCH_CAP>,
    firmware: Option<GuardedFirmware<MemFlash, ImagePolicy>>,
    committed: Option<(u8, MemFlash)>,
    rpc_q: VecDeque<(u64, bool)>,
    cal: u32,
    rec_seq: u32,
}

impl McuState {
    fn new(
        bid: usize,
        fw_ver: u32,
        epoch: u32,
        local_bias_ns: u64,
        flash: Option<MemFlash>,
        confirm_trial: bool,
    ) -> Self {
        let mut firmware =
            flash.map(|fl| GuardedFirmware::new(OTA_PREFIXES[bid], fl, policy_for(fw_ver)));
        if confirm_trial && let Some(fw) = firmware.as_mut() {
            fw.confirm().expect("confirm booted trial slot");
        }
        Self {
            bid,
            fw_ver,
            epoch,
            local_bias_ns,
            topics: Topics::new(&BOARD_TOPICS[bid]),
            actions: Actions::new(&BOARD_ACTIONS[bid]),
            clock: ClockSync::with_config(ClockConfig {
                fast_poll_ms: 15,
                poll_ms: 250,
                retry_ms: 100,
                max_rtt_us: 100_000,
                ewma_shift: 2,
                ..ClockConfig::new()
            }),
            batch: SampleBatch::new(),
            firmware,
            committed: None,
            rpc_q: VecDeque::new(),
            cal: 0,
            rec_seq: 0,
        }
    }

    fn local_ns(&self, started: Instant) -> u64 {
        self.local_bias_ns
            .wrapping_add(started.elapsed().as_nanos() as u64)
    }

    fn ready(&self) -> bool {
        self.topics.subscribers(0) > 0
            && self.actions.state(0) == Some(Request::Answered)
            && self.clock.is_locked()
            && self.clock.is_settled()
            && self.firmware.as_ref().is_none_or(GuardedFirmware::ready)
    }

    fn on_frame(&mut self, frame: &FrameView<'_>, now_ms: u32, local_ns: u64) {
        self.topics.handle(frame);
        let _ = self.clock.handle(frame, now_ms, local_ns);
        if let Some(fw) = self.firmware.as_mut()
            && let CheckedHeard::Core(FwHeard::Committed { slot }) = fw.handle(frame)
        {
            self.committed = Some((slot, fw.slots().flash().clone()));
        }
        if let ActionHeard::Run { call, .. } = self.actions.handle(frame) {
            self.rpc_q.push_back((call, false));
        }
    }

    fn step_urgent(&mut self, link: &mut Link<DEVICE_TX>, now_ms: u32, local_ns: u64) -> bool {
        if !link.is_free() {
            return false;
        }
        if let Some((call, progressed)) = self.rpc_q.front_mut() {
            if !*progressed {
                if self.actions.progress(link, *call, 50, "stepping").is_ok() {
                    *progressed = true;
                    return true;
                }
                return false;
            }
            let call = *call;
            self.cal += 1;
            let val = self.fw_ver * 1000 + self.cal;
            if self
                .actions
                .finish(link, call, DeviceOutcome::Succeeded, &val.to_le_bytes(), "")
                .is_ok()
            {
                self.rpc_q.pop_front();
                return true;
            }
            return false;
        }
        if self.clock.poll(link, now_ms, local_ns) {
            return true;
        }
        if let Some(fw) = self.firmware.as_mut() {
            let before = link.is_free();
            fw.poll(link, now_ms);
            if before && !link.is_free() {
                return true;
            }
        }
        false
    }

    fn fill_batch(&mut self) {
        while self.batch.count() < RECS_PER_BATCH as u16 {
            self.rec_seq += 1;
            let rec = encode_rec(
                self.bid as u32,
                self.fw_ver,
                self.epoch,
                self.rec_seq,
                self.clock.offset_us(),
                self.clock.rtt_us(),
            );
            match self
                .batch
                .push((self.rec_seq % 4) as u16, (self.rec_seq % 12) * 200, &rec)
            {
                Ok(()) => {}
                Err(BatchError::Full) => break,
                Err(e) => panic!("batch push: {e:?}"),
            }
        }
    }
}

struct McuHandle {
    stop: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    committed: Arc<Mutex<Option<(u8, MemFlash)>>>,
    thread: JoinHandle<(PortStats, i64, u32)>,
}

impl McuHandle {
    fn stop_and_join(self) -> (PortStats, i64, u32) {
        self.stop.store(true, Ordering::Release);
        self.thread.join().expect("mcu join")
    }
}

macro_rules! run_mcu_loop {
    ($port:expr, $mcu:expr, $stop:expr, $ready:expr, $committed:expr) => {{
        let started = Instant::now();
        let mut pacer = TxPacer::new(4);
        let mut last_poll_ms = u32::MAX;
        let mut last_batch_ms = 0_u32;
        while !$stop.load(Ordering::Acquire) {
            let now_ms = started.elapsed().as_millis() as u32;
            let lns = $mcu.local_ns(started);
            match $port.pump_until_idle(|_, f| $mcu.on_frame(f, now_ms, $mcu.local_ns(started))) {
                Ok(_) => {}
                Err(_) if $stop.load(Ordering::Acquire) => break,
                Err(_) => break,
            }
            if now_ms != last_poll_ms || !$ready.load(Ordering::Acquire) {
                last_poll_ms = now_ms;
                let _ = $port.poll_and_write(now_ms, |link, t| {
                    $mcu.topics.poll(link, t);
                    $mcu.actions.poll(link, t);
                    let _ = $mcu.clock.poll(link, t, $mcu.local_ns(started));
                    if let Some(fw) = $mcu.firmware.as_mut() {
                        fw.poll(link, t);
                    }
                });
            }
            if let Some(c) = $mcu.committed.take() {
                *$committed.lock().expect("lock") = Some(c);
            }
            if !$ready.load(Ordering::Acquire) && $mcu.ready() {
                $ready.store(true, Ordering::Release);
            }
            if $mcu.clock.is_locked()
                && $mcu.batch.is_empty()
                && now_ms.wrapping_sub(last_batch_ms) >= 5
            {
                $mcu.fill_batch();
                last_batch_ms = now_ms;
            }
            let _ = $port.pump_burst_n(4, |link| -> Result<bool, ()> {
                let lnow = $mcu.local_ns(started);
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok($mcu.step_urgent(link, now_ms, lnow)),
                    Lane::High if $mcu.clock.is_locked() => Ok($mcu
                        .batch
                        .flush_wanted(&mut $mcu.topics, link, 0, 0, $mcu.clock.to_host_ns(lnow))
                        .unwrap_or(false)),
                    _ => Ok(false),
                })
            });
            let _ = lns;
            std::thread::sleep(Duration::from_micros(200));
        }
        ($port.stats(), $mcu.clock.offset_us(), $mcu.clock.rtt_us())
    }};
}

enum LinkEnd {
    Tcp(SocketAddr),
    Pty(File),
}

fn spawn_mcu(
    spec: (usize, u32, u32, u64),
    flash: Option<MemFlash>,
    confirm: bool,
    end: LinkEnd,
) -> McuHandle {
    let (bid, fw_ver, epoch, bias_ns) = spec;
    let (stop, ready, committed) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Mutex::new(None)),
    );
    let (s, r, c) = (stop.clone(), ready.clone(), committed.clone());
    let thread = spawn(move || {
        let mut mcu = McuState::new(bid, fw_ver, epoch, bias_ns, flash, confirm);
        match end {
            LinkEnd::Tcp(addr) => {
                let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
                    PollTcp::connect(addr),
                    NAMES[bid],
                );
                run_mcu_loop!(port, mcu, s, r, c)
            }
            LinkEnd::Pty(master) => {
                let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 512>::new(
                    PollPty::new(master),
                    NAMES[bid],
                );
                run_mcu_loop!(port, mcu, s, r, c)
            }
        }
    });
    McuHandle {
        stop,
        ready,
        committed,
        thread,
    }
}

struct SubShared {
    stop: AtomicBool,
    ready: AtomicBool,
    max_epoch: AtomicU32,
    max_fw_ver: AtomicU32,
    batches_rx: AtomicU32,
    last_offset_us: AtomicI64,
    last_align_err_us: AtomicU64,
    max_align_err_us: AtomicU64,
}

struct SubTrack {
    sh: Arc<SubShared>,
    thread: JoinHandle<()>,
}

impl SubTrack {
    fn spawn(bid: usize, sock: PathBuf) -> Self {
        let sh = Arc::new(SubShared {
            stop: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            max_epoch: AtomicU32::new(0),
            max_fw_ver: AtomicU32::new(0),
            batches_rx: AtomicU32::new(0),
            last_offset_us: AtomicI64::new(0),
            last_align_err_us: AtomicU64::new(u64::MAX),
            max_align_err_us: AtomicU64::new(0),
        });
        let sref = sh.clone();
        let thread = spawn(move || {
            let host =
                Orion::connect(&Address::Local(sock), &format!("ota-sub-{bid}")).expect("sub");
            let mut sub = host
                .subscribe(&format!("mcu.{bid}.batch"))
                .expect("subscribe batch");
            sref.ready.store(true, Ordering::Release);
            let (mut cur_epoch, mut last_seq) = (0_u32, 0_u32);
            while !sref.stop.load(Ordering::Acquire) {
                let _ = sub.wait(Duration::from_millis(15));
                loop {
                    match sub.next() {
                        Next::Sample(s) => {
                            let err_us =
                                SampleTime::now().as_nanos().abs_diff(s.time.as_nanos()) / 1_000;
                            sref.last_align_err_us.store(err_us, Ordering::Relaxed);
                            sref.max_align_err_us.fetch_max(err_us, Ordering::Relaxed);
                            let (base, end) = (
                                s.payload.as_ptr() as usize,
                                s.payload.as_ptr() as usize + s.payload.len(),
                            );
                            let reader = BatchReader::new(s.payload).expect("valid batch");
                            assert!(reader.declared() > 0);
                            for rec in reader {
                                let rec = rec.expect("valid rec");
                                let p = rec.payload.as_ptr() as usize;
                                assert!(p >= base && p + rec.payload.len() <= end);
                                assert_eq!(
                                    (rec.payload.len(), u32_le(rec.payload, 0)),
                                    (REC_LEN, bid as u32)
                                );
                                assert_eq!(&rec.payload[28..32], b"CLKS");
                                let (fw_ver, epoch, seq) = (
                                    u32_le(rec.payload, 4),
                                    u32_le(rec.payload, 8),
                                    u32_le(rec.payload, 12),
                                );
                                let off_us = i64::from_le_bytes(
                                    rec.payload[20..28].try_into().expect("i64"),
                                );
                                if epoch > cur_epoch {
                                    (cur_epoch, last_seq) = (epoch, 0);
                                }
                                assert!(seq > last_seq, "board {bid} seq regression");
                                last_seq = seq;
                                sref.max_epoch.fetch_max(epoch, Ordering::Relaxed);
                                sref.max_fw_ver.fetch_max(fw_ver, Ordering::Relaxed);
                                sref.last_offset_us.store(off_us, Ordering::Relaxed);
                            }
                            sref.batches_rx.fetch_add(1, Ordering::Relaxed);
                        }
                        Next::Skipped(_) => {}
                        Next::Empty => break,
                    }
                }
            }
        });
        Self { sh, thread }
    }

    fn stop(self) {
        self.sh.stop.store(true, Ordering::Release);
        self.thread.join().expect("sub join");
    }
}

struct SoakMetrics {
    ota_wall: Duration,
    relock_wall: Duration,
    post_rpc_lat_us: Vec<u64>,
    max_align_err_us: [u64; BOARDS],
    pre_offsets_us: [i64; BOARDS],
    post_offsets_us: [i64; BOARDS],
    teardown: Duration,
}

fn run_ota_clock_soak(name: &str, ota_bytes: usize, post_rpcs_per_board: u32) -> SoakMetrics {
    let scratch = dir(name);
    let mut links = Vec::with_capacity(BOARDS - 1);
    let mut masters = Vec::with_capacity(BOARDS - 1);
    for bid in 1..BOARDS {
        let (master, slave) = pty();
        let link = scratch.join(format!("tty-{bid}"));
        symlink(&slave, &link).expect("initial symlink");
        links.push(link);
        masters.push(master);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &links);
    let logic = Logic::start(settings(scratch.path()));
    let sock = board.socket().to_owned();
    let net_addr = board.network();

    let subs: Vec<_> = (0..BOARDS)
        .map(|bid| SubTrack::spawn(bid, sock.clone()))
        .collect();
    until("all 5 subscribers attached", || {
        subs.iter()
            .all(|s| s.sh.ready.load(Ordering::Acquire))
            .then_some(())
    });

    // Give each MCU a distinct skewed boot clock epoch (+150s, +300s, +450s, +600s, +750s).
    let pre_bias = |bid: usize| (bid as u64 + 1) * 150_000_000_000_u64;
    let mut it = masters.into_iter();
    let fl = || Some(MemFlash::new(SLOT_CAPACITY));
    let mut m0 = Some(spawn_mcu(
        (0, 1, 1, pre_bias(0)),
        fl(),
        false,
        LinkEnd::Tcp(net_addr),
    ));
    let mut m1 = Some(spawn_mcu(
        (1, 1, 1, pre_bias(1)),
        fl(),
        false,
        LinkEnd::Pty(it.next().expect("m1")),
    ));
    let mut m2 = Some(spawn_mcu(
        (2, 1, 1, pre_bias(2)),
        fl(),
        false,
        LinkEnd::Pty(it.next().expect("m2")),
    ));
    let m3 = spawn_mcu(
        (3, 1, 1, pre_bias(3)),
        None,
        false,
        LinkEnd::Pty(it.next().expect("m3")),
    );
    let m4 = spawn_mcu(
        (4, 1, 1, pre_bias(4)),
        None,
        false,
        LinkEnd::Pty(it.next().expect("m4")),
    );

    until(
        "all 5 boards ClockSync-locked and streaming SampleBatch in epoch 1",
        || {
            let mcus_ok = m0.as_ref().expect("m0").ready.load(Ordering::Acquire)
                && m1.as_ref().expect("m1").ready.load(Ordering::Acquire)
                && m2.as_ref().expect("m2").ready.load(Ordering::Acquire)
                && m3.ready.load(Ordering::Acquire)
                && m4.ready.load(Ordering::Acquire);
            let subs_ok = subs.iter().all(|s| {
                s.sh.max_epoch.load(Ordering::Relaxed) >= 1
                    && s.sh.batches_rx.load(Ordering::Relaxed) >= 3
            });
            (mcus_ok && subs_ok).then_some(())
        },
    );

    let mut pre_offsets_us = [0_i64; BOARDS];
    for (bid, sub) in subs.iter().enumerate() {
        pre_offsets_us[bid] = sub.sh.last_offset_us.load(Ordering::Relaxed);
        let err = sub.sh.last_align_err_us.load(Ordering::Relaxed);
        assert!(
            err < 100_000,
            "board {bid} pre-boot clock skew too large: {err} us"
        );
    }

    let host = Orion::connect(&Address::Local(sock.clone()), "ota-clock-host").expect("host");
    // Baseline Action RPCs across all 5 boards (fw_ver = 1 -> returns 1001).
    for name in NAMES {
        let (got, _) = invoke_u32_action(&host, name, "step_cal", &[], "stepping");
        assert_eq!(got, 1001);
    }

    // Fail-closed guard check: downgrade (v1 under GreaterThan(1)) rejected on Board 1 mid-stream.
    let bad_img = make_guarded_ota(16 * 1024, 1, 0x11);
    let p1 = format!("{}app.bin", OTA_PREFIXES[1]);
    let rej = host
        .files()
        .push(&p1, &mut Cursor::new(&bad_img), |_, _| {})
        .expect("push downgrade");
    assert_eq!(rej.state, FileState::Rejected);
    assert_eq!(rej.detail, GuardRefused::Downgrade.detail());
    assert!(
        m1.as_ref()
            .expect("m1")
            .committed
            .lock()
            .expect("l")
            .is_none()
    );

    // Concurrent OFW1 v2 OTA updates to Boards 0 (TCP), 1 (PTY), and 2 (PTY).
    let t_ota = Instant::now();
    let ota_threads: Vec<_> = OTA_BOARDS
        .into_iter()
        .map(|bid| {
            let p = sock.clone();
            let img = make_guarded_ota(ota_bytes, 2, 0x30 + bid as u32);
            let path = format!("{}app.bin", OTA_PREFIXES[bid]);
            spawn(move || {
                let c = Orion::connect(&Address::Local(p), &format!("ota-push-{bid}")).expect("c");
                let st = c
                    .files()
                    .push(&path, &mut Cursor::new(&img), |_, _| {})
                    .expect("push v2");
                assert_eq!(st.state, FileState::Committed, "board {bid} OTA: {st:?}");
            })
        })
        .collect();
    for t in ota_threads {
        t.join().expect("ota push");
    }
    let ota_wall = t_ota.elapsed();

    // Reboot Boards 0, 1, 2 through real `boot_checked`, re-enumerate PTYs, and boot v2 with fresh 0 ns clocks!
    let t_relock = Instant::now();
    let mut rebooted_flashes: [Option<MemFlash>; 3] = [None, None, None];
    for (idx, handle) in [m0.take(), m1.take(), m2.take()].into_iter().enumerate() {
        let h = handle.expect("v1 handle");
        let (slot, mut flash) = until("committed flash ready", || {
            h.committed.lock().expect("lock").clone()
        });
        assert_eq!(slot, 1, "board {idx} should commit into slot 1");
        let _ = h.stop_and_join();
        // Real #![no_std] fail-closed bootloader verification: must pick trial slot 1.
        let policy = policy_for(1);
        assert_eq!(
            boot_checked(&mut flash, ResetReason::Normal, &policy),
            Some(1),
            "board {idx} boot_checked failed"
        );
        rebooted_flashes[idx] = Some(flash);
    }

    // Re-enumerate PTYs for Boards 1 & 2 via atomic symlink swap; reconnect TCP for Board 0.
    let (master1b, slave1b) = pty();
    swap_symlink(&links[0], &slave1b);
    let (master2b, slave2b) = pty();
    swap_symlink(&links[1], &slave2b);

    let m0_v2 = spawn_mcu(
        (0, 2, 2, 0),
        rebooted_flashes[0].take(),
        true,
        LinkEnd::Tcp(net_addr),
    );
    let m1_v2 = spawn_mcu(
        (1, 2, 2, 0),
        rebooted_flashes[1].take(),
        true,
        LinkEnd::Pty(master1b),
    );
    let m2_v2 = spawn_mcu(
        (2, 2, 2, 0),
        rebooted_flashes[2].take(),
        true,
        LinkEnd::Pty(master2b),
    );

    // Wait for automatic ClockSync re-lock (settled) + v2 SampleBatch continuity on Boards 0, 1, 2.
    until(
        "rebooted boards 0, 1, 2 re-locked ClockSync and resumed v2 SampleBatch",
        || {
            let ready = m0_v2.ready.load(Ordering::Acquire)
                && m1_v2.ready.load(Ordering::Acquire)
                && m2_v2.ready.load(Ordering::Acquire);
            let flowing = OTA_BOARDS.iter().all(|&bid| {
                subs[bid].sh.max_epoch.load(Ordering::Relaxed) >= 2
                    && subs[bid].sh.max_fw_ver.load(Ordering::Relaxed) >= 2
            });
            (ready && flowing).then_some(())
        },
    );
    let relock_wall = t_relock.elapsed();

    let mut post_offsets_us = [0_i64; BOARDS];
    let mut max_align_err_us = [0_u64; BOARDS];
    for (bid, sub) in subs.iter().enumerate() {
        post_offsets_us[bid] = sub.sh.last_offset_us.load(Ordering::Relaxed);
        max_align_err_us[bid] = sub.sh.max_align_err_us.load(Ordering::Relaxed);
        let cur_err = sub.sh.last_align_err_us.load(Ordering::Relaxed);
        assert!(
            cur_err < 100_000,
            "board {bid} post-boot clock err too high: {cur_err} us"
        );
        if bid < 3 {
            // Post-boot clock jumped from +(bid+1)*150s down to 0 -> offset MUST have shifted >= +100s!
            let shift_us = post_offsets_us[bid] - pre_offsets_us[bid];
            assert!(
                shift_us > 100_000_000,
                "board {bid} ClockSync did not re-lock to rebooted clock: pre={} post={} shift={}",
                pre_offsets_us[bid],
                post_offsets_us[bid],
                shift_us
            );
        }
    }

    // Post-boot Action RPCs across all 5 boards: 0 dropped RPCs, v2 on Boards 0..2, v1 on 3..4!
    let mut post_rpc_lat_us = Vec::with_capacity((post_rpcs_per_board as usize) * BOARDS);
    for step in 1..=post_rpcs_per_board {
        for (bid, &res) in NAMES.iter().enumerate() {
            let (got, lat) = invoke_u32_action(&host, res, "step_cal", &[], "stepping");
            let want = if bid < 3 { 2000 + step } else { 1001 + step };
            assert_eq!(got, want, "post-boot RPC mismatch on board {bid}");
            post_rpc_lat_us.push(lat.as_micros() as u64);
        }
    }
    post_rpc_lat_us.sort_unstable();

    // Clean teardown < 2s + verify 0 errors on control Boards 3 & 4 + 0 Rc leaks in Board::stop().
    drop(host);
    for s in subs {
        s.stop();
    }
    let t_down = Instant::now();
    let (s0, _, _) = m0_v2.stop_and_join();
    let (s1, _, _) = m1_v2.stop_and_join();
    let (s2, _, _) = m2_v2.stop_and_join();
    let (s3, _, _) = m3.stop_and_join();
    let (s4, _, _) = m4.stop_and_join();
    for (bid, st) in [(0, s0), (1, s1), (2, s2), (3, s3), (4, s4)] {
        assert_eq!(
            (st.rx_errors, st.tx_errors, st.busy_drops),
            (0, 0, 0),
            "board {bid} link errors/busy_drops: {st:?}"
        );
    }
    drop(logic);
    board.stop();
    let teardown = t_down.elapsed();

    SoakMetrics {
        ota_wall,
        relock_wall,
        post_rpc_lat_us,
        max_align_err_us,
        pre_offsets_us,
        post_offsets_us,
        teardown,
    }
}

#[test]
fn five_board_ota_reboot_reenum_clocksync_relock_and_batch_soak() {
    let m = run_ota_clock_soak("ota-clk-soak", 48 * 1024, 6);
    assert_eq!(m.post_rpc_lat_us.len(), 30);
    assert!(percentile(&m.post_rpc_lat_us, 99) < 250_000);
    assert!(m.teardown < Duration::from_secs(2), "{:?}", m.teardown);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_ota_reboot_clocksync_soak() {
    let m = run_ota_clock_soak("ota-clk-bench", 128 * 1024, 10);
    let p50 = percentile(&m.post_rpc_lat_us, 50);
    let p99 = percentile(&m.post_rpc_lat_us, 99);
    eprintln!("\n=== 5-Board OTA-Reboot + Re-Enum + ClockSync Re-Lock + SampleBatch Soak ===");
    eprintln!(
        "  3x 128 KiB OFW1 OTA={:.1} ms | reboot+reenum+ClockSync relock={:.1} ms | teardown={:.1} ms",
        m.ota_wall.as_secs_f64() * 1e3,
        m.relock_wall.as_secs_f64() * 1e3,
        m.teardown.as_secs_f64() * 1e3
    );
    eprintln!("  50 post-boot RPCs: 0 dropped (p50={p50} us, p99={p99} us)");
    for bid in 0..BOARDS {
        eprintln!(
            "  board {bid}: pre_off={} us -> post_off={} us | max_host_align_err={} us",
            m.pre_offsets_us[bid], m.post_offsets_us[bid], m.max_align_err_us[bid]
        );
    }
}
