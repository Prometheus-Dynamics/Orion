//! Multi-board USB/serial hot-unplug & power-cycle reconnect soak test:
//! 5 simultaneous boards (1 TCP `SocketPort` + 4 symlinked PTY `StreamPort`s) on one persistent
//! `Board` (`for_node`) + `Logic` (`Broker`, `DeviceGateway`, `Relay`, `ActionList`, `Sinks`),
//! injecting 4 simultaneous faults while healthy Board 4 runs untouched:
//! - Board 0 (TCP): abrupt mid-burst socket drop & cold reconnect
//! - Board 1 (PTY + GuardedFirmware): abrupt mid-OTA hot-unplug (`remove_file` + drop master),
//!   `ENOENT` retry, replug on fresh PTY, full guarded OTA retry + `boot_checked` + `confirm`
//! - Board 2 (PTY): fast 0 ms power-cycle symlink swap mid-burst & mid-in-flight Action RPC
//! - Board 3 (PTY): in-place soft-reboot (`starts_over`) on same fd mid-burst & mid-in-flight RPC
//! - Board 4 (PTY): untouched control board proving zero cross-board disruption or skipped chunks

use std::fs::File;
use std::io::Cursor;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use orion::actions::{ActionCall, Outcome as ClientOutcome, Target as ClientTarget, Update};
use orion::files::FileState;
use orion::topics::Next;
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Admits, Heard as ActionHeard, Outcome as DeviceOutcome, Policy, Request,
    Target as DeviceTarget,
};
use orion_device_core::{Lane, Link, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_firmware::{
    CheckedHeard, GuardedFirmware, HEADER_LEN, HeaderLocation, Heard as FwHeard, ImageHeader,
    ImagePolicy, ResetReason, TargetId, VersionCheck, boot_checked,
};
use orion_device_topics::{Field, FieldType, LatestQueue, TopicSpec, Topics};
use orion_stubs::Board;
use orion_wire::FrameView;

use crate::common::clock::{ClockHandle, SteppedClock, UsableTimer};
use crate::common::{
    Logic, MemFlash, PollPty, PollTcp, dir, invoke_u32_action, make_test_image, pty, settings,
    u32_le, until, verify_boot_and_confirm,
};

const BOARDS: usize = 5;
const OTA_BOARD: usize = 1;
const OTA_PREFIX: &str = "devices/hp-1/firmware/";
const OTA_PATH: &str = "devices/hp-1/firmware/app.bin";
const SLOT_CAPACITY: usize = 256 * 1024;
const CHUNK_HDR_LEN: usize = 24;
const CHUNK_BODY_LEN: usize = 2048;
const CHUNK_LEN: usize = CHUNK_HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_BURST: usize = 10;
const TELEM_LEN: usize = 32;
const DEV_RX: usize = 8192;
const DEV_TX: usize = 2200;

static CHUNK_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static TELEM_FIELDS: [Field; 1] = [Field::new("telem", FieldType::Bytes, "")];
const NAMES: [&str; BOARDS] = ["hp-0", "hp-1", "hp-2", "hp-3", "hp-4"];

const fn topic_pair(chunks: &'static str, telem: &'static str) -> [TopicSpec; 2] {
    [
        TopicSpec {
            name: chunks,
            fields: &CHUNK_FIELDS,
            history: 128,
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
            name: "step_cal",
            target: DeviceTarget::Resource(res),
            policy: Policy::new(Admits::LOCAL),
            description: "Advances calibration counter and returns it",
        },
        ActionSpec {
            name: "hold_cal",
            target: DeviceTarget::Resource(res),
            policy: Policy::new(Admits::LOCAL),
            description: "Emits progress and holds until interrupted by power loss or reboot",
        },
    ]
}

static BOARD_TOPICS: [[TopicSpec; 2]; BOARDS] = [
    topic_pair("hp.0.chunks", "hp.0.telem"),
    topic_pair("hp.1.chunks", "hp.1.telem"),
    topic_pair("hp.2.chunks", "hp.2.telem"),
    topic_pair("hp.3.chunks", "hp.3.telem"),
    topic_pair("hp.4.chunks", "hp.4.telem"),
];

static BOARD_ACTIONS: [[ActionSpec; 2]; BOARDS] = [
    action_pair("hp-0"),
    action_pair("hp-1"),
    action_pair("hp-2"),
    action_pair("hp-3"),
    action_pair("hp-4"),
];

fn ota_policy() -> ImagePolicy {
    ImagePolicy::new(
        HeaderLocation::Trailer,
        TargetId::from_name("hp-board-1").expect("target"),
        1,
        VersionCheck::GreaterThan(1),
    )
}

fn make_guarded_ota(body_len: usize, version: u32) -> Vec<u8> {
    let mut img = make_test_image(body_len, version ^ 0xA5);
    let hdr = ImageHeader::new(
        TargetId::from_name("hp-board-1").expect("target"),
        1,
        2,
        version,
        (body_len + HEADER_LEN) as u32,
    )
    .encode();
    img.extend_from_slice(&hdr);
    img
}

fn swap_symlink(link: &Path, target: &Path) {
    let tmp = link.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    symlink(target, &tmp).expect("symlink tmp");
    std::fs::rename(&tmp, link).expect("atomic swap symlink");
}

#[derive(Clone, Copy)]
struct PendingRpc {
    call: u64,
    hold: bool,
    sent_progress: bool,
}

struct HotplugMcu {
    bid: usize,
    epoch: u32,
    topics: Topics<2>,
    actions: Actions<2>,
    latest: LatestQueue<2, 64>,
    pacer: TxPacer,
    firmware: Option<GuardedFirmware<MemFlash, ImagePolicy>>,
    ota_committed: Option<(u8, MemFlash)>,
    pending: Option<PendingRpc>,
    cal: u32,
    telem_seq: u32,
    frame_id: u32,
    body: [u8; CHUNK_BODY_LEN],
}

impl HotplugMcu {
    fn new(bid: usize, epoch: u32, with_ota: bool) -> Self {
        Self {
            bid,
            epoch,
            topics: Topics::new(&BOARD_TOPICS[bid]),
            actions: Actions::new(&BOARD_ACTIONS[bid]),
            latest: LatestQueue::new(),
            pacer: TxPacer::new(4),
            firmware: with_ota.then(|| {
                GuardedFirmware::new(OTA_PREFIX, MemFlash::new(SLOT_CAPACITY), ota_policy())
            }),
            ota_committed: None,
            pending: None,
            cal: 0,
            telem_seq: 0,
            frame_id: 0,
            body: [0x5A; CHUNK_BODY_LEN],
        }
    }

    fn ready(&self) -> bool {
        self.topics.is_open(0)
            && self.topics.is_open(1)
            && self.actions.state(0) == Some(Request::Answered)
            && self.actions.state(1) == Some(Request::Answered)
            && self.firmware.as_ref().is_none_or(GuardedFirmware::ready)
    }

    fn on_frame(&mut self, frame: &FrameView<'_>) {
        self.topics.handle(frame);
        if let Some(fw) = self.firmware.as_mut()
            && let CheckedHeard::Core(FwHeard::Committed { slot }) = fw.handle(frame)
        {
            self.ota_committed = Some((slot, fw.slots().flash().clone()));
        }
        if let ActionHeard::Run { action, call, .. } = self.actions.handle(frame) {
            self.pending = Some(PendingRpc {
                call,
                hold: action == 1,
                sent_progress: false,
            });
        }
    }

    fn step_urgent(&mut self, link: &mut Link<DEV_TX>, now_ms: u32) -> bool {
        if !link.is_free() {
            return false;
        }
        if let Some(fw) = self.firmware.as_mut() {
            fw.poll(link, now_ms);
            if !link.is_free() {
                return true;
            }
        }
        let Some(mut rpc) = self.pending else {
            return false;
        };
        if !rpc.sent_progress {
            let msg = if rpc.hold { "holding" } else { "stepping" };
            if self.actions.progress(link, rpc.call, 50, msg).is_ok() {
                rpc.sent_progress = true;
                self.pending = Some(rpc);
                return true;
            }
            return false;
        }
        if rpc.hold {
            // Keep RPC in flight until abrupt power loss or soft reboot interrupts it.
            return false;
        }
        self.cal = self.cal.wrapping_add(1);
        if self
            .actions
            .finish(
                link,
                rpc.call,
                DeviceOutcome::Succeeded,
                &self.cal.to_le_bytes(),
                "",
            )
            .is_ok()
        {
            self.pending = None;
            return true;
        }
        false
    }

    fn stage_telem(&mut self, tx_ns: u64) {
        self.telem_seq = self.telem_seq.wrapping_add(1);
        let mut p = [0_u8; TELEM_LEN];
        for (i, v) in [self.bid as u32, self.epoch, self.telem_seq, self.cal]
            .into_iter()
            .enumerate()
        {
            p[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
        }
        p[16..20].copy_from_slice(b"HTLM");
        let _ = self.latest.push(1, 0, tx_ns, &p);
    }

    fn poll(&mut self, link: &mut Link<DEV_TX>, now_ms: u32) {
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
        link: &mut Link<DEV_TX>,
        now_ms: u32,
        fid: u32,
        cidx: &mut usize,
        tx_ns: u64,
    ) -> Result<bool, ()> {
        let mut pacer = self.pacer;
        let res = pacer.schedule_one(link, |lane, link| match lane {
            Lane::Urgent => Ok(self.step_urgent(link, now_ms)),
            Lane::High => Ok(self
                .latest
                .flush_wanted(&mut self.topics, link)
                .unwrap_or(false)),
            Lane::Bulk => {
                if *cidx >= CHUNKS_PER_BURST || self.topics.subscribers(0) == 0 {
                    return Ok(false);
                }
                let mut hdr = [0_u8; CHUNK_HDR_LEN];
                for (i, v) in [self.bid as u32, self.epoch, fid, *cidx as u32]
                    .into_iter()
                    .enumerate()
                {
                    hdr[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
                }
                hdr[16..20].copy_from_slice(b"HPLG");
                self.body[0] = (self.epoch as u8).wrapping_add(*cidx as u8);
                self.topics
                    .publish_parts(link, 0, 0, tx_ns, &[&hdr, &self.body])
                    .expect("publish chunk");
                *cidx += 1;
                Ok(true)
            }
        });
        self.pacer = pacer;
        res
    }
}

struct McuHandle {
    stop: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    soft_reboot: Arc<AtomicBool>,
    committed: Arc<Mutex<Option<(u8, MemFlash)>>>,
    thread: Option<JoinHandle<PortStats>>,
}

impl McuHandle {
    fn stop_and_join(mut self) -> PortStats {
        self.stop.store(true, Ordering::Relaxed);
        self.thread
            .take()
            .expect("thread")
            .join()
            .expect("mcu join")
    }
}

macro_rules! run_port_loop {
    ($port:expr, $mcu:expr, $clk_h:expr, $stop:expr, $ready:expr, $soft:expr, $committed:expr) => {{
        let mut clk = $clk_h.register();
        let mut last_poll = u32::MAX;
        while !$stop.load(Ordering::Relaxed) {
            if $soft.swap(false, Ordering::AcqRel) {
                $port.reset();
                let next_epoch = $mcu.epoch + 1;
                $mcu = HotplugMcu::new($mcu.bid, next_epoch, $mcu.bid == OTA_BOARD);
                $ready.store(false, Ordering::Release);
            }
            let now = clk.now_ms();
            if $port.pump_until_idle(|_, f| $mcu.on_frame(f)).is_err() {
                break;
            }
            if now != last_poll || $mcu.pending.is_some() || !$mcu.ready() {
                last_poll = now;
                if $port.poll_and_write(now, |l, t| $mcu.poll(l, t)).is_err() {
                    break;
                }
            }
            while $port.next_event().is_some() {}
            if let Some(done) = $mcu.ota_committed.take() {
                *$committed.lock().expect("lock") = Some(done);
            }
            if !$mcu.ready() {
                clk.checkpoint();
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            $ready.store(true, Ordering::Release);
            let tx_ns = clk.now_us().saturating_mul(1_000);
            $mcu.stage_telem(tx_ns);
            let fid = $mcu.frame_id;
            let mut cidx = 0_usize;
            while cidx < CHUNKS_PER_BURST
                && !$stop.load(Ordering::Relaxed)
                && !$soft.load(Ordering::Acquire)
            {
                let now_s = clk.now_ms();
                if $port.pump_until_idle(|_, f| $mcu.on_frame(f)).is_err() {
                    break;
                }
                if $port
                    .pump_burst_n(4, |l| $mcu.step_burst(l, now_s, fid, &mut cidx, tx_ns))
                    .is_err()
                {
                    break;
                }
                if let Some(done) = $mcu.ota_committed.take() {
                    *$committed.lock().expect("lock") = Some(done);
                }
            }
            $mcu.frame_id = $mcu.frame_id.wrapping_add(1);
            clk.checkpoint();
            std::thread::sleep(Duration::from_millis(2));
        }
        $port.stats()
    }};
}

fn spawn_tcp_mcu(bid: usize, epoch: u32, addr: SocketAddr, clk_h: ClockHandle) -> McuHandle {
    let (stop, ready, soft) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let committed = Arc::new(Mutex::new(None));
    let (s, r, sr, c) = (stop.clone(), ready.clone(), soft.clone(), committed.clone());
    let thread = std::thread::spawn(move || {
        let mut port =
            SocketPort::<PollTcp, DEV_RX, DEV_TX>::client(PollTcp::connect(addr), NAMES[bid]);
        let mut mcu = HotplugMcu::new(bid, epoch, false);
        run_port_loop!(port, mcu, clk_h, s, r, sr, c)
    });
    McuHandle {
        stop,
        ready,
        soft_reboot: soft,
        committed,
        thread: Some(thread),
    }
}

fn spawn_pty_mcu(bid: usize, epoch: u32, master: File, clk_h: ClockHandle) -> McuHandle {
    let (stop, ready, soft) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let committed = Arc::new(Mutex::new(None));
    let (s, r, sr, c) = (stop.clone(), ready.clone(), soft.clone(), committed.clone());
    let thread = std::thread::spawn(move || {
        let mut port =
            StreamPort::<PollPty, DEV_RX, DEV_TX, 2048>::new(PollPty::new(master), NAMES[bid]);
        let mut mcu = HotplugMcu::new(bid, epoch, bid == OTA_BOARD);
        run_port_loop!(port, mcu, clk_h, s, r, sr, c)
    });
    McuHandle {
        stop,
        ready,
        soft_reboot: soft,
        committed,
        thread: Some(thread),
    }
}

struct SubTrack {
    stop: Arc<AtomicBool>,
    max_epoch_chunk: Arc<AtomicU32>,
    max_epoch_telem: Arc<AtomicU32>,
    epoch2_chunks: Arc<AtomicU32>,
    epoch2_telem: Arc<AtomicU32>,
    skipped: Arc<AtomicU32>,
    thread: Option<JoinHandle<()>>,
}

impl SubTrack {
    fn spawn(bid: usize, sock: PathBuf) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let max_epoch_chunk = Arc::new(AtomicU32::new(0));
        let max_epoch_telem = Arc::new(AtomicU32::new(0));
        let epoch2_chunks = Arc::new(AtomicU32::new(0));
        let epoch2_telem = Arc::new(AtomicU32::new(0));
        let skipped = Arc::new(AtomicU32::new(0));
        let (s, mc, mt, e2c, e2t, sk) = (
            stop.clone(),
            max_epoch_chunk.clone(),
            max_epoch_telem.clone(),
            epoch2_chunks.clone(),
            epoch2_telem.clone(),
            skipped.clone(),
        );
        let thread = std::thread::spawn(move || {
            let client =
                Orion::connect(&Address::Local(sock), &format!("hp-sub-{bid}")).expect("sub");
            let mut csub = client.subscribe(BOARD_TOPICS[bid][0].name).expect("chunks");
            let mut tsub = client.subscribe(BOARD_TOPICS[bid][1].name).expect("telem");
            while !s.load(Ordering::Relaxed) {
                let _ = csub.wait(Duration::from_millis(15));
                loop {
                    match csub.next() {
                        Next::Sample(sample) => {
                            assert_eq!(sample.payload.len(), CHUNK_LEN);
                            assert_eq!(u32_le(sample.payload, 0), bid as u32);
                            assert_eq!(&sample.payload[16..20], b"HPLG");
                            let ep = u32_le(sample.payload, 4);
                            let cidx = u32_le(sample.payload, 12);
                            assert_eq!(
                                sample.payload[CHUNK_HDR_LEN],
                                (ep as u8).wrapping_add(cidx as u8)
                            );
                            mc.fetch_max(ep, Ordering::Relaxed);
                            if ep >= 2 {
                                e2c.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Next::Skipped(n) => {
                            sk.fetch_add(n as u32, Ordering::Relaxed);
                        }
                        Next::Empty => break,
                    }
                }
                loop {
                    match tsub.next() {
                        Next::Sample(sample) => {
                            assert_eq!(sample.payload.len(), TELEM_LEN);
                            assert_eq!(u32_le(sample.payload, 0), bid as u32);
                            assert_eq!(&sample.payload[16..20], b"HTLM");
                            let ep = u32_le(sample.payload, 4);
                            mt.fetch_max(ep, Ordering::Relaxed);
                            if ep >= 2 {
                                e2t.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Next::Skipped(_) => {}
                        Next::Empty => break,
                    }
                }
            }
        });
        Self {
            stop,
            max_epoch_chunk,
            max_epoch_telem,
            epoch2_chunks,
            epoch2_telem,
            skipped,
            thread: Some(thread),
        }
    }

    fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().expect("sub").join().expect("sub join");
    }
}

/// Starts a `hold_cal` RPC on `bid`, waits until `Update::Doing("holding")` confirms the MCU
/// received it, then returns the live handle so the caller can drop power mid-RPC.
fn start_inflight_hold_rpc(host: &Orion, bid: usize) -> orion::actions::Run {
    let mut handle = host
        .run(&ActionCall {
            name: "hold_cal",
            target: ClientTarget::Resource(NAMES[bid].parse().expect("res")),
            args: &[],
            deadline_ms: 15_000,
            detached: false,
        })
        .expect("start hold_cal");
    until("hold_cal progress", || {
        match handle.wait(Duration::from_millis(50)) {
            Ok(Some(Update::Doing(d))) if d.message == "holding" => Some(()),
            _ => None,
        }
    });
    handle
}

#[test]
fn five_boards_hot_unplug_and_power_cycle_soak_recovers_bursts_telem_rpcs_and_ota() {
    let scratch = dir("fleet-hotplug");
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

    let sim_clk = SteppedClock::start(Duration::from_millis(5));
    let subs: Vec<_> = (0..BOARDS)
        .map(|bid| SubTrack::spawn(bid, sock.clone()))
        .collect();
    let mut m0 = Some(spawn_tcp_mcu(0, 1, board.network(), sim_clk.handle()));
    let mut it = masters.into_iter();
    let mut m1 = Some(spawn_pty_mcu(
        1,
        1,
        it.next().expect("m1"),
        sim_clk.handle(),
    ));
    let mut m2 = Some(spawn_pty_mcu(
        2,
        1,
        it.next().expect("m2"),
        sim_clk.handle(),
    ));
    let m3 = spawn_pty_mcu(3, 1, it.next().expect("m3"), sim_clk.handle());
    let m4 = spawn_pty_mcu(4, 1, it.next().expect("m4"), sim_clk.handle());

    // Wait for all 5 boards to stream epoch 1 bursts + telemetry and register all actions/OTA.
    until("all 5 boards online in epoch 1", || {
        let ready = m0.as_ref().expect("m0").ready.load(Ordering::Acquire)
            && m1.as_ref().expect("m1").ready.load(Ordering::Acquire)
            && m2.as_ref().expect("m2").ready.load(Ordering::Acquire)
            && m3.ready.load(Ordering::Acquire)
            && m4.ready.load(Ordering::Acquire);
        let flowing = subs.iter().all(|s| {
            s.max_epoch_chunk.load(Ordering::Relaxed) >= 1
                && s.max_epoch_telem.load(Ordering::Relaxed) >= 1
        });
        (ready && flowing).then_some(())
    });

    let host = Orion::connect(&Address::Local(sock.clone()), "hp-host").expect("host");
    // Baseline Action RPCs succeed across all 5 boards before faults.
    for name in NAMES {
        let (got, _) = invoke_u32_action(&host, name, "step_cal", &[], "stepping");
        assert_eq!(got, 1);
    }

    // --- FAULT 1: Abrupt PTY hot-unplug MID-OTA on Board 1 ---
    let ota_image = make_guarded_ota(96 * 1024, 2);
    let m1_holder = Arc::new(Mutex::new(m1.take()));
    let m1_unplug = m1_holder.clone();
    let link1 = links[0].clone();
    let unplugged = Arc::new(AtomicBool::new(false));
    let unplugged_cb = unplugged.clone();
    let mut t_ota_fail = UsableTimer::new(Duration::from_secs(5));
    let mid_ota = host
        .files()
        .push(OTA_PATH, &mut Cursor::new(&ota_image), move |got, _| {
            if got >= 16 * 1024 && !unplugged_cb.swap(true, Ordering::AcqRel) {
                let _ = std::fs::remove_file(&link1);
                if let Some(h) = m1_unplug.lock().expect("lock").take() {
                    let _ = h.stop_and_join();
                }
            }
        });
    assert!(
        unplugged.load(Ordering::Acquire),
        "hot-unplug must fire mid-OTA"
    );
    t_ota_fail.assert_within("mid-OTA unplug must fail promptly");
    if let Ok(st) = mid_ota {
        assert_eq!(st.state, FileState::Rejected, "aborted OTA must not commit");
    }

    // --- FAULT 2: Fast 0 ms PTY power-cycle MID-BURST + MID-RPC on Board 2 ---
    let mut hold2 = start_inflight_hold_rpc(&host, 2);
    let _ = m2.take().expect("m2").stop_and_join();
    let (master2b, slave2b) = pty();
    swap_symlink(&links[1], &slave2b);
    let m2_new = spawn_pty_mcu(2, 2, master2b, sim_clk.handle());
    let mut t_rpc2 = UsableTimer::new(Duration::from_secs(5));
    let ended2 = until(
        "in-flight RPC on board 2 terminates on power loss",
        || match hold2.wait(Duration::from_millis(50)) {
            Ok(Some(Update::Finished(done))) => Some(done.outcome),
            Err(_) => Some(ClientOutcome::Failed),
            _ => None,
        },
    );
    assert_ne!(ended2, ClientOutcome::Succeeded);
    t_rpc2.assert_within("board 2 power-loss RPC abort");

    // --- FAULT 3: In-place UART soft-reboot (`starts_over`) MID-BURST + MID-RPC on Board 3 ---
    let mut hold3 = start_inflight_hold_rpc(&host, 3);
    m3.soft_reboot.store(true, Ordering::Release);
    let mut t_rpc3 = UsableTimer::new(Duration::from_secs(5));
    let ended3 = until(
        "in-flight RPC on board 3 terminates on soft reboot",
        || match hold3.wait(Duration::from_millis(50)) {
            Ok(Some(Update::Finished(done))) => Some(done.outcome),
            Err(_) => Some(ClientOutcome::Failed),
            _ => None,
        },
    );
    assert_ne!(ended3, ClientOutcome::Succeeded);
    t_rpc3.assert_within("board 3 soft-reboot RPC abort");

    // --- FAULT 4: Abrupt TCP drop & reconnect MID-BURST on Board 0 ---
    let _ = m0.take().expect("m0").stop_and_join();
    let m0_new = spawn_tcp_mcu(0, 2, board.network(), sim_clk.handle());

    // Meanwhile healthy control Board 4 MUST still answer Action RPCs cleanly!
    let (c4, _) = invoke_u32_action(&host, NAMES[4], "step_cal", &[], "stepping");
    assert_eq!(c4, 2);

    // Replug Board 1 after >=300 ms so StreamCarrier exercises ENOENT retry & clean reopen.
    std::thread::sleep(Duration::from_millis(320));
    let (master1b, slave1b) = pty();
    symlink(&slave1b, &links[0]).expect("replug symlink 1");
    let m1_new = spawn_pty_mcu(1, 2, master1b, sim_clk.handle());

    // Wait for all 4 faulted boards to recover into epoch 2 (bursts + telemetry + actions/OTA).
    until("all 4 faulted boards recovered in epoch 2", || {
        let ready = m0_new.ready.load(Ordering::Acquire)
            && m1_new.ready.load(Ordering::Acquire)
            && m2_new.ready.load(Ordering::Acquire)
            && m3.ready.load(Ordering::Acquire);
        let flowing = (0..4).all(|bid| {
            subs[bid].epoch2_chunks.load(Ordering::Relaxed) >= 5
                && subs[bid].epoch2_telem.load(Ordering::Relaxed) >= 2
        });
        (ready && flowing).then_some(())
    });

    // Post-recovery Action RPCs succeed across ALL 5 boards!
    for (bid, name) in NAMES.iter().enumerate() {
        let (got, _) = invoke_u32_action(&host, name, "step_cal", &[], "stepping");
        let expected = if bid == 4 { 3 } else { 1 };
        assert_eq!(got, expected, "post-recovery RPC on board {bid}");
    }

    // Retry full guarded OTA on replugged Board 1 -> commits, passes boot_checked + confirm!
    let retry_ota = host
        .files()
        .push(OTA_PATH, &mut Cursor::new(&ota_image), |_, _| {})
        .expect("post-replug OTA push");
    assert_eq!(
        retry_ota.state,
        FileState::Committed,
        "{}",
        retry_ota.detail
    );
    assert_eq!(retry_ota.received, ota_image.len() as u64);
    let (slot, flash) = until("board 1 commits post-replug OTA", || {
        m1_new.committed.lock().expect("lock").take()
    });
    assert_eq!(slot, 1);
    let pol = ota_policy();
    let mut checked_flash = flash.clone();
    assert_eq!(
        boot_checked(&mut checked_flash, ResetReason::Normal, &pol),
        Some(1)
    );
    verify_boot_and_confirm(flash, &ota_image, OTA_PREFIX);

    // Healthy control Board 4 suffered ZERO skips and ZERO transport errors through all 4 faults!
    assert_eq!(
        subs[4].skipped.load(Ordering::Relaxed),
        0,
        "control board 4 skipped chunks"
    );

    // Clean teardown < 2s + Board::stop() asserts WeakComm zero-Rc-leak invariant.
    drop(host);
    for s in subs {
        s.stop();
    }
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    let _ = m0_new.stop_and_join();
    let _ = m1_new.stop_and_join();
    let _ = m2_new.stop_and_join();
    let _ = m3.stop_and_join();
    let s4 = m4.stop_and_join();
    assert_eq!(
        (s4.rx_errors, s4.tx_errors, s4.busy_drops),
        (0, 0, 0),
        "control board 4 errors"
    );
    drop(sim_clk);
    drop(logic);
    board.stop();
    td.assert_within("fleet_hotplug teardown");
}
