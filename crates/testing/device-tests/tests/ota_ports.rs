//! End-to-end firmware image streaming over both `SocketPort` (`orion+tcp`) and `StreamPort`
//! (PTY / `StreamCarrier`) through a real comm core and node logic (`Sinks`).

use std::fs::File;
use std::io::Cursor;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use orion::files::FileState;
use orion::{Address, Orion};
use orion_device_core::{PortStats, SocketError, SocketIoError, SocketPort, StreamPort};
use orion_device_firmware::{
    Firmware, FlashError, Heard, NO_SLOT, RECORD_LEN, ResetReason, Rollback, SlotFlash, boot, load,
};
use orion_stubs::{Board, Options, Security};
use orion_wire::crc32c;

use crate::common::{Logic, PollPty, PollTcp, dir, pty, settings, until};

const SLOT_CAPACITY: usize = 512 * 1024;

/// Simulated two-slot flash with double-buffered boot records.
#[derive(Clone)]
struct MemoryFlash {
    slots: [Vec<u8>; 2],
    records: [[u8; RECORD_LEN]; 2],
}

impl MemoryFlash {
    fn new() -> Self {
        Self {
            slots: [vec![0xFF; SLOT_CAPACITY], vec![0xFF; SLOT_CAPACITY]],
            records: [[0xFF; RECORD_LEN]; 2],
        }
    }
}

impl SlotFlash for MemoryFlash {
    fn slot_capacity(&self) -> u32 {
        SLOT_CAPACITY as u32
    }

    fn erase_slot(&mut self, slot: u8) -> Result<(), FlashError> {
        self.slots[usize::from(slot)].fill(0xFF);
        Ok(())
    }

    fn write_slot(&mut self, slot: u8, offset: u32, data: &[u8]) -> Result<(), FlashError> {
        let at = offset as usize;
        let dst = self.slots[usize::from(slot)]
            .get_mut(at..at + data.len())
            .ok_or(FlashError)?;
        assert!(dst.iter().all(|&b| b == 0xFF), "write over unerased flash");
        dst.copy_from_slice(data);
        Ok(())
    }

    fn read_slot(&self, slot: u8, offset: u32, out: &mut [u8]) -> Result<(), FlashError> {
        let at = offset as usize;
        out.copy_from_slice(
            self.slots[usize::from(slot)]
                .get(at..at + out.len())
                .ok_or(FlashError)?,
        );
        Ok(())
    }

    fn read_record(&self, copy: u8, out: &mut [u8; RECORD_LEN]) -> Result<(), FlashError> {
        *out = self.records[usize::from(copy)];
        Ok(())
    }

    fn write_record(&mut self, copy: u8, data: &[u8; RECORD_LEN]) -> Result<(), FlashError> {
        self.records[usize::from(copy)] = *data;
        Ok(())
    }
}

struct OtaOutcome {
    slot: u8,
    flash: MemoryFlash,
    largest_chunk_payload: usize,
    chunk_frames: usize,
    stats: PortStats,
}

struct OtaDevice {
    stop: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    committed: Arc<Mutex<Option<OtaOutcome>>>,
    thread: Option<JoinHandle<()>>,
}

impl OtaDevice {
    fn start_socket<const RX: usize>(
        addr: SocketAddr,
        name: &'static str,
        prefix: &'static str,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(AtomicBool::new(false));
        let committed = Arc::new(Mutex::new(None));
        let (s, r, c) = (stop.clone(), ready.clone(), committed.clone());
        let thread = std::thread::spawn(move || {
            let mut port = SocketPort::<PollTcp, RX, 512>::client(PollTcp::connect(addr), name);
            let mut firmware = Firmware::new(prefix, MemoryFlash::new());
            let started = Instant::now();
            let mut largest = 0_usize;
            let mut chunks = 0_usize;
            while !s.load(Ordering::Relaxed) {
                let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
                let mut just_committed = None;
                let (rx, tx_reply) = match port.pump_until_idle(|link, frame| {
                    if frame.kind() == orion_wire::kind::FILE_CHUNK {
                        largest = largest.max(frame.payload().len());
                        chunks += 1;
                    }
                    if let Heard::Committed { slot } = firmware.handle(frame) {
                        just_committed = Some(slot);
                    }
                    firmware.poll(link, now);
                }) {
                    Ok(counts) => counts,
                    Err(_) if s.load(Ordering::Relaxed) => break,
                    Err(e) => panic!("socket ota pump: {e:?}"),
                };
                while port.next_event().is_some() {}
                let tx_poll = match port.poll_and_write(now, |link, t| firmware.poll(link, t)) {
                    Ok(n) => n,
                    Err(_) if s.load(Ordering::Relaxed) => break,
                    Err(e) => panic!("socket ota poll: {e:?}"),
                };
                if firmware.ready() {
                    r.store(true, Ordering::Release);
                }
                if let Some(slot) = just_committed {
                    *c.lock().expect("lock") = Some(OtaOutcome {
                        slot,
                        flash: firmware.slots().flash().clone(),
                        largest_chunk_payload: largest,
                        chunk_frames: chunks,
                        stats: port.stats(),
                    });
                }
                if rx == 0 && tx_reply == 0 && tx_poll == 0 {
                    std::thread::sleep(Duration::from_micros(100));
                }
            }
        });
        Self {
            stop,
            ready,
            committed,
            thread: Some(thread),
        }
    }

    fn start_stream<const RX: usize>(file: File, name: &'static str, prefix: &'static str) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(AtomicBool::new(false));
        let committed = Arc::new(Mutex::new(None));
        let (s, r, c) = (stop.clone(), ready.clone(), committed.clone());
        let thread = std::thread::spawn(move || {
            let mut port = StreamPort::<PollPty, RX, 512, 2048>::new(PollPty::new(file), name);
            let mut firmware = Firmware::new(prefix, MemoryFlash::new());
            let started = Instant::now();
            let mut largest = 0_usize;
            let mut chunks = 0_usize;
            while !s.load(Ordering::Relaxed) {
                let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
                let mut just_committed = None;
                let (rx, tx_reply) = match port.pump_until_idle(|link, frame| {
                    if frame.kind() == orion_wire::kind::FILE_CHUNK {
                        largest = largest.max(frame.payload().len());
                        chunks += 1;
                    }
                    if let Heard::Committed { slot } = firmware.handle(frame) {
                        just_committed = Some(slot);
                    }
                    firmware.poll(link, now);
                }) {
                    Ok(counts) => counts,
                    Err(_) if s.load(Ordering::Relaxed) => break,
                    Err(e) => panic!("stream ota pump: {e:?}"),
                };
                while port.next_event().is_some() {}
                let tx_poll = match port.poll_and_write(now, |link, t| firmware.poll(link, t)) {
                    Ok(n) => n,
                    Err(_) if s.load(Ordering::Relaxed) => break,
                    Err(e) => panic!("stream ota poll: {e:?}"),
                };
                if firmware.ready() {
                    r.store(true, Ordering::Release);
                }
                if let Some(slot) = just_committed {
                    *c.lock().expect("lock") = Some(OtaOutcome {
                        slot,
                        flash: firmware.slots().flash().clone(),
                        largest_chunk_payload: largest,
                        chunk_frames: chunks,
                        stats: port.stats(),
                    });
                }
                if rx == 0 && tx_reply == 0 && tx_poll == 0 {
                    std::thread::sleep(Duration::from_micros(100));
                }
            }
        });
        Self {
            stop,
            ready,
            committed,
            thread: Some(thread),
        }
    }

    fn take_outcome(&self) -> OtaOutcome {
        until("device committed firmware image", || {
            self.committed.lock().expect("lock").take()
        })
    }
}

impl Drop for OtaDevice {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn make_image(len: usize, seed: u32) -> Vec<u8> {
    (0..len as u32)
        .map(|i| (i.wrapping_mul(2_654_435_761).wrapping_add(seed) >> 13) as u8)
        .collect()
}

fn verify_boot_and_confirm(mut flash: MemoryFlash, expected: &[u8], prefix: &'static str) {
    let (_, record) = load(&flash);
    assert_eq!(record.active, 1);
    assert_eq!(record.trial, 1);
    assert_eq!(record.slots[1].len, expected.len() as u32);
    assert_eq!(record.slots[1].crc, crc32c(expected));
    assert_ne!(record.slots[1].digest, [0_u8; 32]);
    assert_eq!(&flash.slots[1][..expected.len()], expected);

    // A corrupted flash byte in the trial slot must be caught before starting it.
    let mut corrupted = flash.clone();
    corrupted.slots[1][expected.len() / 2] ^= 0x40;
    assert_eq!(boot(&mut corrupted, ResetReason::Normal), Some(0));
    assert_eq!(load(&corrupted).1.rollback, Some(Rollback::VerifyFailed));

    // Clean trial boot starts slot 1 once; confirming locks it in across normal & fault resets.
    assert_eq!(boot(&mut flash, ResetReason::Normal), Some(1));
    let mut app = Firmware::new(prefix, flash);
    assert_eq!(app.slots().record().trial, 1);
    app.confirm().expect("confirm trial image");
    let mut confirmed = app.slots().flash().clone();
    assert_eq!(load(&confirmed).1.trial, NO_SLOT);
    assert_eq!(boot(&mut confirmed, ResetReason::Normal), Some(1));
    assert_eq!(boot(&mut confirmed, ResetReason::Fault), Some(1));
}

#[test]
fn socket_port_ota_streams_image_verifies_sha256_crc_and_confirms() {
    let dir = dir("ota-socket");
    let board = Board::start_for_node(&dir);
    let _logic = Logic::start(settings(&dir));
    let prefix = "devices/net-mcu/firmware/";
    let device = OtaDevice::start_socket::<16384>(board.network(), "net-mcu", prefix);
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "ota-host")
        .expect("host connect");

    until("socket device registers FileSink", || {
        device.ready.load(Ordering::Acquire).then_some(())
    });

    let image = make_image(128 * 1024, 0x11);
    let mut progress_calls = 0_usize;
    let pushed = host
        .files()
        .push(
            "devices/net-mcu/firmware/app.bin",
            &mut Cursor::new(&image),
            |_, _| progress_calls += 1,
        )
        .expect("ota push over socket");
    assert_eq!(pushed.state, FileState::Committed, "{}", pushed.detail);
    assert_eq!(pushed.received, image.len() as u64);
    assert!(progress_calls > 0);

    let outcome = device.take_outcome();
    assert_eq!(outcome.slot, 1);
    assert!(
        outcome.largest_chunk_payload > 8192 && outcome.largest_chunk_payload <= 16384 - 8,
        "expected ~16 KiB OTA chunks over TCP, got {}",
        outcome.largest_chunk_payload
    );
    assert_eq!(outcome.stats.rx_errors, 0);
    assert_eq!(outcome.stats.tx_errors, 0);
    assert_eq!(outcome.stats.busy_drops, 0);
    assert!(outcome.stats.rx_frames >= outcome.chunk_frames as u32);
    assert!(outcome.stats.tx_frames >= outcome.chunk_frames as u32);

    verify_boot_and_confirm(outcome.flash, &image, prefix);
}

#[test]
fn stream_port_ota_clamps_chunks_to_carrier_limit_and_verifies_image() {
    let dir = dir("ota-stream");
    let (port, link) = pty();
    let board = Board::start_for_node_with_links(&dir, &[link]);
    let _logic = Logic::start(settings(&dir));
    let prefix = "devices/ser-mcu/firmware/";
    // Device RX is 16 KiB while StreamCarrier caps frames at 8 KiB: Link::rx_max() must clamp
    // the advertised FileSink max_chunk to the negotiated 8 KiB session limit.
    let device = OtaDevice::start_stream::<16384>(port, "ser-mcu", prefix);
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "ota-host")
        .expect("host connect");

    until("stream device registers FileSink", || {
        device.ready.load(Ordering::Acquire).then_some(())
    });

    let image = make_image(128 * 1024, 0x29);
    let pushed = host
        .files()
        .push(
            "devices/ser-mcu/firmware/app.bin",
            &mut Cursor::new(&image),
            |_, _| {},
        )
        .expect("ota push over stream");
    assert_eq!(pushed.state, FileState::Committed, "{}", pushed.detail);
    assert_eq!(pushed.received, image.len() as u64);

    let outcome = device.take_outcome();
    assert_eq!(outcome.slot, 1);
    assert!(
        outcome.largest_chunk_payload > 4096 && outcome.largest_chunk_payload <= 8192 - 8,
        "expected ~8 KiB carrier-clamped OTA chunks over serial, got {}",
        outcome.largest_chunk_payload
    );
    assert_eq!(outcome.stats.rx_errors, 0);
    assert_eq!(outcome.stats.tx_errors, 0);
    assert_eq!(outcome.stats.busy_drops, 0);
    assert!(outcome.stats.rx_frames >= outcome.chunk_frames as u32);
    assert!(outcome.stats.tx_frames >= outcome.chunk_frames as u32);

    verify_boot_and_confirm(outcome.flash, &image, prefix);
}

#[test]
fn security_on_allows_stream_port_ota_and_refuses_plain_socket_port() {
    let dir = dir("ota-security-on");
    let (port, link) = pty();
    let board = Board::start_with(
        &dir,
        Options {
            security: Security::On,
            links: vec![link],
            for_node: true,
            ..Options::default()
        },
    );
    let _logic = Logic::start(settings(&dir));

    // 1. Plain `orion+tcp` (`SocketPort::client`) must fail closed at the preamble when
    // `Security::On` is enabled (`STATUS_NEEDS_SIGNED = 1`).
    let mut sock = SocketPort::<PollTcp, 4096, 512>::client(
        PollTcp::connect(board.network()),
        "plain-net-mcu",
    );
    sock.poll_and_write(0, |_, _| {}).expect("send preamble");
    let refused = until(
        "plain tcp preamble refused under Security::On",
        || match sock.pump_read(|_, _| {}) {
            Err(SocketIoError::Protocol(err)) => Some(err),
            Ok(_) => None,
            Err(other) => panic!("unexpected socket error under Security::On: {other:?}"),
        },
    );
    assert_eq!(refused, SocketError::PreambleRefused(1));

    // 2. A wired link (`StreamCarrier` -> `Principal::Device` + `Roles::DEVICE`) passes `ON_BOARD`
    // for `FILE_SINK` and `FILE_STATUS` under `Security::On`.
    let prefix = "devices/sec-mcu/firmware/";
    let device = OtaDevice::start_stream::<16384>(port, "sec-mcu", prefix);
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "ota-host")
        .expect("local host connect");
    until(
        "stream device registers FileSink under Security::On",
        || device.ready.load(Ordering::Acquire).then_some(()),
    );

    let image = make_image(64 * 1024, 0x73);
    let pushed = host
        .files()
        .push(
            "devices/sec-mcu/firmware/app.bin",
            &mut Cursor::new(&image),
            |_, _| {},
        )
        .expect("ota push over stream under Security::On");
    assert_eq!(pushed.state, FileState::Committed, "{}", pushed.detail);
    assert_eq!(pushed.received, image.len() as u64);

    let outcome = device.take_outcome();
    assert_eq!(outcome.slot, 1);
    assert_eq!(outcome.stats.rx_errors, 0);
    assert_eq!(outcome.stats.tx_errors, 0);
    assert_eq!(outcome.stats.busy_drops, 0);
    verify_boot_and_confirm(outcome.flash, &image, prefix);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_ota_throughput_socket_and_stream() {
    let image = make_image(256 * 1024, 0x5A);

    // 1. SocketPort (`orion+tcp`, 16 KiB RX)
    {
        let dir = dir("bench-ota-socket");
        let board = Board::start_for_node(&dir);
        let _logic = Logic::start(settings(&dir));
        let device =
            OtaDevice::start_socket::<16384>(board.network(), "net-ota", "devices/net-ota/fw/");
        let host = Orion::connect(&Address::Local(board.socket().to_owned()), "ota-bench")
            .expect("connect");
        until("socket ready", || {
            device.ready.load(Ordering::Acquire).then_some(())
        });

        let t0 = Instant::now();
        let pushed = host
            .files()
            .push(
                "devices/net-ota/fw/app.bin",
                &mut Cursor::new(&image),
                |_, _| {},
            )
            .expect("push");
        let elapsed = t0.elapsed();
        assert_eq!(pushed.state, FileState::Committed, "{}", pushed.detail);
        let outcome = device.take_outcome();
        let mib_s = (image.len() as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        println!(
            "OTA SocketPort (16 KiB RX, 256 KiB image): {:.2} MiB/s ({:.2} ms, {} chunks, max_payload={} B, rx_err={}, tx_err={})",
            mib_s,
            elapsed.as_secs_f64() * 1e3,
            outcome.chunk_frames,
            outcome.largest_chunk_payload,
            outcome.stats.rx_errors,
            outcome.stats.tx_errors,
        );
    }

    // 2. StreamPort (PTY / StreamCarrier, 8 KiB negotiated limit)
    {
        let dir = dir("bench-ota-stream");
        let (port, link) = pty();
        let board = Board::start_for_node_with_links(&dir, &[link]);
        let _logic = Logic::start(settings(&dir));
        let device = OtaDevice::start_stream::<16384>(port, "ser-ota", "devices/ser-ota/fw/");
        let host = Orion::connect(&Address::Local(board.socket().to_owned()), "ota-bench")
            .expect("connect");
        until("stream ready", || {
            device.ready.load(Ordering::Acquire).then_some(())
        });

        let t0 = Instant::now();
        let pushed = host
            .files()
            .push(
                "devices/ser-ota/fw/app.bin",
                &mut Cursor::new(&image),
                |_, _| {},
            )
            .expect("push");
        let elapsed = t0.elapsed();
        assert_eq!(pushed.state, FileState::Committed, "{}", pushed.detail);
        let outcome = device.take_outcome();
        let mib_s = (image.len() as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        println!(
            "OTA StreamPort (8 KiB carrier limit, 256 KiB image): {:.2} MiB/s ({:.2} ms, {} chunks, max_payload={} B, rx_err={}, tx_err={})",
            mib_s,
            elapsed.as_secs_f64() * 1e3,
            outcome.chunk_frames,
            outcome.largest_chunk_payload,
            outcome.stats.rx_errors,
            outcome.stats.tx_errors,
        );
    }
}

fn make_guarded_image(
    target: &str,
    rev_min: u16,
    rev_max: u16,
    version: u32,
    body: usize,
) -> Vec<u8> {
    use orion_device_firmware::{HEADER_LEN, ImageHeader, TargetId};
    let mut img = make_image(body, version ^ 0x55);
    let total = (body + HEADER_LEN) as u32;
    let hdr = ImageHeader::new(
        TargetId::from_name(target).expect("target"),
        rev_min,
        rev_max,
        version,
        total,
    )
    .encode();
    img.extend_from_slice(&hdr);
    img
}

#[test]
fn guarded_ota_rejects_downgrade_and_wrong_target_then_commits_valid_upgrade() {
    use orion_device_firmware::{
        CheckedHeard, GuardRefused, GuardedFirmware, HeaderLocation, ImagePolicy, TargetId,
        VersionCheck, boot_checked,
    };

    let dir = dir("ota-guarded");
    let (port, link) = pty();
    let board = Board::start_for_node_with_links(&dir, &[link]);
    let _logic = Logic::start(settings(&dir));
    let prefix = "devices/guarded-mcu/firmware/";
    let target = TargetId::from_name("sensor-v2").expect("target");
    let policy = ImagePolicy::new(
        HeaderLocation::Trailer,
        target,
        2,
        VersionCheck::GreaterThan(3),
    );

    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(Mutex::new(None::<(u8, MemoryFlash, PortStats)>));
    let (s, r, c) = (stop.clone(), ready.clone(), committed.clone());
    let thread = std::thread::spawn(move || {
        let mut dev =
            StreamPort::<PollPty, 8192, 512, 2048>::new(PollPty::new(port), "guarded-mcu");
        let mut fw = GuardedFirmware::new(prefix, MemoryFlash::new(), policy);
        let started = Instant::now();
        while !s.load(Ordering::Relaxed) {
            let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
            let mut just_committed = None;
            let (rx, tx_r) = match dev.pump_until_idle(|link, frame| {
                if let CheckedHeard::Core(Heard::Committed { slot }) = fw.handle(frame) {
                    just_committed = Some(slot);
                }
                fw.poll(link, now);
            }) {
                Ok(n) => n,
                Err(_) if s.load(Ordering::Relaxed) => break,
                Err(e) => panic!("guarded ota pump: {e:?}"),
            };
            while dev.next_event().is_some() {}
            let tx_p = match dev.poll_and_write(now, |link, t| fw.poll(link, t)) {
                Ok(n) => n,
                Err(_) if s.load(Ordering::Relaxed) => break,
                Err(e) => panic!("guarded ota poll: {e:?}"),
            };
            if fw.ready() {
                r.store(true, Ordering::Release);
            }
            if let Some(slot) = just_committed {
                *c.lock().expect("lock") = Some((slot, fw.slots().flash().clone(), dev.stats()));
            }
            if rx == 0 && tx_r == 0 && tx_p == 0 {
                std::thread::sleep(Duration::from_micros(100));
            }
        }
    });

    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "guarded-host")
        .expect("connect");
    until("guarded device registers FileSink", || {
        ready.load(Ordering::Acquire).then_some(())
    });

    // 1. Wrong target board -> rejected fail-closed over wire.
    let wrong_target = make_guarded_image("sensor-v1", 1, 3, 4, 32 * 1024);
    let r1 = host
        .files()
        .push(
            "devices/guarded-mcu/firmware/wrong.bin",
            &mut Cursor::new(&wrong_target),
            |_, _| {},
        )
        .expect("push wrong target");
    assert_eq!(r1.state, FileState::Rejected);
    assert_eq!(r1.detail, GuardRefused::IncompatibleTarget.detail());
    assert!(committed.lock().expect("lock").is_none());

    // 2. Downgrade / equal version (v3 under GreaterThan(3)) -> rejected fail-closed over wire.
    let downgrade = make_guarded_image("sensor-v2", 1, 3, 3, 32 * 1024);
    let r2 = host
        .files()
        .push(
            "devices/guarded-mcu/firmware/old.bin",
            &mut Cursor::new(&downgrade),
            |_, _| {},
        )
        .expect("push downgrade");
    assert_eq!(r2.state, FileState::Rejected);
    assert_eq!(r2.detail, GuardRefused::Downgrade.detail());
    assert!(committed.lock().expect("lock").is_none());

    // 3. Valid upgraded image (v4, matching target & rev 1..=3) -> committed cleanly!
    let upgrade = make_guarded_image("sensor-v2", 1, 3, 4, 64 * 1024);
    let r3 = host
        .files()
        .push(
            "devices/guarded-mcu/firmware/v4.bin",
            &mut Cursor::new(&upgrade),
            |_, _| {},
        )
        .expect("push upgrade");
    assert_eq!(r3.state, FileState::Committed, "{}", r3.detail);
    assert_eq!(r3.received, upgrade.len() as u64);

    let (slot, mut flash, stats) = until("device commits valid upgrade", || {
        committed.lock().expect("lock").take()
    });
    assert_eq!(slot, 1);
    assert_eq!(
        (stats.rx_errors, stats.tx_errors, stats.busy_drops),
        (0, 0, 0)
    );

    assert_eq!(
        boot_checked(&mut flash, ResetReason::Normal, &policy),
        Some(1)
    );
    let mut booted = GuardedFirmware::new(prefix, flash, policy);
    booted.confirm().expect("confirm");
    assert_eq!(load(booted.slots().flash()).1.trial, NO_SLOT);

    stop.store(true, Ordering::Relaxed);
    thread.join().expect("mcu thread");
}
