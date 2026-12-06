//! What the device tests share: the device's end of a pseudo-terminal, a board directory,
//! node logic in a thread, and waiting for something to be true.

#![allow(dead_code)]

pub mod autonomy;
pub mod calib_soak;
pub mod calibration_soak;
pub mod clock;
pub mod delta;
pub mod diag_alert_soak;
pub mod diag_snapshot_soak;
pub mod election_soak;
pub mod exposure_sync_soak;
pub mod fault_soak;
pub mod fleet_ctrl_soak;
pub mod fused_pose_soak;
pub mod mesh_soak;
pub mod motion_soak;
pub mod ota_rollout_soak;
pub mod ota_staging_soak;
pub mod pacing_soak;
pub mod perception_soak;
pub mod power_soak;
pub mod preview_soak;
pub mod relay_mux_soak;
pub mod sector_ota_soak;
pub mod trigger_sync_soak;
pub mod vision_health_soak;
pub mod vision_sync_soak;

use std::fmt;
use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use embedded_io::{
    Error as EmbeddedIoError, ErrorKind as IoErrorKind, ErrorType, Read as ERead, ReadReady,
    Write as EWrite,
};
use orion_node_app::{Node, NodeSettings};
use orion_scratch::Scratch;
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use tokio::sync::oneshot;

/// A pseudo-terminal: the device's end, and the path of the end the board opens.
pub fn pty() -> (File, PathBuf) {
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("openpt");
    grantpt(&master).expect("grantpt");
    unlockpt(&master).expect("unlockpt");
    let path = ptsname(&master, Vec::new()).expect("ptsname");
    // Put the PTY line discipline into raw mode directly via `master` (never opening/closing
    // the slave, which would latch POLLHUP/EIO on master) so bytes written before the host
    // carrier opens the slave are never echoed back or newline-mangled as cooked-mode input.
    if let Ok(mut tio) = rustix::termios::tcgetattr(&master) {
        tio.make_raw();
        let _ = rustix::termios::tcsetattr(&master, rustix::termios::OptionalActions::Now, &tio);
    }
    rustix::io::ioctl_fionbio(&master, true).expect("non-blocking");
    (
        File::from(master),
        PathBuf::from(path.into_string().expect("path")),
    )
}

pub fn dir(name: &str) -> Scratch {
    Scratch::new(&format!("device-{name}"))
}

pub fn settings(dir: &Path) -> NodeSettings {
    let mut source = orion_config::Source::parse("", []).expect("no settings");
    let mut settings = NodeSettings::from_source(&mut source).expect("defaults");
    settings.config.socket = dir.join("orion.sock");
    settings.config.state_dir = dir.join("state");
    settings.files_dir = dir.join("files");
    settings.audit = Some(orion_audit::AuditConfig::new(&dir.join("state/audit.log")));
    settings.config.node_name = "board".parse().expect("name");
    settings
}

/// Node logic in a thread of its own, until dropped.
pub struct Logic {
    kill: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Logic {
    pub fn start(settings: NodeSettings) -> Self {
        let (kill, killed) = oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async move {
                let mut node = Node::load(settings).expect("node logic starts");
                tokio::select! {
                    () = node.run(std::future::pending()) => {}
                    _ = killed => {}
                }
            });
        });
        Self {
            kill: Some(kill),
            thread: Some(thread),
        }
    }
}

impl Drop for Logic {
    fn drop(&mut self) {
        if let (Some(kill), Some(thread)) = (self.kill.take(), self.thread.take()) {
            let _ = kill.send(());
            let _ = thread.join();
        }
    }
}

pub fn until<T>(what: &str, mut done: impl FnMut() -> Option<T>) -> T {
    let mut bound = orion_usable::Bound::new(Duration::from_secs(15));
    loop {
        if let Some(value) = done() {
            return value;
        }
        if let Some(over) = bound.over() {
            panic!("{what}: {over}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Debug)]
pub struct IoErr(pub std::io::Error);

impl fmt::Display for IoErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for IoErr {}

impl EmbeddedIoError for IoErr {
    fn kind(&self) -> IoErrorKind {
        match self.0.kind() {
            ErrorKind::TimedOut => IoErrorKind::TimedOut,
            ErrorKind::Interrupted => IoErrorKind::Interrupted,
            ErrorKind::BrokenPipe => IoErrorKind::BrokenPipe,
            ErrorKind::ConnectionReset => IoErrorKind::ConnectionReset,
            ErrorKind::WriteZero => IoErrorKind::WriteZero,
            _ => IoErrorKind::Other,
        }
    }
}

/// Non-blocking TCP stream adapted to `embedded-io` for `SocketPort` tests.
pub struct PollTcp(TcpStream);

impl PollTcp {
    pub fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("tcp connect");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_nonblocking(true).expect("nonblocking");
        Self(stream)
    }
}

impl ErrorType for PollTcp {
    type Error = IoErr;
}

impl ReadReady for PollTcp {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        let mut peek = [0_u8; 1];
        match self.0.peek(&mut peek) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for PollTcp {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        loop {
            match self.0.read(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }
}

impl EWrite for PollTcp {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.0.write(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.0.flush().map_err(IoErr)
    }
}

/// Non-blocking pseudo-terminal adapted to `embedded-io` for `StreamPort` tests.
pub struct PollPty {
    file: File,
    pending: Option<u8>,
}

impl PollPty {
    pub fn new(file: File) -> Self {
        Self {
            file,
            pending: None,
        }
    }
}

impl ErrorType for PollPty {
    type Error = IoErr;
}

impl ReadReady for PollPty {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        if self.pending.is_some() {
            return Ok(true);
        }
        let mut byte = [0_u8; 1];
        match self.file.read(&mut byte) {
            Ok(0) => Ok(true),
            Ok(_) => {
                self.pending = Some(byte[0]);
                Ok(true)
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) => Ok(true),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for PollPty {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut off = 0;
        if let Some(byte) = self.pending.take() {
            buf[0] = byte;
            off = 1;
        }
        match self.file.read(&mut buf[off..]) {
            Ok(n) => Ok(off + n),
            Err(e) if e.kind() == ErrorKind::WouldBlock && off > 0 => Ok(off),
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) => Ok(off),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl EWrite for PollPty {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.file.write(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// Simulated two-slot flash with double-buffered boot records for firmware update tests.
#[derive(Clone)]
pub struct MemFlash {
    pub slots: [Vec<u8>; 2],
    pub records: [[u8; orion_device_firmware::RECORD_LEN]; 2],
}

impl MemFlash {
    pub fn new(slot_capacity: usize) -> Self {
        Self {
            slots: [vec![0xFF; slot_capacity], vec![0xFF; slot_capacity]],
            records: [[0xFF; orion_device_firmware::RECORD_LEN]; 2],
        }
    }
}

impl orion_device_firmware::SlotFlash for MemFlash {
    fn slot_capacity(&self) -> u32 {
        self.slots[0].len() as u32
    }

    fn erase_slot(&mut self, slot: u8) -> Result<(), orion_device_firmware::FlashError> {
        self.slots[usize::from(slot)].fill(0xFF);
        Ok(())
    }

    fn write_slot(
        &mut self,
        slot: u8,
        offset: u32,
        data: &[u8],
    ) -> Result<(), orion_device_firmware::FlashError> {
        let at = offset as usize;
        let dst = self.slots[usize::from(slot)]
            .get_mut(at..at + data.len())
            .ok_or(orion_device_firmware::FlashError)?;
        assert!(dst.iter().all(|&b| b == 0xFF), "write over unerased flash");
        dst.copy_from_slice(data);
        Ok(())
    }

    fn read_slot(
        &self,
        slot: u8,
        offset: u32,
        out: &mut [u8],
    ) -> Result<(), orion_device_firmware::FlashError> {
        let at = offset as usize;
        out.copy_from_slice(
            self.slots[usize::from(slot)]
                .get(at..at + out.len())
                .ok_or(orion_device_firmware::FlashError)?,
        );
        Ok(())
    }

    fn read_record(
        &self,
        copy: u8,
        out: &mut [u8; orion_device_firmware::RECORD_LEN],
    ) -> Result<(), orion_device_firmware::FlashError> {
        *out = self.records[usize::from(copy)];
        Ok(())
    }

    fn write_record(
        &mut self,
        copy: u8,
        data: &[u8; orion_device_firmware::RECORD_LEN],
    ) -> Result<(), orion_device_firmware::FlashError> {
        self.records[usize::from(copy)] = *data;
        Ok(())
    }
}

pub fn make_test_image(len: usize, seed: u32) -> Vec<u8> {
    (0..len as u32)
        .map(|i| (i.wrapping_mul(2_654_435_761).wrapping_add(seed) >> 13) as u8)
        .collect()
}

pub fn verify_boot_and_confirm(mut flash: MemFlash, expected: &[u8], prefix: &'static str) {
    use orion_device_firmware::{Firmware, NO_SLOT, ResetReason, Rollback, boot, load};
    let (_, rec) = load(&flash);
    assert_eq!((rec.active, rec.trial), (1, 1));
    assert_eq!(rec.slots[1].len, expected.len() as u32);
    assert_eq!(rec.slots[1].crc, orion_wire::crc32c(expected));
    assert_ne!(rec.slots[1].digest, [0_u8; 32]);
    assert_eq!(&flash.slots[1][..expected.len()], expected);

    let mut bad = flash.clone();
    bad.slots[1][expected.len() / 2] ^= 0x80;
    assert_eq!(boot(&mut bad, ResetReason::Normal), Some(0));
    assert_eq!(load(&bad).1.rollback, Some(Rollback::VerifyFailed));

    assert_eq!(boot(&mut flash, ResetReason::Normal), Some(1));
    let mut app = Firmware::new(prefix, flash);
    app.confirm().expect("confirm trial image");
    let mut confirmed = app.slots().flash().clone();
    assert_eq!(load(&confirmed).1.trial, NO_SLOT);
    assert_eq!(boot(&mut confirmed, ResetReason::Normal), Some(1));
    assert_eq!(boot(&mut confirmed, ResetReason::Fault), Some(1));
}

pub fn u32_le(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(bytes[off..off + 4].try_into().expect("u32"))
}

pub fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        0
    } else {
        sorted[((sorted.len() - 1) * pct) / 100]
    }
}

/// Summary latency statistics in microseconds (min intentionally omitted).
#[derive(Clone, Copy, Debug, Default)]
pub struct LatSummary {
    pub count: usize,
    pub avg: u64,
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub max: u64,
}

impl fmt::Display for LatSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "(n={}) AVG={} P50={} P90={} P99={} MAX={} us",
            self.count, self.avg, self.p50, self.p90, self.p99, self.max
        )
    }
}

pub fn summarize_latencies(mut samples: Vec<u64>) -> LatSummary {
    if samples.is_empty() {
        return LatSummary::default();
    }
    samples.sort_unstable();
    let count = samples.len();
    let sum: u128 = samples.iter().map(|&v| u128::from(v)).sum();
    LatSummary {
        count,
        avg: (sum / count as u128) as u64,
        p50: percentile(&samples, 50),
        p90: percentile(&samples, 90),
        p99: percentile(&samples, 99),
        max: *samples.last().unwrap_or(&0),
    }
}

pub fn invoke_u32_action(
    host: &orion::Orion,
    resource: &str,
    name: &str,
    args: &[u8],
    expected_msg: &str,
) -> (u32, Duration) {
    use orion::actions::{ActionCall, Outcome, Target, Update};
    let t0 = Instant::now();
    let mut handle = host
        .run(&ActionCall {
            name,
            target: Target::Resource(resource.parse().expect("resource")),
            args,
            deadline_ms: 10_000,
            detached: false,
        })
        .expect("run action");
    let mut saw_progress = false;
    let deadline = t0 + Duration::from_secs(15);
    let finished = loop {
        assert!(
            Instant::now() < deadline,
            "RPC {name} on {resource} timed out"
        );
        match handle.wait(Duration::from_secs(1)).expect("action wait") {
            Some(Update::Doing(d)) if d.percent == 50 && d.message == expected_msg => {
                saw_progress = true;
            }
            Some(Update::Doing(_)) | None => {}
            Some(Update::Finished(done)) => break done,
        }
    };
    let elapsed = t0.elapsed();
    assert!(
        saw_progress,
        "expected Update::Doing({expected_msg}) for {name}"
    );
    assert_eq!(finished.outcome, Outcome::Succeeded);
    assert_eq!(finished.output.len(), 4);
    (u32_le(&finished.output, 0), elapsed)
}

pub fn call_action_bytes(
    host: &orion::Orion,
    resource: &str,
    name: &str,
    args: &[u8],
) -> (Vec<u8>, u64) {
    use orion::actions::{ActionCall, Outcome, Target, Update};
    let t0 = Instant::now();
    let mut handle = host
        .run(&ActionCall {
            name,
            target: Target::Resource(resource.parse().expect("res")),
            args,
            deadline_ms: 10_000,
            detached: false,
        })
        .expect("run action");
    let deadline = t0 + Duration::from_secs(15);
    let done = loop {
        assert!(
            Instant::now() < deadline,
            "RPC {name} on {resource} timed out"
        );
        if let Some(Update::Finished(done)) = handle.wait(Duration::from_secs(1)).expect("wait") {
            break done;
        }
    };
    assert_eq!(done.outcome, Outcome::Succeeded);
    (done.output, t0.elapsed().as_micros() as u64)
}
