//! Deterministic stepped simulation clock and usable-time bounds for multi-board fleet soaks.
//!
//! When 5+ simulated MCU threads and a `FleetDirectory` host thread share a loaded machine,
//! independent `Instant::now()` wall clocks allow `FleetDirectory` to outrun a CPU-starved board
//! thread and falsely mark it `Stale`/`Dead`/`Evicted` (or cause false MCU heartbeat disconnects).
//!
//! [`SteppedClock`] fixes this with a single shared logical clock (`now_ms()` / `now_us()`) that
//! advances by `step` only once **both**:
//! 1. at least `step` of wall time has elapsed (never outrunning `orion-comm-app`'s real-time
//!    heartbeats or `orion-time`'s `ClockSync`), and
//! 2. every active registered participant ([`ClockGuard`]) has completed at least one poll turn
//!    since the previous tick (`checkpoint()`).
//!
//! Dropping a [`ClockGuard`] when a board leaves, unplugs, or exits immediately removes it from
//! the barrier so remaining boards and `FleetDirectory` continue advancing smoothly.

use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use orion::topics::Next;
use orion::{Address, Orion};
use orion_device_topics::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_TOUCH, CAP_VISION,
    ClockConfig, MediaFrameHeader, NodeDescriptor, PeerHealthConfig, PeerHealthMonitor,
    PeerHealthState, chip_arch,
};

struct SyncState {
    epoch: u64,
    registered: usize,
    arrived: usize,
    stopped: bool,
}

struct Inner {
    now_us: AtomicU64,
    epoch: AtomicU64,
    state: Mutex<SyncState>,
    cv: Condvar,
}

/// Shared stepped clock with an owned driver thread that stops and joins cleanly on drop.
pub struct SteppedClock {
    inner: Arc<Inner>,
    driver: Option<JoinHandle<()>>,
}

/// Cloneable handle passed into board and host threads to register [`ClockGuard`]s or read time.
#[derive(Clone)]
pub struct ClockHandle {
    inner: Arc<Inner>,
}

struct ClockParticipant {
    inner: Arc<Inner>,
    seen_epoch: Option<u64>,
}

fn deregister_participant(participant: ClockParticipant) {
    let mut st = participant.inner.state.lock().expect("clock lock");
    st.registered = st.registered.saturating_sub(1);
    if participant.seen_epoch == Some(st.epoch) {
        st.arrived = st.arrived.saturating_sub(1);
    }
    if st.arrived >= st.registered {
        participant.inner.cv.notify_all();
    }
}

/// Active participant registration on a [`SteppedClock`]. Automatically deregisters on drop.
pub struct ClockGuard(core::mem::DropGuard<ClockParticipant, fn(ClockParticipant)>);

impl SteppedClock {
    /// Starts a stepped clock that advances in increments of `step` once every registered
    /// participant has called [`ClockGuard::checkpoint`].
    pub fn start(step: Duration) -> Self {
        let step = step.max(Duration::from_millis(1));
        let step_us = step.as_micros() as u64;
        let inner = Arc::new(Inner {
            now_us: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
            state: Mutex::new(SyncState {
                epoch: 0,
                registered: 0,
                arrived: 0,
                stopped: false,
            }),
            cv: Condvar::new(),
        });
        let drv = Arc::clone(&inner);
        let driver = std::thread::Builder::new()
            .name("stepped-clock".into())
            .spawn(move || {
                let mut last_tick = Instant::now();
                let mut st = drv.state.lock().expect("clock lock");
                loop {
                    if st.stopped {
                        return;
                    }
                    let ready = st.registered == 0 || st.arrived >= st.registered;
                    if ready {
                        let elapsed = last_tick.elapsed();
                        if elapsed >= step {
                            drv.now_us.fetch_add(step_us, Ordering::Release);
                            st.epoch = st.epoch.wrapping_add(1);
                            st.arrived = 0;
                            drv.epoch.store(st.epoch, Ordering::Release);
                            last_tick = Instant::now();
                            continue;
                        }
                        let wait = step - elapsed;
                        let (guard, _) = drv.cv.wait_timeout(st, wait).expect("clock wait");
                        st = guard;
                    } else {
                        st = drv.cv.wait(st).expect("clock wait");
                    }
                }
            })
            .expect("spawn stepped-clock");
        Self {
            inner,
            driver: Some(driver),
        }
    }

    /// Returns a cloneable handle for worker threads.
    pub fn handle(&self) -> ClockHandle {
        ClockHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Registers a participant directly on this clock.
    pub fn register(&self) -> ClockGuard {
        self.handle().register()
    }

    /// Current logical time in milliseconds.
    pub fn now_ms(&self) -> u32 {
        (self.inner.now_us.load(Ordering::Acquire) / 1_000) as u32
    }

    /// Current logical time in microseconds.
    pub fn now_us(&self) -> u64 {
        self.inner.now_us.load(Ordering::Acquire)
    }
}

impl Drop for SteppedClock {
    fn drop(&mut self) {
        {
            let mut st = self.inner.state.lock().expect("clock lock");
            st.stopped = true;
            self.inner.cv.notify_all();
        }
        if let Some(driver) = self.driver.take() {
            let _ = driver.join();
        }
    }
}

impl ClockHandle {
    /// Registers a new active participant. The clock will not advance past the current epoch
    /// until this guard calls [`ClockGuard::checkpoint`] or is dropped.
    pub fn register(&self) -> ClockGuard {
        let mut st = self.inner.state.lock().expect("clock lock");
        st.registered += 1;
        drop(st);
        ClockGuard(core::mem::DropGuard::new(
            ClockParticipant {
                inner: Arc::clone(&self.inner),
                seen_epoch: None,
            },
            deregister_participant,
        ))
    }

    /// Current logical time in milliseconds.
    pub fn now_ms(&self) -> u32 {
        (self.inner.now_us.load(Ordering::Acquire) / 1_000) as u32
    }

    /// Current logical time in microseconds.
    pub fn now_us(&self) -> u64 {
        self.inner.now_us.load(Ordering::Acquire)
    }
}

impl ClockGuard {
    /// Current logical time in milliseconds.
    pub fn now_ms(&self) -> u32 {
        (self.0.inner.now_us.load(Ordering::Acquire) / 1_000) as u32
    }

    /// Current logical time in microseconds.
    pub fn now_us(&self) -> u64 {
        self.0.inner.now_us.load(Ordering::Acquire)
    }

    /// Reports that this participant completed a poll turn at the current clock epoch.
    /// Non-blocking and lock-free after the first checkpoint within an epoch.
    pub fn checkpoint(&mut self) {
        let participant = &mut *self.0;
        let cur = participant.inner.epoch.load(Ordering::Acquire);
        if participant.seen_epoch == Some(cur) {
            return;
        }
        let mut st = participant.inner.state.lock().expect("clock lock");
        if st.stopped {
            return;
        }
        if participant.seen_epoch != Some(st.epoch) {
            participant.seen_epoch = Some(st.epoch);
            st.arrived += 1;
            if st.arrived >= st.registered {
                participant.inner.cv.notify_all();
            }
        }
    }
}

/// Usable-time bound wrapper (`orion_usable::Bound`) for test duration assertions that must not
/// flake when a shared machine preempts the process.
pub struct UsableTimer {
    started: Instant,
    bound: Arc<Mutex<orion_usable::Bound>>,
    /// What reads the bound meanwhile, until told to stop.
    watch: Option<(Arc<AtomicBool>, JoinHandle<()>)>,
}

impl Drop for UsableTimer {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.watch.take() {
            stop.store(true, Ordering::Release);
            let _ = thread.join();
        }
    }
}

impl UsableTimer {
    /// Starts a timer bounded by `limit` of usable CPU time (wall time minus scheduling delay).
    pub fn new(limit: Duration) -> Self {
        Self {
            started: Instant::now(),
            bound: Arc::new(Mutex::new(orion_usable::Bound::new(limit))),
            watch: None,
        }
    }

    /// A timer read every 50 ms by a thread of its own, for work that waits on the disk while
    /// nothing looks at the timer: node logic's end waits for its saves and its audit log.
    pub fn watched(limit: Duration) -> Self {
        let mut timer = Self::new(limit);
        let stop = Arc::new(AtomicBool::new(false));
        let (bound, ended) = (Arc::clone(&timer.bound), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            while !ended.load(Ordering::Acquire) {
                bound.lock().expect("bound lock").usable();
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        timer.watch = Some((stop, thread));
        timer
    }

    /// Wall-clock duration elapsed since construction (for informational benchmark printouts).
    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    /// Usable CPU time elapsed since construction (wall time minus scheduling wait).
    pub fn usable(&mut self) -> Duration {
        self.bound.lock().expect("bound lock").usable()
    }

    /// Panics if usable CPU time exceeded the limit (or wall time reached 10x starvation).
    pub fn assert_within(&mut self, what: &str) {
        let over = self.bound.lock().expect("bound lock").over();
        if let Some(over) = over {
            panic!("{what}: {over}");
        }
    }
}

/// Atomically swaps a PTY symlink to a new slave path without dropping the path name.
pub fn swap_symlink(link: &Path, target: &Path) {
    let tmp = link.with_extension("new");
    let _ = std::fs::remove_file(&tmp);
    symlink(target, &tmp).expect("tmp symlink");
    std::fs::rename(&tmp, link).expect("atomic symlink swap");
}

/// Shared fast `ClockSync` configuration used by multi-board fleet soaks.
pub fn soak_clock_cfg() -> ClockConfig {
    ClockConfig {
        fast_poll_ms: 15,
        poll_ms: 250,
        retry_ms: 60,
        max_rtt_us: 100_000,
        ewma_shift: 2,
        ..ClockConfig::new()
    }
}

/// Standard synthetic 5-board fleet descriptor helper for soak tests.
pub fn fleet_descriptor(
    family: u16,
    bid: usize,
    serial: &[u8; 6],
    fw_ver: u32,
    hash: u32,
    extra_base_caps: u32,
) -> NodeDescriptor {
    let base = CAP_OTA | CAP_CLOCKSYNC | CAP_HEALTH | extra_base_caps;
    let (arch, caps) = match bid {
        0 => (chip_arch::RV32IMAFC, base | CAP_CAMERA),
        1 => (chip_arch::XTENSA_LX7, base | CAP_DISPLAY | CAP_TOUCH),
        2 => (chip_arch::RV32IMAC, base | CAP_VISION),
        3 => (chip_arch::RV32IMC, base | CAP_DISPLAY),
        _ => (chip_arch::RV32IMAC, base | CAP_VISION | CAP_TOUCH),
    };
    let d = NodeDescriptor::from_serial(family, arch, serial)
        .expect("serial")
        .with_firmware(fw_ver, hash)
        .with_caps(caps);
    if bid == 0 {
        d.with_stream(320, 240, *b"BTC4")
    } else {
        d
    }
}

/// Deterministic BTC4 delta payload length for frame `fid` (4-5 KiB).
pub const fn btc4_delta_len(fid: u32) -> usize {
    4_096 + ((fid as usize % 3) * 512)
}

/// Deterministic BTC4 delta payload length for frame `fid` (4-6 KiB).
pub const fn btc4_delta_len_6k(fid: u32) -> usize {
    4_096 + ((fid as usize % 5) * 512)
}

/// Deterministic BTC4 payload byte generator shared across producer and subscriber soaks.
pub const fn btc4_payload_byte(fid: u32, kf_id: u32, is_kf: bool, off: usize) -> u8 {
    let seed = fid
        .wrapping_mul(31)
        .wrapping_add(kf_id.wrapping_mul(17))
        .wrapping_add(if is_kf { 0xA5 } else { 0x3C });
    (off as u8).wrapping_mul(13).wrapping_add(seed as u8)
}

/// Verifies a received 320x240 BTC4 media frame payload bit-for-bit using a custom delta length.
pub fn btc4_verify_payload_with(
    h: &MediaFrameHeader,
    payload: &[u8],
    keyframe_bytes: usize,
    delta_len: fn(u32) -> usize,
) -> bool {
    let want = if h.is_keyframe() {
        keyframe_bytes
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
            .all(|(i, &b)| b == btc4_payload_byte(h.frame_id, h.keyframe_id, h.is_keyframe(), i))
}

/// Verifies a received 320x240 BTC4 media frame payload bit-for-bit (4-5 KiB deltas).
pub fn btc4_verify_payload(h: &MediaFrameHeader, payload: &[u8], keyframe_bytes: usize) -> bool {
    btc4_verify_payload_with(h, payload, keyframe_bytes, btc4_delta_len)
}

/// Summary returned by [`spawn_fleet_health_host`].
pub struct HealthHostReport<const N: usize> {
    pub malformed_health: u32,
    pub all_healthy: bool,
    pub heartbeats: [u32; N],
}

/// Spawns a host `PeerHealthMonitor<N>` subscribing to `node.{0..N}.ctrl` driven by [`SteppedClock`].
pub fn spawn_fleet_health_host<const N: usize>(
    sock: PathBuf,
    client_name: &'static str,
    stop: Arc<AtomicBool>,
    min_hb: Arc<AtomicU32>,
    clk_h: ClockHandle,
) -> JoinHandle<HealthHostReport<N>> {
    std::thread::spawn(move || {
        let mut clk = clk_h.register();
        let host = Orion::connect(&Address::Local(sock), client_name).expect("health connect");
        let mut readers: Vec<_> = (0..N)
            .map(|b| host.subscribe(&format!("node.{b}.ctrl")).expect("sub ctrl"))
            .collect();
        let mut hmon = PeerHealthMonitor::<N>::with_config(PeerHealthConfig {
            stale_ms: 1_500,
            dead_ms: 4_500,
        });
        let mut malformed_health = 0_u32;
        while !stop.load(Ordering::Acquire) {
            let (now_ms, mut any) = (clk.now_ms(), false);
            for (bid, r) in readers.iter_mut().enumerate() {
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
                    }
                }
            }
            if any {
                let lo = (0..N)
                    .map(|b| hmon.snapshot(b, now_ms).map_or(0, |s| s.heartbeats))
                    .min()
                    .unwrap_or(0);
                min_hb.store(lo, Ordering::Release);
            }
            clk.checkpoint();
            if !any {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        let now_ms = clk.now_ms();
        hmon.poll_all(now_ms, |_| {});
        let heartbeats =
            std::array::from_fn(|b| hmon.snapshot(b, now_ms).map_or(0, |s| s.heartbeats));
        HealthHostReport {
            malformed_health,
            all_healthy: hmon.count_in_state(PeerHealthState::Online) == N,
            heartbeats,
        }
    })
}
