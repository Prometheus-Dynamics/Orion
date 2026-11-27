//! Zero-alloc `#![no_std]` device health heartbeat (`HealthBeacon`) and peer liveness monitor
//! (`PeerHealthMonitor`).
//!
//! Devices periodically emit a fixed 24-byte little-endian [`HealthBeacon`] reporting uptime,
//! reset reason, boot count, free RAM, CPU utilization (permille), temperature (centidegrees C),
//! cumulative drop count, and status flags — with zero floating-point math and zero 64-bit
//! division. [`PeerHealthMonitor`] tracks `Online` / `Stale` / `Dead` transitions and detects
//! unexpected reboots (via `boot_count` change or `uptime_ms` wrap-back).
//!
//! Wire layout (24 bytes, little-endian, fail-closed):
//! ```text
//! [0..2]   magic        = *b"OH"
//! [2]      version      = 1
//! [3]      flags        = bitflags (bits 0..5 defined, bits 6..7 = 0)
//! [4..8]   uptime_ms    = u32 LE
//! [8]      reset_reason = u8 (see HealthResetReason)
//! [9]      reserved     = 0
//! [10..12] boot_count   = u16 LE
//! [12..14] free_ram_kb  = u16 LE
//! [14..16] cpu_permille = u16 LE (0..=1000)
//! [16..18] temp_cdeg    = i16 LE (centidegrees C; TEMP_UNAVAILABLE = i16::MIN)
//! [18..20] reserved2    = 0 (u16 LE)
//! [20..24] active_drops = u32 LE
//! ```

/// Magic bytes starting every encoded [`HealthBeacon`]: `"OH"`.
pub const HEALTH_MAGIC: [u8; 2] = *b"OH";

/// Current health beacon wire format version.
pub const HEALTH_VERSION: u8 = 1;

/// Fixed byte length of an encoded [`HealthBeacon`].
pub const HEALTH_BEACON_LEN: usize = 24;

/// Sentinel `temp_cdeg` indicating no temperature sensor reading is available.
pub const TEMP_UNAVAILABLE: i16 = i16::MIN;

/// Health flag: subsystem is operating in a degraded state.
pub const HEALTH_FLAG_DEGRADED: u8 = 0x01;
/// Health flag: 2-way `ClockSync` is locked to the host clock.
pub const HEALTH_FLAG_CLOCK_LOCKED: u8 = 0x02;
/// Health flag: firmware trial image is pending confirmation.
pub const HEALTH_FLAG_OTA_PENDING: u8 = 0x04;
/// Health flag: thermal warning threshold exceeded.
pub const HEALTH_FLAG_THERMAL_WARN: u8 = 0x08;
/// Health flag: free RAM below low-water mark.
pub const HEALTH_FLAG_LOW_MEM: u8 = 0x10;
/// Health flag: primary data/media stream is active.
pub const HEALTH_FLAG_STREAMING: u8 = 0x20;

const HEALTH_FLAGS_MASK: u8 = HEALTH_FLAG_DEGRADED
    | HEALTH_FLAG_CLOCK_LOCKED
    | HEALTH_FLAG_OTA_PENDING
    | HEALTH_FLAG_THERMAL_WARN
    | HEALTH_FLAG_LOW_MEM
    | HEALTH_FLAG_STREAMING;

/// Portable reset / boot cause constants for [`HealthBeacon::reset_reason`].
pub mod health_reset {
    /// Cause unknown or not reported.
    pub const UNKNOWN: u8 = 0;
    /// Cold power-on reset.
    pub const POWER_ON: u8 = 1;
    /// Clean software-requested reset.
    pub const SOFTWARE: u8 = 2;
    /// Hardware or task watchdog timeout reset.
    pub const WATCHDOG: u8 = 3;
    /// Supply brownout reset.
    pub const BROWNOUT: u8 = 4;
    /// CPU exception / hard fault reset.
    pub const FAULT: u8 = 5;
    /// Planned reboot into a newly staged firmware image.
    pub const OTA: u8 = 6;
    /// External reset pin assertion.
    pub const EXTERNAL: u8 = 7;
}

/// Why decoding or observing a [`HealthBeacon`] failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthError {
    /// Bad magic, version, length, non-zero reserved bytes, unknown flags, or `cpu_permille > 1000`.
    Malformed,
    /// Monitor slot index out of bounds (`slot >= N`).
    InvalidSlot,
}

/// Fixed-size compact device health heartbeat.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HealthBeacon {
    /// Monotonic uptime since boot in milliseconds.
    pub uptime_ms: u32,
    /// Reset / boot cause (see [`health_reset`]).
    pub reset_reason: u8,
    /// Persistent or monotonic boot counter for reboot detection.
    pub boot_count: u16,
    /// Available RAM in KiB.
    pub free_ram_kb: u16,
    /// CPU load in permille (`0..=1000`, where `1000` = `100.0%`).
    pub cpu_permille: u16,
    /// Temperature in centidegrees Celsius (`2540` = `25.40 C`, or [`TEMP_UNAVAILABLE`]).
    pub temp_cdeg: i16,
    /// Cumulative drop/error counter observed by the device.
    pub active_drops: u32,
    /// Status bitflags (`HEALTH_FLAG_*`).
    pub flags: u8,
}

impl HealthBeacon {
    /// Checks invariants (`flags` uses only defined bits; `cpu_permille <= 1000`).
    ///
    /// # Errors
    ///
    /// [`HealthError::Malformed`] if any invariant fails.
    pub const fn validate(&self) -> Result<(), HealthError> {
        if (self.flags & !HEALTH_FLAGS_MASK) != 0 || self.cpu_permille > 1_000 {
            return Err(HealthError::Malformed);
        }
        Ok(())
    }

    /// Whether every flag bit in `mask` is set.
    #[must_use]
    pub const fn has_flag(&self, mask: u8) -> bool {
        (self.flags & mask) == mask
    }

    /// Encodes this beacon into `out`, returning [`HEALTH_BEACON_LEN`] or `None` if `out` is too
    /// small or validation fails.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if self.validate().is_err() {
            return None;
        }
        let dst = out.get_mut(..HEALTH_BEACON_LEN)?;
        dst[0] = HEALTH_MAGIC[0];
        dst[1] = HEALTH_MAGIC[1];
        dst[2] = HEALTH_VERSION;
        dst[3] = self.flags;
        put_u32_le(dst, 4, self.uptime_ms)?;
        dst[8] = self.reset_reason;
        dst[9] = 0;
        put_u16_le(dst, 10, self.boot_count)?;
        put_u16_le(dst, 12, self.free_ram_kb)?;
        put_u16_le(dst, 14, self.cpu_permille)?;
        put_u16_le(dst, 16, self.temp_cdeg.cast_unsigned())?;
        put_u16_le(dst, 18, 0)?;
        put_u32_le(dst, 20, self.active_drops)?;
        Some(HEALTH_BEACON_LEN)
    }

    /// Decodes and validates a 24-byte [`HealthBeacon`] from `input`.
    ///
    /// # Errors
    ///
    /// [`HealthError::Malformed`] on wrong length, bad magic/version, non-zero reserved bytes,
    /// unknown flag bits, or `cpu_permille > 1000`.
    pub fn decode(input: &[u8]) -> Result<Self, HealthError> {
        if input.len() != HEALTH_BEACON_LEN {
            return Err(HealthError::Malformed);
        }
        if input[0] != HEALTH_MAGIC[0]
            || input[1] != HEALTH_MAGIC[1]
            || input[2] != HEALTH_VERSION
            || input[9] != 0
            || get_u16_le(input, 18) != Some(0)
        {
            return Err(HealthError::Malformed);
        }
        let beacon = Self {
            uptime_ms: get_u32_le(input, 4).ok_or(HealthError::Malformed)?,
            reset_reason: input[8],
            boot_count: get_u16_le(input, 10).ok_or(HealthError::Malformed)?,
            free_ram_kb: get_u16_le(input, 12).ok_or(HealthError::Malformed)?,
            cpu_permille: get_u16_le(input, 14).ok_or(HealthError::Malformed)?,
            temp_cdeg: get_u16_le(input, 16)
                .ok_or(HealthError::Malformed)?
                .cast_signed(),
            active_drops: get_u32_le(input, 20).ok_or(HealthError::Malformed)?,
            flags: input[3],
        };
        beacon.validate()?;
        Ok(beacon)
    }
}

/// Liveness state tracked per peer by [`PeerHealthMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerHealthState {
    /// No beacon has ever been received for this peer.
    #[default]
    Unknown,
    /// A beacon arrived within `stale_ms`.
    Online,
    /// No beacon arrived for at least `stale_ms`, but less than `dead_ms`.
    Stale,
    /// No beacon arrived for at least `dead_ms`.
    Dead,
}

/// Timeout thresholds for [`PeerHealthMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerHealthConfig {
    /// Silence duration before transitioning `Online -> Stale`, in milliseconds.
    pub stale_ms: u32,
    /// Silence duration before transitioning to `Dead`, in milliseconds.
    pub dead_ms: u32,
}

impl PeerHealthConfig {
    /// Default thresholds: `stale_ms = 1_500`, `dead_ms = 4_500`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stale_ms: 1_500,
            dead_ms: 4_500,
        }
    }
}

impl Default for PeerHealthConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Event emitted when a beacon is observed or a peer's liveness state changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerHealthEvent {
    /// Peer became [`PeerHealthState::Online`] (initial beacon or recovery from `Stale`/`Dead`).
    Online {
        /// Monitored peer slot index.
        slot: usize,
        /// Newly observed beacon.
        beacon: HealthBeacon,
    },
    /// Steady-state beacon received while already [`PeerHealthState::Online`].
    Heartbeat {
        /// Monitored peer slot index.
        slot: usize,
        /// Newly observed beacon.
        beacon: HealthBeacon,
    },
    /// Peer rebooted (either `boot_count` changed or `uptime_ms` moved backwards).
    Rebooted {
        /// Monitored peer slot index.
        slot: usize,
        /// Previous `boot_count` seen for this peer.
        prev_boot: u16,
        /// New `boot_count` carried by `beacon`.
        new_boot: u16,
        /// Newly observed beacon.
        beacon: HealthBeacon,
    },
    /// Peer transitioned due to silence timeout (`Online -> Stale`, `Stale -> Dead`, etc.).
    StateChanged {
        /// Monitored peer slot index.
        slot: usize,
        /// Previous liveness state.
        from: PeerHealthState,
        /// New liveness state.
        to: PeerHealthState,
    },
}

/// Point-in-time health snapshot of one monitored peer slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerHealthSnapshot {
    /// Current liveness state.
    pub state: PeerHealthState,
    /// Last validated beacon, if any.
    pub last_beacon: Option<HealthBeacon>,
    /// Total valid beacons received for this peer.
    pub heartbeats: u32,
    /// Total detected reboots.
    pub reboots: u32,
    /// Total transitions into [`PeerHealthState::Stale`].
    pub stale_transitions: u32,
    /// Total transitions into [`PeerHealthState::Dead`].
    pub dead_transitions: u32,
    /// Milliseconds elapsed since the last beacon (`0` while [`PeerHealthState::Unknown`]).
    pub age_ms: u32,
}

#[derive(Clone, Copy, Debug)]
struct PeerSlot {
    state: PeerHealthState,
    last_seen_ms: u32,
    last_beacon: Option<HealthBeacon>,
    heartbeats: u32,
    reboots: u32,
    stale_transitions: u32,
    dead_transitions: u32,
}

impl PeerSlot {
    const fn new() -> Self {
        Self {
            state: PeerHealthState::Unknown,
            last_seen_ms: 0,
            last_beacon: None,
            heartbeats: 0,
            reboots: 0,
            stale_transitions: 0,
            dead_transitions: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` health monitor tracking up to `N` peers (`Online` / `Stale` / `Dead`
/// transitions + reboot detection).
#[derive(Debug)]
pub struct PeerHealthMonitor<const N: usize> {
    cfg: PeerHealthConfig,
    slots: [PeerSlot; N],
}

impl<const N: usize> Default for PeerHealthMonitor<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> PeerHealthMonitor<N> {
    /// Creates a monitor with default [`PeerHealthConfig`] thresholds.
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(PeerHealthConfig::new())
    }

    /// Creates a monitor with explicit `stale_ms` and `dead_ms` thresholds.
    #[must_use]
    pub const fn with_config(cfg: PeerHealthConfig) -> Self {
        Self {
            cfg,
            slots: [PeerSlot::new(); N],
        }
    }

    /// Records a validated `beacon` for `slot` at monotonic timestamp `now_ms`.
    ///
    /// Returns `None` if `slot >= N`.
    pub fn observe(
        &mut self,
        slot: usize,
        now_ms: u32,
        beacon: HealthBeacon,
    ) -> Option<PeerHealthEvent> {
        let entry = self.slots.get_mut(slot)?;
        let prev_state = entry.state;
        let prev_beacon = entry.last_beacon;
        entry.last_seen_ms = now_ms;
        entry.last_beacon = Some(beacon);
        entry.state = PeerHealthState::Online;
        entry.heartbeats = entry.heartbeats.wrapping_add(1);

        if let Some(prev) = prev_beacon {
            let rebooted =
                beacon.boot_count != prev.boot_count || beacon.uptime_ms < prev.uptime_ms;
            if rebooted {
                entry.reboots = entry.reboots.wrapping_add(1);
                return Some(PeerHealthEvent::Rebooted {
                    slot,
                    prev_boot: prev.boot_count,
                    new_boot: beacon.boot_count,
                    beacon,
                });
            }
        }
        if prev_state != PeerHealthState::Online {
            Some(PeerHealthEvent::Online { slot, beacon })
        } else {
            Some(PeerHealthEvent::Heartbeat { slot, beacon })
        }
    }

    /// Decodes a raw 24-byte beacon payload and feeds it into [`Self::observe`].
    ///
    /// # Errors
    ///
    /// [`HealthError::InvalidSlot`] if `slot >= N`, or [`HealthError::Malformed`] if decoding fails.
    pub fn observe_bytes(
        &mut self,
        slot: usize,
        now_ms: u32,
        bytes: &[u8],
    ) -> Result<PeerHealthEvent, HealthError> {
        if slot >= N {
            return Err(HealthError::InvalidSlot);
        }
        let beacon = HealthBeacon::decode(bytes)?;
        self.observe(slot, now_ms, beacon)
            .ok_or(HealthError::InvalidSlot)
    }

    /// Evaluates silence timeout for `slot` at `now_ms`, returning a [`PeerHealthEvent::StateChanged`]
    /// if the peer moved to `Stale` or `Dead`.
    pub fn poll_slot(&mut self, slot: usize, now_ms: u32) -> Option<PeerHealthEvent> {
        let entry = self.slots.get_mut(slot)?;
        if entry.state == PeerHealthState::Unknown || entry.state == PeerHealthState::Dead {
            return None;
        }
        let age = now_ms.wrapping_sub(entry.last_seen_ms);
        let dead_ms = if self.cfg.dead_ms < self.cfg.stale_ms {
            self.cfg.stale_ms
        } else {
            self.cfg.dead_ms
        };
        let next = if age >= dead_ms {
            PeerHealthState::Dead
        } else if age >= self.cfg.stale_ms {
            PeerHealthState::Stale
        } else {
            entry.state
        };
        if next == entry.state {
            return None;
        }
        let from = entry.state;
        entry.state = next;
        match next {
            PeerHealthState::Stale => {
                entry.stale_transitions = entry.stale_transitions.wrapping_add(1);
            }
            PeerHealthState::Dead => {
                entry.dead_transitions = entry.dead_transitions.wrapping_add(1);
            }
            _ => {}
        }
        Some(PeerHealthEvent::StateChanged {
            slot,
            from,
            to: next,
        })
    }

    /// Evaluates timeouts across all `N` slots, invoking `on_event` for each transition.
    pub fn poll_all(&mut self, now_ms: u32, mut on_event: impl FnMut(PeerHealthEvent)) {
        let mut slot = 0;
        while slot < N {
            if let Some(ev) = self.poll_slot(slot, now_ms) {
                on_event(ev);
            }
            slot += 1;
        }
    }

    /// Current liveness state of `slot`.
    #[must_use]
    pub fn state(&self, slot: usize) -> Option<PeerHealthState> {
        Some(self.slots.get(slot)?.state)
    }

    /// Last beacon received for `slot`, if any.
    #[must_use]
    pub fn last_beacon(&self, slot: usize) -> Option<HealthBeacon> {
        self.slots.get(slot)?.last_beacon
    }

    /// Full point-in-time snapshot of `slot` at `now_ms`.
    #[must_use]
    pub fn snapshot(&self, slot: usize, now_ms: u32) -> Option<PeerHealthSnapshot> {
        let e = self.slots.get(slot)?;
        let age_ms = if e.state == PeerHealthState::Unknown {
            0
        } else {
            now_ms.wrapping_sub(e.last_seen_ms)
        };
        Some(PeerHealthSnapshot {
            state: e.state,
            last_beacon: e.last_beacon,
            heartbeats: e.heartbeats,
            reboots: e.reboots,
            stale_transitions: e.stale_transitions,
            dead_transitions: e.dead_transitions,
            age_ms,
        })
    }

    /// Count of peers currently in `target` state.
    #[must_use]
    pub fn count_in_state(&self, target: PeerHealthState) -> usize {
        let mut count = 0;
        let mut i = 0;
        while i < N {
            if self.slots[i].state == target {
                count += 1;
            }
            i += 1;
        }
        count
    }
}

#[inline]
fn put_u16_le(dst: &mut [u8], at: usize, v: u16) -> Option<()> {
    let [b0, b1] = v.to_le_bytes();
    let s = dst.get_mut(at..at + 2)?;
    s[0] = b0;
    s[1] = b1;
    Some(())
}

#[inline]
fn put_u32_le(dst: &mut [u8], at: usize, v: u32) -> Option<()> {
    let [b0, b1, b2, b3] = v.to_le_bytes();
    let s = dst.get_mut(at..at + 4)?;
    s[0] = b0;
    s[1] = b1;
    s[2] = b2;
    s[3] = b3;
    Some(())
}

#[inline]
fn get_u16_le(src: &[u8], at: usize) -> Option<u16> {
    let s = src.get(at..at + 2)?;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn get_u32_le(src: &[u8], at: usize) -> Option<u32> {
    let s = src.get(at..at + 4)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_beacon_round_trip_and_fail_closed() {
        let b = HealthBeacon {
            uptime_ms: 42_500,
            reset_reason: health_reset::OTA,
            boot_count: 7,
            free_ram_kb: 248,
            cpu_permille: 615,
            temp_cdeg: 3_840,
            active_drops: 12,
            flags: HEALTH_FLAG_CLOCK_LOCKED | HEALTH_FLAG_STREAMING,
        };
        let mut buf = [0_u8; HEALTH_BEACON_LEN];
        assert_eq!(b.encode(&mut buf), Some(HEALTH_BEACON_LEN));
        assert_eq!(HealthBeacon::decode(&buf), Ok(b));
        assert_eq!(
            HealthBeacon::decode(&buf[..HEALTH_BEACON_LEN - 1]),
            Err(HealthError::Malformed)
        );
        // Invalid cpu_permille > 1000, bad flags, and non-zero reserved byte all fail closed.
        let bad_cpu = HealthBeacon {
            cpu_permille: 1_001,
            ..b
        };
        assert_eq!(bad_cpu.encode(&mut buf), None);
        let mut corrupt = [0_u8; HEALTH_BEACON_LEN];
        b.encode(&mut corrupt).unwrap();
        corrupt[9] = 1;
        assert_eq!(HealthBeacon::decode(&corrupt), Err(HealthError::Malformed));
        corrupt[9] = 0;
        corrupt[3] = 0x80;
        assert_eq!(HealthBeacon::decode(&corrupt), Err(HealthError::Malformed));
    }

    #[test]
    fn peer_health_monitor_tracks_online_stale_dead_and_reboots() {
        let mut mon = PeerHealthMonitor::<2>::with_config(PeerHealthConfig {
            stale_ms: 1_000,
            dead_ms: 3_000,
        });
        assert_eq!(mon.state(0), Some(PeerHealthState::Unknown));

        let b1 = HealthBeacon {
            uptime_ms: 500,
            reset_reason: health_reset::POWER_ON,
            boot_count: 1,
            free_ram_kb: 300,
            cpu_permille: 250,
            temp_cdeg: 3_200,
            active_drops: 0,
            flags: HEALTH_FLAG_CLOCK_LOCKED,
        };
        assert_eq!(
            mon.observe(0, 100, b1),
            Some(PeerHealthEvent::Online {
                slot: 0,
                beacon: b1
            })
        );
        let b2 = HealthBeacon {
            uptime_ms: 1_000,
            ..b1
        };
        assert_eq!(
            mon.observe(0, 600, b2),
            Some(PeerHealthEvent::Heartbeat {
                slot: 0,
                beacon: b2
            })
        );
        // Silence -> Stale at +1000 ms, Dead at +3000 ms.
        assert_eq!(mon.poll_slot(0, 1_599), None);
        assert_eq!(
            mon.poll_slot(0, 1_600),
            Some(PeerHealthEvent::StateChanged {
                slot: 0,
                from: PeerHealthState::Online,
                to: PeerHealthState::Stale,
            })
        );
        assert_eq!(
            mon.poll_slot(0, 3_600),
            Some(PeerHealthEvent::StateChanged {
                slot: 0,
                from: PeerHealthState::Stale,
                to: PeerHealthState::Dead,
            })
        );
        assert_eq!(mon.count_in_state(PeerHealthState::Dead), 1);

        // Reboot recovery via new boot_count & reset uptime.
        let b3 = HealthBeacon {
            uptime_ms: 120,
            reset_reason: health_reset::WATCHDOG,
            boot_count: 2,
            ..b1
        };
        assert_eq!(
            mon.observe(0, 4_000, b3),
            Some(PeerHealthEvent::Rebooted {
                slot: 0,
                prev_boot: 1,
                new_boot: 2,
                beacon: b3,
            })
        );
        let snap = mon.snapshot(0, 4_050).unwrap();
        assert_eq!(snap.state, PeerHealthState::Online);
        assert_eq!(
            (
                snap.heartbeats,
                snap.reboots,
                snap.stale_transitions,
                snap.dead_transitions,
                snap.age_ms
            ),
            (3, 1, 1, 1, 50)
        );
    }
}
