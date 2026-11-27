//! Fixed-capacity `#![no_std]` dynamic fleet directory tracking discovered nodes by hardware
//! identity with liveness, OTA version change tracking, and auto-eviction.

use crate::health::HealthBeacon;

use super::{DescriptorError, NodeDescriptor};

/// Liveness state of a discovered node inside [`FleetDirectory`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetNodeState {
    /// Recently observed via descriptor or health beacon.
    Online,
    /// Silent for at least `stale_ms`.
    Stale,
    /// Silent for at least `dead_ms`.
    Dead,
}

/// Timeout and automatic eviction settings for [`FleetDirectory`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetDirectoryConfig {
    /// Silence before transitioning `Online -> Stale`, in milliseconds.
    pub stale_ms: u32,
    /// Silence before transitioning to `Dead`, in milliseconds.
    pub dead_ms: u32,
    /// Silence before automatically removing a dead entry (`0` disables auto-eviction).
    pub evict_dead_ms: u32,
}

impl FleetDirectoryConfig {
    /// Defaults: `stale_ms = 1_500`, `dead_ms = 4_500`, `evict_dead_ms = 0` (manual removal).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stale_ms: 1_500,
            dead_ms: 4_500,
            evict_dead_ms: 0,
        }
    }
}

impl Default for FleetDirectoryConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Live entry stored for one discovered node in [`FleetDirectory`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetEntry {
    /// Latest validated [`NodeDescriptor`].
    pub descriptor: NodeDescriptor,
    /// Current liveness state.
    pub state: FleetNodeState,
    /// Monotonic timestamp (ms) when this node was last heard from.
    pub last_seen_ms: u32,
    /// Latest validated [`HealthBeacon`], if any.
    pub last_health: Option<HealthBeacon>,
    /// Number of descriptor announcements received.
    pub updates: u32,
    /// Number of firmware version or hash changes observed.
    pub version_changes: u32,
    /// Number of reboots detected via [`HealthBeacon`].
    pub reboots: u32,
}

/// Lifecycle event emitted by [`FleetDirectory`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetEvent {
    /// New physical node (`family_code`, `serial`) joined the directory.
    Joined {
        /// Assigned directory slot index.
        slot: usize,
        /// Initial descriptor.
        descriptor: NodeDescriptor,
    },
    /// Previously `Stale` or `Dead` node returned `Online` with the same firmware.
    Rejoined {
        /// Existing directory slot index.
        slot: usize,
        /// Descriptor.
        descriptor: NodeDescriptor,
    },
    /// Existing physical node announced a different `firmware_version` or `ofw1_hash`.
    VersionChanged {
        /// Existing directory slot index.
        slot: usize,
        /// Previous firmware version.
        prev_version: u32,
        /// New firmware version.
        new_version: u32,
        /// Previous `OFW1` image hash.
        prev_hash: u32,
        /// New `OFW1` image hash.
        new_hash: u32,
        /// Updated descriptor.
        descriptor: NodeDescriptor,
    },
    /// Steady-state descriptor refresh or capability/geometry update while `Online`.
    Updated {
        /// Directory slot index.
        slot: usize,
        /// Latest descriptor.
        descriptor: NodeDescriptor,
    },
    /// Node reboot detected from a [`HealthBeacon`] (`boot_count` change or `uptime_ms` rollback).
    Rebooted {
        /// Directory slot index.
        slot: usize,
        /// Previous `boot_count`.
        prev_boot: u16,
        /// New `boot_count`.
        new_boot: u16,
        /// Observed health beacon.
        beacon: HealthBeacon,
    },
    /// Liveness transition caused by silence timeout (`Online -> Stale -> Dead`).
    StateChanged {
        /// Directory slot index.
        slot: usize,
        /// Previous liveness state.
        from: FleetNodeState,
        /// New liveness state.
        to: FleetNodeState,
    },
    /// Node removed explicitly or evicted after `evict_dead_ms`, freeing its slot.
    Removed {
        /// Freed directory slot index.
        slot: usize,
        /// Descriptor of the removed node.
        descriptor: NodeDescriptor,
    },
}

/// Fixed-capacity `#![no_std]` dynamic fleet directory tracking up to `N` discovered nodes by
/// hardware identity (`family_code`, `serial`) with liveness, OTA version tracking, and eviction.
#[derive(Debug)]
pub struct FleetDirectory<const N: usize> {
    cfg: FleetDirectoryConfig,
    slots: [Option<FleetEntry>; N],
}

impl<const N: usize> Default for FleetDirectory<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> FleetDirectory<N> {
    /// Creates an empty directory with default [`FleetDirectoryConfig`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(FleetDirectoryConfig::new())
    }

    /// Creates an empty directory with explicit timeout and eviction settings.
    #[must_use]
    pub const fn with_config(cfg: FleetDirectoryConfig) -> Self {
        Self {
            cfg,
            slots: [None; N],
        }
    }

    /// Number of currently occupied slots.
    #[must_use]
    pub fn len(&self) -> usize {
        let mut n = 0;
        let mut i = 0;
        while i < N {
            if self.slots[i].is_some() {
                n += 1;
            }
            i += 1;
        }
        n
    }

    /// Whether zero nodes are currently registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Borrows the entry in `slot`, if occupied.
    #[must_use]
    pub fn get(&self, slot: usize) -> Option<&FleetEntry> {
        self.slots.get(slot)?.as_ref()
    }

    /// Looks up an occupied slot by hardware `(family_code, serial)`.
    #[must_use]
    pub fn find_by_serial(&self, family_code: u16, serial: &[u8]) -> Option<usize> {
        let Ok(probe) = NodeDescriptor::from_serial(family_code, 0, serial) else {
            return None;
        };
        let mut i = 0;
        while i < N {
            if let Some(entry) = &self.slots[i]
                && entry.descriptor.same_identity(&probe)
            {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    /// Counts occupied slots currently [`FleetNodeState::Online`].
    #[must_use]
    pub fn count_online(&self) -> usize {
        let mut n = 0;
        let mut i = 0;
        while i < N {
            if let Some(entry) = &self.slots[i]
                && entry.state == FleetNodeState::Online
            {
                n += 1;
            }
            i += 1;
        }
        n
    }

    /// Counts occupied [`FleetNodeState::Online`] nodes advertising every bit in `cap_mask`.
    #[must_use]
    pub fn count_with_cap(&self, cap_mask: u32) -> usize {
        let mut n = 0;
        let mut i = 0;
        while i < N {
            if let Some(entry) = &self.slots[i]
                && entry.state == FleetNodeState::Online
                && entry.descriptor.has_cap(cap_mask)
            {
                n += 1;
            }
            i += 1;
        }
        n
    }

    /// Registers or updates a node from a validated [`NodeDescriptor`] at `now_ms`.
    ///
    /// Matches existing nodes strictly by `(family_code, serial)`, so a node that reconnects or
    /// upgrades firmware updates its existing slot in place without duplicating entries.
    ///
    /// # Errors
    ///
    /// [`DescriptorError::Malformed`] if `desc` fails validation, or
    /// [`DescriptorError::DirectoryFull`] if a new node arrives when all `N` slots are occupied.
    pub fn observe_descriptor(
        &mut self,
        now_ms: u32,
        desc: NodeDescriptor,
    ) -> Result<FleetEvent, DescriptorError> {
        desc.validate()?;
        let mut free_slot = None;
        let mut i = 0;
        while i < N {
            match &mut self.slots[i] {
                Some(entry) if entry.descriptor.same_identity(&desc) => {
                    let prev_desc = entry.descriptor;
                    let prev_state = entry.state;
                    entry.descriptor = desc;
                    entry.state = FleetNodeState::Online;
                    entry.last_seen_ms = now_ms;
                    entry.updates = entry.updates.wrapping_add(1);
                    if prev_desc.firmware_version != desc.firmware_version
                        || prev_desc.ofw1_hash != desc.ofw1_hash
                    {
                        entry.version_changes = entry.version_changes.wrapping_add(1);
                        return Ok(FleetEvent::VersionChanged {
                            slot: i,
                            prev_version: prev_desc.firmware_version,
                            new_version: desc.firmware_version,
                            prev_hash: prev_desc.ofw1_hash,
                            new_hash: desc.ofw1_hash,
                            descriptor: desc,
                        });
                    }
                    if prev_state != FleetNodeState::Online {
                        return Ok(FleetEvent::Rejoined {
                            slot: i,
                            descriptor: desc,
                        });
                    }
                    return Ok(FleetEvent::Updated {
                        slot: i,
                        descriptor: desc,
                    });
                }
                None if free_slot.is_none() => free_slot = Some(i),
                _ => {}
            }
            i += 1;
        }

        let Some(slot) = free_slot else {
            return Err(DescriptorError::DirectoryFull);
        };
        self.slots[slot] = Some(FleetEntry {
            descriptor: desc,
            state: FleetNodeState::Online,
            last_seen_ms: now_ms,
            last_health: None,
            updates: 1,
            version_changes: 0,
            reboots: 0,
        });
        Ok(FleetEvent::Joined {
            slot,
            descriptor: desc,
        })
    }

    /// Decodes a raw 48-byte descriptor payload and feeds it into [`Self::observe_descriptor`].
    ///
    /// # Errors
    ///
    /// [`DescriptorError`].
    pub fn observe_descriptor_bytes(
        &mut self,
        now_ms: u32,
        bytes: &[u8],
    ) -> Result<FleetEvent, DescriptorError> {
        let desc = NodeDescriptor::decode(bytes)?;
        self.observe_descriptor(now_ms, desc)
    }

    /// Updates liveness and reboot tracking for an existing `slot` from a [`HealthBeacon`].
    ///
    /// Returns `None` if `slot` is out of bounds or empty.
    pub fn observe_health(
        &mut self,
        slot: usize,
        now_ms: u32,
        beacon: HealthBeacon,
    ) -> Option<FleetEvent> {
        let entry = self.slots.get_mut(slot)?.as_mut()?;
        let prev_state = entry.state;
        let prev_health = entry.last_health;
        entry.last_seen_ms = now_ms;
        entry.last_health = Some(beacon);
        entry.state = FleetNodeState::Online;
        if let Some(prev) = prev_health
            && (beacon.boot_count != prev.boot_count || beacon.uptime_ms < prev.uptime_ms)
        {
            entry.reboots = entry.reboots.wrapping_add(1);
            return Some(FleetEvent::Rebooted {
                slot,
                prev_boot: prev.boot_count,
                new_boot: beacon.boot_count,
                beacon,
            });
        }
        if prev_state != FleetNodeState::Online {
            Some(FleetEvent::Rejoined {
                slot,
                descriptor: entry.descriptor,
            })
        } else {
            Some(FleetEvent::Updated {
                slot,
                descriptor: entry.descriptor,
            })
        }
    }

    /// Decodes a raw 24-byte [`HealthBeacon`] and updates `slot`.
    ///
    /// # Errors
    ///
    /// [`DescriptorError::Malformed`] if decoding fails, or [`DescriptorError::InvalidSlot`] if
    /// `slot` is empty or out of bounds.
    pub fn observe_health_bytes(
        &mut self,
        slot: usize,
        now_ms: u32,
        bytes: &[u8],
    ) -> Result<FleetEvent, DescriptorError> {
        let beacon = HealthBeacon::decode(bytes)?;
        self.observe_health(slot, now_ms, beacon)
            .ok_or(DescriptorError::InvalidSlot)
    }

    /// Explicitly removes `slot`, freeing it for reuse (zero stale entries).
    pub fn remove(&mut self, slot: usize) -> Option<FleetEvent> {
        let entry = self.slots.get_mut(slot)?.take()?;
        Some(FleetEvent::Removed {
            slot,
            descriptor: entry.descriptor,
        })
    }

    /// Explicitly removes a node matching `(family_code, serial)`.
    pub fn remove_by_serial(&mut self, family_code: u16, serial: &[u8]) -> Option<FleetEvent> {
        let slot = self.find_by_serial(family_code, serial)?;
        self.remove(slot)
    }

    /// Evaluates silence timeouts across all `N` slots at `now_ms`, transitioning
    /// `Online -> Stale -> Dead` and optionally evicting entries older than `evict_dead_ms`.
    pub fn poll(&mut self, now_ms: u32, mut on_event: impl FnMut(FleetEvent)) {
        let dead_ms = if self.cfg.dead_ms < self.cfg.stale_ms {
            self.cfg.stale_ms
        } else {
            self.cfg.dead_ms
        };
        let mut slot = 0;
        while slot < N {
            if let Some(entry) = &mut self.slots[slot] {
                let age = now_ms.wrapping_sub(entry.last_seen_ms);
                if self.cfg.evict_dead_ms > 0 && age >= self.cfg.evict_dead_ms {
                    let descriptor = entry.descriptor;
                    self.slots[slot] = None;
                    on_event(FleetEvent::Removed { slot, descriptor });
                } else {
                    let next = if age >= dead_ms {
                        FleetNodeState::Dead
                    } else if age >= self.cfg.stale_ms {
                        FleetNodeState::Stale
                    } else {
                        entry.state
                    };
                    if next != entry.state {
                        let from = entry.state;
                        entry.state = next;
                        on_event(FleetEvent::StateChanged {
                            slot,
                            from,
                            to: next,
                        });
                    }
                }
            }
            slot += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::{HEALTH_FLAG_CLOCK_LOCKED, health_reset};
    use crate::identity::{
        CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_OTA, CAP_PARAMS, DESCRIPTOR_LEN, chip_arch,
    };

    #[test]
    fn node_descriptor_round_trip_and_fail_closed() {
        let mac = [0xAA, 0xBB, 0xCC, 0x11, 0x22, 0x33];
        let d = NodeDescriptor::from_serial(1, chip_arch::RV32IMAFC, &mac)
            .unwrap()
            .with_firmware(2, 0xDEAD_BEEF)
            .with_caps(CAP_CAMERA | CAP_OTA | CAP_PARAMS | CAP_CLOCKSYNC)
            .with_stream(320, 240, *b"BTC4");
        assert_eq!(d.serial(), &mac);
        assert!(d.has_cap(CAP_CAMERA | CAP_OTA));

        let mut buf = [0_u8; DESCRIPTOR_LEN];
        assert_eq!(d.encode(&mut buf), Some(DESCRIPTOR_LEN));
        assert_eq!(NodeDescriptor::decode(&buf), Ok(d));
        assert_eq!(
            NodeDescriptor::decode(&buf[..DESCRIPTOR_LEN - 1]),
            Err(DescriptorError::Malformed)
        );
        // Non-zero trailing padding byte inside serial_bytes fails closed.
        let mut bad = buf;
        bad[8 + 6] = 0xFF;
        assert_eq!(
            NodeDescriptor::decode(&bad),
            Err(DescriptorError::Malformed)
        );
        // Serial > 16 rejected.
        assert_eq!(
            NodeDescriptor::from_serial(1, chip_arch::RV32IMC, &[0_u8; 17]),
            Err(DescriptorError::SerialTooLong)
        );
    }

    #[test]
    fn fleet_directory_tracks_join_version_change_reboot_stale_dead_and_evict() {
        let mut dir = FleetDirectory::<2>::with_config(FleetDirectoryConfig {
            stale_ms: 500,
            dead_ms: 1_000,
            evict_dead_ms: 1_500,
        });
        let d1 = NodeDescriptor::from_serial(1, chip_arch::RV32IMC, &[1, 2, 3, 4, 5, 6])
            .unwrap()
            .with_firmware(1, 0x1111)
            .with_caps(CAP_DISPLAY | CAP_OTA);
        assert!(matches!(
            dir.observe_descriptor(100, d1),
            Ok(FleetEvent::Joined { slot: 0, .. })
        ));
        assert_eq!(
            (
                dir.len(),
                dir.count_online(),
                dir.count_with_cap(CAP_DISPLAY)
            ),
            (1, 1, 1)
        );

        // Same serial with new firmware version -> updates slot 0 in place (no duplicate!).
        let d1_v2 = d1.with_firmware(2, 0x2222);
        assert!(matches!(
            dir.observe_descriptor(200, d1_v2),
            Ok(FleetEvent::VersionChanged {
                slot: 0,
                prev_version: 1,
                new_version: 2,
                prev_hash: 0x1111,
                new_hash: 0x2222,
                ..
            })
        ));
        assert_eq!(dir.len(), 1);
        assert_eq!(dir.get(0).unwrap().version_changes, 1);

        // HealthBeacon reboot detection.
        let hb1 = HealthBeacon {
            uptime_ms: 500,
            reset_reason: health_reset::POWER_ON,
            boot_count: 1,
            free_ram_kb: 200,
            cpu_permille: 300,
            temp_cdeg: 3_500,
            active_drops: 0,
            flags: HEALTH_FLAG_CLOCK_LOCKED,
        };
        let _ = dir.observe_health(0, 300, hb1);
        let hb2 = HealthBeacon {
            uptime_ms: 80,
            reset_reason: health_reset::OTA,
            boot_count: 2,
            ..hb1
        };
        assert!(matches!(
            dir.observe_health(0, 400, hb2),
            Some(FleetEvent::Rebooted {
                slot: 0,
                prev_boot: 1,
                new_boot: 2,
                ..
            })
        ));

        // Silence -> Stale -> Dead -> auto-evicted (0 stale entries!).
        let mut events = [None; 4];
        let mut idx = 0;
        dir.poll(900, |e| {
            events[idx] = Some(e);
            idx += 1;
        });
        dir.poll(1_400, |e| {
            events[idx] = Some(e);
            idx += 1;
        });
        dir.poll(1_900, |e| {
            events[idx] = Some(e);
            idx += 1;
        });
        assert!(matches!(
            events[0],
            Some(FleetEvent::StateChanged {
                to: FleetNodeState::Stale,
                ..
            })
        ));
        assert!(matches!(
            events[1],
            Some(FleetEvent::StateChanged {
                to: FleetNodeState::Dead,
                ..
            })
        ));
        assert!(matches!(
            events[2],
            Some(FleetEvent::Removed { slot: 0, .. })
        ));
        assert!(dir.is_empty());
    }
}
