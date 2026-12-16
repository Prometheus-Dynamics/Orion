//! Fixed-capacity `#![no_std]` multi-MCU peer table (`McuPeerTable<16>`) with automatic lease
//! expiry, reboot detection, and deterministic primary camera-host election.

use super::{MESH_CAP_VISION, MESH_DEFAULT_PEERS, McuPeerBeacon, McuTransportKind, MeshError};

/// Lease expiry configuration for [`McuPeerTable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPeerTableConfig {
    /// Silence duration (ms) after which a peer lease automatically expires and its slot is freed.
    /// Zero is clamped to `1` ms so leases always expire deterministically.
    pub lease_ms: u32,
}

impl McuPeerTableConfig {
    /// Default configuration: `lease_ms = 1_500`.
    #[must_use]
    pub const fn new() -> Self {
        Self { lease_ms: 1_500 }
    }

    #[must_use]
    const fn effective_lease_ms(self) -> u32 {
        if self.lease_ms == 0 { 1 } else { self.lease_ms }
    }
}

impl Default for McuPeerTableConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Active peer record stored in one [`McuPeerTable`] slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPeerEntry {
    /// Most recent validated [`McuPeerBeacon`].
    pub beacon: McuPeerBeacon,
    /// Monotonic local millisecond timestamp when this peer was last heard from.
    pub last_seen_ms: u32,
    /// Number of beacons observed for this peer while active.
    pub updates: u32,
    /// Number of reboots detected (`uptime_s` rollback) for this peer.
    pub reboots: u32,
    /// True while an active critical camera/pipeline fault demotes this peer in election.
    pub faulted: bool,
}

/// Lifecycle and election events emitted by [`McuPeerTable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerTableEvent {
    /// A new peer joined an empty slot.
    Joined {
        /// Assigned table slot index.
        slot: usize,
        /// Discovered peer identifier.
        node_id: u32,
        /// Transport advertised by the peer.
        transport: McuTransportKind,
    },
    /// An existing peer refreshed its lease or updated metadata.
    Updated {
        /// Table slot index.
        slot: usize,
        /// Peer identifier.
        node_id: u32,
    },
    /// An existing peer's `uptime_s` decreased, indicating a reboot.
    Rebooted {
        /// Table slot index.
        slot: usize,
        /// Peer identifier.
        node_id: u32,
        /// Previous uptime in seconds.
        prev_uptime_s: u32,
        /// New uptime in seconds.
        new_uptime_s: u32,
    },
    /// A peer's lease expired and its slot was automatically evicted.
    Expired {
        /// Freed table slot index.
        slot: usize,
        /// Expired peer identifier.
        node_id: u32,
    },
    /// The deterministically elected primary camera host changed (or became `None`).
    PrimaryChanged {
        /// Previous primary camera host `node_id`, if any.
        prev_node_id: Option<u32>,
        /// Newly elected primary camera host `node_id`, if any.
        new_node_id: Option<u32>,
    },
}

/// Cumulative counters kept by [`McuPeerTable`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuPeerTableStats {
    /// Total peers joined.
    pub joins: u32,
    /// Total steady-state beacon refreshes.
    pub updates: u32,
    /// Total peer reboots detected.
    pub reboots: u32,
    /// Total automatic lease expirations.
    pub expirations: u32,
    /// Total primary camera-host election changes.
    pub primary_changes: u32,
    /// Total malformed beacons rejected fail-closed.
    pub malformed: u32,
    /// Total valid new peers rejected because all `N` slots were occupied.
    pub full_rejects: u32,
}

impl McuPeerTableStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            joins: 0,
            updates: 0,
            reboots: 0,
            expirations: 0,
            primary_changes: 0,
            malformed: 0,
            full_rejects: 0,
        }
    }
}

/// Deterministic total-order camera-host election score (higher wins):
/// 1. Healthy (not `MESH_FLAG_DEGRADED`) beats degraded.
/// 2. Higher `priority` hint wins.
/// 3. Nodes with `MESH_CAP_VISION` beat camera-only nodes.
/// 4. Higher transport rank wins (`Ethernet > UsbNcm > Wifi > UsbUart`).
/// 5. Lower `node_id` breaks any remaining tie (`u32::MAX - node_id`).
type ElectionScore = (u8, u8, u8, u8, u32);

#[inline]
const fn camera_host_score(entry: &McuPeerEntry) -> ElectionScore {
    let b = &entry.beacon;
    (
        if entry.faulted || b.is_degraded() {
            0
        } else {
            1
        },
        b.priority,
        if b.has_cap(MESH_CAP_VISION) { 1 } else { 0 },
        b.transport.rank(),
        u32::MAX - b.node_id,
    )
}

/// Fixed-capacity `#![no_std]` peer table (default `16` slots) with automatic lease expiry and
/// deterministic primary camera-host election.
#[derive(Clone, Debug)]
pub struct McuPeerTable<const N: usize = MESH_DEFAULT_PEERS> {
    slots: [Option<McuPeerEntry>; N],
    config: McuPeerTableConfig,
    primary_camera: Option<(usize, u32)>,
    stats: McuPeerTableStats,
}

impl<const N: usize> McuPeerTable<N> {
    /// Creates an empty peer table using default [`McuPeerTableConfig`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(McuPeerTableConfig::new())
    }

    /// Creates an empty peer table using `config`.
    #[must_use]
    pub const fn with_config(config: McuPeerTableConfig) -> Self {
        Self {
            slots: [None; N],
            config,
            primary_camera: None,
            stats: McuPeerTableStats::new(),
        }
    }

    /// Fixed maximum number of simultaneous peers (`N`).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Current table configuration.
    #[must_use]
    pub const fn config(&self) -> McuPeerTableConfig {
        self.config
    }

    /// Cumulative table statistics.
    #[must_use]
    pub const fn stats(&self) -> McuPeerTableStats {
        self.stats
    }

    /// Number of currently active (non-expired) peers.
    #[must_use]
    pub fn len(&self) -> usize {
        let mut n = 0_usize;
        for slot in &self.slots {
            if slot.is_some() {
                n += 1;
            }
        }
        n
    }

    /// Returns `true` when no peers are active.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the entry in `slot`, if occupied.
    #[must_use]
    pub fn slot(&self, slot: usize) -> Option<&McuPeerEntry> {
        self.slots.get(slot)?.as_ref()
    }

    /// Looks up an active peer by `node_id`.
    #[must_use]
    pub fn get_by_node_id(&self, node_id: u32) -> Option<&McuPeerEntry> {
        self.slots
            .iter()
            .flatten()
            .find(|entry| entry.beacon.node_id == node_id)
    }

    /// Currently elected primary camera host entry, if any camera-capable peer is active.
    #[must_use]
    pub fn primary_camera_host(&self) -> Option<&McuPeerEntry> {
        let (slot, _) = self.primary_camera?;
        self.slots.get(slot)?.as_ref()
    }

    /// Currently elected primary camera host `node_id`, if any.
    #[must_use]
    pub const fn primary_camera_node_id(&self) -> Option<u32> {
        match self.primary_camera {
            Some((_, id)) => Some(id),
            None => None,
        }
    }

    /// Returns `true` iff `node_id` is currently elected as the primary camera host.
    #[must_use]
    pub fn is_primary_camera_host(&self, node_id: u32) -> bool {
        self.primary_camera_node_id() == Some(node_id)
    }

    /// Counts active peers advertising all capability bits in `cap`.
    #[must_use]
    pub fn count_with_cap(&self, cap: u32) -> usize {
        let mut n = 0_usize;
        for entry in self.slots.iter().flatten() {
            if entry.beacon.has_cap(cap) {
                n += 1;
            }
        }
        n
    }

    /// Counts active peers connected via `transport`.
    #[must_use]
    pub fn count_by_transport(&self, transport: McuTransportKind) -> usize {
        let mut n = 0_usize;
        for entry in self.slots.iter().flatten() {
            if entry.beacon.transport == transport {
                n += 1;
            }
        }
        n
    }

    /// Decodes a raw 32-byte `"MB"` v1 beacon and updates the table, incrementing
    /// `stats.malformed` on any decode/CRC failure.
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn observe_bytes(
        &mut self,
        bytes: &[u8],
        now_ms: u32,
        on_event: impl FnMut(PeerTableEvent),
    ) -> Result<usize, MeshError> {
        let beacon = match McuPeerBeacon::decode(bytes) {
            Ok(b) => b,
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                return Err(err);
            }
        };
        self.observe(beacon, now_ms, on_event)
    }

    /// Validates and records a parsed [`McuPeerBeacon`], refreshing its lease and updating
    /// deterministic primary camera-host election.
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidBeacon`] or [`MeshError::TableFull`].
    pub fn observe(
        &mut self,
        beacon: McuPeerBeacon,
        now_ms: u32,
        mut on_event: impl FnMut(PeerTableEvent),
    ) -> Result<usize, MeshError> {
        if let Err(err) = beacon.validate() {
            self.stats.malformed = self.stats.malformed.wrapping_add(1);
            return Err(err);
        }

        let mut free = None;
        let mut existing = None;
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            match slot {
                Some(entry) if entry.beacon.node_id == beacon.node_id => {
                    let prev_uptime = entry.beacon.uptime_s;
                    entry.beacon = beacon;
                    entry.last_seen_ms = now_ms;
                    entry.updates = entry.updates.wrapping_add(1);
                    if beacon.uptime_s < prev_uptime {
                        entry.reboots = entry.reboots.wrapping_add(1);
                        entry.faulted = false;
                        self.stats.reboots = self.stats.reboots.wrapping_add(1);
                        on_event(PeerTableEvent::Rebooted {
                            slot: idx,
                            node_id: beacon.node_id,
                            prev_uptime_s: prev_uptime,
                            new_uptime_s: beacon.uptime_s,
                        });
                    } else {
                        self.stats.updates = self.stats.updates.wrapping_add(1);
                        on_event(PeerTableEvent::Updated {
                            slot: idx,
                            node_id: beacon.node_id,
                        });
                    }
                    existing = Some(idx);
                    break;
                }
                None if free.is_none() => free = Some(idx),
                _ => {}
            }
        }

        let slot_idx = if let Some(idx) = existing {
            idx
        } else if let Some(idx) = free
            && let Some(target) = self.slots.get_mut(idx)
        {
            *target = Some(McuPeerEntry {
                beacon,
                last_seen_ms: now_ms,
                updates: 1,
                reboots: 0,
                faulted: false,
            });
            self.stats.joins = self.stats.joins.wrapping_add(1);
            on_event(PeerTableEvent::Joined {
                slot: idx,
                node_id: beacon.node_id,
                transport: beacon.transport,
            });
            idx
        } else {
            self.stats.full_rejects = self.stats.full_rejects.wrapping_add(1);
            return Err(MeshError::TableFull);
        };

        self.reelect_primary(&mut on_event);
        Ok(slot_idx)
    }

    /// Expires all peers whose lease has elapsed (`now_ms.wrapping_sub(last_seen_ms) >= lease_ms`),
    /// frees their slots, and triggers primary camera-host re-election if needed.
    ///
    /// Returns the number of peers expired during this call.
    pub fn expire(&mut self, now_ms: u32, mut on_event: impl FnMut(PeerTableEvent)) -> usize {
        let lease_ms = self.config.effective_lease_ms();
        let mut expired = 0_usize;
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if let Some(entry) = *slot
                && now_ms.wrapping_sub(entry.last_seen_ms) >= lease_ms
            {
                *slot = None;
                expired += 1;
                self.stats.expirations = self.stats.expirations.wrapping_add(1);
                on_event(PeerTableEvent::Expired {
                    slot: idx,
                    node_id: entry.beacon.node_id,
                });
            }
        }
        if expired > 0 {
            self.reelect_primary(&mut on_event);
        }
        expired
    }

    /// Explicitly removes `node_id` if present and updates primary camera-host election.
    pub fn remove(&mut self, node_id: u32, mut on_event: impl FnMut(PeerTableEvent)) -> bool {
        let mut removed = false;
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if let Some(entry) = *slot
                && entry.beacon.node_id == node_id
            {
                *slot = None;
                removed = true;
                on_event(PeerTableEvent::Expired { slot: idx, node_id });
                break;
            }
        }
        if removed {
            self.reelect_primary(&mut on_event);
        }
        removed
    }

    /// Marks `node_id` as critically faulted (`faulted = true`) or recovered (`faulted = false`),
    /// immediately re-running deterministic primary camera-host election without waiting for
    /// lease expiry. Returns `true` if `node_id` was present in the table.
    pub fn set_peer_faulted(
        &mut self,
        node_id: u32,
        faulted: bool,
        mut on_event: impl FnMut(PeerTableEvent),
    ) -> bool {
        let mut found = false;
        for entry in self.slots.iter_mut().flatten() {
            if entry.beacon.node_id == node_id {
                entry.faulted = faulted;
                found = true;
                break;
            }
        }
        if found {
            self.reelect_primary(&mut on_event);
        }
        found
    }

    fn reelect_primary(&mut self, on_event: &mut impl FnMut(PeerTableEvent)) {
        let prev_node_id = self.primary_camera_node_id();

        let mut best: Option<(usize, ElectionScore, u32)> = None;
        for (idx, slot) in self.slots.iter().enumerate() {
            let Some(entry) = slot else {
                continue;
            };
            if !entry.beacon.is_camera_capable() {
                continue;
            }
            let score = camera_host_score(entry);
            if best.is_none_or(|(_, best_score, _)| score > best_score) {
                best = Some((idx, score, entry.beacon.node_id));
            }
        }

        let new_primary = best.map(|(idx, _, id)| (idx, id));
        let new_node_id = new_primary.map(|(_, id)| id);
        self.primary_camera = new_primary;

        if prev_node_id != new_node_id {
            self.stats.primary_changes = self.stats.primary_changes.wrapping_add(1);
            on_event(PeerTableEvent::PrimaryChanged {
                prev_node_id,
                new_node_id,
            });
        }
    }
}

impl<const N: usize> Default for McuPeerTable<N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mesh::{
        MESH_CAP_CAMERA, MESH_CAP_DISPLAY, MESH_CAP_VISION, MESH_CAP_WEB_UI, MESH_FLAG_DEGRADED,
    };

    #[test]
    fn peer_table_election_failover_degradation_and_reboot_are_deterministic() {
        let mut table = McuPeerTable::<16>::with_config(McuPeerTableConfig { lease_ms: 500 });
        assert_eq!(table.capacity(), 16);
        assert_eq!(table.primary_camera_node_id(), None);

        let disp = McuPeerBeacon::new(
            103,
            McuTransportKind::Wifi,
            [192, 168, 1, 13],
            7447,
            MESH_CAP_DISPLAY | MESH_CAP_WEB_UI,
            10,
            1,
        );
        table.observe(disp, 100, |_| {}).unwrap();
        assert_eq!(table.primary_camera_node_id(), None);

        let backup = McuPeerBeacon::new(
            102,
            McuTransportKind::UsbNcm,
            [10, 42, 0, 12],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            10,
            1,
        )
        .with_priority(150);
        table.observe(backup, 110, |_| {}).unwrap();
        assert_eq!(table.primary_camera_node_id(), Some(102));

        let primary = McuPeerBeacon::new(
            101,
            McuTransportKind::Ethernet,
            [192, 168, 1, 11],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION | MESH_CAP_WEB_UI,
            10,
            1,
        )
        .with_priority(200);
        table.observe(primary, 120, |_| {}).unwrap();
        assert_eq!(table.primary_camera_node_id(), Some(101));
        assert!(table.is_primary_camera_host(101));

        // Degraded primary automatically yields to healthy backup!
        let degraded_primary = primary.with_flags(MESH_FLAG_DEGRADED);
        table.observe(degraded_primary, 200, |_| {}).unwrap();
        assert_eq!(table.primary_camera_node_id(), Some(102));

        // Primary recovers healthy -> reclaimed deterministically.
        let recovered = McuPeerBeacon {
            uptime_s: 12,
            ..primary
        };
        table.observe(recovered, 250, |_| {}).unwrap();
        assert_eq!(table.primary_camera_node_id(), Some(101));

        // Reboot detected when uptime_s drops.
        let mut saw_reboot = false;
        let rebooted = McuPeerBeacon {
            uptime_s: 1,
            ..primary
        };
        table
            .observe(rebooted, 300, |ev| {
                if matches!(ev, PeerTableEvent::Rebooted { node_id: 101, .. }) {
                    saw_reboot = true;
                }
            })
            .unwrap();
        assert!(saw_reboot);
        assert_eq!(table.stats().reboots, 1);

        // Keep backup & display alive while primary goes silent past lease_ms (500 ms).
        table.observe(backup, 600, |_| {}).unwrap();
        table.observe(disp, 600, |_| {}).unwrap();
        let mut failover_to = None;
        let expired = table.expire(800, |ev| {
            if let PeerTableEvent::PrimaryChanged {
                prev_node_id: Some(101),
                new_node_id,
            } = ev
            {
                failover_to = new_node_id;
            }
        });
        assert_eq!(expired, 1);
        assert_eq!(failover_to, Some(102));
        assert_eq!(table.primary_camera_node_id(), Some(102));
        assert_eq!(table.len(), 2);
    }

    #[test]
    fn peer_table_enforces_capacity_and_transport_tie_breaker() {
        let mut small = McuPeerTable::<2>::new();
        let wifi_cam = McuPeerBeacon::new(
            20,
            McuTransportKind::Wifi,
            [192, 168, 1, 20],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            5,
            1,
        );
        let eth_cam = McuPeerBeacon::new(
            25,
            McuTransportKind::Ethernet,
            [192, 168, 1, 25],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            5,
            1,
        );
        let extra = McuPeerBeacon::new(
            30,
            McuTransportKind::UsbUart,
            [0; 4],
            0,
            MESH_CAP_DISPLAY,
            5,
            1,
        );
        small.observe(wifi_cam, 0, |_| {}).unwrap();
        small.observe(eth_cam, 0, |_| {}).unwrap();
        // Equal priority + vision -> Ethernet beats Wi-Fi even with higher node_id.
        assert_eq!(small.primary_camera_node_id(), Some(25));
        assert_eq!(small.observe(extra, 0, |_| {}), Err(MeshError::TableFull));
        assert_eq!(small.stats().full_rejects, 1);
    }
}
