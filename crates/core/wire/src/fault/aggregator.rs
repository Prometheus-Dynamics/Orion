//! Fixed-capacity `#![no_std]` fleet fault aggregator (`FleetHealthAggregator<16>`) with
//! direct [`McuPeerTable`] immediate-failover integration.

use crate::mesh::{MESH_DEFAULT_PEERS, McuPeerTable, PeerTableEvent};

use super::{FaultError, FaultSeverity, McuFaultCode, McuFaultFrame};

/// Live fault state tracked for one peer inside [`FleetHealthAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerFaultRecord {
    /// Peer `node_id`.
    pub node_id: u32,
    /// Active fault code (`McuFaultCode::None` when `Cleared`).
    pub active_code: McuFaultCode,
    /// Active severity (`Cleared`, `Degraded`, `Critical`).
    pub active_severity: FaultSeverity,
    /// Most recent validated [`McuFaultFrame`] observed from this peer.
    pub last_frame: McuFaultFrame,
    /// Local millisecond timestamp when this peer last emitted a fault/clear frame.
    pub last_seen_ms: u32,
    /// True while a critical camera fault has demoted this peer in [`McuPeerTable`].
    pub failover_active: bool,
    /// Cumulative non-cleared fault frames observed from this peer.
    pub total_faults: u32,
    /// Cumulative `Critical` fault frames observed from this peer.
    pub critical_faults: u32,
    /// Cumulative recoveries (`Cleared` after an active fault) on this peer.
    pub recoveries: u32,
}

/// Fault lifecycle events emitted by [`FleetHealthAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetHealthEvent {
    /// New fault raised on a previously healthy peer (or repeated while active).
    FaultRaised {
        /// Faulting peer identifier.
        node_id: u32,
        /// Fault code.
        fault_code: McuFaultCode,
        /// Fault severity.
        severity: FaultSeverity,
        /// Consecutive count reported by the peer.
        consecutive_count: u16,
        /// Whether this event triggered immediate primary camera-host failover.
        triggers_failover: bool,
    },
    /// Active fault escalated in severity (e.g. `Degraded -> Critical`).
    FaultEscalated {
        /// Faulting peer identifier.
        node_id: u32,
        /// New fault code.
        fault_code: McuFaultCode,
        /// Previous active severity.
        prev_severity: FaultSeverity,
        /// New active severity.
        new_severity: FaultSeverity,
        /// Whether this escalation triggered immediate primary camera-host failover.
        triggers_failover: bool,
    },
    /// Peer emitted [`FaultSeverity::Cleared`], clearing its active fault and failover lock.
    FaultCleared {
        /// Recovered peer identifier.
        node_id: u32,
        /// Previous active fault code before recovery.
        prev_code: McuFaultCode,
        /// Whether recovery also cleared an active failover demotion in [`McuPeerTable`].
        cleared_failover: bool,
    },
}

/// Cumulative counters kept by [`FleetHealthAggregator`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetHealthStats {
    /// Total valid `"FE"` v1 frames processed.
    pub frames_ok: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
    /// Total frames rejected because all `N` aggregator slots were occupied.
    pub table_full: u32,
    /// Total `Critical` fault frames observed.
    pub critical_events: u32,
    /// Total `Degraded` fault frames observed.
    pub degraded_events: u32,
    /// Total `Cleared` recovery frames observed.
    pub clear_events: u32,
    /// Total times a critical camera fault triggered failover demotion.
    pub failovers_triggered: u32,
    /// Total times a `Cleared` frame lifted an active failover demotion.
    pub recoveries_completed: u32,
}

impl FleetHealthStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_ok: 0,
            malformed: 0,
            table_full: 0,
            critical_events: 0,
            degraded_events: 0,
            clear_events: 0,
            failovers_triggered: 0,
            recoveries_completed: 0,
        }
    }
}

/// Fixed-capacity `#![no_std]` fleet fault aggregator (default `16` peers) that integrates with
/// [`McuPeerTable`] to trigger instant primary camera-host failover on critical camera faults and
/// clean automatic recovery on [`FaultSeverity::Cleared`].
#[derive(Clone, Debug)]
pub struct FleetHealthAggregator<const N: usize = MESH_DEFAULT_PEERS> {
    slots: [Option<PeerFaultRecord>; N],
    stats: FleetHealthStats,
}

impl<const N: usize> FleetHealthAggregator<N> {
    /// Creates an empty aggregator.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            slots: [None; N],
            stats: FleetHealthStats::new(),
        }
    }

    /// Fixed maximum number of tracked peers (`N`).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Cumulative aggregator counters.
    #[must_use]
    pub const fn stats(&self) -> FleetHealthStats {
        self.stats
    }

    /// Looks up the fault record for `node_id`, if any.
    #[must_use]
    pub fn peer(&self, node_id: u32) -> Option<&PeerFaultRecord> {
        self.slots
            .iter()
            .flatten()
            .find(|rec| rec.node_id == node_id)
    }

    /// Returns `true` if `node_id` currently has a failover-triggering fault active.
    #[must_use]
    pub fn is_peer_faulted(&self, node_id: u32) -> bool {
        self.peer(node_id).is_some_and(|r| r.failover_active)
    }

    /// Counts peers currently at `severity`.
    #[must_use]
    pub fn count_in_severity(&self, severity: FaultSeverity) -> usize {
        let mut n = 0_usize;
        for rec in self.slots.iter().flatten() {
            if rec.active_severity == severity {
                n += 1;
            }
        }
        n
    }

    /// Counts peers currently having any non-cleared (`Degraded` or `Critical`) fault.
    #[must_use]
    pub fn count_active_faults(&self) -> usize {
        let mut n = 0_usize;
        for rec in self.slots.iter().flatten() {
            if rec.active_severity != FaultSeverity::Cleared {
                n += 1;
            }
        }
        n
    }

    /// Removes `node_id` from the aggregator (for example after peer eviction).
    pub fn remove(&mut self, node_id: u32) -> bool {
        for slot in &mut self.slots {
            if let Some(rec) = *slot
                && rec.node_id == node_id
            {
                *slot = None;
                return true;
            }
        }
        false
    }

    /// Decodes a raw 64-byte `"FE"` v1 frame fail-closed and updates active fleet faults.
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn observe_bytes(
        &mut self,
        bytes: &[u8],
        now_ms: u32,
        on_event: impl FnMut(FleetHealthEvent),
    ) -> Result<usize, FaultError> {
        let frame = match McuFaultFrame::decode(bytes) {
            Ok(f) => f,
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                return Err(err);
            }
        };
        self.observe(frame, now_ms, on_event)
    }

    /// Records a validated [`McuFaultFrame`] without modifying an external [`McuPeerTable`].
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidFrame`] or [`FaultError::TableFull`].
    pub fn observe(
        &mut self,
        frame: McuFaultFrame,
        now_ms: u32,
        mut on_event: impl FnMut(FleetHealthEvent),
    ) -> Result<usize, FaultError> {
        let (slot, _failover_transition) = self.apply_frame(frame, now_ms, &mut on_event)?;
        Ok(slot)
    }

    /// Decodes a raw 64-byte `"FE"` v1 frame fail-closed, updates active fleet faults, AND
    /// immediately triggers primary camera-host failover or recovery inside `peers`.
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn observe_bytes_with_peers(
        &mut self,
        bytes: &[u8],
        now_ms: u32,
        peers: &mut McuPeerTable<N>,
        on_health: impl FnMut(FleetHealthEvent),
        on_peer: impl FnMut(PeerTableEvent),
    ) -> Result<usize, FaultError> {
        let frame = match McuFaultFrame::decode(bytes) {
            Ok(f) => f,
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                return Err(err);
            }
        };
        self.observe_with_peers(frame, now_ms, peers, on_health, on_peer)
    }

    /// Records a validated [`McuFaultFrame`] and immediately synchronizes `peers` so a `Critical`
    /// camera fault demotes the node and triggers immediate failover without waiting for lease
    /// expiry, while [`FaultSeverity::Cleared`] lifts the demotion for clean auto-recovery.
    ///
    /// # Errors
    ///
    /// [`FaultError::InvalidFrame`] or [`FaultError::TableFull`].
    pub fn observe_with_peers(
        &mut self,
        frame: McuFaultFrame,
        now_ms: u32,
        peers: &mut McuPeerTable<N>,
        mut on_health: impl FnMut(FleetHealthEvent),
        on_peer: impl FnMut(PeerTableEvent),
    ) -> Result<usize, FaultError> {
        let (slot, desired_faulted) = self.apply_frame(frame, now_ms, &mut on_health)?;
        if let Some(faulted) = desired_faulted {
            let _ = peers.set_peer_faulted(frame.node_id, faulted, on_peer);
        }
        Ok(slot)
    }

    fn apply_frame(
        &mut self,
        frame: McuFaultFrame,
        now_ms: u32,
        on_event: &mut impl FnMut(FleetHealthEvent),
    ) -> Result<(usize, Option<bool>), FaultError> {
        if let Err(err) = frame.validate() {
            self.stats.malformed = self.stats.malformed.wrapping_add(1);
            return Err(err);
        }

        let mut existing = None;
        let mut free = None;
        for (idx, slot) in self.slots.iter().enumerate() {
            match slot {
                Some(rec) if rec.node_id == frame.node_id => {
                    existing = Some(idx);
                    break;
                }
                None if free.is_none() => free = Some(idx),
                _ => {}
            }
        }

        let idx = match existing.or(free) {
            Some(i) => i,
            None => {
                self.stats.table_full = self.stats.table_full.wrapping_add(1);
                return Err(FaultError::TableFull);
            }
        };

        self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
        match frame.severity {
            FaultSeverity::Cleared => {
                self.stats.clear_events = self.stats.clear_events.wrapping_add(1);
            }
            FaultSeverity::Degraded => {
                self.stats.degraded_events = self.stats.degraded_events.wrapping_add(1);
            }
            FaultSeverity::Critical => {
                self.stats.critical_events = self.stats.critical_events.wrapping_add(1);
            }
        }

        let prev = self.slots.get(idx).copied().flatten();
        let prev_sev = prev.map_or(FaultSeverity::Cleared, |r| r.active_severity);
        let prev_code = prev.map_or(McuFaultCode::None, |r| r.active_code);
        let prev_failover = prev.is_some_and(|r| r.failover_active);

        let mut rec = prev.unwrap_or(PeerFaultRecord {
            node_id: frame.node_id,
            active_code: McuFaultCode::None,
            active_severity: FaultSeverity::Cleared,
            last_frame: frame,
            last_seen_ms: now_ms,
            failover_active: false,
            total_faults: 0,
            critical_faults: 0,
            recoveries: 0,
        });
        rec.last_frame = frame;
        rec.last_seen_ms = now_ms;

        let desired_peer_faulted = match frame.severity {
            FaultSeverity::Cleared => {
                rec.active_code = McuFaultCode::None;
                rec.active_severity = FaultSeverity::Cleared;
                rec.failover_active = false;
                if prev_sev != FaultSeverity::Cleared {
                    rec.recoveries = rec.recoveries.wrapping_add(1);
                }
                if prev_failover {
                    self.stats.recoveries_completed =
                        self.stats.recoveries_completed.wrapping_add(1);
                }
                on_event(FleetHealthEvent::FaultCleared {
                    node_id: frame.node_id,
                    prev_code,
                    cleared_failover: prev_failover,
                });
                Some(false)
            }
            FaultSeverity::Degraded | FaultSeverity::Critical => {
                let trig = frame.triggers_failover();
                rec.total_faults = rec.total_faults.wrapping_add(1);
                if frame.severity == FaultSeverity::Critical {
                    rec.critical_faults = rec.critical_faults.wrapping_add(1);
                }
                rec.active_code = frame.fault_code;
                if frame.severity >= rec.active_severity {
                    rec.active_severity = frame.severity;
                }
                if trig {
                    if !prev_failover {
                        self.stats.failovers_triggered =
                            self.stats.failovers_triggered.wrapping_add(1);
                    }
                    rec.failover_active = true;
                }
                if prev_sev != FaultSeverity::Cleared && frame.severity > prev_sev {
                    on_event(FleetHealthEvent::FaultEscalated {
                        node_id: frame.node_id,
                        fault_code: frame.fault_code,
                        prev_severity: prev_sev,
                        new_severity: frame.severity,
                        triggers_failover: trig,
                    });
                } else {
                    on_event(FleetHealthEvent::FaultRaised {
                        node_id: frame.node_id,
                        fault_code: frame.fault_code,
                        severity: frame.severity,
                        consecutive_count: frame.consecutive_count,
                        triggers_failover: trig,
                    });
                }
                if trig { Some(true) } else { None }
            }
        };

        if let Some(slot) = self.slots.get_mut(idx) {
            *slot = Some(rec);
        }
        Ok((idx, desired_peer_faulted))
    }
}

impl<const N: usize> Default for FleetHealthAggregator<N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mesh::{
        MESH_CAP_CAMERA, MESH_CAP_VISION, McuPeerBeacon, McuPeerTableConfig, McuTransportKind,
    };

    #[test]
    fn aggregator_triggers_immediate_peer_table_failover_and_clean_auto_recovery() {
        let mut peers = McuPeerTable::<16>::with_config(McuPeerTableConfig { lease_ms: 5_000 });
        let mut health = FleetHealthAggregator::<16>::new();

        let p101 = McuPeerBeacon::new(
            101,
            McuTransportKind::Ethernet,
            [192, 168, 50, 11],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            10,
            1,
        )
        .with_priority(200);
        let p102 = McuPeerBeacon::new(
            102,
            McuTransportKind::UsbNcm,
            [10, 42, 0, 12],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            10,
            1,
        )
        .with_priority(150);
        peers.observe(p101, 100, |_| {}).unwrap();
        peers.observe(p102, 100, |_| {}).unwrap();
        assert_eq!(peers.primary_camera_node_id(), Some(101));

        let f_csi = McuFaultFrame::new(
            101,
            McuFaultCode::CsiTimeout,
            FaultSeverity::Critical,
            0x0001_0004,
            1,
            200_000,
            1,
            "csi0 timeout",
        );
        let mut failover_to = None;
        health
            .observe_with_peers(
                f_csi,
                110,
                &mut peers,
                |_| {},
                |pev| {
                    if let PeerTableEvent::PrimaryChanged {
                        prev_node_id: Some(101),
                        new_node_id,
                    } = pev
                    {
                        failover_to = new_node_id;
                    }
                },
            )
            .unwrap();
        assert_eq!(failover_to, Some(102));
        assert_eq!(peers.primary_camera_node_id(), Some(102));
        assert!(health.is_peer_faulted(101));

        // Routine beacon refresh from 101 must NOT prematurely restore it while fault is active!
        peers.observe(p101, 150, |_| {}).unwrap();
        assert_eq!(peers.primary_camera_node_id(), Some(102));

        let f_clr = McuFaultFrame::cleared(101, McuFaultCode::CsiTimeout, 300_000, 2, "recovered");
        let mut recovered_to = None;
        health
            .observe_with_peers(
                f_clr,
                200,
                &mut peers,
                |_| {},
                |pev| {
                    if let PeerTableEvent::PrimaryChanged {
                        prev_node_id: Some(102),
                        new_node_id,
                    } = pev
                    {
                        recovered_to = new_node_id;
                    }
                },
            )
            .unwrap();
        assert_eq!(recovered_to, Some(101));
        assert_eq!(peers.primary_camera_node_id(), Some(101));
        assert!(!health.is_peer_faulted(101));
        assert_eq!(health.stats().failovers_triggered, 1);
        assert_eq!(health.stats().recoveries_completed, 1);
    }
}
