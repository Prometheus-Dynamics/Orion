//! Zero-alloc `#![no_std]` fleet-wide vision health aggregator
//! ([`FleetVisionHealthAggregator`]) and node reporter ([`VisionHealthReporter`]).
//!
//! Ingests `"VH"` v1 compact per-node vision health telemetry frames, classifies each node
//! (`Nominal | Degraded | Faulted | Stale`) against a [`VisionHealthPolicy`] (XIP bus-mode/clock
//! mismatch, thermal warn/fault, loop-max ceiling breach, VSYNC slip, CRC errors), tracks the
//! fleet worst node (`worst_node_id`, `worst_loop_max_us`, `worst_det_max_us`, strictly zero `min`
//! fields), deterministically marks & prunes stale nodes (`poll_stale`), and publishes compact
//! `"VR"` v1 rollups with zero steady-state heap allocations.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

mod reporter;

pub use reporter::{VisionHealthReporter, VisionHealthReporterStats, VisionHealthSample};

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::vision_health::{
    VH_FLAG_BUS_MISMATCH, VH_FLAG_THERMAL_WARN, VH_FLAG_VSYNC_SLIP, VH_TEMP_UNAVAILABLE,
    VISION_HEALTH_ROLLUP_LEN, VR_FLAG_ANY_BUS_MISMATCH, VR_FLAG_ANY_CRC_ERR,
    VR_FLAG_ANY_LOOP_BREACH, VR_FLAG_ANY_STALE, VR_FLAG_ANY_THERMAL_WARN, VR_FLAG_ANY_VSYNC_SLIP,
    VisionHealthError, VisionHealthFrame, VisionHealthRollupFrame, XipBusMode,
};

use crate::{PublishError, TopicState, Topics};

/// Per-node fault/degradation cause bit: XIP bus-mode or clock mismatch.
pub const VH_CAUSE_BUS_MISMATCH: u8 = 1 << 0;
/// Per-node fault/degradation cause bit: thermal warning threshold reached or flag set.
pub const VH_CAUSE_THERMAL_WARN: u8 = 1 << 1;
/// Per-node fault/degradation cause bit: thermal fault threshold reached.
pub const VH_CAUSE_THERMAL_FAULT: u8 = 1 << 2;
/// Per-node fault/degradation cause bit: loop-max warning threshold exceeded.
pub const VH_CAUSE_LOOP_WARN: u8 = 1 << 3;
/// Per-node fault/degradation cause bit: loop-max fault ceiling breached.
pub const VH_CAUSE_LOOP_BREACH: u8 = 1 << 4;
/// Per-node fault/degradation cause bit: VSYNC cadence slip reported.
pub const VH_CAUSE_VSYNC_SLIP: u8 = 1 << 5;
/// Per-node fault/degradation cause bit: non-zero CRC error count reported by node.
pub const VH_CAUSE_CRC_ERR: u8 = 1 << 6;

/// Policy thresholds enforced by [`FleetVisionHealthAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionHealthPolicy {
    /// Expected XIP flash/PSRAM bus mode (e.g. [`XipBusMode::Quad`] for QIO).
    pub expected_xip_bus_mode: XipBusMode,
    /// Required XIP bus clock in MHz (e.g. `80`; lower clock triggers bus-mismatch fault).
    pub required_xip_mhz: u16,
    /// Thermal warning threshold in deci-Celsius (e.g. `750` = `75.0 C`).
    pub thermal_warn_dc: i16,
    /// Thermal fault threshold in deci-Celsius (e.g. `850` = `85.0 C`).
    pub thermal_fault_dc: i16,
    /// Loop-max warning threshold in microseconds (e.g. `16_666` = 60 Hz budget).
    pub loop_warn_us: u32,
    /// Loop-max fault ceiling in microseconds (e.g. `25_000`).
    pub loop_fault_us: u32,
    /// Silence window (ms) before [`FleetVisionHealthAggregator::poll_stale`] marks a node `Stale`.
    pub stale_timeout_ms: u32,
    /// Additional time (ms) after becoming `Stale` before auto-pruning (`0` = keep stale slot
    /// visible until reconnect or explicit [`FleetVisionHealthAggregator::prune_stale_now`]).
    pub prune_after_stale_ms: u32,
    /// Minimum period (ms) between periodic `"VR"` rollup publications (`0` = publish on change).
    pub rollup_period_ms: u32,
    /// Defer `"VR"` publishes until at least one subscriber is attached.
    pub require_subscriber: bool,
}

impl VisionHealthPolicy {
    /// Production defaults for 60 Hz QIO @ 80 MHz multi-MCU vision fleets.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            expected_xip_bus_mode: XipBusMode::Quad,
            required_xip_mhz: 80,
            thermal_warn_dc: 750,
            thermal_fault_dc: 850,
            loop_warn_us: 16_666,
            loop_fault_us: 25_000,
            stale_timeout_ms: 500,
            prune_after_stale_ms: 0,
            rollup_period_ms: 50,
            require_subscriber: true,
        }
    }

    const fn normalized(self) -> Self {
        let stale_timeout_ms = if self.stale_timeout_ms < 50 {
            50
        } else {
            self.stale_timeout_ms
        };
        let thermal_fault_dc = if self.thermal_fault_dc < self.thermal_warn_dc {
            self.thermal_warn_dc
        } else {
            self.thermal_fault_dc
        };
        let loop_fault_us = if self.loop_fault_us < self.loop_warn_us {
            self.loop_warn_us
        } else {
            self.loop_fault_us
        };
        Self {
            expected_xip_bus_mode: self.expected_xip_bus_mode,
            required_xip_mhz: self.required_xip_mhz,
            thermal_warn_dc: self.thermal_warn_dc,
            thermal_fault_dc,
            loop_warn_us: self.loop_warn_us,
            loop_fault_us,
            stale_timeout_ms,
            prune_after_stale_ms: self.prune_after_stale_ms,
            rollup_period_ms: self.rollup_period_ms,
            require_subscriber: self.require_subscriber,
        }
    }
}

impl Default for VisionHealthPolicy {
    fn default() -> Self {
        Self::new()
    }
}

/// Classification assigned to each tracked node by [`FleetVisionHealthAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionHealthClass {
    /// Within all XIP, thermal, loop-latency, VSYNC, and CRC limits.
    Nominal,
    /// Thermal warning, loop warning, VSYNC slip, or non-zero CRC error count.
    Degraded,
    /// XIP bus-mode/clock mismatch, thermal fault, or loop-max ceiling breach.
    Faulted,
    /// Node stopped reporting past `stale_timeout_ms`.
    Stale,
}

/// Read-only view of one tracked node inside [`FleetVisionHealthAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackedVisionHealthNode {
    /// Node identifier (`!= 0`).
    pub node_id: u32,
    /// Current health classification.
    pub class: VisionHealthClass,
    /// Active `VH_CAUSE_*` diagnostic bits.
    pub cause_bits: u8,
    /// Most recent accepted `frame_seq`.
    pub last_seq: u32,
    /// Local aggregator timestamp (ms) of the last accepted `"VH"` frame.
    pub last_rx_ms: u32,
    /// Timestamp (ms) when the node entered `Stale`, if currently stale.
    pub stale_since_ms: u32,
    /// Most recent accepted `"VH"` telemetry frame.
    pub last_frame: VisionHealthFrame,
    /// Cumulative valid `"VH"` frames accepted from this node.
    pub frames_ok: u32,
    /// Number of times this node transitioned into `Stale`.
    pub stale_transitions: u32,
    /// Number of times this node recovered from `Stale`.
    pub recoveries: u32,
}

/// Outcome returned by [`FleetVisionHealthAggregator::ingest_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionHealthIngestOutcome {
    /// Valid `"VH"` frame ingested and classified.
    Accepted {
        /// Reporting node ID.
        node_id: u32,
        /// Updated classification.
        class: VisionHealthClass,
        /// Active `VH_CAUSE_*` bits.
        cause_bits: u8,
        /// Updated fleet rollup summary.
        rollup: VisionHealthRollupFrame,
        /// True if this frame recovered the node from `Stale` or rejoined after pruning.
        recovered: bool,
    },
    /// Duplicate or out-of-order sequence rejected without mutating node state.
    DuplicateOrOutOfOrder {
        /// Reporting node ID.
        node_id: u32,
        /// Rejected frame sequence.
        seq: u32,
        /// Last accepted sequence.
        last_seq: u32,
    },
    /// Node table is full (`NODES` slots occupied).
    TableFull {
        /// Node ID that could not be inserted.
        node_id: u32,
    },
}

/// Cumulative counters kept by [`FleetVisionHealthAggregator`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionHealthAggStats {
    /// Total valid `"VH"` frames ingested.
    pub frames_ok: u32,
    /// Total duplicate or out-of-order `"VH"` frames rejected.
    pub frames_dup_or_ooo: u32,
    /// Total malformed or bad-CRC `"VH"` frames rejected fail-closed.
    pub bad_frames: u32,
    /// Total `Active -> Stale` node transitions.
    pub stale_transitions: u32,
    /// Total stale nodes pruned from the table.
    pub nodes_pruned: u32,
    /// Total node recoveries (either from `Stale` or rejoin after pruning).
    pub recoveries: u32,
    /// Total `"VR"` v1 rollup frames transmitted onto a [`Link`].
    pub rollups_sent: u32,
    /// Total rollup publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` fleet-wide vision health aggregator (`"VH"` -> `"VR"` v1).
#[derive(Clone, Debug)]
pub struct FleetVisionHealthAggregator<const NODES: usize = 8> {
    aggregator_id: u32,
    policy: VisionHealthPolicy,
    slots: [Option<TrackedVisionHealthNode>; NODES],
    seen_pruned: [u32; NODES],
    seen_pruned_len: usize,
    rollup_dirty: bool,
    last_rollup_tx_ms: u32,
    has_sent_rollup: bool,
    stats: VisionHealthAggStats,
}

impl<const NODES: usize> FleetVisionHealthAggregator<NODES> {
    /// Creates an aggregator for `aggregator_id` (`!= 0`) with default [`VisionHealthPolicy`].
    #[must_use]
    pub const fn new(aggregator_id: u32) -> Self {
        Self::with_policy(aggregator_id, VisionHealthPolicy::new())
    }

    /// Creates an aggregator with custom [`VisionHealthPolicy`].
    #[must_use]
    pub const fn with_policy(aggregator_id: u32, policy: VisionHealthPolicy) -> Self {
        Self {
            aggregator_id,
            policy: policy.normalized(),
            slots: [None; NODES],
            seen_pruned: [0; NODES],
            seen_pruned_len: 0,
            rollup_dirty: false,
            last_rollup_tx_ms: 0,
            has_sent_rollup: false,
            stats: VisionHealthAggStats {
                frames_ok: 0,
                frames_dup_or_ooo: 0,
                bad_frames: 0,
                stale_transitions: 0,
                nodes_pruned: 0,
                recoveries: 0,
                rollups_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Aggregator identifier.
    #[must_use]
    pub const fn aggregator_id(&self) -> u32 {
        self.aggregator_id
    }

    /// Active [`VisionHealthPolicy`].
    #[must_use]
    pub const fn policy(&self) -> VisionHealthPolicy {
        self.policy
    }

    /// Cumulative aggregator statistics.
    #[must_use]
    pub const fn stats(&self) -> VisionHealthAggStats {
        self.stats
    }

    /// Looks up a tracked node by `node_id`.
    #[must_use]
    pub fn node(&self, node_id: u32) -> Option<TrackedVisionHealthNode> {
        let mut i = 0;
        while i < NODES {
            if let Some(n) = &self.slots[i]
                && n.node_id == node_id
            {
                return Some(*n);
            }
            i += 1;
        }
        None
    }

    /// Classifies a single [`VisionHealthFrame`] against `self.policy`.
    #[must_use]
    pub const fn classify_frame(&self, frame: &VisionHealthFrame) -> (VisionHealthClass, u8) {
        let mut causes = 0_u8;
        let bus_mismatch = (frame.xip_bus_mode as u8) != (self.policy.expected_xip_bus_mode as u8)
            || frame.xip_mhz < self.policy.required_xip_mhz
            || (frame.flags & VH_FLAG_BUS_MISMATCH) != 0;
        if bus_mismatch {
            causes |= VH_CAUSE_BUS_MISMATCH;
        }

        let temp_valid = frame.temp_dc != VH_TEMP_UNAVAILABLE;
        let thermal_fault = temp_valid && frame.temp_dc >= self.policy.thermal_fault_dc;
        let thermal_warn = (frame.flags & VH_FLAG_THERMAL_WARN) != 0
            || (temp_valid && frame.temp_dc >= self.policy.thermal_warn_dc);
        if thermal_fault {
            causes |= VH_CAUSE_THERMAL_FAULT | VH_CAUSE_THERMAL_WARN;
        } else if thermal_warn {
            causes |= VH_CAUSE_THERMAL_WARN;
        }

        let loop_breach = frame.loop_max_us > self.policy.loop_fault_us;
        let loop_warn = frame.loop_max_us > self.policy.loop_warn_us;
        if loop_breach {
            causes |= VH_CAUSE_LOOP_BREACH | VH_CAUSE_LOOP_WARN;
        } else if loop_warn {
            causes |= VH_CAUSE_LOOP_WARN;
        }

        if (frame.flags & VH_FLAG_VSYNC_SLIP) != 0 {
            causes |= VH_CAUSE_VSYNC_SLIP;
        }
        if frame.crc_err_count > 0 {
            causes |= VH_CAUSE_CRC_ERR;
        }

        let class = if bus_mismatch || thermal_fault || loop_breach {
            VisionHealthClass::Faulted
        } else if thermal_warn
            || loop_warn
            || (frame.flags & VH_FLAG_VSYNC_SLIP) != 0
            || frame.crc_err_count > 0
        {
            VisionHealthClass::Degraded
        } else {
            VisionHealthClass::Nominal
        };
        (class, causes)
    }

    /// Computes the current compact `"VR"` v1 [`VisionHealthRollupFrame`] across all tracked nodes.
    #[must_use]
    pub fn rollup(&self) -> VisionHealthRollupFrame {
        let mut total_nodes = 0_u16;
        let mut nominal_nodes = 0_u16;
        let mut degraded_nodes = 0_u16;
        let mut faulted_nodes = 0_u16;
        let mut stale_nodes = 0_u16;
        let mut worst_node_id = 0_u32;
        let mut worst_loop_max_us = 0_u32;
        let mut worst_det_max_us = 0_u32;
        let mut fleet_crc_err_total = self.stats.bad_frames;
        let mut flags = if self.stats.bad_frames > 0 {
            VR_FLAG_ANY_CRC_ERR
        } else {
            0
        };

        let mut has_active = false;
        let mut i = 0;
        while i < NODES {
            if let Some(n) = &self.slots[i] {
                total_nodes = total_nodes.saturating_add(1);
                match n.class {
                    VisionHealthClass::Nominal => nominal_nodes = nominal_nodes.saturating_add(1),
                    VisionHealthClass::Degraded => {
                        degraded_nodes = degraded_nodes.saturating_add(1);
                    }
                    VisionHealthClass::Faulted => faulted_nodes = faulted_nodes.saturating_add(1),
                    VisionHealthClass::Stale => {
                        stale_nodes = stale_nodes.saturating_add(1);
                        flags |= VR_FLAG_ANY_STALE;
                    }
                }
                if n.class != VisionHealthClass::Stale {
                    let lm = n.last_frame.loop_max_us;
                    let dm = n.last_frame.det_max_us;
                    if !has_active
                        || lm > worst_loop_max_us
                        || (lm == worst_loop_max_us && n.node_id < worst_node_id)
                    {
                        worst_loop_max_us = lm;
                        worst_node_id = n.node_id;
                    }
                    if !has_active || dm > worst_det_max_us {
                        worst_det_max_us = dm;
                    }
                    has_active = true;

                    fleet_crc_err_total =
                        fleet_crc_err_total.saturating_add(n.last_frame.crc_err_count);
                    if (n.cause_bits & (VH_CAUSE_THERMAL_WARN | VH_CAUSE_THERMAL_FAULT)) != 0 {
                        flags |= VR_FLAG_ANY_THERMAL_WARN;
                    }
                    if (n.cause_bits & VH_CAUSE_BUS_MISMATCH) != 0 {
                        flags |= VR_FLAG_ANY_BUS_MISMATCH;
                    }
                    if (n.cause_bits & VH_CAUSE_VSYNC_SLIP) != 0 {
                        flags |= VR_FLAG_ANY_VSYNC_SLIP;
                    }
                    if (n.cause_bits & VH_CAUSE_LOOP_BREACH) != 0 {
                        flags |= VR_FLAG_ANY_LOOP_BREACH;
                    }
                    if (n.cause_bits & VH_CAUSE_CRC_ERR) != 0 {
                        flags |= VR_FLAG_ANY_CRC_ERR;
                    }
                }
            }
            i += 1;
        }

        VisionHealthRollupFrame {
            aggregator_id: self.aggregator_id,
            total_nodes,
            nominal_nodes,
            degraded_nodes,
            faulted_nodes,
            stale_nodes,
            worst_node_id,
            worst_loop_max_us,
            worst_det_max_us,
            fleet_crc_err_total,
            flags,
        }
    }

    /// Decodes and ingests a raw `"VH"` v1 packet fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`VisionHealthError`] on malformed wire bytes or CRC-32C mismatch (increments
    /// `bad_frames`, sets `VR_FLAG_ANY_CRC_ERR`, and leaves all node state unchanged).
    pub fn ingest_bytes(
        &mut self,
        now_ms: u32,
        raw: &[u8],
    ) -> Result<VisionHealthIngestOutcome, VisionHealthError> {
        let frame = match VisionHealthFrame::decode(raw) {
            Ok(f) => f,
            Err(e) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                self.rollup_dirty = true;
                return Err(e);
            }
        };
        Ok(self.ingest_frame(now_ms, frame))
    }

    /// Ingests an already-decoded [`VisionHealthFrame`] into the tracked node table.
    pub fn ingest_frame(
        &mut self,
        now_ms: u32,
        frame: VisionHealthFrame,
    ) -> VisionHealthIngestOutcome {
        let (class, cause_bits) = self.classify_frame(&frame);
        let mut free_idx = None;
        let mut found_idx = None;
        let mut i = 0;
        while i < NODES {
            match &self.slots[i] {
                Some(n) if n.node_id == frame.node_id => {
                    found_idx = Some(i);
                    break;
                }
                None if free_idx.is_none() => free_idx = Some(i),
                _ => {}
            }
            i += 1;
        }

        let mut recovered = false;
        if let Some(idx) = found_idx {
            let Some(slot) = self.slots[idx].as_mut() else {
                return VisionHealthIngestOutcome::TableFull {
                    node_id: frame.node_id,
                };
            };
            let was_stale = slot.class == VisionHealthClass::Stale;
            if !was_stale && frame.frame_seq <= slot.last_seq {
                self.stats.frames_dup_or_ooo = self.stats.frames_dup_or_ooo.wrapping_add(1);
                return VisionHealthIngestOutcome::DuplicateOrOutOfOrder {
                    node_id: frame.node_id,
                    seq: frame.frame_seq,
                    last_seq: slot.last_seq,
                };
            }
            slot.class = class;
            slot.cause_bits = cause_bits;
            slot.last_seq = frame.frame_seq;
            slot.last_rx_ms = now_ms;
            slot.last_frame = frame;
            slot.frames_ok = slot.frames_ok.wrapping_add(1);
            if was_stale {
                slot.recoveries = slot.recoveries.wrapping_add(1);
                self.stats.recoveries = self.stats.recoveries.wrapping_add(1);
                recovered = true;
            }
        } else if let Some(idx) = free_idx {
            let was_pruned = self.take_pruned_marker(frame.node_id);
            if was_pruned {
                self.stats.recoveries = self.stats.recoveries.wrapping_add(1);
                recovered = true;
            }
            self.slots[idx] = Some(TrackedVisionHealthNode {
                node_id: frame.node_id,
                class,
                cause_bits,
                last_seq: frame.frame_seq,
                last_rx_ms: now_ms,
                stale_since_ms: 0,
                last_frame: frame,
                frames_ok: 1,
                stale_transitions: 0,
                recoveries: u32::from(was_pruned),
            });
        } else {
            return VisionHealthIngestOutcome::TableFull {
                node_id: frame.node_id,
            };
        }

        self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
        self.rollup_dirty = true;
        let rollup = self.rollup();
        VisionHealthIngestOutcome::Accepted {
            node_id: frame.node_id,
            class,
            cause_bits,
            rollup,
            recovered,
        }
    }

    /// Scans all tracked nodes: marks silent nodes `Stale` past `stale_timeout_ms`, and if
    /// `prune_after_stale_ms > 0`, prunes nodes that stayed `Stale` past `prune_after_stale_ms`.
    ///
    /// Returns `(newly_stale, newly_pruned)`.
    pub fn poll_stale(&mut self, now_ms: u32) -> (usize, usize) {
        let mut newly_stale = 0;
        let mut newly_pruned = 0;
        let mut i = 0;
        while i < NODES {
            let mut prune_node_id = None;
            if let Some(slot) = self.slots[i].as_mut() {
                if slot.class != VisionHealthClass::Stale {
                    if now_ms.wrapping_sub(slot.last_rx_ms) >= self.policy.stale_timeout_ms {
                        slot.class = VisionHealthClass::Stale;
                        slot.stale_since_ms = now_ms;
                        slot.stale_transitions = slot.stale_transitions.wrapping_add(1);
                        self.stats.stale_transitions = self.stats.stale_transitions.wrapping_add(1);
                        self.rollup_dirty = true;
                        newly_stale += 1;
                    }
                } else if self.policy.prune_after_stale_ms > 0
                    && now_ms.wrapping_sub(slot.stale_since_ms) >= self.policy.prune_after_stale_ms
                {
                    prune_node_id = Some(slot.node_id);
                }
            }
            if let Some(nid) = prune_node_id {
                self.slots[i] = None;
                self.record_pruned_marker(nid);
                self.stats.nodes_pruned = self.stats.nodes_pruned.wrapping_add(1);
                self.rollup_dirty = true;
                newly_pruned += 1;
            }
            i += 1;
        }
        (newly_stale, newly_pruned)
    }

    /// Immediately prunes all currently `Stale` nodes from the table, freeing their slots.
    pub fn prune_stale_now(&mut self) -> usize {
        let mut pruned = 0;
        let mut i = 0;
        while i < NODES {
            let nid = match &self.slots[i] {
                Some(n) if n.class == VisionHealthClass::Stale => Some(n.node_id),
                _ => None,
            };
            if let Some(node_id) = nid {
                self.slots[i] = None;
                self.record_pruned_marker(node_id);
                self.stats.nodes_pruned = self.stats.nodes_pruned.wrapping_add(1);
                self.rollup_dirty = true;
                pruned += 1;
            }
            i += 1;
        }
        pruned
    }

    /// Publishes a `"VR"` v1 rollup frame onto `topics` / `link` when dirty or periodic cadence
    /// elapsed, with zero heap allocations. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_rollup<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        let _ = self.poll_stale(now_ms);
        let periodic_due = self.policy.rollup_period_ms > 0
            && (!self.has_sent_rollup
                || now_ms.wrapping_sub(self.last_rollup_tx_ms) >= self.policy.rollup_period_ms);
        if !self.rollup_dirty && !periodic_due {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if self.policy.require_subscriber && subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let rollup = self.rollup();
        if rollup.validate().is_err() {
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            VISION_HEALTH_ROLLUP_LEN,
            |dst| rollup.encode(dst).ok().map(|_| ()),
        )?;
        self.rollup_dirty = false;
        self.has_sent_rollup = true;
        self.last_rollup_tx_ms = now_ms;
        self.stats.rollups_sent = self.stats.rollups_sent.wrapping_add(1);
        Ok(true)
    }

    fn record_pruned_marker(&mut self, node_id: u32) {
        let mut i = 0;
        while i < self.seen_pruned_len {
            if self.seen_pruned[i] == node_id {
                return;
            }
            i += 1;
        }
        if self.seen_pruned_len < NODES {
            self.seen_pruned[self.seen_pruned_len] = node_id;
            self.seen_pruned_len += 1;
        }
    }

    fn take_pruned_marker(&mut self, node_id: u32) -> bool {
        let mut i = 0;
        while i < self.seen_pruned_len {
            if self.seen_pruned[i] == node_id {
                self.seen_pruned_len -= 1;
                self.seen_pruned[i] = self.seen_pruned[self.seen_pruned_len];
                self.seen_pruned[self.seen_pruned_len] = 0;
                return true;
            }
            i += 1;
        }
        false
    }
}
