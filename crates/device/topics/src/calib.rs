//! Zero-alloc `#![no_std]` sensor calibration push, atomic receiver, and fleet sync manager.
//!
//! - [`CalibPublisher`]: zero-copy direct-to-[`Link`] publisher of 64-byte `"SC"` v1
//!   [`SensorCalibRecord`] packets (zero `busy_drops`).
//! - [`CalibReceiver`]: fixed-slot atomic revision-checked hot-apply receiver with fail-closed
//!   CRC-32C, bounds, and anti-downgrade validation (never clobbering active calibration on
//!   corrupt or downgrade packets) plus idempotent `"CA"` v1 [`CalibAck`] reporting.
//! - [`CalibSyncManager`]: coordinator-side fixed-capacity push/retry/ACK tracker driving every
//!   registered fleet calibration target to verified `Synced` state.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::calib::{
    CALIB_ACK_LEN, CALIB_FLAG_CLOCK_LOCKED, CALIB_FLAG_FORCE_APPLY, CALIB_KIND_UNKNOWN, CalibAck,
    CalibAckStatus, CalibError, CalibSensorKind, SENSOR_CALIB_LEN, SensorCalibRecord,
};

use crate::{PublishError, TopicState, Topics};

/// Cumulative counters kept by [`CalibPublisher`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibPubStats {
    /// Total calibration records staged onto a [`Link`].
    pub records_sent: u32,
    /// Records skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Records skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl CalibPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            records_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }

    fn check_ready<const N: usize, const TX: usize>(
        &mut self,
        topics: &Topics<N>,
        link: &Link<TX>,
        topic: usize,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.no_sub_skips = self.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.busy_skips = self.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        Ok(true)
    }
}

/// Zero-alloc `#![no_std]` publisher of 64-byte `"SC"` v1 [`SensorCalibRecord`] packets.
#[derive(Debug, Default)]
pub struct CalibPublisher {
    next_seq: u32,
    stats: CalibPubStats,
}

impl CalibPublisher {
    /// Creates a new calibration publisher starting at sequence `1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next_seq: 1,
            stats: CalibPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> CalibPubStats {
        self.stats
    }

    /// Publishes `record` only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        record: SensorCalibRecord,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, record, true)
    }

    /// Encodes and stages `record` directly into `link`'s send buffer, stamping monotonic `seq`.
    /// Returns `Ok(false)` cleanly when `link` is busy (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        record: SensorCalibRecord,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, record, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
        mut record: SensorCalibRecord,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if !self
            .stats
            .check_ready(topics, link, topic, require_subscriber)?
        {
            return Ok(false);
        }
        let seq = self.next_seq;
        record.seq = seq;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            SENSOR_CALIB_LEN,
            |dst| record.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.records_sent = self.stats.records_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Cumulative counters kept by [`CalibReceiver`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibRxStats {
    /// New calibration revisions atomically applied.
    pub applied: u32,
    /// Idempotent ACKs returned when incoming `calib_rev == active_rev`.
    pub idempotent_acks: u32,
    /// Packets rejected fail-closed due to bad magic, length, version, header, or CRC-32C.
    pub rejected_crc: u32,
    /// Packets rejected fail-closed due to fixed-point bounds violation.
    pub rejected_bounds: u32,
    /// Packets rejected fail-closed due to `calib_rev < active_rev` without `FORCE_APPLY`.
    pub rejected_downgrades: u32,
    /// Packets addressed to a different `target_node_id`.
    pub wrong_node: u32,
    /// Packets rejected because all `MAX_SLOTS` calibration slots were occupied.
    pub slot_full: u32,
    /// Total `"CA"` v1 ACK frames sent via `poll_ack`.
    pub acks_sent: u32,
}

impl CalibRxStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            applied: 0,
            idempotent_acks: 0,
            rejected_crc: 0,
            rejected_bounds: 0,
            rejected_downgrades: 0,
            wrong_node: 0,
            slot_full: 0,
            acks_sent: 0,
        }
    }
}

const ACK_QUEUE_CAP: usize = 4;

/// Fixed-slot `#![no_std]` atomic hot-apply calibration receiver with fail-closed CRC & bounds
/// verification and idempotent `"CA"` v1 ACK emission.
#[derive(Debug)]
pub struct CalibReceiver<const MAX_SLOTS: usize> {
    local_node_id: u16,
    slots: [Option<SensorCalibRecord>; MAX_SLOTS],
    ack_queue: [Option<CalibAck>; ACK_QUEUE_CAP],
    ack_head: usize,
    ack_len: usize,
    ack_busy_skips: u32,
    stats: CalibRxStats,
}

impl<const MAX_SLOTS: usize> CalibReceiver<MAX_SLOTS> {
    /// Creates an empty calibration receiver bound to `local_node_id`.
    #[must_use]
    pub const fn new(local_node_id: u16) -> Self {
        Self {
            local_node_id,
            slots: [None; MAX_SLOTS],
            ack_queue: [None; ACK_QUEUE_CAP],
            ack_head: 0,
            ack_len: 0,
            ack_busy_skips: 0,
            stats: CalibRxStats::new(),
        }
    }

    /// Logical node ID owned by this receiver.
    #[must_use]
    pub const fn local_node_id(&self) -> u16 {
        self.local_node_id
    }

    /// Cumulative receiver statistics.
    #[must_use]
    pub const fn stats(&self) -> CalibRxStats {
        self.stats
    }

    /// Next unsent [`CalibAck`], if any.
    #[must_use]
    pub const fn pending_ack(&self) -> Option<CalibAck> {
        if self.ack_len == 0 {
            None
        } else {
            self.ack_queue[self.ack_head]
        }
    }

    fn enqueue_ack(&mut self, ack: CalibAck) {
        if self.ack_len == ACK_QUEUE_CAP {
            self.ack_queue[self.ack_head] = Some(ack);
            let next = self.ack_head + 1;
            self.ack_head = if next >= ACK_QUEUE_CAP { 0 } else { next };
            return;
        }
        let mut tail = self.ack_head + self.ack_len;
        if tail >= ACK_QUEUE_CAP {
            tail -= ACK_QUEUE_CAP;
        }
        self.ack_queue[tail] = Some(ack);
        self.ack_len += 1;
    }

    /// Returns the currently active calibration record for `(kind, sensor_index)`, if loaded.
    #[must_use]
    pub fn get(&self, kind: CalibSensorKind, sensor_index: u16) -> Option<&SensorCalibRecord> {
        self.slots
            .iter()
            .flatten()
            .find(|r| r.payload.kind() == kind && r.sensor_index == sensor_index)
    }

    /// Returns the active revision for `(kind, sensor_index)`, or `0` if not yet calibrated.
    #[must_use]
    pub fn active_rev(&self, kind: CalibSensorKind, sensor_index: u16) -> u32 {
        self.get(kind, sensor_index).map_or(0, |r| r.calib_rev)
    }

    /// Seeds a factory calibration record locally (e.g. loaded from EEPROM at boot) without
    /// staging a network ACK.
    pub fn seed(&mut self, record: SensorCalibRecord) -> bool {
        if record.target_node_id != self.local_node_id || record.validate().is_err() {
            return false;
        }
        let kind = record.payload.kind();
        for slot in &mut self.slots {
            if let Some(cur) = slot
                && cur.payload.kind() == kind
                && cur.sensor_index == record.sensor_index
            {
                *slot = Some(record);
                return true;
            }
        }
        for slot in &mut self.slots {
            if slot.is_none() {
                *slot = Some(record);
                return true;
            }
        }
        false
    }

    /// Decodes, validates, and atomically applies one `"SC"` v1 payload fail-closed.
    ///
    /// Never clobbers active calibration on CRC tamper, bounds failure, or downgrade. Stages a
    /// `"CA"` v1 [`CalibAck`] for transmission via [`Self::poll_ack`] (except when addressed to a
    /// different node ID on a shared broadcast topic, where `RejectedWrongNode` is returned
    /// without staging an ACK).
    pub fn apply_bytes(&mut self, payload: &[u8]) -> CalibAck {
        let rec = match SensorCalibRecord::decode(payload) {
            Ok(r) => r,
            Err(CalibError::InvalidBounds) => {
                self.stats.rejected_bounds = self.stats.rejected_bounds.wrapping_add(1);
                let ack = CalibAck {
                    node_id: self.local_node_id,
                    sensor_index: 0,
                    sensor_kind: CALIB_KIND_UNKNOWN,
                    status: CalibAckStatus::RejectedBounds,
                    flags: 0,
                    active_rev: 0,
                    acked_seq: 0,
                };
                self.enqueue_ack(ack);
                return ack;
            }
            Err(_) => {
                self.stats.rejected_crc = self.stats.rejected_crc.wrapping_add(1);
                let ack = CalibAck {
                    node_id: self.local_node_id,
                    sensor_index: 0,
                    sensor_kind: CALIB_KIND_UNKNOWN,
                    status: CalibAckStatus::RejectedCrc,
                    flags: 0,
                    active_rev: 0,
                    acked_seq: 0,
                };
                self.enqueue_ack(ack);
                return ack;
            }
        };

        let kind = rec.payload.kind();
        let ack_flags = rec.flags & CALIB_FLAG_CLOCK_LOCKED;
        if rec.target_node_id != self.local_node_id {
            self.stats.wrong_node = self.stats.wrong_node.wrapping_add(1);
            return CalibAck {
                node_id: self.local_node_id,
                sensor_index: rec.sensor_index,
                sensor_kind: kind.as_u8(),
                status: CalibAckStatus::RejectedWrongNode,
                flags: ack_flags,
                active_rev: self.active_rev(kind, rec.sensor_index),
                acked_seq: rec.seq,
            };
        }

        // Look up existing slot for `(kind, sensor_index)`.
        for slot in &mut self.slots {
            if let Some(cur) = slot
                && cur.payload.kind() == kind
                && cur.sensor_index == rec.sensor_index
            {
                let (status, active_rev) = if rec.calib_rev == cur.calib_rev {
                    self.stats.idempotent_acks = self.stats.idempotent_acks.wrapping_add(1);
                    (CalibAckStatus::AlreadyCurrent, cur.calib_rev)
                } else if rec.calib_rev < cur.calib_rev && (rec.flags & CALIB_FLAG_FORCE_APPLY) == 0
                {
                    self.stats.rejected_downgrades = self.stats.rejected_downgrades.wrapping_add(1);
                    (CalibAckStatus::RejectedDowngrade, cur.calib_rev)
                } else {
                    *slot = Some(rec);
                    self.stats.applied = self.stats.applied.wrapping_add(1);
                    (CalibAckStatus::Applied, rec.calib_rev)
                };
                let ack = CalibAck {
                    node_id: self.local_node_id,
                    sensor_index: rec.sensor_index,
                    sensor_kind: kind.as_u8(),
                    status,
                    flags: ack_flags,
                    active_rev,
                    acked_seq: rec.seq,
                };
                self.enqueue_ack(ack);
                return ack;
            }
        }

        // Allocate first free slot.
        for slot in &mut self.slots {
            if slot.is_none() {
                *slot = Some(rec);
                self.stats.applied = self.stats.applied.wrapping_add(1);
                let ack = CalibAck {
                    node_id: self.local_node_id,
                    sensor_index: rec.sensor_index,
                    sensor_kind: kind.as_u8(),
                    status: CalibAckStatus::Applied,
                    flags: ack_flags,
                    active_rev: rec.calib_rev,
                    acked_seq: rec.seq,
                };
                self.enqueue_ack(ack);
                return ack;
            }
        }

        self.stats.slot_full = self.stats.slot_full.wrapping_add(1);
        let ack = CalibAck {
            node_id: self.local_node_id,
            sensor_index: rec.sensor_index,
            sensor_kind: kind.as_u8(),
            status: CalibAckStatus::RejectedSlotFull,
            flags: ack_flags,
            active_rev: 0,
            acked_seq: rec.seq,
        };
        self.enqueue_ack(ack);
        ack
    }

    /// Publishes the next pending `"CA"` v1 [`CalibAck`] directly into `link`'s send buffer when
    /// `link.is_free()` and the ACK topic is open with at least one subscriber (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
    ) -> Result<bool, PublishError> {
        let Some(ack) = self.pending_ack() else {
            return Ok(false);
        };
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers: 0, .. }) => return Ok(false),
            Some(TopicState::Open { .. }) => {}
        }
        if !link.is_free() {
            self.ack_busy_skips = self.ack_busy_skips.wrapping_add(1);
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            CALIB_ACK_LEN,
            |dst| ack.encode(dst).ok().map(|_| ()),
        )?;
        self.ack_queue[self.ack_head] = None;
        let next = self.ack_head + 1;
        self.ack_head = if next >= ACK_QUEUE_CAP { 0 } else { next };
        self.ack_len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Sync state of one desired calibration target inside [`CalibSyncManager`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CalibSyncState {
    /// Target has not yet confirmed the desired `calib_rev`.
    Pending,
    /// Target acknowledged `Applied` or `AlreadyCurrent` at `>= desired_rev`.
    Synced,
}

#[derive(Clone, Copy, Debug)]
struct SyncEntry {
    record: SensorCalibRecord,
    state: CalibSyncState,
    last_push_ms: Option<u32>,
    last_ack_rev: u32,
}

/// Cumulative counters kept by [`CalibSyncManager`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibSyncStats {
    /// Total `"SC"` v1 records pushed (including retries).
    pub pushes_sent: u32,
    /// Total valid `"CA"` v1 ACKs received.
    pub acks_received: u32,
    /// Total refusal NACKs received (triggering retry).
    pub nacks_received: u32,
    /// Total malformed ACK payloads rejected fail-closed.
    pub malformed_acks: u32,
}

impl CalibSyncStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            pushes_sent: 0,
            acks_received: 0,
            nacks_received: 0,
            malformed_acks: 0,
        }
    }
}

/// Coordinator-side fixed-capacity fleet calibration push, retry, and ACK manager (`#![no_std]`).
#[derive(Debug)]
pub struct CalibSyncManager<const MAX_TARGETS: usize> {
    entries: [Option<SyncEntry>; MAX_TARGETS],
    cursor: usize,
    publisher: CalibPublisher,
    stats: CalibSyncStats,
}

impl<const MAX_TARGETS: usize> CalibSyncManager<MAX_TARGETS> {
    /// Creates an empty calibration sync manager.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: [None; MAX_TARGETS],
            cursor: 0,
            publisher: CalibPublisher::new(),
            stats: CalibSyncStats::new(),
        }
    }

    /// Cumulative sync statistics.
    #[must_use]
    pub const fn stats(&self) -> CalibSyncStats {
        self.stats
    }

    /// Total registered calibration targets.
    #[must_use]
    pub fn total_count(&self) -> usize {
        self.entries.iter().filter(|e| e.is_some()).count()
    }

    /// Number of registered targets currently in [`CalibSyncState::Synced`].
    #[must_use]
    pub fn synced_count(&self) -> usize {
        self.entries
            .iter()
            .flatten()
            .filter(|e| e.state == CalibSyncState::Synced)
            .count()
    }

    /// Returns `true` when at least one target is registered and every target is `Synced`.
    #[must_use]
    pub fn all_synced(&self) -> bool {
        let total = self.total_count();
        total > 0 && self.synced_count() == total
    }

    /// Registers or updates a desired calibration record for `(target_node_id, kind, sensor_index)`.
    /// Returns `false` if `record` fails validation or the fixed table is full.
    pub fn register(&mut self, record: SensorCalibRecord) -> bool {
        if record.validate().is_err() {
            return false;
        }
        let kind = record.payload.kind();
        for slot in &mut self.entries {
            if let Some(e) = slot
                && e.record.target_node_id == record.target_node_id
                && e.record.payload.kind() == kind
                && e.record.sensor_index == record.sensor_index
            {
                let already = e.last_ack_rev >= record.calib_rev
                    && (record.flags & CALIB_FLAG_FORCE_APPLY) == 0;
                e.record = record;
                e.state = if already {
                    CalibSyncState::Synced
                } else {
                    CalibSyncState::Pending
                };
                e.last_push_ms = None;
                return true;
            }
        }
        for slot in &mut self.entries {
            if slot.is_none() {
                *slot = Some(SyncEntry {
                    record,
                    state: CalibSyncState::Pending,
                    last_push_ms: None,
                    last_ack_rev: 0,
                });
                return true;
            }
        }
        false
    }

    /// Decodes and processes one `"CA"` v1 [`CalibAck`] payload fail-closed.
    ///
    /// # Errors
    ///
    /// [`CalibError`] if the ACK payload is malformed or fails CRC-32C.
    pub fn observe_ack_bytes(&mut self, payload: &[u8]) -> Result<CalibAck, CalibError> {
        match CalibAck::decode(payload) {
            Ok(ack) => {
                self.observe_ack(ack);
                Ok(ack)
            }
            Err(err) => {
                self.stats.malformed_acks = self.stats.malformed_acks.wrapping_add(1);
                Err(err)
            }
        }
    }

    /// Processes a decoded [`CalibAck`], marking matching targets `Synced` or scheduling immediate
    /// retry on refusal NACKs (`RejectedCrc`, `RejectedBounds`, `RejectedDowngrade`).
    pub fn observe_ack(&mut self, ack: CalibAck) {
        self.stats.acks_received = self.stats.acks_received.wrapping_add(1);
        if !ack.status.is_ok() {
            self.stats.nacks_received = self.stats.nacks_received.wrapping_add(1);
        }
        for entry in self.entries.iter_mut().flatten() {
            if entry.record.target_node_id != ack.node_id {
                continue;
            }
            let kind_matches = ack.sensor_kind == CALIB_KIND_UNKNOWN
                || ack.sensor_kind == entry.record.payload.kind().as_u8();
            let idx_matches = ack.sensor_kind == CALIB_KIND_UNKNOWN
                || ack.sensor_index == entry.record.sensor_index;
            if !kind_matches || !idx_matches {
                continue;
            }
            if ack.status.is_ok() && ack.active_rev >= entry.record.calib_rev {
                entry.last_ack_rev = ack.active_rev;
                entry.state = CalibSyncState::Synced;
            } else if !ack.status.is_ok() && entry.state == CalibSyncState::Pending {
                // Schedule immediate retry on next poll.
                entry.last_push_ms = None;
            }
        }
    }

    /// Pushes the next due `Pending` calibration record directly onto `link` (round-robin, zero
    /// `busy_drops`). Returns `Ok(true)` if a record was staged.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        now_ms: u32,
        sample_time_ns: u64,
        retry_ms: u32,
    ) -> Result<bool, PublishError> {
        if MAX_TARGETS == 0 {
            return Ok(false);
        }
        for step in 0..MAX_TARGETS {
            let mut idx = self.cursor + step;
            if idx >= MAX_TARGETS {
                idx -= MAX_TARGETS;
            }
            let due = match &self.entries[idx] {
                Some(e) if e.state == CalibSyncState::Pending => e
                    .last_push_ms
                    .is_none_or(|t| now_ms.wrapping_sub(t) >= retry_ms),
                _ => false,
            };
            if !due {
                continue;
            }
            let rec = self.entries[idx].as_ref().map(|e| e.record);
            if let Some(record) = rec
                && self
                    .publisher
                    .publish_wanted(topics, link, target, sample_time_ns, record)?
            {
                if let Some(e) = &mut self.entries[idx] {
                    e.last_push_ms = Some(now_ms);
                }
                let next = idx + 1;
                self.cursor = if next >= MAX_TARGETS { 0 } else { next };
                self.stats.pushes_sent = self.stats.pushes_sent.wrapping_add(1);
                return Ok(true);
            }
            return Ok(false);
        }
        Ok(false)
    }
}

impl<const MAX_TARGETS: usize> Default for CalibSyncManager<MAX_TARGETS> {
    fn default() -> Self {
        Self::new()
    }
}
