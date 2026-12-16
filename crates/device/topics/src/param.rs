//! Zero-alloc `#![no_std]` versioned parameter table for live remote MCU configuration.
//!
//! Specifications live in flash (`static PARAMS: [ParamSpec; N]`), while only the current typed
//! values (`i32`, `u32`, `bool`) and a monotonic `revision: u32` live in RAM. Incoming
//! `ParamSet` batches are validated in a two-phase atomic pass: if any entry is malformed,
//! unknown, wrong-typed, stale-revision, or out-of-range under [`ParamPolicy::Refuse`], zero
//! entries are mutated and a fail-closed [`ParamAck`] names the offending parameter ID.
//!
//! Integrates with Orion both over topics ([`ParamTable::handle_sample`],
//! [`ParamTable::poll_ack`], [`ParamTable::poll_snapshot`]) and inside action handlers
//! ([`ParamTable::apply_bytes`] + [`ParamAck::encode`]), with zero heap allocation, zero
//! floating-point math, and zero 64-bit division.

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::param::{
    PARAM_ACK_LEN, PARAM_FLAG_SNAPSHOT, PARAM_HEADER_LEN, ParamAck, ParamError, ParamSetReader,
    ParamSetWriter, ParamStatus, ParamValue,
};

use crate::{PublishError, Sample, TopicState, Topics};

/// How [`ParamTable::apply_bytes`] handles a value outside `[min, max]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamPolicy {
    /// Fail closed: reject the entire atomic `ParamSet` with [`ParamStatus::OutOfRange`].
    Refuse,
    /// Clamp the value into `[min, max]` and count it in [`ParamTableStats::clamped_entries`].
    Clamp,
}

/// Static type, default, and inclusive range bounds for one parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamBounds {
    /// Signed 32-bit integer constrained to `min..=max`.
    I32 {
        /// Initial value in flash.
        default: i32,
        /// Inclusive minimum.
        min: i32,
        /// Inclusive maximum.
        max: i32,
    },
    /// Unsigned 32-bit integer constrained to `min..=max`.
    U32 {
        /// Initial value in flash.
        default: u32,
        /// Inclusive minimum.
        min: u32,
        /// Inclusive maximum.
        max: u32,
    },
    /// Boolean parameter.
    Bool {
        /// Initial value in flash.
        default: bool,
    },
}

impl ParamBounds {
    /// Default value declared for this parameter.
    #[must_use]
    pub const fn default_value(self) -> ParamValue {
        match self {
            Self::I32 { default, .. } => ParamValue::I32(default),
            Self::U32 { default, .. } => ParamValue::U32(default),
            Self::Bool { default } => ParamValue::Bool(default),
        }
    }
}

/// Static metadata for one parameter entry, kept in flash as a constant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParamSpec {
    /// Unique parameter identifier carried on the wire.
    pub id: u16,
    /// Human-readable name (kept in flash for diagnostics/introspection).
    pub name: &'static str,
    /// Type, default value, and inclusive `[min, max]` bounds.
    pub bounds: ParamBounds,
    /// Out-of-range behavior (default: fail-closed [`ParamPolicy::Refuse`]).
    pub policy: ParamPolicy,
}

impl ParamSpec {
    /// Declares a signed 32-bit parameter with inclusive `[min, max]` refusal bounds.
    #[must_use]
    pub const fn i32(id: u16, name: &'static str, default: i32, min: i32, max: i32) -> Self {
        Self {
            id,
            name,
            bounds: ParamBounds::I32 { default, min, max },
            policy: ParamPolicy::Refuse,
        }
    }

    /// Declares an unsigned 32-bit parameter with inclusive `[min, max]` refusal bounds.
    #[must_use]
    pub const fn u32(id: u16, name: &'static str, default: u32, min: u32, max: u32) -> Self {
        Self {
            id,
            name,
            bounds: ParamBounds::U32 { default, min, max },
            policy: ParamPolicy::Refuse,
        }
    }

    /// Declares a boolean parameter.
    #[must_use]
    pub const fn bool(id: u16, name: &'static str, default: bool) -> Self {
        Self {
            id,
            name,
            bounds: ParamBounds::Bool { default },
            policy: ParamPolicy::Refuse,
        }
    }

    /// Switches out-of-range handling from fail-closed refusal to range clamping.
    #[must_use]
    pub const fn with_clamp(mut self) -> Self {
        self.policy = ParamPolicy::Clamp;
        self
    }

    /// Default value declared in flash.
    #[must_use]
    pub const fn default_value(&self) -> ParamValue {
        self.bounds.default_value()
    }
}

/// Cumulative counters kept by [`ParamTable`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ParamTableStats {
    /// Total `ParamSet` batches atomically committed.
    pub applied_sets: u32,
    /// Total individual entries committed across all applied batches.
    pub applied_entries: u32,
    /// Total batches rejected (malformed, stale revision, unknown ID, type mismatch, out of range).
    pub rejected_sets: u32,
    /// Total entries clamped into `[min, max]` under [`ParamPolicy::Clamp`].
    pub clamped_entries: u32,
    /// Total [`ParamAck`] frames staged via [`ParamTable::poll_ack`].
    pub acks_sent: u32,
    /// Total snapshot frames staged via [`ParamTable::poll_snapshot`].
    pub snapshots_sent: u32,
}

impl ParamTableStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            applied_sets: 0,
            applied_entries: 0,
            rejected_sets: 0,
            clamped_entries: 0,
            acks_sent: 0,
            snapshots_sent: 0,
        }
    }
}

/// Fixed-size `#![no_std]` versioned parameter table holding `N` typed entries.
#[derive(Debug)]
pub struct ParamTable<const N: usize> {
    specs: &'static [ParamSpec; N],
    values: [ParamValue; N],
    revision: u32,
    pending_ack: Option<ParamAck>,
    dirty_snapshot: bool,
    stats: ParamTableStats,
}

impl<const N: usize> ParamTable<N> {
    /// Creates a parameter table initialized to each specification's default value at revision `0`.
    #[must_use]
    pub const fn new(specs: &'static [ParamSpec; N]) -> Self {
        let mut values = [ParamValue::Bool(false); N];
        let mut i = 0;
        while i < N {
            values[i] = specs[i].default_value();
            i += 1;
        }
        Self {
            specs,
            values,
            revision: 0,
            pending_ack: None,
            dirty_snapshot: false,
            stats: ParamTableStats::new(),
        }
    }

    /// Number of parameters in this table.
    #[must_use]
    pub const fn len(&self) -> usize {
        N
    }

    /// Whether this table has zero parameters.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        N == 0
    }

    /// Authoritative monotonic revision counter (`0` before the first applied `ParamSet`).
    #[must_use]
    pub const fn revision(&self) -> u32 {
        self.revision
    }

    /// Cumulative parameter table counters.
    #[must_use]
    pub const fn stats(&self) -> ParamTableStats {
        self.stats
    }

    /// Pending [`ParamAck`] waiting to be staged by [`Self::poll_ack`], if any.
    #[must_use]
    pub const fn pending_ack(&self) -> Option<ParamAck> {
        self.pending_ack
    }

    /// Resets counters to zero without changing values or revision.
    pub fn reset_stats(&mut self) {
        self.stats = ParamTableStats::new();
    }

    /// Marks the full snapshot dirty so [`Self::poll_snapshot`] publishes it on the next poll.
    pub fn mark_snapshot_dirty(&mut self) {
        self.dirty_snapshot = true;
    }

    /// Specification at table index `idx`.
    #[must_use]
    pub fn spec(&self, idx: usize) -> Option<&'static ParamSpec> {
        self.specs.get(idx)
    }

    /// Current typed value at table index `idx`.
    #[must_use]
    pub fn get(&self, idx: usize) -> Option<ParamValue> {
        self.values.get(idx).copied()
    }

    /// Current `i32` value at table index `idx`.
    #[must_use]
    pub fn get_i32(&self, idx: usize) -> Option<i32> {
        self.get(idx)?.as_i32()
    }

    /// Current `u32` value at table index `idx`.
    #[must_use]
    pub fn get_u32(&self, idx: usize) -> Option<u32> {
        self.get(idx)?.as_u32()
    }

    /// Current `bool` value at table index `idx`.
    #[must_use]
    pub fn get_bool(&self, idx: usize) -> Option<bool> {
        self.get(idx)?.as_bool()
    }

    /// Looks up the current value by wire parameter `id`.
    #[must_use]
    pub fn by_id(&self, id: u16) -> Option<ParamValue> {
        let idx = self.find_id(id)?;
        self.values.get(idx).copied()
    }

    fn find_id(&self, id: u16) -> Option<usize> {
        let mut i = 0;
        while i < N {
            if self.specs[i].id == id {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn reject(&mut self, status: ParamStatus, request_revision: u32, rejected_id: u16) -> ParamAck {
        self.stats.rejected_sets = self.stats.rejected_sets.wrapping_add(1);
        let ack = ParamAck {
            status,
            request_revision,
            current_revision: self.revision,
            rejected_id,
            applied_count: 0,
        };
        self.pending_ack = Some(ack);
        ack
    }

    /// Validates and atomically applies an encoded `ParamSet`.
    ///
    /// Either every entry is valid (with clamping applied for [`ParamPolicy::Clamp`] specs) and
    /// committed together advancing [`Self::revision`], or zero entries are mutated and a
    /// fail-closed [`ParamAck`] is returned (and queued for [`Self::poll_ack`]).
    pub fn apply_bytes(&mut self, bytes: &[u8]) -> ParamAck {
        let Ok(reader) = ParamSetReader::new(bytes) else {
            return self.reject(ParamStatus::Malformed, 0, 0);
        };
        let req_rev = reader.revision();
        if req_rev == 0 || req_rev <= self.revision {
            return self.reject(ParamStatus::StaleRevision, req_rev, 0);
        }

        // Pass 1: validate every entry into a stack staging array without mutating `self.values`.
        let mut staged: [Option<ParamValue>; N] = [None; N];
        let mut clamped_here = 0_u32;

        for item in reader {
            let Ok(entry) = item else {
                return self.reject(ParamStatus::Malformed, req_rev, 0);
            };
            let Some(idx) = self.find_id(entry.id) else {
                return self.reject(ParamStatus::UnknownParam, req_rev, entry.id);
            };
            let spec = self.specs[idx];
            let validated = match (spec.bounds, entry.value) {
                (ParamBounds::I32 { min, max, .. }, ParamValue::I32(v)) => {
                    if v < min || v > max {
                        match spec.policy {
                            ParamPolicy::Refuse => {
                                return self.reject(ParamStatus::OutOfRange, req_rev, entry.id);
                            }
                            ParamPolicy::Clamp => {
                                clamped_here = clamped_here.wrapping_add(1);
                                ParamValue::I32(v.clamp(min, max))
                            }
                        }
                    } else {
                        ParamValue::I32(v)
                    }
                }
                (ParamBounds::U32 { min, max, .. }, ParamValue::U32(v)) => {
                    if v < min || v > max {
                        match spec.policy {
                            ParamPolicy::Refuse => {
                                return self.reject(ParamStatus::OutOfRange, req_rev, entry.id);
                            }
                            ParamPolicy::Clamp => {
                                clamped_here = clamped_here.wrapping_add(1);
                                ParamValue::U32(v.clamp(min, max))
                            }
                        }
                    } else {
                        ParamValue::U32(v)
                    }
                }
                (ParamBounds::Bool { .. }, ParamValue::Bool(v)) => ParamValue::Bool(v),
                _ => {
                    return self.reject(ParamStatus::TypeMismatch, req_rev, entry.id);
                }
            };
            if let Some(slot) = staged.get_mut(idx) {
                *slot = Some(validated);
            }
        }

        // Pass 2: atomic commit (cannot fail).
        let mut applied_count = 0_u16;
        let mut i = 0;
        while i < N {
            if let Some(val) = staged[i] {
                self.values[i] = val;
                applied_count = applied_count.wrapping_add(1);
            }
            i += 1;
        }
        self.revision = req_rev;
        self.dirty_snapshot = true;
        self.stats.applied_sets = self.stats.applied_sets.wrapping_add(1);
        self.stats.applied_entries = self
            .stats
            .applied_entries
            .wrapping_add(u32::from(applied_count));
        self.stats.clamped_entries = self.stats.clamped_entries.wrapping_add(clamped_here);

        let ack = ParamAck {
            status: ParamStatus::Applied,
            request_revision: req_rev,
            current_revision: self.revision,
            rejected_id: 0,
            applied_count,
        };
        self.pending_ack = Some(ack);
        ack
    }

    /// Computes the exact encoded byte length of an atomic full snapshot of this table.
    #[must_use]
    pub fn snapshot_len(&self) -> usize {
        let mut total = PARAM_HEADER_LEN;
        let mut i = 0;
        while i < N {
            total += self.values[i].entry_len();
            i += 1;
        }
        total
    }

    /// Encodes an atomic full snapshot of all `N` parameters at [`Self::revision`] into `out`.
    ///
    /// # Errors
    ///
    /// [`ParamError`] if `out` is smaller than [`Self::snapshot_len`].
    pub fn encode_snapshot(&self, out: &mut [u8]) -> Result<usize, ParamError> {
        let mut w = ParamSetWriter::new_with_flags(out, self.revision, PARAM_FLAG_SNAPSHOT)?;
        let mut i = 0;
        while i < N {
            w.push(self.specs[i].id, self.values[i])?;
            i += 1;
        }
        Ok(w.len())
    }

    /// Feeds an incoming subscription [`Sample`] if `sample.topic == expected_topic`, returning
    /// the resulting [`ParamAck`] (also queued for [`Self::poll_ack`]).
    pub fn handle_sample(&mut self, sample: Sample<'_>, expected_topic: usize) -> Option<ParamAck> {
        if sample.topic != expected_topic {
            return None;
        }
        Some(self.apply_bytes(sample.payload))
    }

    /// Stages any pending [`ParamAck`] onto `link` as one sample of `(ack_topic, field)` when the
    /// topic is open and `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `ack_topic` is invalid, refused, or `link` cannot hold 16 bytes.
    pub fn poll_ack<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        ack_topic: usize,
        field: u16,
        time_ns: u64,
    ) -> Result<bool, PublishError> {
        let Some(ack) = self.pending_ack else {
            return Ok(false);
        };
        match topics.state(ack_topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { .. }) => {}
        }
        if !link.is_free() {
            return Ok(false);
        }
        match topics.publish_bytes_flagged_with(
            link,
            ack_topic,
            field,
            (time_ns, SampleFlags::NONE),
            PARAM_ACK_LEN,
            |dst| ack.encode(dst).map(|_| ()),
        ) {
            Ok(_) => {
                self.pending_ack = None;
                self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
                Ok(true)
            }
            Err(err @ PublishError::Link(SendError::TooLarge)) => {
                self.pending_ack = None;
                Err(err)
            }
            Err(err) => Err(err),
        }
    }

    /// Stages an atomic full snapshot onto `link` when dirty, `snap_topic` is open, and
    /// `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `snap_topic` is invalid, refused, or the snapshot exceeds `link`'s MTU.
    pub fn poll_snapshot<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        snap_topic: usize,
        field: u16,
        time_ns: u64,
    ) -> Result<bool, PublishError> {
        if !self.dirty_snapshot {
            return Ok(false);
        }
        match topics.state(snap_topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { .. }) => {}
        }
        if !link.is_free() {
            return Ok(false);
        }
        let len = self.snapshot_len();
        let specs = self.specs;
        let values = self.values;
        let rev = self.revision;
        match topics.publish_bytes_flagged_with(
            link,
            snap_topic,
            field,
            (time_ns, SampleFlags::NONE),
            len,
            |dst| {
                let mut w = ParamSetWriter::new_with_flags(dst, rev, PARAM_FLAG_SNAPSHOT).ok()?;
                let mut i = 0;
                while i < N {
                    w.push(specs[i].id, values[i]).ok()?;
                    i += 1;
                }
                (w.len() == len).then_some(())
            },
        ) {
            Ok(_) => {
                self.dirty_snapshot = false;
                self.stats.snapshots_sent = self.stats.snapshots_sent.wrapping_add(1);
                Ok(true)
            }
            Err(err @ PublishError::Link(SendError::TooLarge)) => {
                self.dirty_snapshot = false;
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}
