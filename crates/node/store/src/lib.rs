//! The record store.
//!
//! A record is a named piece of state. Every node keeps a full copy of the cluster's
//! **desired** records and they converge without a leader: each version of a record carries
//! a stamp from the writing node's hybrid logical clock, and for one record the version with
//! the greater stamp wins. That is a join over a total order, so the result is the same
//! whatever order versions arrive in and however often they are sent again.
//!
//! - **A local write** is stamped by this node's clock, which is always ahead of every stamp
//!   the node has seen.
//! - **A version from a peer** replaces the one here if its stamp is greater. On equal
//!   stamps, which only a restored backup or two node names with the same tag can produce, a
//!   delete beats a write and then the larger value wins: the rule only has to be the same
//!   everywhere.
//! - **A delete is a version too**: a tombstone, kept so that a node which missed it cannot
//!   bring the record back. Tombstones are collected after a retention time, and a delete
//!   older than that which has nothing to delete here is ignored.
//! - **A stamp too far ahead of this node's clock** is refused. One node with a wrong clock
//!   must not be able to write versions nobody can ever override.
//!
//! **Observed** records are different: what a node sees right now. Each node owns its own
//! slice and sends the whole of it; nothing is merged across nodes, and a slice goes when its
//! node does.
//!
//! The store is plain data with no lock and no I/O. Node logic owns it from one task, so
//! nothing is held across an `await`.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use orion_msg_records::{RecordClass, RecordEntry};
use orion_types::{HlcClockSkew, HlcTimestamp, HybridLogicalClock, NodeName, hlc_node_tag};
use orion_wire::Bytes;

/// How many changes wait to be taken before the store stops keeping them and says so.
pub const CHANGE_QUEUE: usize = 4096;

/// What the store is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreConfig {
    /// A stamp further ahead of this node's clock than this is refused.
    pub max_drift_ms: u64,
    /// How long a delete is remembered.
    pub tombstone_retention_ms: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            max_drift_ms: 300_000,
            tombstone_retention_ms: 7 * 24 * 60 * 60 * 1000,
        }
    }
}

/// One version of a record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    /// When it was written.
    pub stamp: HlcTimestamp,
    /// Whether it says the record is gone.
    pub deleted: bool,
    /// The typed record, encoded. The store keeps and merges it without reading it.
    pub value: Vec<u8>,
}

/// A record: which one, and its version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// The sort of record.
    pub class: RecordClass,
    /// Its name, unique within its class.
    pub key: String,
    /// Its version.
    pub version: Version,
}

impl Record {
    /// The record as it goes on the wire.
    #[must_use]
    pub fn entry(&self) -> RecordEntry<'_> {
        RecordEntry {
            class: self.class,
            key: &self.key,
            stamp: self.version.stamp,
            deleted: self.version.deleted,
            value: Bytes(&self.version.value),
        }
    }
}

/// What merging one version from a peer did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Merged {
    /// It replaced what was here.
    Applied,
    /// What is here is as new or newer. The two nodes agree on this record.
    Stale,
    /// Its stamp is too far ahead of this node's clock. It was refused.
    Skewed(HlcClockSkew),
    /// A delete older than the retention time, with nothing here to delete.
    Expired,
}

/// Whose record changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scope {
    /// A desired record.
    Desired,
    /// A record in this node's observed slice, or a peer's.
    Observed(NodeName),
}

/// One change, for whoever pushes changes to watchers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    /// Whose record.
    pub scope: Scope,
    /// The record as it now is. For an observed record that went, `deleted` is set.
    pub record: Record,
}

/// What the store has counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Versions written by this node.
    pub local_writes: u64,
    /// Versions from peers that replaced what was here.
    pub remote_applied: u64,
    /// Versions from peers that lost to what was here.
    pub remote_stale: u64,
    /// Versions refused for a stamp too far ahead.
    pub skewed: u64,
    /// Deletes ignored for being past the retention time.
    pub expired: u64,
    /// Tombstones collected.
    pub collected: u64,
}

/// Keys are encoded as `[class_code, key_utf8_bytes...]` so lexicographical order matches
/// `(u8, String)` while lookups borrow a stack `&[u8]` with zero heap allocation.
type Table = BTreeMap<Vec<u8>, Version>;

fn owned_key(code: u8, key: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + key.len());
    out.push(code);
    out.extend_from_slice(key.as_bytes());
    out
}

fn encode_key<'a>(code: u8, key: &str, buf: &'a mut [u8; 256]) -> Cow<'a, [u8]> {
    let len = 1 + key.len();
    if len <= buf.len() {
        buf[0] = code;
        buf[1..len].copy_from_slice(key.as_bytes());
        Cow::Borrowed(&buf[..len])
    } else {
        Cow::Owned(owned_key(code, key))
    }
}

fn split_key(raw: &[u8]) -> (u8, &str) {
    let Some((&code, rest)) = raw.split_first() else {
        return (0, "");
    };
    (code, std::str::from_utf8(rest).unwrap_or(""))
}

#[inline(never)]
fn table_get<'a>(table: &'a Table, code: u8, key: &str) -> Option<&'a Version> {
    let mut buf = [0u8; 256];
    let raw = encode_key(code, key, &mut buf);
    table.get(raw.as_ref())
}

#[inline(never)]
fn table_upsert(
    table: &mut Table,
    code: u8,
    key: &str,
    stamp: HlcTimestamp,
    deleted: bool,
    value: &[u8],
) {
    let mut buf = [0u8; 256];
    let raw = encode_key(code, key, &mut buf);
    if let Some(existing) = table.get_mut(raw.as_ref()) {
        existing.stamp = stamp;
        existing.deleted = deleted;
        existing.value.clear();
        if !deleted {
            existing.value.extend_from_slice(value);
        }
        return;
    }
    table.insert(
        raw.into_owned(),
        Version {
            stamp,
            deleted,
            value: if deleted { Vec::new() } else { value.to_vec() },
        },
    );
}

#[inline(never)]
fn table_remove(table: &mut Table, code: u8, key: &str) -> Option<Version> {
    let mut buf = [0u8; 256];
    let raw = encode_key(code, key, &mut buf);
    table.remove(raw.as_ref())
}

fn table_range<'a>(
    table: &'a Table,
    code: u8,
    prefix: &'a str,
) -> impl Iterator<Item = (&'a str, &'a Version)> + 'a {
    let mut buf = [0u8; 256];
    let start = encode_key(code, prefix, &mut buf);
    table
        .range::<[u8], _>((Bound::Included(start.as_ref()), Bound::Unbounded))
        .take_while(move |(k, _)| k.first() == Some(&code) && k[1..].starts_with(prefix.as_bytes()))
        .map(|(k, v)| (split_key(k).1, v))
}

fn record_of(raw: &[u8], version: &Version) -> Record {
    let (code, key) = split_key(raw);
    Record {
        class: RecordClass::from_code(code),
        key: key.to_owned(),
        version: version.clone(),
    }
}

fn entry_of<'a>(raw: &'a [u8], version: &'a Version) -> RecordEntry<'a> {
    let (code, key) = split_key(raw);
    RecordEntry {
        class: RecordClass::from_code(code),
        key,
        stamp: version.stamp,
        deleted: version.deleted,
        value: Bytes(&version.value),
    }
}

fn record_of_parts(code: u8, key: &str, version: &Version) -> Record {
    Record {
        class: RecordClass::from_code(code),
        key: key.to_owned(),
        version: version.clone(),
    }
}

fn entry_of_parts<'a>(code: u8, key: &'a str, version: &'a Version) -> RecordEntry<'a> {
    RecordEntry {
        class: RecordClass::from_code(code),
        key,
        stamp: version.stamp,
        deleted: version.deleted,
        value: Bytes(&version.value),
    }
}

/// Whether a candidate version replaces `current`: the greater stamp; on equal stamps a delete
/// beats a write, then the larger value.
fn wins_parts(stamp: HlcTimestamp, deleted: bool, value: &[u8], current: &Version) -> bool {
    (stamp, deleted, value) > (current.stamp, current.deleted, current.value.as_slice())
}

/// The record store of one node.
#[derive(Debug)]
pub struct Store {
    node: NodeName,
    config: StoreConfig,
    clock: HybridLogicalClock,
    desired: Table,
    newest: HlcTimestamp,
    fingerprint: AtomicU64,
    fingerprint_valid: AtomicBool,
    observed: BTreeMap<NodeName, Table>,
    changes: VecDeque<Change>,
    /// Changes were dropped because nobody took them. Whoever follows changes starts over.
    overflowed: bool,
    counters: Counters,
}

impl Store {
    /// An empty store for the node `node`.
    #[must_use]
    pub fn new(node: NodeName, config: StoreConfig) -> Self {
        Self {
            clock: HybridLogicalClock::new(hlc_node_tag(node.as_str()), config.max_drift_ms),
            node,
            config,
            desired: Table::new(),
            newest: HlcTimestamp::ZERO,
            fingerprint: AtomicU64::new(0),
            fingerprint_valid: AtomicBool::new(false),
            observed: BTreeMap::new(),
            changes: VecDeque::new(),
            overflowed: false,
            counters: Counters::default(),
        }
    }

    fn invalidate_fingerprint(&self) {
        self.fingerprint_valid.store(false, Ordering::Relaxed);
    }

    /// A store holding `records`, as kept from before a restart. The clock starts past every
    /// stamp among them, so writes made now order after everything already written, even if
    /// the board's clock was reset.
    #[must_use]
    pub fn restored(
        node: NodeName,
        config: StoreConfig,
        records: impl IntoIterator<Item = Record>,
    ) -> Self {
        let mut store = Self::new(node, config);
        for kept in records {
            store.clock.advance_to(kept.version.stamp);
            let code = kept.class.code();
            match table_get(&store.desired, code, &kept.key) {
                Some(current)
                    if !wins_parts(
                        kept.version.stamp,
                        kept.version.deleted,
                        &kept.version.value,
                        current,
                    ) => {}
                _ => {
                    store.newest = store.newest.max(kept.version.stamp);
                    store
                        .desired
                        .insert(owned_key(code, &kept.key), kept.version);
                }
            }
        }
        store
    }

    /// This node's name.
    #[must_use]
    pub const fn node(&self) -> &NodeName {
        &self.node
    }

    /// What has been counted.
    #[must_use]
    pub const fn counters(&self) -> Counters {
        self.counters
    }

    /// The newest stamp this node has issued or accepted.
    #[must_use]
    pub const fn now(&self) -> HlcTimestamp {
        self.clock.last()
    }

    #[inline(never)]
    fn changed_parts(
        &mut self,
        scope: Scope,
        code: u8,
        key: &str,
        stamp: HlcTimestamp,
        deleted: bool,
        value: &[u8],
    ) {
        if self.changes.len() >= CHANGE_QUEUE {
            self.changes.clear();
            self.overflowed = true;
            return;
        }
        if !self.overflowed {
            self.changes.push_back(Change {
                scope,
                record: Record {
                    class: RecordClass::from_code(code),
                    key: key.to_owned(),
                    version: Version {
                        stamp,
                        deleted,
                        value: if deleted { Vec::new() } else { value.to_vec() },
                    },
                },
            });
        }
    }

    /// Takes the changes made since the last call, oldest first. `None` if so many were made
    /// without being taken that they were dropped: whoever follows changes then reads the
    /// records again, with [`Store::since`].
    pub fn take_changes(&mut self) -> Option<Vec<Change>> {
        if std::mem::take(&mut self.overflowed) {
            self.changes.clear();
            return None;
        }
        Some(self.changes.drain(..).collect())
    }

    /// Writes a desired record, stamped by this node's clock at `wall_ms`. Returns its stamp.
    /// Whether this node wrote the version stamped `stamp`.
    #[must_use]
    pub const fn wrote(&self, stamp: &HlcTimestamp) -> bool {
        stamp.node == self.clock.node()
    }

    pub fn put(
        &mut self,
        class: RecordClass,
        key: &str,
        value: &[u8],
        wall_ms: u64,
    ) -> HlcTimestamp {
        self.write(class, key, false, value, wall_ms)
    }

    /// Deletes a desired record: writes a tombstone. `None` if there is no such record.
    pub fn delete(&mut self, class: RecordClass, key: &str, wall_ms: u64) -> Option<HlcTimestamp> {
        self.get(class, key)?;
        Some(self.write(class, key, true, &[], wall_ms))
    }

    fn write(
        &mut self,
        class: RecordClass,
        key: &str,
        deleted: bool,
        value: &[u8],
        wall_ms: u64,
    ) -> HlcTimestamp {
        let stamp = self.clock.now(wall_ms);
        let code = class.code();
        self.changed_parts(Scope::Desired, code, key, stamp, deleted, value);
        table_upsert(&mut self.desired, code, key, stamp, deleted, value);
        self.newest = self.newest.max(stamp);
        self.invalidate_fingerprint();
        self.counters.local_writes += 1;
        stamp
    }

    /// Merges one version of a desired record from a peer, received at `wall_ms`.
    pub fn merge(&mut self, entry: &RecordEntry<'_>, wall_ms: u64) -> Merged {
        if let Err(skew) = self.clock.check(entry.stamp, wall_ms) {
            self.counters.skewed += 1;
            return Merged::Skewed(skew);
        }
        let code = entry.class.code();
        let value: &[u8] = if entry.deleted { &[] } else { entry.value.0 };
        match table_get(&self.desired, code, entry.key) {
            Some(current) if !wins_parts(entry.stamp, entry.deleted, value, current) => {
                self.counters.remote_stale += 1;
                return Merged::Stale;
            }
            // A delete of something this node never had or has already forgotten, from so long
            // ago that its tombstone would be collected at once: nothing to do, and keeping it
            // would let old deletes circulate for ever.
            None if entry.deleted && self.expired(entry.stamp, wall_ms) => {
                self.counters.expired += 1;
                return Merged::Expired;
            }
            _ => {}
        }
        // Whatever this node writes next orders after everything it has accepted.
        self.clock.advance_to(entry.stamp);
        self.changed_parts(
            Scope::Desired,
            code,
            entry.key,
            entry.stamp,
            entry.deleted,
            value,
        );
        table_upsert(
            &mut self.desired,
            code,
            entry.key,
            entry.stamp,
            entry.deleted,
            value,
        );
        self.newest = self.newest.max(entry.stamp);
        self.invalidate_fingerprint();
        self.counters.remote_applied += 1;
        Merged::Applied
    }

    const fn expired(&self, stamp: HlcTimestamp, wall_ms: u64) -> bool {
        stamp.physical_ms < wall_ms.saturating_sub(self.config.tombstone_retention_ms)
    }

    /// Forgets deletes older than the retention time. Returns how many. This is not a write:
    /// nothing is stamped and nobody is told.
    pub fn collect_tombstones(&mut self, wall_ms: u64) -> usize {
        let before = self.desired.len();
        let cutoff = wall_ms.saturating_sub(self.config.tombstone_retention_ms);
        self.desired
            .retain(|_, version| !version.deleted || version.stamp.physical_ms >= cutoff);
        let collected = before - self.desired.len();
        if collected > 0 {
            self.newest = self
                .desired
                .values()
                .map(|version| version.stamp)
                .max()
                .unwrap_or(HlcTimestamp::ZERO);
            self.invalidate_fingerprint();
        }
        self.counters.collected += collected as u64;
        collected
    }

    /// A desired record, if it exists and is not deleted.
    #[must_use]
    pub fn get(&self, class: RecordClass, key: &str) -> Option<&Version> {
        table_get(&self.desired, class.code(), key).filter(|version| !version.deleted)
    }

    /// The newest version of a desired record, a delete included.
    #[must_use]
    pub fn version(&self, class: RecordClass, key: &str) -> Option<&Version> {
        table_get(&self.desired, class.code(), key)
    }

    /// The desired records of `class` whose keys start with `prefix`, by key. Deleted ones
    /// are left out.
    pub fn list<'a>(
        &'a self,
        class: RecordClass,
        prefix: &'a str,
    ) -> impl Iterator<Item = Record> + 'a {
        let code = class.code();
        table_range(&self.desired, code, prefix)
            .filter(|(_, version)| !version.deleted)
            .map(move |(key, version)| record_of_parts(code, key, version))
    }

    /// Zero-clone borrowed view of desired records of `class` under `prefix`, deleted left out.
    pub fn list_entries<'a>(
        &'a self,
        class: RecordClass,
        prefix: &'a str,
    ) -> impl Iterator<Item = RecordEntry<'a>> + 'a {
        let code = class.code();
        table_range(&self.desired, code, prefix)
            .filter(|(_, version)| !version.deleted)
            .map(move |(key, version)| entry_of_parts(code, key, version))
    }

    /// Every version of a desired record of `class` under `prefix` that is newer than
    /// `after`, deletes included, oldest first. This is what a watcher that fell behind, or
    /// a peer that is behind, is sent.
    #[must_use]
    pub fn since(&self, class: RecordClass, prefix: &str, after: HlcTimestamp) -> Vec<Record> {
        let code = class.code();
        let mut newer: Vec<Record> = table_range(&self.desired, code, prefix)
            .filter(|(_, version)| version.stamp > after)
            .map(|(key, version)| record_of_parts(code, key, version))
            .collect();
        newer.sort_by_key(|record| record.version.stamp);
        newer
    }

    /// Every desired version there is, deletes included, in key order: the whole state, for
    /// keeping across a restart or sending to a peer that has nothing.
    pub fn all(&self) -> impl Iterator<Item = Record> + '_ {
        self.desired
            .iter()
            .map(|(raw, version)| record_of(raw, version))
    }

    /// Zero-clone borrowed view of every desired version, deletes included, in key order.
    pub fn iter_entries(&self) -> impl Iterator<Item = RecordEntry<'_>> {
        self.desired
            .iter()
            .map(|(raw, version)| entry_of(raw, version))
    }

    /// Zero-clone borrowed view of desired versions newer than `after`, deletes included.
    pub fn entries_after(&self, after: HlcTimestamp) -> impl Iterator<Item = RecordEntry<'_>> {
        self.desired
            .iter()
            .filter(move |(_, version)| version.stamp > after)
            .map(|(raw, version)| entry_of(raw, version))
    }

    /// The newest stamp among the desired records.
    #[must_use]
    pub const fn newest(&self) -> HlcTimestamp {
        self.newest
    }

    /// A digest of the whole desired state: which records, at which stamps, deleted or not.
    /// Two nodes with the same digest have nothing to send each other.
    #[must_use]
    #[inline(never)]
    pub fn fingerprint(&self) -> u64 {
        if self.fingerprint_valid.load(Ordering::Relaxed) {
            return self.fingerprint.load(Ordering::Relaxed);
        }
        // FNV-1a over every record's identity and stamp, in key order.
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        let mut feed = |bytes: &[u8]| {
            for byte in bytes {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
        };
        for (raw, version) in &self.desired {
            let Some((&code, key)) = raw.split_first() else {
                continue;
            };
            feed(&[code]);
            feed(&(key.len() as u32).to_le_bytes());
            feed(key);
            feed(&version.stamp.physical_ms.to_le_bytes());
            feed(&version.stamp.logical.to_le_bytes());
            feed(&version.stamp.node.to_le_bytes());
            feed(&[u8::from(version.deleted)]);
        }
        self.fingerprint.store(hash, Ordering::Relaxed);
        self.fingerprint_valid.store(true, Ordering::Relaxed);
        hash
    }

    /// How many desired versions are kept, deletes included.
    #[must_use]
    pub fn len(&self) -> usize {
        self.desired.len()
    }

    /// Whether nothing is kept.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.desired.is_empty()
    }

    /// Says this node sees `key` now, with `value`. Returns its stamp.
    pub fn observe(
        &mut self,
        class: RecordClass,
        key: &str,
        value: &[u8],
        wall_ms: u64,
    ) -> HlcTimestamp {
        let stamp = self.clock.now(wall_ms);
        let code = class.code();
        self.changed_parts(
            Scope::Observed(self.node.clone()),
            code,
            key,
            stamp,
            false,
            value,
        );
        table_upsert(
            self.observed.entry(self.node.clone()).or_default(),
            code,
            key,
            stamp,
            false,
            value,
        );
        stamp
    }

    /// Says this node no longer sees `key`. Whether it did.
    pub fn unobserve(&mut self, class: RecordClass, key: &str, wall_ms: u64) -> bool {
        let code = class.code();
        let Some(slice) = self.observed.get_mut(&self.node) else {
            return false;
        };
        if table_remove(slice, code, key).is_none() {
            return false;
        }
        let stamp = self.clock.now(wall_ms);
        self.changed_parts(
            Scope::Observed(self.node.clone()),
            code,
            key,
            stamp,
            true,
            &[],
        );
        true
    }

    /// Replaces a peer's whole observed slice with what it just sent. A slice is its node's
    /// alone: nothing is merged, and what the peer no longer sees is gone.
    pub fn observed_from(&mut self, node: &NodeName, entries: &[RecordEntry<'_>]) {
        if *node == self.node {
            // This node's own slice is this node's to say.
            return;
        }
        let mut now = Table::new();
        for entry in entries.iter().filter(|entry| !entry.deleted) {
            table_upsert(
                &mut now,
                entry.class.code(),
                entry.key,
                entry.stamp,
                false,
                entry.value.0,
            );
        }
        let before = self.observed.remove(node).unwrap_or_default();
        for (raw, version) in &before {
            if !now.contains_key(raw) {
                let (code, key) = split_key(raw);
                self.changed_parts(
                    Scope::Observed(node.clone()),
                    code,
                    key,
                    version.stamp,
                    true,
                    &[],
                );
            }
        }
        for (raw, version) in &now {
            if before.get(raw) != Some(version) {
                let (code, key) = split_key(raw);
                self.changed_parts(
                    Scope::Observed(node.clone()),
                    code,
                    key,
                    version.stamp,
                    version.deleted,
                    &version.value,
                );
            }
        }
        if !now.is_empty() {
            self.observed.insert(node.clone(), now);
        }
    }

    /// Forgets everything a node observed: it is gone.
    pub fn drop_observed(&mut self, node: &NodeName) {
        self.observed_from(node, &[]);
    }

    /// Everything `node` observes, by class and key: its whole slice.
    pub fn observed_slice(&self, node: &NodeName) -> impl Iterator<Item = Record> + '_ {
        self.observed
            .get(node)
            .into_iter()
            .flat_map(Table::iter)
            .map(|(raw, version)| record_of(raw, version))
    }

    /// Zero-clone borrowed view of everything `node` observes, by class and key.
    pub fn observed_slice_entries(&self, node: &NodeName) -> impl Iterator<Item = RecordEntry<'_>> {
        self.observed
            .get(node)
            .into_iter()
            .flat_map(Table::iter)
            .map(|(raw, version)| entry_of(raw, version))
    }

    /// What `node` observes of `class` under `prefix`, by key.
    pub fn observed<'a>(
        &'a self,
        node: &NodeName,
        class: RecordClass,
        prefix: &'a str,
    ) -> impl Iterator<Item = Record> + 'a {
        let code = class.code();
        self.observed
            .get(node)
            .into_iter()
            .flat_map(move |slice| table_range(slice, code, prefix))
            .map(move |(key, version)| record_of_parts(code, key, version))
    }

    /// What every node observes of `class` under `prefix`: each record with the node that
    /// sees it.
    pub fn observed_everywhere<'a>(
        &'a self,
        class: RecordClass,
        prefix: &'a str,
    ) -> impl Iterator<Item = (&'a NodeName, Record)> + 'a {
        self.observed.keys().flat_map(move |node| {
            self.observed(node, class, prefix)
                .map(move |record| (node, record))
        })
    }
}
