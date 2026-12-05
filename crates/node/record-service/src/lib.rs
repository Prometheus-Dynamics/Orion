//! Records, answered: writes, reads and watches against the store.
//!
//! Node logic answers records with this, and so does anything else that keeps records for
//! the sessions of a comm core: the local server of a desktop app, for the devices on its
//! ports. It sees a request as an [`Asked`] and answers through an [`Out`], and knows nothing
//! of how either travels.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use orion_msg_records::{Changed, Get, Put, RecordClass, RecordEntry, Watch};
use orion_store::{Change, Record, Scope, Store};
use orion_types::{Error, HlcTimestamp};
use orion_wire::{Bytes, List, kind};

use orion_reply::{Asked, Out};
use orion_resources::{Caller, Resources, Taken};

/// About how many bytes of records go in one message. A record larger than this goes alone.
const PAGE_BYTES: usize = 24 * 1024;

/// How long a provider has to write its resources again after node logic connects, before
/// the ones nobody wrote are marked lost.
pub const RECLAIM_MS: u64 = 2_000;

#[derive(Debug)]
struct Watcher {
    session: u32,
    seq: u16,
    class: RecordClass,
    prefix: String,
}

/// The record service: the store, and who is watching it.
#[derive(Debug)]
pub struct Records {
    store: Store,
    resources: Resources,
    watchers: Vec<Watcher>,
    dirty: bool,
    /// When the resources nobody has written again since node logic connected are lost.
    reclaim_at: Option<u64>,
    /// What changed since peer sync last looked. `None`: more than was kept track of.
    for_sync: Option<Vec<Change>>,
    /// A record placement reads changed: a node, a workload, a resource, anyone's.
    placement_due: bool,
    /// What the last refusal says besides its code.
    detail: Option<String>,
    /// How many changes to the records were taken in: one for each record changed, and one
    /// when more changed at once than was kept track of.
    revision: u64,
}

/// Sends `entries` to `session` as answers to `seq`, in as many messages as it takes. With
/// none, one empty message when `always` is set: a read is always answered.
///
/// A record that does not fit a message is an error, and nothing after it is sent.
#[inline(never)]
fn send_entries(
    out: &mut dyn Out,
    session: u32,
    seq: u16,
    entries: &[RecordEntry<'_>],
    always: bool,
) -> Result<(), Error> {
    if entries.is_empty() {
        if always {
            out.send(
                session,
                &Changed {
                    request_seq: seq,
                    records: List::new(&[]),
                    more: false,
                },
            )?;
        }
        return Ok(());
    }
    let mut start = 0;
    let mut bytes = 0;
    for (index, entry) in entries.iter().enumerate() {
        bytes += entry.key.len() + entry.value.0.len() + 24;
        let last = index + 1 == entries.len();
        if bytes >= PAGE_BYTES || last {
            out.send(
                session,
                &Changed {
                    request_seq: seq,
                    records: List::new(&entries[start..=index]),
                    more: !last,
                },
            )?;
            start = index + 1;
            bytes = 0;
        }
    }
    Ok(())
}

fn send_records(
    out: &mut dyn Out,
    session: u32,
    seq: u16,
    records: &[Record],
    always: bool,
) -> Result<(), Error> {
    let entries: Vec<RecordEntry<'_>> = records.iter().map(Record::entry).collect();
    send_entries(out, session, seq, &entries, always)
}

impl Records {
    /// The service over `store`.
    #[must_use]
    pub fn new(store: Store) -> Self {
        Self {
            resources: Resources::new(store.node().clone()),
            store,
            watchers: Vec::new(),
            dirty: false,
            reclaim_at: None,
            for_sync: Some(Vec::new()),
            placement_due: false,
            detail: None,
            revision: 0,
        }
    }

    /// How many changes to the records were taken in since node logic started.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Whether a record placement reads changed since the last call.
    pub fn take_placement_due(&mut self) -> bool {
        std::mem::take(&mut self.placement_due)
    }

    /// What changed in the store since the last call, for peer sync. `None`: more than was
    /// kept track of, and every peer is to be told where this node is.
    pub fn take_for_sync(&mut self) -> Option<Vec<Change>> {
        self.for_sync.replace(Vec::new())
    }

    /// The kinds answered here.
    pub const KINDS: &'static [u8] = &[kind::PUT, kind::GET, kind::WATCH];

    /// The store.
    #[must_use]
    pub const fn store(&self) -> &Store {
        &self.store
    }

    /// Who provides which of this node's resources now.
    pub const fn resources(&self) -> &Resources {
        &self.resources
    }

    /// Who provides which of this node's resources, and who holds their leases, to change.
    pub const fn resources_mut(&mut self) -> &mut Resources {
        &mut self.resources
    }

    /// What the last refusal says besides its code, once.
    pub const fn take_detail(&mut self) -> Option<String> {
        self.detail.take()
    }

    /// The store, to write to. Call [`Records::publish`] afterwards.
    pub const fn store_mut(&mut self) -> &mut Store {
        &mut self.store
    }

    /// Whether the store changed since the last call: it is to be saved.
    /// The wall clock was stepped by `by_ms`: the leases this node wrote move with it.
    pub fn clock_stepped(&mut self, by_ms: i64, wall_ms: u64) {
        let moved = orion_resources::shift_leases(&mut self.store, by_ms, wall_ms);
        tracing::info!("the clock was stepped by {by_ms} ms: {moved} leases end as much later");
        self.dirty |= moved != 0;
    }

    pub const fn take_dirty(&mut self) -> bool {
        std::mem::replace(&mut self.dirty, false)
    }

    /// How many watches there are.
    #[must_use]
    pub const fn watching(&self) -> usize {
        self.watchers.len()
    }

    /// Forgets every watch and who provides what: the comm core they came through is gone,
    /// or node logic was away. A provider that is still there writes its resources again
    /// (the comm core tells it to); the ones nobody has written by `now_ms` and
    /// [`RECLAIM_MS`] are lost.
    pub fn forget_sessions(&mut self, now_ms: u64, wall_ms: u64) {
        self.watchers.clear();
        self.resources.forget_sessions();
        // What the records say of this node's resources is not true until their providers
        // say it again. Watchers, and peers, see the record restoring and then what it is.
        if self.resources.restoring(&mut self.store, wall_ms) != 0 {
            self.dirty = true;
        }
        self.reclaim_at = Some(now_ms + RECLAIM_MS);
    }

    /// When the resources nobody wrote again are to be marked lost, if that is still to come.
    #[must_use]
    pub const fn reclaim_at(&self) -> Option<u64> {
        self.reclaim_at
    }

    /// Marks lost, once the time has come, the resources of this node nobody wrote again.
    pub fn reclaim(&mut self, now_ms: u64, wall_ms: u64, out: &mut dyn Out) {
        if self.reclaim_at.is_none_or(|at| now_ms < at) {
            return;
        }
        self.reclaim_at = None;
        if self.resources.lose_unprovided(&mut self.store, wall_ms) != 0 {
            self.publish(out);
        }
    }

    /// A session is gone: its watches end, and what it provided is lost.
    pub fn gone(&mut self, session: u32, wall_ms: u64, out: &mut dyn Out) {
        self.watchers.retain(|watcher| watcher.session != session);
        if self.resources.gone(&mut self.store, session, wall_ms) != 0 {
            self.publish(out);
        }
    }

    /// Answers one request.
    ///
    /// # Errors
    ///
    /// [`Error`] for the caller, as a refusal.
    /// `clock` is the wall clock and node logic's own, and `in_flight` says whether a session
    /// has a run of one of the given actions under way: a lease is not taken from it then.
    pub fn request(
        &mut self,
        asked: &Asked<'_>,
        clock: (u64, u64),
        in_flight: &dyn Fn(u32, &[String]) -> bool,
        out: &mut dyn Out,
    ) -> Result<(), Error> {
        let (session, seq) = (asked.session, asked.seq);
        let wall_ms = clock.0;
        match asked.kind {
            kind::PUT => {
                let put: Put<'_> = asked.body()?;
                // All of a write or none of it: every entry is looked at before any is made.
                let mut taken: Vec<Taken> = Vec::new();
                let principal = asked.principal();
                let caller = Caller {
                    session,
                    principal: &principal,
                    root: asked.class == orion_check::PrincipalClass::Root as u8,
                };
                // With security on, a lease is its writer's: each entry as it is to be stored.
                let mut written: Vec<Option<Vec<u8>>> = Vec::new();
                for entry in put.records.iter() {
                    written.push(self.resources.as_written(&caller, &entry?)?);
                }
                for (entry, value) in put.records.iter().zip(&written) {
                    let mut entry = entry?;
                    if let Some(value) = value {
                        entry.value = Bytes(value);
                    }
                    if entry.class == RecordClass::Workload {
                        // What should run is said with `WorkloadPut`, which also starts it.
                        return Err(Error::Denied);
                    }
                    // A stamp on an entry is what the write was based on: made only if the
                    // record still has it. None of the write is made otherwise.
                    let now = self.store.version(entry.class, entry.key);
                    let now = now.map_or(HlcTimestamp::ZERO, |version| version.stamp);
                    if entry.stamp != HlcTimestamp::ZERO && entry.stamp != now {
                        self.detail = Some(format!(
                            "{} was written at {} ms: this write was based on {} ms",
                            entry.key, now.physical_ms, entry.stamp.physical_ms
                        ));
                        return Err(Error::Stale);
                    }
                    match self
                        .resources
                        .check(&self.store, &caller, &entry, clock, in_flight)
                    {
                        Ok(took) => taken.extend(took),
                        Err(refused) => {
                            self.detail = refused.words;
                            return Err(refused.error);
                        }
                    }
                }
                let mut stored = Vec::new();
                for (entry, value) in put.records.iter().zip(&written) {
                    let mut entry = entry?;
                    if let Some(value) = value {
                        entry.value = Bytes(value);
                    }
                    if entry.deleted {
                        if self.store.delete(entry.class, entry.key, wall_ms).is_none() {
                            continue;
                        }
                    } else {
                        self.store
                            .put(entry.class, entry.key, entry.value.0, wall_ms);
                    }
                    self.resources
                        .wrote(&mut self.store, session, &entry, wall_ms);
                    // As stored: with the stamp the store gave it.
                    if let Some(version) = self.store.version(entry.class, entry.key) {
                        stored.push(Record {
                            class: entry.class,
                            key: entry.key.to_owned(),
                            version: version.clone(),
                        });
                    }
                }
                for took in taken {
                    tracing::warn!(
                        "the lease of {} was taken from session {}, quiet past the time, by {}",
                        took.resource,
                        took.from,
                        took.by
                    );
                    self.resources.taken(took, session);
                }
                let answered = send_records(out, session, seq, &stored, true);
                self.publish(out);
                answered
            }
            kind::GET => {
                let get: Get<'_> = asked.body()?;
                let found: Vec<RecordEntry<'_>> =
                    self.store.list_entries(get.class, get.prefix).collect();
                send_entries(out, session, seq, &found, true)
            }
            kind::WATCH => {
                let watch: Watch<'_> = asked.body()?;
                self.watchers.retain(|watcher| {
                    !(watcher.session == session
                        && watcher.class == watch.class
                        && watcher.prefix == watch.prefix)
                });
                self.watchers.push(Watcher {
                    session,
                    seq,
                    class: watch.class,
                    prefix: watch.prefix.to_owned(),
                });
                let newer = self.store.since(watch.class, watch.prefix, watch.after);
                send_records(out, session, seq, &newer, false)
            }
            _ => Err(Error::Unsupported),
        }
    }

    /// Tells the watchers what changed in the store since the last call, and marks the store
    /// to be saved.
    pub fn publish(&mut self, out: &mut dyn Out) {
        let taken = self.store.take_changes();
        self.placement_due |= taken.as_ref().is_none_or(|changes| {
            changes.iter().any(|change| {
                matches!(
                    change.record.class,
                    RecordClass::Node | RecordClass::Workload | RecordClass::Resource
                )
            })
        });
        let Some(changes) = taken else {
            self.for_sync = None;
            // More changed than was kept track of: every watcher is sent what it watches,
            // whole. A version it already has is the same record again.
            self.dirty = true;
            self.revision += 1;
            for watcher in &self.watchers {
                let all = self
                    .store
                    .since(watcher.class, &watcher.prefix, HlcTimestamp::ZERO);
                let _ = send_records(out, watcher.session, watcher.seq, &all, false);
            }
            return;
        };
        if changes.is_empty() {
            return;
        }
        self.dirty = true;
        self.revision += changes.len() as u64;
        // Move `changes` into `self.for_sync` when keeping history for peer sync so neither
        // `for_sync` nor watcher fan-out clones any `Record`.
        let mut owned = None;
        let slice: &[Change] = if let Some(kept) = &mut self.for_sync {
            let start = kept.len();
            kept.extend(changes);
            &kept[start..]
        } else {
            owned.insert(changes).as_slice()
        };
        if self.watchers.is_empty() {
            return;
        }
        let mut theirs: Vec<RecordEntry<'_>> = Vec::new();
        for watcher in &self.watchers {
            theirs.clear();
            for change in slice {
                if change.scope == Scope::Desired
                    && change.record.class == watcher.class
                    && change.record.key.starts_with(&watcher.prefix)
                {
                    theirs.push(change.record.entry());
                }
            }
            let _ = send_entries(out, watcher.session, watcher.seq, &theirs, false);
        }
    }
}
