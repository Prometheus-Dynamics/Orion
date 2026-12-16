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
                // Avoid formatting `asked.principal()` (heap allocation) unless an entry is a
                // Resource or Lease that `Resources` inspects.
                let needs_principal = put.records.iter().any(|entry| {
                    matches!(
                        entry,
                        Ok(RecordEntry {
                            class: RecordClass::Resource | RecordClass::Lease,
                            ..
                        })
                    )
                });
                let principal_owned = needs_principal.then(|| asked.principal());
                let caller = Caller {
                    session,
                    principal: principal_owned.as_deref().unwrap_or(""),
                    root: asked.class == orion_check::PrincipalClass::Root as u8,
                };
                // Sparse overrides for rewritten leases (zero allocation in the common case).
                let mut written: Vec<(usize, Vec<u8>)> = Vec::new();
                for (index, entry) in put.records.iter().enumerate() {
                    let mut entry = entry?;
                    if let Some(rewritten) = self.resources.as_written(&caller, &entry)? {
                        written.push((index, rewritten));
                        if let Some((_, bytes)) = written.last() {
                            entry.value = Bytes(bytes);
                        }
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
                let single = put.records.len() == 1;
                let mut stored = Vec::new();
                let mut single_written: Option<(RecordClass, &str)> = None;
                let mut w_cursor = 0;
                for (index, entry) in put.records.iter().enumerate() {
                    let mut entry = entry?;
                    if let Some((wi, bytes)) = written.get(w_cursor)
                        && *wi == index
                    {
                        entry.value = Bytes(bytes);
                        w_cursor += 1;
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
                    if single {
                        single_written = Some((entry.class, entry.key));
                    } else if let Some(version) = self.store.version(entry.class, entry.key) {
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
                let answered = if single {
                    if let Some((class, key)) = single_written
                        && let Some(version) = self.store.version(class, key)
                    {
                        let one = [RecordEntry {
                            class,
                            key,
                            stamp: version.stamp,
                            deleted: version.deleted,
                            value: Bytes(&version.value),
                        }];
                        send_entries(out, session, seq, &one, true)
                    } else {
                        send_entries(out, session, seq, &[], true)
                    }
                } else {
                    send_records(out, session, seq, &stored, true)
                };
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

#[cfg(test)]
mod bench_tests {
    use super::*;
    use orion_store::StoreConfig;
    use orion_wire::body::encode_fields;
    use std::hint::black_box;
    use std::time::Instant;

    struct SinkOut {
        scratch: Vec<u8>,
    }

    impl Out for SinkOut {
        fn frame(&mut self, _session: u32, _kind: u8, payload: &[u8], _may_drop: bool) {
            black_box(payload.len());
        }

        fn scratch(&mut self) -> &mut Vec<u8> {
            &mut self.scratch
        }
    }

    #[test]
    #[ignore = "latency benchmark"]
    fn bench_record_put_get() {
        let store = Store::new("board".parse().expect("node"), StoreConfig::default());
        let mut records = Records::new(store);
        let mut out = SinkOut {
            scratch: vec![0_u8; 32 * 1024],
        };
        let mut enc = vec![0_u8; 1024];
        let val = [0x33_u8; 128];
        for i in 0..64_u32 {
            let key = format!("cfg.item.{i:02}");
            records.store_mut().put(RecordClass::Node, &key, &val, 1000);
        }
        records.publish(&mut out);
        let _ = records.take_for_sync();

        let entry = [RecordEntry {
            class: RecordClass::Node,
            key: "cfg.item.63",
            stamp: HlcTimestamp::ZERO,
            deleted: false,
            value: Bytes(&val),
        }];
        let put = Put {
            records: List::new(&entry),
        };
        let put_len = encode_fields(&put, &mut enc).expect("encode");
        let put_payload = enc[..put_len].to_vec();

        let iters = 50_000_usize;
        for step in 0..500_u64 {
            let asked = Asked {
                session: 1,
                seq: 1,
                kind: kind::PUT,
                class: 2,
                uid: 1000,
                caller: "",
                payload: &put_payload,
            };
            records
                .request(&asked, (2000 + step, 100 + step), &|_, _| false, &mut out)
                .expect("put");
            let _ = records.take_for_sync();
        }
        let mut lats = Vec::with_capacity(iters);
        let t0 = Instant::now();
        for step in 0..iters as u64 {
            let f0 = Instant::now();
            let asked = Asked {
                session: 1,
                seq: 1,
                kind: kind::PUT,
                class: 2,
                uid: 1000,
                caller: "",
                payload: &put_payload,
            };
            records
                .request(&asked, (5000 + step, 500 + step), &|_, _| false, &mut out)
                .expect("put");
            let _ = records.take_for_sync();
            lats.push(f0.elapsed().as_nanos() as u64);
        }
        let elapsed = t0.elapsed();
        lats.sort_unstable();
        let at = |p: usize| lats[(lats.len() * p / 100).min(lats.len() - 1)] as f64 / 1000.0;
        let avg =
            lats.iter().map(|&n| u128::from(n)).sum::<u128>() as f64 / lats.len() as f64 / 1000.0;
        println!(
            "record_put_single        | {:8.0} op/s  | AVG {:7.2} us | P50 {:7.2} us | P90 {:7.2} us | P99 {:7.2} us | MAX {:7.2} us",
            iters as f64 / elapsed.as_secs_f64(),
            avg,
            at(50),
            at(90),
            at(99),
            at(100),
        );
    }
}
