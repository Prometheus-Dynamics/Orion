//! The mapping at work, whichever end of NT4 the gateway is: reading mapped fields for NT4
//! and publishing what comes back. The server form and the client form differ only in how
//! a value is set on the NT4 side, which is [`Far`].

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use orion_broker::{LocalPublisher, TopicId, Topics};
use orion_msg_topics::{Declare, FieldType};
use orion_server::Sessions;
use orion_types::TopicName;
use orion_wire::Decode;
use shm_ring::{FieldId, Mem, ReadMap, Reader, SampleTime};
use tracing::warn;

use crate::convert;
use crate::mapping::{Entry, field_type};
use crate::names::Names;

/// The NT4 side: a server's table, or a client's publications on a remote server.
pub trait Far {
    /// Sets the NT4 topic of `entry`, which is number `at` of the fields that go to NT4.
    /// `first` if the topic is not announced: it has no value yet, or was withdrawn.
    /// `at_ns` is the time the value's sample belongs to, on this board's sample clock.
    /// Whether the value was taken.
    fn set(
        &mut self,
        at: usize,
        entry: &Entry,
        value: orion_nt4::Value,
        at_ns: u64,
        first: bool,
    ) -> bool;

    /// As [`Far::set`] for a field marked `*`: the value is to reach NT4, stamped `at_ns`,
    /// even when another is set before it goes. An NT4 side that cannot keep it sets it as
    /// the newest.
    fn set_kept(
        &mut self,
        at: usize,
        entry: &Entry,
        value: orion_nt4::Value,
        at_ns: u64,
        first: bool,
    ) -> bool {
        self.set(at, entry, value, at_ns, first)
    }

    /// Withdraws the NT4 topic of `entry`: its value expired.
    fn withdraw(&mut self, at: usize, entry: &Entry);
}

/// What the gateway has done.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Values set in NT4 from topics here.
    pub sent: u64,
    /// Values from NT4 clients published here.
    pub taken: u64,
    /// NT4 topics withdrawn because their value expired.
    pub expired: u64,
    /// Values dropped because the types did not go together or the value did not fit.
    pub refused: u64,
    /// Samples of fields marked `*` not sent because the field went over
    /// [`crate::EVERY_MAX_HZ`]: the newest of each period still was.
    pub skipped: u64,
    /// Samples of fields marked `*` overwritten in their ring before the gateway read them.
    pub missed: u64,
}

/// One field that goes to NT4.
struct Out {
    entry: Entry,
    /// Pre-resolved NT4 binary type id for `entry.nt_type`, avoiding per-sample string matching.
    nt_type_id: Option<u8>,
    /// The topic, once it has been seen, and its epoch then.
    topic: Option<(TopicId, u64)>,
    reader: Option<Reader>,
    /// The field's place and type in the declaration the reader is for.
    field: Option<(FieldId, FieldType)>,
    /// How long a value stands. Zero for ever.
    expiry: Duration,
    /// How many samples the field had when it was last read. `u64::MAX` before the first.
    seen: u64,
    seen_at: Instant,
    /// Whether the NT4 topic is announced.
    live: bool,
    /// Whether a refusal has been said.
    said: bool,
    /// For a field marked `*`, what bounds it; boxed so a field sending only its newest
    /// carries one pointer for it.
    every: Option<Box<Every>>,
}

/// A field marked `*`: its own reader of the ring's history, and how many more samples it may
/// send now, at [`crate::EVERY_MAX_HZ`] a second up to [`EVERY_BURST`], and when that was
/// counted.
struct Every {
    reader: Option<Reader<History>>,
    budget: f64,
    at: Instant,
}

/// A ring's memory, read for a field's history. The same mapping as a [`ReadMap`] under a type
/// of its own, so that reading history is code of its own: a field that sends only its newest
/// reads it as it always did, with nothing of this in its path.
#[derive(Debug)]
struct History(ReadMap);

impl Mem for History {
    #[inline]
    fn words(&self) -> usize {
        self.0.words()
    }

    #[inline]
    fn load(&self, index: usize, order: std::sync::atomic::Ordering) -> u64 {
        self.0.load(index, order)
    }

    #[inline]
    fn load_bytes(&self, start: usize, dst: &mut [u8]) {
        self.0.load_bytes(start, dst);
    }
}

/// The most samples of a field marked `*` sent at once after a pause: a tenth of a second's.
const EVERY_BURST: f64 = crate::EVERY_MAX_HZ as f64 / 10.0;

impl Out {
    fn new(entry: Entry) -> Self {
        let nt_type_id = orion_nt4::type_id_for_name(&entry.nt_type);
        let entry_every = entry.every;
        Self {
            entry,
            nt_type_id,
            topic: None,
            reader: None,
            field: None,
            expiry: Duration::ZERO,
            seen: u64::MAX,
            seen_at: Instant::now(),
            live: false,
            said: false,
            every: entry_every.then(|| {
                Box::new(Every {
                    reader: None,
                    budget: EVERY_BURST,
                    at: Instant::now(),
                })
            }),
        }
    }

    /// Finds the topic and, if it is not the one last read, starts reading it.
    fn forget_reader(&mut self) {
        self.reader = None;
        if let Some(every) = self.every.as_deref_mut() {
            every.reader = None;
        }
    }

    fn attach(&mut self, topics: &Topics) {
        if let Some((id, epoch)) = self.topic
            && let Some(topic) = topics.get(id)
            && topic.epoch == epoch
            && topic.node.is_none()
        {
            return;
        }
        let known = self
            .topic
            .and_then(|(id, _)| topics.get(id))
            .filter(|topic| topic.node.is_none() && topic.name == self.entry.topic);
        let topic = match known {
            Some(topic) => topic,
            None => match topics.find(&self.entry.topic).and_then(|id| topics.get(id)) {
                Some(topic) => topic,
                None => {
                    (self.topic, self.field) = (None, None);
                    self.forget_reader();
                    return;
                }
            },
        };
        self.topic = Some((topic.id, topic.epoch));
        self.field = None;
        self.forget_reader();
        let (Some(ring), Ok(declared)) = (&topic.ring, Declare::decode(&topic.declare)) else {
            return;
        };
        let found = declared
            .fields
            .iter()
            .map_while(Result::ok)
            .enumerate()
            .find(|(_, field)| field.name == self.entry.field);
        let Some((at, field)) = found else {
            let what = format!("has no field {}", self.entry.field);
            self.say(&what);
            return;
        };
        self.field = Some((FieldId(at as u16), field.ty));
        self.expiry = Duration::from_millis(u64::from(declared.expiry_ms));
        let fd = ring.read_fd().ok();
        match self.every.as_deref_mut() {
            Some(every) => {
                every.reader = fd
                    .and_then(|fd| ReadMap::new(fd).ok())
                    .and_then(|map| Reader::over(History(map)).ok());
            }
            None => self.reader = fd.and_then(|fd| Reader::attach(fd).ok()),
        }
        // Another ring counts its samples from nothing again.
        self.seen = u64::MAX;
    }

    fn say(&mut self, what: &str) {
        if !std::mem::replace(&mut self.said, true) {
            warn!(
                "nt4: {} {what}: {} is not sent",
                self.entry.topic, self.entry.nt_name
            );
        }
    }

    /// Sets the NT4 topic to the field's newest sample if it has a newer one, or, for a field
    /// marked `*`, to each sample since the last turn in order, and withdraws it if its value
    /// has expired.
    fn turn(
        &mut self,
        at: usize,
        now: Instant,
        topics: &Topics,
        far: &mut impl Far,
        counters: &mut Counters,
    ) {
        self.attach(topics);
        if self.every.is_some() {
            self.turn_every(at, now, far, counters);
        } else if let (Some(reader), Some((field, ty))) = (&mut self.reader, self.field) {
            let head = reader.lane_head(field);
            if head != 0 && head != self.seen {
                self.seen = head;
                self.seen_at = now;
                let value = self.nt_type_id.and_then(|nt_id| {
                    let sample = reader.latest(field)?;
                    let value = convert::to_nt4_id(ty, sample.payload, nt_id)?;
                    Some((value, sample.time.as_nanos()))
                });
                match value {
                    Some((value, at_ns)) => {
                        if far.set(at, &self.entry, value, at_ns, !self.live) {
                            self.live = true;
                            counters.sent += 1;
                        } else {
                            counters.refused += 1;
                        }
                    }
                    None => {
                        counters.refused += 1;
                        let what = format!(
                            "field {} ({ty:?}) is not a {}",
                            self.entry.field, self.entry.nt_type
                        );
                        self.say(&what);
                    }
                }
            }
        }
        if self.live && !self.expiry.is_zero() && now.duration_since(self.seen_at) > self.expiry {
            far.withdraw(at, &self.entry);
            self.live = false;
            counters.expired += 1;
        }
    }

    /// A value that could not be made: says so once.
    fn refused(&mut self, ty: FieldType, counters: &mut Counters) {
        counters.refused += 1;
        let what = format!(
            "field {} ({ty:?}) is not a {}",
            self.entry.field, self.entry.nt_type
        );
        self.say(&what);
    }

    /// For a field marked `*`: sets the NT4 topic to each sample since the last turn, in order,
    /// each with its own time. Out of the way of a field that sends only its newest.
    #[inline(never)]
    fn turn_every(&mut self, at: usize, now: Instant, far: &mut impl Far, counters: &mut Counters) {
        let Some((field, ty)) = self.field else {
            return;
        };
        let Some((from, head)) = self.fresh_every(field, now, counters) else {
            return;
        };
        self.seen = head;
        self.seen_at = now;
        for lane_seq in from..head {
            let Some(reader) = self
                .every
                .as_deref_mut()
                .and_then(|every| every.reader.as_mut())
            else {
                return;
            };
            let Some(sample) = reader.at(field, lane_seq) else {
                // Written over before it was read: the field publishes faster than its ring's
                // history holds between turns.
                counters.missed += 1;
                continue;
            };
            let at_ns = sample.time.as_nanos();
            let value = self
                .nt_type_id
                .and_then(|nt_id| convert::to_nt4_id(ty, sample.payload, nt_id));
            match value {
                Some(value) => {
                    if far.set_kept(at, &self.entry, value, at_ns, !self.live) {
                        self.live = true;
                        counters.sent += 1;
                    } else {
                        counters.refused += 1;
                    }
                }
                None => self.refused(ty, counters),
            }
        }
    }

    /// For a field marked `*`: the samples to send this turn, `from..head`, if it has any it
    /// has not sent: each since the last turn within the bound, over which the oldest are
    /// skipped and the newest always goes.
    #[inline(never)]
    fn fresh_every(
        &mut self,
        field: FieldId,
        now: Instant,
        counters: &mut Counters,
    ) -> Option<(u64, u64)> {
        let every = self.every.as_deref_mut()?;
        let head = every.reader.as_ref()?.lane_head(field);
        if head == 0 || head == self.seen {
            return None;
        }
        // After a new ring, only the newest.
        let first = if self.seen < head {
            self.seen
        } else {
            head - 1
        };
        let elapsed = now.duration_since(every.at).as_secs_f64();
        every.at = now;
        every.budget = (every.budget + elapsed * f64::from(crate::EVERY_MAX_HZ)).min(EVERY_BURST);
        let send = (head - first).min((every.budget as u64).max(1));
        every.budget = (every.budget - send as f64).max(0.0);
        counters.skipped += head - first - send;
        Some((head - send, head))
    }
}

/// One NT4 topic whose values are published here.
struct In {
    entry: Entry,
    /// Which of the gateway's publishers, and the field in it.
    publisher: usize,
    field: FieldId,
    ty: FieldType,
    said: bool,
}

/// One topic declared by the gateway for values coming from NT4, with the schema it was declared
/// under so a live reconfigure can reuse its ring unchanged when the schema matches.
struct Declared {
    name: TopicName,
    fields: Vec<(String, FieldType)>,
    max_payload: u32,
    publisher: LocalPublisher,
}

/// A no-op NT4 side, used when tearing down or preparing a mapping whose connection is replaced.
pub struct NoFar;

impl Far for NoFar {
    fn set(
        &mut self,
        _at: usize,
        _entry: &Entry,
        _value: orion_nt4::Value,
        _at_ns: u64,
        _first: bool,
    ) -> bool {
        false
    }

    fn withdraw(&mut self, _at: usize, _entry: &Entry) {}
}

/// The mapping at work: the fields that go to NT4 and the topics that come from it.
pub struct Mapped {
    topics: Rc<RefCell<Topics>>,
    out: Vec<Out>,
    accept: Vec<In>,
    /// O(1) lookup from NT4 topic name to index in `accept`.
    accept_by_name: HashMap<String, usize, Names>,
    publishers: Vec<Declared>,
    payload: Vec<u8>,
    max_payload: usize,
    counters: Counters,
}

impl std::fmt::Debug for Mapped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Mapped({} out, {} in)",
            self.out.len(),
            self.accept.len()
        )
    }
}

/// How long before now a time may be and still be taken as when it was measured.
pub const STAMP_WITHIN_US: i64 = 60_000_000;

/// When a value set at `at_us` on the NT4 server's clock was set, on this board's sample clock
/// (`CLOCK_MONOTONIC`), the server's clock being `base_us` ahead of this board's. A time ahead of
/// now, or more than [`STAMP_WITHIN_US`] before it (a writer that does not stamp, or counts its
/// own), is taken as now: when the value was taken. Reads the clock once.
#[must_use]
pub fn taken_at(at_us: i64, base_us: i64) -> SampleTime {
    let now = SampleTime::now();
    // In nanoseconds on the server's clock, wrapping: an age out of range, however it came
    // about, is not in 0..STAMP_WITHIN_US, and nothing outside it is used.
    let server_now_ns = (now.as_nanos() as i64).wrapping_add(base_us.wrapping_mul(1_000));
    let age_ns = server_now_ns.wrapping_sub(at_us.wrapping_mul(1_000)) as u64;
    if age_ns < STAMP_WITHIN_US as u64 * 1_000 {
        SampleTime::from_nanos(now.as_nanos().saturating_sub(age_ns))
    } else {
        now
    }
}

impl Mapped {
    /// An empty mapping with no topics declared yet.
    #[must_use]
    pub fn empty(topics: &Rc<RefCell<Topics>>) -> Self {
        Self {
            topics: topics.clone(),
            out: Vec::new(),
            accept: Vec::new(),
            accept_by_name: HashMap::default(),
            publishers: Vec::new(),
            payload: Vec::new(),
            max_payload: 1024,
            counters: Counters::default(),
        }
    }

    /// Declares the topics that come from NT4, each with the fields mapped to it, and gets
    /// ready to read the ones that go there.
    ///
    /// # Errors
    ///
    /// If a topic that comes from NT4 cannot be declared: its name is taken.
    pub fn new(
        topics: &Rc<RefCell<Topics>>,
        publish: Vec<Entry>,
        accepted: &[Entry],
        max_payload: u32,
    ) -> std::io::Result<Self> {
        let mut mapped = Self::empty(topics);
        mapped.reconfigure(publish, accepted, max_payload, &mut NoFar, None)?;
        Ok(mapped)
    }

    /// Replaces the mapped fields and accepted topics live. Unchanged accepted topics keep their
    /// shared-memory rings without disrupting subscribers; removed or changed ones are withdrawn
    /// cleanly. An outgoing field whose rule is unchanged carries on as it was, its NT4 topic
    /// still announced; one removed or changed is withdrawn on `far`.
    ///
    /// Validates every accepted type and external topic-name collision before mutating live state.
    ///
    /// Returns, for each field that now goes to NT4, the place it had before if it carried on:
    /// a far side that keeps something by place moves it there.
    ///
    /// # Errors
    ///
    /// If an accepted type is unsupported or a newly accepted topic name is already declared by
    /// another publisher.
    pub fn reconfigure(
        &mut self,
        publish: Vec<Entry>,
        accepted: &[Entry],
        max_payload: u32,
        far: &mut dyn Far,
        mut sessions: Option<&mut Sessions>,
    ) -> std::io::Result<Vec<Option<usize>>> {
        struct Desired {
            name: TopicName,
            fields: Vec<(String, FieldType)>,
            entries: Vec<Entry>,
        }
        let max_payload = max_payload.max(8);
        let mut desired: Vec<Desired> = Vec::new();
        for entry in accepted {
            let ty = field_type(&entry.nt_type).ok_or_else(|| {
                std::io::Error::other(format!("{} has no type here", entry.nt_type))
            })?;
            match desired.iter_mut().find(|item| item.name == entry.topic) {
                Some(item) => {
                    item.fields.push((entry.field.clone(), ty));
                    item.entries.push(entry.clone());
                }
                None => desired.push(Desired {
                    name: entry.topic.clone(),
                    fields: vec![(entry.field.clone(), ty)],
                    entries: vec![entry.clone()],
                }),
            }
        }
        // Check external name collisions before withdrawing or mutating anything live.
        {
            let topics = self.topics.borrow();
            for item in &desired {
                if self.publishers.iter().any(|decl| decl.name == item.name) {
                    continue;
                }
                if let Some(topic) = topics.find(&item.name).and_then(|id| topics.get(id))
                    && (topic.ring.is_some() || topic.publisher.is_some())
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        format!("nt4.accept {}: AlreadyExists", item.name),
                    ));
                }
            }
        }
        // Partition existing accepted publishers: reuse those whose schema is identical, and
        // withdraw the rest before declaring replacements.
        let mut reused: Vec<Option<Declared>> = Vec::new();
        for decl in std::mem::take(&mut self.publishers) {
            let keep = desired.iter().any(|item| {
                item.name == decl.name
                    && item.fields == decl.fields
                    && decl.max_payload == max_payload
            });
            if keep {
                reused.push(Some(decl));
            } else if let Some(sessions) = sessions.as_deref_mut() {
                decl.publisher.withdraw(sessions);
            }
        }
        let mut publishers = Vec::with_capacity(desired.len());
        let mut accept = Vec::with_capacity(accepted.len());
        for Desired {
            name,
            fields,
            entries,
        } in desired
        {
            let publisher_index = publishers.len();
            for (field_idx, (entry, (_, ty))) in entries.into_iter().zip(&fields).enumerate() {
                accept.push(In {
                    entry,
                    publisher: publisher_index,
                    field: FieldId(field_idx as u16),
                    ty: *ty,
                    said: false,
                });
            }
            let existing = reused.iter_mut().find_map(|slot| {
                slot.as_ref()
                    .is_some_and(|decl| decl.name == name)
                    .then(|| slot.take())
                    .flatten()
            });
            let declared = match existing {
                Some(decl) => decl,
                None => {
                    let specs: Vec<(&str, FieldType, &str)> = fields
                        .iter()
                        .map(|(field, ty)| (field.as_str(), *ty, ""))
                        .collect();
                    let publisher = LocalPublisher::declare_telling(
                        &self.topics,
                        name.as_str(),
                        &specs,
                        8,
                        max_payload,
                        sessions.as_deref_mut(),
                    )
                    .map_err(|error| {
                        std::io::Error::other(format!("nt4.accept {name}: {error:?}"))
                    })?;
                    Declared {
                        name,
                        fields,
                        max_payload,
                        publisher,
                    }
                }
            };
            publishers.push(declared);
        }
        // Fields whose rule is unchanged carry on; the rest are withdrawn, at their old places.
        let mut old: Vec<Option<Out>> = std::mem::take(&mut self.out)
            .into_iter()
            .map(Some)
            .collect();
        let mut origins = Vec::with_capacity(publish.len());
        let mut out = Vec::with_capacity(publish.len());
        for entry in publish {
            let kept = old
                .iter_mut()
                .enumerate()
                .find(|(_, slot)| slot.as_ref().is_some_and(|field| field.entry == entry))
                .and_then(|(at, slot)| Some((at, slot.take()?)));
            match kept {
                Some((at, field)) => {
                    origins.push(Some(at));
                    out.push(field);
                }
                None => {
                    origins.push(None);
                    out.push(Out::new(entry));
                }
            }
        }
        for (at, field) in old.into_iter().enumerate() {
            if let Some(field) = field
                && field.live
            {
                far.withdraw(at, &field.entry);
            }
        }
        self.out = out;
        self.accept_by_name.clear();
        self.accept_by_name.reserve(accept.len());
        for (idx, item) in accept.iter().enumerate() {
            self.accept_by_name.insert(item.entry.nt_name.clone(), idx);
        }
        self.accept = accept;
        self.publishers = publishers;
        self.max_payload = max_payload as usize;
        Ok(origins)
    }

    /// Takes every field that goes to NT4 as not yet sent: for a new NT4 side, which has
    /// none of them. Each is announced again with its newest sample.
    pub fn resend_all(&mut self) {
        for field in &mut self.out {
            field.live = false;
            field.seen = u64::MAX;
        }
    }

    /// Withdraws all outgoing NT4 topics on `far` and all accepted internal topics.
    pub fn clear(&mut self, far: &mut dyn Far, sessions: Option<&mut Sessions>) {
        let _ = self.reconfigure(Vec::new(), &[], 1024, far, sessions);
    }

    /// Whether any fields are mapped outbound to NT4.
    #[must_use]
    pub fn has_outgoing(&self) -> bool {
        !self.out.is_empty()
    }

    /// One period: every field that goes to NT4 is looked at, set on `far` if it has a
    /// newer sample, and withdrawn if its value has expired.
    pub fn turn(&mut self, far: &mut impl Far) {
        let now = Instant::now();
        let topics = self.topics.borrow();
        for (at, field) in self.out.iter_mut().enumerate() {
            field.turn(at, now, &topics, far, &mut self.counters);
        }
    }

    /// The NT4 names whose values are published here.
    pub fn accepted(&self) -> impl Iterator<Item = &str> {
        self.accept
            .iter()
            .map(|accepted| accepted.entry.nt_name.as_str())
    }

    /// What has been counted.
    #[must_use]
    pub const fn counters(&self) -> Counters {
        self.counters
    }

    /// Publishes here what was written to the NT4 topic `name`, if `name` is accepted, as
    /// sampled `at` ([`taken_at`]).
    pub fn take(&mut self, name: &str, value: &orion_nt4::Value, at: SampleTime) {
        let Some(&idx) = self.accept_by_name.get(name) else {
            return;
        };
        let accepted = &mut self.accept[idx];
        let fits = convert::from_nt4(value, accepted.ty, &mut self.payload).is_some()
            && self.payload.len() <= self.max_payload;
        let published = fits
            && self.publishers[accepted.publisher]
                .publisher
                .publish(at, &[(accepted.field, &self.payload)])
                .is_ok();
        if published {
            self.counters.taken += 1;
            return;
        }
        self.counters.refused += 1;
        if !std::mem::replace(&mut accepted.said, true) {
            warn!(
                "nt4: a value written to {name} is not a {:?} of at most {} bytes: not published as {}",
                accepted.ty, self.max_payload, accepted.entry.topic
            );
        }
    }
}

#[cfg(test)]
#[path = "mapped_tests.rs"]
mod tests;
