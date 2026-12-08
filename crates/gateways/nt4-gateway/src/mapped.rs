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
use shm_ring::{FieldId, Reader, SampleTime};
use tracing::warn;

use crate::convert;
use crate::mapping::{Entry, field_type};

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
}

impl Out {
    fn new(entry: Entry) -> Self {
        let nt_type_id = orion_nt4::type_id_for_name(&entry.nt_type);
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
        }
    }

    /// Finds the topic and, if it is not the one last read, starts reading it.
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
                    (self.topic, self.reader, self.field) = (None, None, None);
                    return;
                }
            },
        };
        self.topic = Some((topic.id, topic.epoch));
        (self.reader, self.field) = (None, None);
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
        self.reader = ring.read_fd().ok().and_then(|fd| Reader::attach(fd).ok());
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

    /// Sets the NT4 topic to the field's newest sample if it has a newer one, and withdraws
    /// it if its value has expired.
    fn turn(
        &mut self,
        at: usize,
        now: Instant,
        topics: &Topics,
        far: &mut impl Far,
        counters: &mut Counters,
    ) {
        self.attach(topics);
        if let (Some(reader), Some((field, ty))) = (&mut self.reader, self.field) {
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
    accept_by_name: HashMap<String, usize>,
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

fn now() -> SampleTime {
    SampleTime::now()
}

impl Mapped {
    /// An empty mapping with no topics declared yet.
    #[must_use]
    pub fn empty(topics: &Rc<RefCell<Topics>>) -> Self {
        Self {
            topics: topics.clone(),
            out: Vec::new(),
            accept: Vec::new(),
            accept_by_name: HashMap::new(),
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
    /// cleanly; previously live outgoing NT4 topics are withdrawn on `far`.
    ///
    /// Validates every accepted type and external topic-name collision before mutating live state.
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
    ) -> std::io::Result<()> {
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
        // Withdraw every live outgoing NT4 publication before replacing the outgoing list.
        for (at, field) in self.out.iter_mut().enumerate() {
            if field.live {
                far.withdraw(at, &field.entry);
                field.live = false;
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
        self.out = publish.into_iter().map(Out::new).collect();
        self.accept_by_name.clear();
        self.accept_by_name.reserve(accept.len());
        for (idx, item) in accept.iter().enumerate() {
            self.accept_by_name.insert(item.entry.nt_name.clone(), idx);
        }
        self.accept = accept;
        self.publishers = publishers;
        self.max_payload = max_payload as usize;
        Ok(())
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

    /// Publishes here what was written to the NT4 topic `name`, if `name` is accepted.
    pub fn take(&mut self, name: &str, value: &orion_nt4::Value) {
        let Some(&idx) = self.accept_by_name.get(name) else {
            return;
        };
        let accepted = &mut self.accept[idx];
        let fits = convert::from_nt4(value, accepted.ty, &mut self.payload).is_some()
            && self.payload.len() <= self.max_payload;
        let published = fits
            && self.publishers[accepted.publisher]
                .publisher
                .publish(now(), &[(accepted.field, &self.payload)])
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
