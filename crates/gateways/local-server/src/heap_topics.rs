//! In-memory heap-backed topic table and fan-out primitives for [`crate::LocalServer`].

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use orion_backfill::Ask as History;
use orion_msg_topics::{
    Declare, Field, FieldType, OnSubscribe, Opened, Sample, SampleFlags, TopicAnnounce, TopicState,
    TopicStatus,
};
use orion_server::{Delivery, Error, SessionId, Sessions};
use orion_types::{NodeName, TopicName};
use orion_wire::{Bytes, Decode, List, body, kind};
use shm_ring::{FieldId, Flags, Geometry, Heap, Reader, SampleTime, Spec, Writer};

/// Monotonic boot id for this in-process server instance.
static NEXT_BOOT_ID: AtomicU64 = AtomicU64::new(1);

/// Default total ring memory budget across all topics (16 MiB).
const DEFAULT_MAX_BYTES: usize = 16 << 20;
/// Default maximum number of topics.
const DEFAULT_MAX_TOPICS: usize = 1024;
/// Per-subscriber outbox byte ceiling for streamed samples.
pub(crate) const OUTBOUND_MAX_BYTES: usize = 128 * 1024;

/// A topic's numeric handle on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct TopicId(pub(crate) u32);

impl TopicId {
    const fn new(slot: usize, generation: u16) -> Self {
        Self((slot as u32 + 1) | (generation as u32) << 16)
    }

    const fn slot(self) -> usize {
        ((self.0 & 0xFFFF) as usize).wrapping_sub(1)
    }
}

/// One field's schema in a published Orion topic snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrionFieldInfo {
    /// Field name.
    pub name: String,
    /// Field type name (`bool`, `int`, `float`, `text`, `bytes`, `float[]`, `int[]`, `structured`).
    pub field_type: String,
    /// Optional unit string.
    pub unit: String,
}

/// Snapshot of one Orion topic hosted by [`crate::LocalServer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrionTopicInfo {
    /// Topic name.
    pub name: String,
    /// Declared fields, in order.
    pub fields: Vec<OrionFieldInfo>,
    /// Publisher session id, if published by a connected Orion session.
    pub publisher_session: Option<u32>,
    /// Publisher session name, if known.
    pub publisher_name: Option<String>,
    /// Number of active subscribers.
    pub subscribers: u32,
    /// True when published internally by the local server (e.g. an NT4 `accept` rule).
    pub internal: bool,
    /// Total samples written to this topic since it was declared.
    pub samples: u64,
}

/// A heap-backed ring with its shared backing store and single writer.
pub(crate) struct HeapRing {
    heap: Arc<Heap>,
    pub(crate) writer: Writer<Arc<Heap>>,
    bytes: usize,
}

impl HeapRing {
    fn create(spec: &Spec) -> Result<Self, Error> {
        let geom = Geometry::for_spec(spec).map_err(|_| Error::Malformed)?;
        let bytes = geom.bytes();
        let words = bytes.div_ceil(8);
        let heap = Arc::new(Heap::new(words));
        shm_ring::format(&*heap, spec).map_err(|_| Error::Internal)?;
        let writer = Writer::over(Arc::clone(&heap)).map_err(|_| Error::Internal)?;
        Ok(Self {
            heap,
            writer,
            bytes,
        })
    }

    pub(crate) fn reader(&self) -> Result<Reader<Arc<Heap>>, Error> {
        Reader::over(Arc::clone(&self.heap)).map_err(|_| Error::Internal)
    }
}

/// One active subscription to a topic.
pub(crate) struct Subscription {
    pub(crate) session: SessionId,
    pub(crate) request_seq: u16,
    pub(crate) request: Vec<u8>,
    pub(crate) history: History,
    pub(crate) keyed: u64,
    pub(crate) skipping: u64,
}

/// One topic entry in [`HeapTopics`].
pub(crate) struct HeapTopic {
    pub(crate) id: TopicId,
    pub(crate) name: TopicName,
    pub(crate) declare: Vec<u8>,
    pub(crate) ring: Option<HeapRing>,
    pub(crate) publisher: Option<SessionId>,
    pub(crate) subscribers: Vec<Subscription>,
    pub(crate) internal: bool,
    pub(crate) epoch: u64,
    pub(crate) samples: u64,
}

impl HeapTopic {
    pub(crate) fn bytes(&self) -> usize {
        self.ring.as_ref().map_or(0, |ring| ring.bytes)
    }

    pub(crate) fn named(&self) -> bool {
        self.publisher.is_some() || self.internal
    }
}

/// Table of all Orion topics hosted by [`crate::LocalServer`].
pub(crate) struct HeapTopics {
    pub(crate) node: NodeName,
    pub(crate) boot_id: u64,
    slots: Vec<Option<HeapTopic>>,
    generations: Vec<u16>,
    bytes: usize,
    pub(crate) prefixes: Vec<(SessionId, String)>,
}

impl HeapTopics {
    pub(crate) fn new(node: NodeName) -> Self {
        Self {
            node,
            boot_id: NEXT_BOOT_ID.fetch_add(1, Ordering::Relaxed),
            slots: Vec::new(),
            generations: Vec::new(),
            bytes: 0,
            prefixes: Vec::new(),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &HeapTopic> {
        self.slots.iter().flatten()
    }

    pub(crate) fn get(&self, id: TopicId) -> Option<&HeapTopic> {
        self.slots
            .get(id.slot())?
            .as_ref()
            .filter(|topic| topic.id == id)
    }

    pub(crate) fn get_mut(&mut self, id: TopicId) -> Option<&mut HeapTopic> {
        self.slots
            .get_mut(id.slot())?
            .as_mut()
            .filter(|topic| topic.id == id)
    }

    pub(crate) fn find(&self, name: &TopicName) -> Option<TopicId> {
        self.iter()
            .find(|topic| topic.name == *name)
            .map(|topic| topic.id)
    }

    pub(crate) fn find_or_add(&mut self, name: &TopicName) -> Result<TopicId, Error> {
        if let Some(id) = self.find(name) {
            return Ok(id);
        }
        let live = self.slots.iter().flatten().count();
        if live >= DEFAULT_MAX_TOPICS {
            return Err(Error::Busy);
        }
        let slot = match self.slots.iter().position(Option::is_none) {
            Some(slot) => slot,
            None => {
                self.slots.push(None);
                self.generations.push(0);
                self.slots.len() - 1
            }
        };
        self.generations[slot] = self.generations[slot].wrapping_add(1) & 0x7FFF;
        let id = TopicId::new(slot, self.generations[slot]);
        self.slots[slot] = Some(HeapTopic {
            id,
            name: name.clone(),
            declare: Vec::new(),
            ring: None,
            publisher: None,
            subscribers: Vec::new(),
            internal: false,
            epoch: 0,
            samples: 0,
        });
        Ok(id)
    }

    pub(crate) fn set_ring(&mut self, id: TopicId, spec: &Spec) -> Result<(), Error> {
        let old = self.get(id).ok_or(Error::NotFound)?.bytes();
        let ring = HeapRing::create(spec)?;
        let next_bytes = self.bytes.saturating_sub(old) + ring.bytes;
        if next_bytes > DEFAULT_MAX_BYTES {
            return Err(Error::Busy);
        }
        self.bytes = next_bytes;
        if let Some(topic) = self.get_mut(id) {
            topic.ring = Some(ring);
        }
        Ok(())
    }

    pub(crate) fn remove_if_unused(&mut self, id: TopicId) {
        let unused = self.get(id).is_some_and(|topic| {
            !topic.internal && topic.publisher.is_none() && topic.subscribers.is_empty()
        });
        if unused && let Some(removed) = self.slots[id.slot()].take() {
            self.bytes = self.bytes.saturating_sub(removed.bytes());
        }
    }

    /// Declares an internal topic published by the local server (e.g. an NT4 `accept` rule).
    pub(crate) fn declare_internal(
        &mut self,
        name: &str,
        fields: &[(&str, FieldType, &str)],
        history: u32,
        max_payload: u32,
        sessions: Option<&mut Sessions>,
    ) -> Result<TopicId, Error> {
        let topic_name: TopicName = name.parse()?;
        let id = self.find_or_add(&topic_name)?;
        if let Some(topic) = self.get(id)
            && (topic.internal || topic.publisher.is_some())
        {
            return Err(Error::AlreadyExists);
        }
        let field_defs: Vec<Field<'_>> = fields
            .iter()
            .map(|(fname, ty, unit)| Field {
                name: fname,
                ty: *ty,
                unit,
                type_name: "",
            })
            .collect();
        let declare = Declare {
            topic: topic_name,
            fields: List::new(&field_defs),
            history,
            expiry_ms: 0,
            max_payload,
            on_subscribe: OnSubscribe::Latest,
        };
        let mut raw = vec![0_u8; 64 + field_defs.len() * 96];
        let len = body::encode_fields(&declare, &mut raw)?;
        raw.truncate(len);
        let spec = Spec {
            fields: field_defs.len() as u32,
            history,
            max_payload,
            expiry_ms: 0,
        };
        if let Err(err) = self.set_ring(id, &spec) {
            self.remove_if_unused(id);
            return Err(err);
        }
        let boot = self.boot_id;
        let topic = self.get_mut(id).ok_or(Error::NotFound)?;
        topic.declare = raw;
        topic.internal = true;
        topic.epoch += 1;
        if let Some(sessions) = sessions {
            let topic = self.get(id).ok_or(Error::NotFound)?;
            for sub in &topic.subscribers {
                let _ = send_opened(sessions, id, &topic.declare, topic.bytes(), boot, sub);
            }
            self.announce(sessions, id, true);
        }
        Ok(id)
    }

    /// Publishes one sample to an internal topic and fans it out to all subscribed sessions.
    pub(crate) fn publish_internal(
        &mut self,
        id: TopicId,
        field: FieldId,
        time: SampleTime,
        payload: &[u8],
        sessions: &mut Sessions,
    ) -> Result<(), Error> {
        let topic = self.get_mut(id).ok_or(Error::NotFound)?;
        if !topic.internal {
            return Err(Error::Denied);
        }
        let ring = topic.ring.as_mut().ok_or(Error::NotFound)?;
        ring.writer
            .publish(field, time, Flags::NONE, payload)
            .map_err(|_| Error::Malformed)?;
        topic.samples += 1;
        fan_out_sample(topic, field.0, time, Flags::NONE, payload, sessions);
        Ok(())
    }

    /// Withdraws an internal topic, releasing its ring and notifying subscribers & watchers.
    pub(crate) fn withdraw_internal(&mut self, id: TopicId, sessions: Option<&mut Sessions>) {
        let Some(topic) = self.get_mut(id) else {
            return;
        };
        if !topic.internal {
            return;
        }
        topic.internal = false;
        let freed = topic.bytes();
        topic.ring = None;
        topic.declare.clear();
        topic.epoch += 1;
        let subs: Vec<SessionId> = topic.subscribers.iter().map(|s| s.session).collect();
        self.bytes = self.bytes.saturating_sub(freed);
        if let Some(sessions) = sessions {
            for session in subs {
                let _ = sessions.send(
                    session,
                    &TopicState {
                        request_seq: 0,
                        handle: id.0,
                        status: TopicStatus::PublisherGone,
                    },
                    Delivery::Must,
                );
            }
            self.announce(sessions, id, false);
        }
        self.remove_if_unused(id);
    }

    /// Returns a snapshot of every live (published or internal) Orion topic, sorted by name.
    pub(crate) fn snapshot(&self, sessions: &Sessions) -> Vec<OrionTopicInfo> {
        let mut out: Vec<OrionTopicInfo> = self
            .iter()
            .filter(|topic| topic.named())
            .map(|topic| {
                let fields = Declare::decode(&topic.declare)
                    .map(|declare| {
                        declare
                            .fields
                            .iter()
                            .flatten()
                            .map(|field| OrionFieldInfo {
                                name: field.name.to_owned(),
                                field_type: field_type_label(field.ty).to_owned(),
                                unit: field.unit.to_owned(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let publisher_name = topic
                    .publisher
                    .and_then(|id| sessions.get(id))
                    .map(|info| info.name.clone());
                OrionTopicInfo {
                    name: topic.name.to_string(),
                    fields,
                    publisher_session: topic.publisher.map(|id| id.0),
                    publisher_name,
                    subscribers: topic.subscribers.len() as u32,
                    internal: topic.internal,
                    samples: topic.samples,
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub(crate) fn announce(&self, sessions: &mut Sessions, id: TopicId, present: bool) {
        let Some(topic) = self.get(id) else {
            return;
        };
        let name = topic.name.as_str();
        let mut told: Vec<SessionId> = Vec::new();
        for (session, prefix) in &self.prefixes {
            if name.starts_with(prefix.as_str()) && !told.contains(session) {
                told.push(*session);
                let _ = sessions.send(*session, &TopicAnnounce { name, present }, Delivery::Must);
            }
        }
    }
}

const fn field_type_label(ty: FieldType) -> &'static str {
    match ty {
        FieldType::Bool => "bool",
        FieldType::Int => "int",
        FieldType::Float => "float",
        FieldType::Text => "text",
        FieldType::Bytes => "bytes",
        FieldType::FloatArray => "float[]",
        FieldType::IntArray => "int[]",
        FieldType::Structured => "structured",
        FieldType::Buffers => "buffers",
        _ => "unknown",
    }
}

const fn bit(field: u16) -> u64 {
    if field < 64 { 1 << field } else { 0 }
}

/// Sends a freshly published sample to every subscribed session, respecting outbox headroom
/// and key-frame skipping.
pub(crate) fn fan_out_sample(
    topic: &mut HeapTopic,
    field: u16,
    time: SampleTime,
    flags: Flags,
    payload: &[u8],
    sessions: &mut Sessions,
) {
    if topic.subscribers.is_empty() {
        return;
    }
    let field_bit = bit(field);
    let is_key = flags.has(Flags::OTHERS_DEPEND);
    let needed = payload.len() + 32;
    let frame = Sample {
        handle: topic.id.0,
        field,
        time,
        flags: SampleFlags(flags.0),
        payload: Bytes(payload),
    };
    // When multiple subscribers receive the same sample, encode the `Sample` body once instead
    // of re-running postcard serialization per subscriber.
    let mut stack = [0_u8; 512];
    let mut heap = Vec::new();
    let encoded: Option<&[u8]> = if topic.subscribers.len() > 1 {
        let cap = payload.len() + 64;
        if cap <= stack.len() {
            body::encode_fields(&frame, &mut stack)
                .ok()
                .map(|n| &stack[..n])
        } else {
            heap.resize(cap, 0);
            body::encode_fields(&frame, &mut heap)
                .ok()
                .map(|n| &heap[..n])
        }
    } else {
        None
    };
    for sub in &mut topic.subscribers {
        if is_key {
            sub.keyed |= field_bit;
        }
        if sub.skipping & field_bit != 0 && !is_key {
            continue;
        }
        let pending = sessions.pending(sub.session);
        let ok = pending + needed <= OUTBOUND_MAX_BYTES
            && match encoded {
                Some(bytes) => sessions
                    .send_frame(
                        sub.session,
                        kind::TOPIC_SAMPLE,
                        bytes,
                        [],
                        Delivery::MayDrop,
                    )
                    .is_ok(),
                None => sessions
                    .send(sub.session, &frame, Delivery::MayDrop)
                    .is_ok(),
            };
        if ok {
            sub.skipping &= !field_bit;
        } else {
            sub.skipping |= sub.keyed & field_bit;
        }
    }
}

pub(crate) fn send_opened(
    sessions: &mut Sessions,
    id: TopicId,
    declare: &[u8],
    ring_bytes: usize,
    boot: u64,
    sub: &Subscription,
) -> Result<(), Error> {
    sessions.send_frame(
        sub.session,
        kind::TOPIC_DECLARE,
        declare,
        [],
        Delivery::Must,
    )?;
    sessions.send(
        sub.session,
        &Opened {
            request_seq: sub.request_seq,
            handle: id.0,
            shared_memory: false,
            ring_bytes: ring_bytes as u64,
            boot,
        },
        Delivery::Must,
    )
}
