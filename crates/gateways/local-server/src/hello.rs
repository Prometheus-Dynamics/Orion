//! Cross-platform signed `Hello` (`Identify` -> `Identity`) service for [`crate::LocalServer`].

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use orion_keys::SharedKeys;
use orion_keys::hello::{MAX_NONCE, signed_bytes};
use orion_msg_session::{Identify, Identity, IdentityField};
use orion_msg_topics::Declare;
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Security, Service, SessionId, Sessions, What,
};
use orion_types::NodeName;
use orion_wire::body::encode_fields;
use orion_wire::frame::frame_len;
use orion_wire::{Bytes, Decode, FrameView, INTERFACE_REVISION, List, kind};
use shm_ring::FieldId;

use crate::heap_broker::HeapTopics;

const FACT_PREFIX: &str = "hello.";
const MAX_FACTS: usize = 64;
const MAX_FACT_BYTES: usize = 1024;
const MAX_DOCUMENT: usize = MAX_FACTS * (MAX_FACT_BYTES + 128) + 1024;
const SIGNATURE_LEN: usize = 64;
const TEXT: u8 = 4;

const OWN_FACTS: [&str; 6] = [
    "state",
    "recovery_why",
    "security",
    "security_generation",
    "clock",
    "settings_unread",
];

/// Answers `Identify` with a signed `Identity` carrying Orion's facts, configured static facts,
/// and any live `hello.<fact>` topics published to the local heap broker.
pub(crate) struct LocalHello {
    node: NodeName,
    keys: SharedKeys,
    topics: Rc<RefCell<HeapTopics>>,
    security_word: &'static str,
    static_facts: Vec<(String, String)>,
    payload: Vec<u8>,
}

impl LocalHello {
    pub(crate) fn new(
        node: NodeName,
        keys: SharedKeys,
        topics: Rc<RefCell<HeapTopics>>,
        security: Security,
        facts: Vec<(String, String)>,
    ) -> Self {
        let mut static_facts = Vec::new();
        for (name, mut value) in facts {
            if name.is_empty() || value.is_empty() || OWN_FACTS.contains(&name.as_str()) {
                continue;
            }
            let mut end = value.len().min(MAX_FACT_BYTES);
            while !value.is_char_boundary(end) {
                end -= 1;
            }
            value.truncate(end);
            static_facts.retain(|(existing, _)| existing != &name);
            if static_facts.len() < MAX_FACTS {
                static_facts.push((name, value));
            }
        }
        Self {
            node,
            keys,
            topics,
            security_word: match security {
                Security::On => "on",
                Security::Off => "off",
            },
            static_facts,
            payload: Vec::new(),
        }
    }

    fn collect_live_facts(&self) -> Vec<(String, u8, Vec<u8>)> {
        let topics = self.topics.borrow();
        let mut live = Vec::new();
        for topic in topics.iter() {
            let Some(name) = topic.name.as_str().strip_prefix(FACT_PREFIX) else {
                continue;
            };
            if OWN_FACTS.contains(&name) || live.len() >= MAX_FACTS {
                continue;
            }
            let (Some(ring), Ok(declare)) = (&topic.ring, Declare::decode(&topic.declare)) else {
                continue;
            };
            let (Some(Ok(field)), Ok(mut reader)) = (declare.fields.iter().next(), ring.reader())
            else {
                continue;
            };
            let Some(sample) = reader.latest(FieldId(0)) else {
                continue;
            };
            if sample.payload.is_empty() || sample.payload.len() > MAX_FACT_BYTES {
                continue;
            }
            live.push((name.to_owned(), field.ty.code(), sample.payload.to_vec()));
        }
        live
    }
}

impl Service for LocalHello {
    fn kinds(&self) -> &'static [u8] {
        &[kind::IDENTIFY]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((
            What::Read("hello"),
            Policy::new(Admits::ANYONE).without_grant(),
        ))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let identify: Identify<'_> = request.get().body()?;
        if identify.nonce.len() > MAX_NONCE {
            return Err(Error::Malformed);
        }
        let live = self.collect_live_facts();
        let mut fields: Vec<IdentityField<'_>> = vec![
            IdentityField {
                name: "state",
                ty: TEXT,
                value: Bytes(b"running"),
            },
            IdentityField {
                name: "security",
                ty: TEXT,
                value: Bytes(self.security_word.as_bytes()),
            },
        ];
        for (name, ty, value) in &live {
            fields.push(IdentityField {
                name,
                ty: *ty,
                value: Bytes(value),
            });
        }
        for (name, value) in &self.static_facts {
            if !live.iter().any(|(live_name, ..)| live_name == name) {
                fields.push(IdentityField {
                    name,
                    ty: TEXT,
                    value: Bytes(value.as_bytes()),
                });
            }
        }
        fields.sort_by(|a, b| a.name.cmp(b.name));
        let keys = self.keys.lock();
        let public = keys.identity().public();
        let time_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        let mut identity = Identity {
            request_seq: cx.request_seq(),
            node: self.node.clone(),
            cluster: keys.cluster(),
            public_key: Bytes(&public),
            time_ms,
            revision: INTERFACE_REVISION,
            fields: List::new(&fields),
            nonce: identify.nonce,
            signature: Bytes(&[]),
        };
        self.payload.resize(MAX_DOCUMENT, 0);
        let len = encode_fields(&identity, &mut self.payload)?;
        let frame = frame_len(len + SIGNATURE_LEN);
        let limit = cx.caller().max_frame as usize;
        if frame > limit {
            drop(keys);
            return cx.refuse(
                Error::BufferTooSmall,
                &format!("hello document ({frame} B) exceeds frame limit ({limit} B)"),
            );
        }
        let signature = keys
            .identity()
            .sign(&signed_bytes(&self.payload[..len - 1]));
        identity.signature = Bytes(&signature);
        cx.reply(&identity)
    }

    fn closed(&mut self, _session: SessionId, _sessions: &mut Sessions) {}

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
