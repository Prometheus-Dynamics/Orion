//! One number for "something changed": the topic [`RECORDS_TOPIC`], on which node logic says how
//! many changes to the records it has taken in since it started.
//!
//! Every change counts, desired or observed, written on this board or merged from another, one
//! for each record changed and one when more changed at once than was kept track of. The count
//! is this board's: two boards with the same records have different counts. It starts again
//! when node logic does, which `started_ms` says.

use orion_msg_topics::{Field, FieldType, OnSubscribe};
use orion_topics::{Publisher, TopicDecl, Topics};
use orion_types::SampleTime;
use shm_ring::FieldId;
use tracing::warn;

/// The topic of the records' revision.
pub const RECORDS_TOPIC: &str = "orion.records";

const FIELDS: [Field<'static>; 2] = [
    Field {
        name: "revision",
        ty: FieldType::Int,
        unit: "",
        type_name: "",
    },
    Field {
        name: "started_ms",
        ty: FieldType::Int,
        unit: "ms",
        type_name: "",
    },
];

/// The topic, declared on a session to the comm core, and the count it said last.
pub(crate) struct Revision {
    topic: Publisher,
    said: Option<u64>,
}

impl Revision {
    /// Declares the topic and says when node logic started, `started_ms` after the epoch.
    pub(crate) fn declare(topics: &Topics, started_ms: u64) -> Option<Self> {
        let declared = topics.declare(&TopicDecl {
            name: RECORDS_TOPIC,
            fields: &FIELDS,
            history: 4,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: OnSubscribe::Latest,
        });
        let mut topic = declared
            .inspect_err(|error| warn!("the records' revision is not published: {error}"))
            .ok()?;
        let started = i64::try_from(started_ms).unwrap_or(i64::MAX);
        let _ = topic.publish(FieldId(1), SampleTime::now(), &started.to_le_bytes());
        Some(Self { topic, said: None })
    }

    /// Says `revision`, if it is not what was said last.
    pub(crate) fn say(&mut self, revision: u64) {
        if self.said == Some(revision) {
            return;
        }
        let value = i64::try_from(revision).unwrap_or(i64::MAX);
        if self
            .topic
            .publish(FieldId(0), SampleTime::now(), &value.to_le_bytes())
            .is_ok()
        {
            self.said = Some(revision);
        }
    }
}
