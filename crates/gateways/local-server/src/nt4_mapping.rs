//! Configuration, mapping rules, and value conversion between Orion fields and NT4 topics.

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use orion_msg_topics::FieldType;
use orion_nt4::{Value as Nt, value};
use orion_types::TopicName;
use orion_values::Value;

pub(crate) const DEFAULT_PERIOD_MS: u32 = 20;
pub(crate) const DEFAULT_MAX_PAYLOAD: u32 = 1024;

/// One field mapping between Orion and NT4: `topic:field=type@name`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4RuleEntry {
    /// Orion topic name.
    pub topic: TopicName,
    /// Orion field name.
    pub field: String,
    /// NT4 type string (e.g. `double`, `boolean`, `string`, `double[]`, `raw`, `struct:...`).
    pub nt_type: String,
    /// NT4 topic path (e.g. `/SmartDashboard/value`).
    pub nt_name: String,
}

impl fmt::Display for Nt4RuleEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}={}@{}",
            self.topic, self.field, self.nt_type, self.nt_name
        )
    }
}

impl FromStr for Nt4RuleEntry {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let shape = || format!("{text:?} is not topic:field=type@name");
        let (ours, theirs) = text.split_once('=').ok_or_else(shape)?;
        let (topic, field) = ours.split_once(':').ok_or_else(shape)?;
        let (nt_type, nt_name) = theirs.split_once('@').ok_or_else(shape)?;
        let (field, nt_type, nt_name) = (field.trim(), nt_type.trim(), nt_name.trim());
        if field.is_empty() || nt_name.is_empty() {
            return Err(shape());
        }
        if orion_nt4::type_id_for_name(nt_type).is_none() {
            return Err(format!("{nt_type:?} is not an NT4 type"));
        }
        Ok(Self {
            topic: topic
                .trim()
                .parse()
                .map_err(|_| format!("{topic:?} is not a topic name"))?,
            field: field.to_owned(),
            nt_type: nt_type.to_owned(),
            nt_name: nt_name.to_owned(),
        })
    }
}

/// Orion <-> NT4 bridge mapping rules and cadence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4Mapping {
    /// How often Orion topics are polled for NT4 updates (default 20 ms).
    pub period: Duration,
    /// Orion fields published to NT4.
    pub publish: Vec<Nt4RuleEntry>,
    /// NT4 topics accepted back into Orion as internal topics.
    pub accept: Vec<Nt4RuleEntry>,
    /// Maximum payload bytes for accepted NT4 strings/arrays/raw blobs (default 1024).
    pub max_payload: u32,
}

impl Default for Nt4Mapping {
    fn default() -> Self {
        Self {
            period: Duration::from_millis(u64::from(DEFAULT_PERIOD_MS)),
            publish: Vec::new(),
            accept: Vec::new(),
            max_payload: DEFAULT_MAX_PAYLOAD,
        }
    }
}

impl Nt4Mapping {
    /// Validates period, payload limit, NT4 type compatibility, and duplicate names.
    ///
    /// # Errors
    ///
    /// Returns a human-readable validation error if any rule is invalid or conflicting.
    pub fn validate(&self) -> Result<(), String> {
        if self.period.is_zero() {
            return Err("nt4.period_ms must be above 0".to_owned());
        }
        if self.max_payload == 0 {
            return Err("nt4.max_payload must be above 0".to_owned());
        }
        for (at, entry) in self.publish.iter().enumerate() {
            if self.publish[..at]
                .iter()
                .any(|other| other.nt_name == entry.nt_name)
            {
                return Err(format!("nt4.publish: {} is mapped twice", entry.nt_name));
            }
        }
        for (at, entry) in self.accept.iter().enumerate() {
            if field_type(&entry.nt_type).is_none() {
                return Err(format!(
                    "nt4.accept: {} has type {}, which cannot be carried as an Orion topic field",
                    entry.nt_name, entry.nt_type
                ));
            }
            if self.accept[..at]
                .iter()
                .any(|other| other.nt_name == entry.nt_name)
            {
                return Err(format!("nt4.accept: {} is mapped twice", entry.nt_name));
            }
            if self.accept[..at]
                .iter()
                .any(|other| other.topic == entry.topic && other.field == entry.field)
            {
                return Err(format!(
                    "nt4.accept: {}:{} is mapped twice",
                    entry.topic, entry.field
                ));
            }
            if self
                .publish
                .iter()
                .any(|other| other.nt_name == entry.nt_name)
            {
                return Err(format!(
                    "nt4.accept: {} is in nt4.publish too",
                    entry.nt_name
                ));
            }
        }
        Ok(())
    }
}

/// Settings for the built-in NT4 server (`listen` mode).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4ServerSettings {
    /// Listen address (default `0.0.0.0:5810`). Use port `0` for an OS-chosen port.
    pub bind: SocketAddr,
    /// Optional JSON persistence file for `persistent` NT4 topics.
    pub persist_path: Option<PathBuf>,
    /// Orion <-> NT4 topic mapping.
    pub mapping: Nt4Mapping,
}

impl Default for Nt4ServerSettings {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], orion_nt4::DEFAULT_PORT)),
            persist_path: None,
            mapping: Nt4Mapping::default(),
        }
    }
}

/// Counters for Orion <-> NT4 bridge traffic.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Nt4BridgeCounters {
    /// Values pushed from Orion to NT4.
    pub sent: u64,
    /// Values accepted from NT4 into Orion.
    pub taken: u64,
    /// Published NT4 topics withdrawn after their Orion sample expired.
    pub expired: u64,
    /// Incoming NT4 values refused for wrong type or size.
    pub refused: u64,
}

/// Live status of the local NT4 server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4ServerStatus {
    /// Whether the NT4 server is currently listening.
    pub running: bool,
    /// Bound address when running.
    pub addr: Option<SocketAddr>,
    /// Active mapping.
    pub mapping: Nt4Mapping,
    /// Bridge counters.
    pub counters: Nt4BridgeCounters,
    /// Whether the mapping/server state has been modified live since boot.
    pub overridden: bool,
}

pub(crate) fn field_type(nt_type: &str) -> Option<FieldType> {
    Some(match orion_nt4::type_id_for_name(nt_type)? {
        value::BOOLEAN => FieldType::Bool,
        value::INT => FieldType::Int,
        value::DOUBLE | value::FLOAT => FieldType::Float,
        value::STRING => FieldType::Text,
        value::RAW => FieldType::Bytes,
        value::DOUBLE_ARRAY | value::FLOAT_ARRAY => FieldType::FloatArray,
        value::INT_ARRAY => FieldType::IntArray,
        _ => return None,
    })
}

pub(crate) fn to_nt4(ty: FieldType, payload: &[u8], nt_type: &str) -> Option<Nt> {
    let id = orion_nt4::type_id_for_name(nt_type)?;
    Some(match (Value::read(ty, payload).ok()?, id) {
        (Value::Bool(v), value::BOOLEAN) => Nt::Boolean(v),
        (Value::Int(v), value::INT) => Nt::Int(v),
        (Value::Int(v), value::DOUBLE) => Nt::Double(v as f64),
        (Value::Int(v), value::FLOAT) => Nt::Float(v as f32),
        (Value::Float(v), value::DOUBLE) => Nt::Double(v),
        (Value::Float(v), value::FLOAT) => Nt::Float(v as f32),
        (Value::Text(v), value::STRING) => Nt::String(v.to_owned()),
        (Value::Bytes(v) | Value::Structured(v), value::RAW) => Nt::Raw(v.to_vec()),
        (Value::FloatArray(v), value::DOUBLE_ARRAY) => Nt::DoubleArray(v.iter().collect()),
        (Value::FloatArray(v), value::FLOAT_ARRAY) => {
            Nt::FloatArray(v.iter().map(|x| x as f32).collect())
        }
        (Value::IntArray(v), value::INT_ARRAY) => Nt::IntArray(v.iter().collect()),
        _ => return None,
    })
}

pub(crate) fn from_nt4(val: &Nt, ty: FieldType, out: &mut Vec<u8>) -> Option<()> {
    out.clear();
    match (val, ty) {
        (Nt::Boolean(v), FieldType::Bool) => out.push(u8::from(*v)),
        (Nt::Int(v), FieldType::Int) => out.extend_from_slice(&v.to_le_bytes()),
        (Nt::Int(v), FieldType::Float) => out.extend_from_slice(&(*v as f64).to_le_bytes()),
        (Nt::Double(v), FieldType::Float) => out.extend_from_slice(&v.to_le_bytes()),
        (Nt::Float(v), FieldType::Float) => out.extend_from_slice(&f64::from(*v).to_le_bytes()),
        (Nt::String(v), FieldType::Text) => out.extend_from_slice(v.as_bytes()),
        (Nt::Raw(v), FieldType::Bytes) => out.extend_from_slice(v),
        (Nt::DoubleArray(v), FieldType::FloatArray) => {
            v.iter()
                .for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
        }
        (Nt::FloatArray(v), FieldType::FloatArray) => {
            v.iter()
                .for_each(|x| out.extend_from_slice(&f64::from(*x).to_le_bytes()));
        }
        (Nt::IntArray(v), FieldType::IntArray) => {
            v.iter()
                .for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
        }
        _ => return None,
    }
    Some(())
}
