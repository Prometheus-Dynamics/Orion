//! The board's vital signs and Orion's own state, as topics.
//!
//! There is no metrics endpoint and nothing to scrape. What a dashboard, a tool or another
//! program wants to know about the board is a topic it subscribes to, like any other value:
//!
//! | Topic | Fields |
//! | --- | --- |
//! | `orion.host` | `uptime_s`, `mem_total_kb`, `mem_available_kb`, `cpu_percent`, `temperature_c`, `load_1`, `load_5`, `load_15`, then `cpu<N>_percent` for each core (up to 16) and `temp_<sensor>_c` for each temperature sensor (up to 8) |
//! | `orion.comm` | `sessions`, `opened`, `rejected`, `requests`, `refused`, `unknown`, `dropped`, `panics`, `topics`, `ring_bytes`, `quiet` (local sessions kept though unheard past the idle time) |
//! | `orion.state.<part>` | `state`, `failures`, `restarts`, `retry_at_ms` |
//!
//! **Nothing is sampled while nobody watches.** `orion.host` and `orion.comm` are read only
//! while they have a subscriber: the first one gets a reading at once, then one every
//! interval, and only the fields that changed are published. When the last subscriber leaves,
//! the reading stops; there is no timer left running.
//!
//! **A part's state is published when it changes**, by the part: a link that lost its device,
//! a peer that cannot be reached and when it will be tried next. That is the failure rule's
//! "backoff state is visible", and it costs nothing while nothing changes.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]
#![cfg(target_os = "linux")]

mod host;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use orion_broker::{Broker, LocalPublisher, Topic, TopicId, TopicWatch, Topics};
use orion_msg_topics::FieldType;
use orion_server::{Comm, Error, SessionId, Sessions};
use orion_supervise::{State, Status};
use shm_ring::{FieldId, SampleTime};
use tokio::sync::Notify;

pub use host::{HostSample, HostShape, HostSource, MAX_CORES, MAX_ZONES, ProcSource};

/// The topic of the board's vital signs.
pub const HOST_TOPIC: &str = "orion.host";
/// The topic of the comm core's own counters.
pub const COMM_TOPIC: &str = "orion.comm";
/// What the topic of a part's state starts with.
pub const STATE_PREFIX: &str = "orion.state.";

const HOST_FIELDS: [(&str, FieldType, &str); 8] = [
    ("uptime_s", FieldType::Int, "s"),
    ("mem_total_kb", FieldType::Int, "kB"),
    ("mem_available_kb", FieldType::Int, "kB"),
    ("cpu_percent", FieldType::Float, "%"),
    ("temperature_c", FieldType::Float, "C"),
    ("load_1", FieldType::Float, ""),
    ("load_5", FieldType::Float, ""),
    ("load_15", FieldType::Float, ""),
];
/// The most fields `orion.host` has: the fixed ones, each core and each sensor.
const HOST_MAX: usize = HOST_FIELDS.len() + host::MAX_CORES + host::MAX_ZONES;

/// Each core's field name, `cpu<N>_percent`, for a host of `shape`.
fn core_names(shape: &HostShape) -> Vec<String> {
    (0..shape.cores.min(host::MAX_CORES))
        .map(|core| format!("cpu{core}_percent"))
        .collect()
}

/// `orion.host`'s fields: the fixed ones, then a figure per core, then one per sensor.
fn host_fields<'a>(
    cores: &'a [String],
    shape: &'a HostShape,
) -> Vec<(&'a str, FieldType, &'static str)> {
    let mut fields: Vec<(&str, FieldType, &str)> = HOST_FIELDS.to_vec();
    for name in cores {
        fields.push((name, FieldType::Float, "%"));
    }
    for name in shape.zones.iter().take(host::MAX_ZONES) {
        fields.push((name, FieldType::Float, "C"));
    }
    fields
}

/// A reading as `orion.host`'s values, in the order of [`host_fields`] for `shape`.
fn host_reading(sample: &HostSample, shape: &HostShape) -> [Option<[u8; 8]>; HOST_MAX] {
    let float = |value: Option<f64>| value.map(f64::to_le_bytes);
    let mut values = [None; HOST_MAX];
    values[..HOST_FIELDS.len()].copy_from_slice(&[
        int(sample.uptime_s),
        int(sample.mem_total_kb),
        int(sample.mem_available_kb),
        float(sample.cpu_percent),
        float(sample.temperature_c),
        float(sample.load[0]),
        float(sample.load[1]),
        float(sample.load[2]),
    ]);
    let cores = shape.cores.min(host::MAX_CORES);
    for (value, core) in values[HOST_FIELDS.len()..]
        .iter_mut()
        .zip(&sample.cores[..cores])
    {
        *value = float(*core);
    }
    let zones = shape.zones.len().min(host::MAX_ZONES);
    let after = HOST_FIELDS.len() + cores;
    for (value, zone) in values[after..].iter_mut().zip(&sample.zones[..zones]) {
        *value = float(*zone);
    }
    values
}
const COMM_FIELDS: [&str; 11] = [
    "sessions",
    "opened",
    "rejected",
    "requests",
    "refused",
    "unknown",
    "dropped",
    "panics",
    "topics",
    "ring_bytes",
    "quiet",
];
const STATE_FIELDS: [&str; 4] = ["state", "failures", "restarts", "retry_at_ms"];

fn now() -> SampleTime {
    SampleTime::now()
}

/// Declares a topic the comm core publishes itself: latest values of eight bytes each.
fn declare(
    topics: &Rc<RefCell<Topics>>,
    name: &str,
    fields: &[(&str, FieldType, &str)],
) -> Result<LocalPublisher, Error> {
    LocalPublisher::declare(topics, name, fields, 2, 8)
}

/// A topic of eight-byte values that publishes only what changed.
struct Values {
    publisher: LocalPublisher,
    last: Vec<Option<[u8; 8]>>,
}

impl Values {
    fn new(publisher: LocalPublisher, fields: usize) -> Self {
        Self {
            publisher,
            last: vec![None; fields],
        }
    }

    /// Publishes the fields of `values` that differ from what was last published. A `None` is
    /// a field with no value now, which is left as it was.
    fn publish(&mut self, values: &[Option<[u8; 8]>]) {
        let mut changed: [(FieldId, &[u8]); HOST_MAX] = [(FieldId(0), &[]); HOST_MAX];
        let mut count = 0;
        for (index, value) in values.iter().enumerate() {
            if let Some(value) = value
                && self
                    .last
                    .get(index)
                    .is_some_and(|last| last.as_ref() != Some(value))
                && count < changed.len()
            {
                changed[count] = (FieldId(index as u16), value);
                count += 1;
            }
        }
        if count > 0 && self.publisher.publish(now(), &changed[..count]).is_ok() {
            for (field, value) in &changed[..count] {
                self.last[usize::from(field.0)] = value.first_chunk().copied();
            }
        }
    }

    /// Forgets what was published, so the next reading is published whole: for a subscriber
    /// that has just arrived after a time with nobody watching.
    fn forget(&mut self) {
        self.last.fill(None);
    }
}

const fn int(value: u64) -> Option<[u8; 8]> {
    Some((value as i64).to_le_bytes())
}

/// Wakes the sampler when someone starts or stops watching one of its topics.
struct Watch {
    watched: Rc<Cell<[Option<TopicId>; 2]>>,
    changed: Rc<Notify>,
}

impl Watch {
    fn tell(&self, topic: &Topic) {
        if self.watched.get().contains(&Some(topic.id)) {
            self.changed.notify_one();
        }
    }
}

impl TopicWatch for Watch {
    fn declared(&mut self, _topic: &Topic, _sessions: &mut Sessions) {}

    fn subscribed(&mut self, topic: &Topic, _session: SessionId, _sessions: &mut Sessions) {
        self.tell(topic);
    }

    fn left(&mut self, topic: &Topic, _session: SessionId, _sessions: &mut Sessions) {
        self.tell(topic);
    }
}

/// The comm core's own topics.
pub struct SelfStatus {
    topics: Rc<RefCell<Topics>>,
    readings: Rc<Cell<u64>>,
}

impl std::fmt::Debug for SelfStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SelfStatus({} readings)", self.readings.get())
    }
}

impl SelfStatus {
    /// Declares `orion.host` and `orion.comm` and starts the task that reads them, every
    /// `interval`, while they are watched. Must be called inside the comm core's `LocalSet`.
    ///
    /// # Errors
    ///
    /// If the topics can't be declared: someone has those names, or there is no room.
    pub fn start(
        comm: &Comm,
        broker: &Broker,
        mut host: impl HostSource + 'static,
        interval: Duration,
    ) -> Result<Self, Error> {
        let topics = broker.topics();
        let shape = host.shape();
        let cores = core_names(&shape);
        let declared = host_fields(&cores, &shape);
        let mut host_values = Values::new(declare(&topics, HOST_TOPIC, &declared)?, declared.len());
        let comm_fields = COMM_FIELDS.map(|name| (name, FieldType::Int, ""));
        let mut comm_values = Values::new(
            declare(&topics, COMM_TOPIC, &comm_fields)?,
            COMM_FIELDS.len(),
        );
        let changed = Rc::new(Notify::new());
        let watched = Rc::new(Cell::new([
            Some(host_values.publisher.id()),
            Some(comm_values.publisher.id()),
        ]));
        topics.borrow_mut().watch(Watch {
            watched,
            changed: changed.clone(),
        });
        let readings = Rc::new(Cell::new(0));
        let (comm, counted, table) = (comm.clone(), readings.clone(), topics.clone());
        tokio::task::spawn_local(async move {
            let mut idle = true;
            loop {
                let (host_watched, comm_watched) = (
                    host_values.publisher.subscribers() > 0,
                    comm_values.publisher.subscribers() > 0,
                );
                if !host_watched && !comm_watched {
                    // Nobody is watching: no reading and no timer until someone is.
                    idle = true;
                    changed.notified().await;
                    continue;
                }
                if idle {
                    // The values in the ring are from when it was last watched.
                    host_values.forget();
                    comm_values.forget();
                    idle = false;
                }
                if host_watched {
                    counted.set(counted.get() + 1);
                    let sample = host.sample();
                    host_values.publish(&host_reading(&sample, &shape));
                }
                if comm_watched {
                    let stats = comm.stats();
                    let (sessions, quiet) = comm.with(|sessions, _| {
                        let quiet = sessions.iter().filter(|info| info.quiet_since.is_some());
                        (sessions.len(), quiet.count())
                    });
                    let (count, bytes) = {
                        let topics = table.borrow();
                        (topics.len(), topics.bytes())
                    };
                    comm_values.publish(&[
                        int(u64::from(sessions)),
                        int(stats.opened),
                        int(stats.rejected),
                        int(stats.requests),
                        int(stats.refused),
                        int(stats.unknown),
                        int(stats.dropped),
                        int(stats.panics),
                        int(count as u64),
                        int(bytes as u64),
                        int(quiet as u64),
                    ]);
                }
                tokio::select! {
                    () = tokio::time::sleep(interval) => {}
                    () = changed.notified() => {}
                }
            }
        });
        Ok(Self { topics, readings })
    }

    /// How many times the host has been read.
    #[must_use]
    pub fn readings(&self) -> u64 {
        self.readings.get()
    }

    /// The state topic of one part of the comm core: `orion.state.<name>`.
    ///
    /// # Errors
    ///
    /// If the topic can't be declared.
    pub fn part(&self, name: &str) -> Result<Part, Error> {
        let fields = STATE_FIELDS.map(|field| (field, FieldType::Int, ""));
        let publisher = declare(&self.topics, &format!("{STATE_PREFIX}{name}"), &fields)?;
        Ok(Part(Values::new(publisher, STATE_FIELDS.len())))
    }
}

impl SelfStatus {
    /// A topic of counts named `fields`, published when they change.
    ///
    /// # Errors
    ///
    /// If the topic can't be declared.
    pub fn counts(&self, topic: &str, fields: &[&str]) -> Result<Counts, Error> {
        let declared: Vec<_> = fields.iter().map(|f| (*f, FieldType::Int, "")).collect();
        let publisher = declare(&self.topics, topic, &declared)?;
        Ok(Counts(Values::new(publisher, fields.len())))
    }
}

/// A topic of counts: see [`SelfStatus::counts`].
pub struct Counts(Values);

impl Counts {
    /// Publishes those of `values` that changed, in the order of the fields.
    pub fn publish(&mut self, values: &[u64]) {
        let values: Vec<_> = values.iter().map(|value| int(*value)).collect();
        self.0.publish(&values);
    }
}

/// The number a state is published as.
#[must_use]
pub const fn state_code(state: State) -> u64 {
    match state {
        State::Starting => 0,
        State::Running => 1,
        State::Retrying => 2,
        State::Off => 3,
    }
}

/// Where one part of the comm core says how it is doing.
pub struct Part(Values);

impl std::fmt::Debug for Part {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Part")
    }
}

impl Part {
    /// Publishes `status`, or whatever of it changed. Call it whenever the part's state
    /// changes: it does nothing when nothing did.
    pub fn report(&mut self, status: &Status) {
        self.0.publish(&[
            int(state_code(status.state)),
            int(u64::from(status.failures)),
            int(u64::from(status.restarts)),
            int(status.retry_at_ms.unwrap_or(0)),
        ]);
    }
}

impl orion_supervise::Report for Part {
    fn report(&mut self, status: &Status) {
        Self::report(self, status);
    }
}
