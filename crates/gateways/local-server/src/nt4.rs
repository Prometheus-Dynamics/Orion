//! Cross-platform NetworkTables 4 server gateway and runtime configuration for
//! [`crate::LocalServer`].

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use orion_msg_peers::{Nt4ConfigAsk, Nt4ConfigSet, Nt4ConfigState, Nt4Rule};
use orion_msg_topics::{Declare, FieldType};
use orion_nt4::{Properties, Server, ServerConfig, ServerEvent, ServerHandle, Value as Nt};
use orion_server::{
    Admits, Checked, Comm, Cx, Error, Incoming, Policy, Service, SessionId, Sessions, What,
};
use orion_types::TopicName;
use orion_wire::{Decode, FrameView, List, kind};
use shm_ring::{FieldId, Heap, Reader, SampleTime};
use tokio::sync::Notify;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tracing::{debug, info};

use crate::heap_broker::{HeapTopics, TopicId};
use crate::nt4_mapping::{
    DEFAULT_MAX_PAYLOAD, DEFAULT_PERIOD_MS, Nt4BridgeCounters, Nt4Mapping, Nt4RuleEntry,
    Nt4ServerSettings, Nt4ServerStatus, field_type, from_nt4, to_nt4,
};

const ACCEPT_HISTORY: u32 = 8;

struct OutgoingSlot {
    entry: Nt4RuleEntry,
    attached: Option<AttachedField>,
    last_seq: Option<u64>,
    last_read: Option<Instant>,
    published: bool,
}

struct AttachedField {
    topic_id: TopicId,
    epoch: u64,
    field: FieldId,
    ty: FieldType,
    expiry: Option<Duration>,
    reader: Reader<Arc<Heap>>,
}

struct AcceptedTopic {
    name: TopicName,
    id: TopicId,
    fields: Vec<(String, FieldType)>,
    max_payload: u32,
}

struct AcceptedRule {
    nt_name: String,
    topic_idx: usize,
    field: FieldId,
    ty: FieldType,
}

struct BridgeState {
    outgoing: Vec<OutgoingSlot>,
    accepted_topics: Vec<AcceptedTopic>,
    accepted_rules: Vec<AcceptedRule>,
    counters: Nt4BridgeCounters,
    scratch: Vec<u8>,
}

impl BridgeState {
    fn empty() -> Self {
        Self {
            outgoing: Vec::new(),
            accepted_topics: Vec::new(),
            accepted_rules: Vec::new(),
            counters: Nt4BridgeCounters::default(),
            scratch: Vec::new(),
        }
    }

    fn reconfigure(
        &mut self,
        topics: &Rc<RefCell<HeapTopics>>,
        host: Option<&ServerHandle>,
        mapping: &Nt4Mapping,
        mut sessions: Option<&mut Sessions>,
    ) -> Result<(), String> {
        mapping.validate()?;
        let mut grouped: BTreeMap<TopicName, Vec<(String, FieldType, String)>> = BTreeMap::new();
        for entry in &mapping.accept {
            let ty = field_type(&entry.nt_type)
                .ok_or_else(|| format!("unsupported NT4 type {}", entry.nt_type))?;
            grouped.entry(entry.topic.clone()).or_default().push((
                entry.field.clone(),
                ty,
                entry.nt_name.clone(),
            ));
        }
        {
            let topics_ref = topics.borrow();
            for name in grouped.keys() {
                if let Some(id) = topics_ref.find(name)
                    && let Some(topic) = topics_ref.get(id)
                {
                    let ours = self.accepted_topics.iter().any(|kept| kept.id == id);
                    if !ours && (topic.internal || topic.publisher.is_some()) {
                        return Err(format!("topic {name} is already published"));
                    }
                }
            }
        }
        if let Some(host) = host {
            for slot in &self.outgoing {
                if slot.published
                    && !mapping
                        .publish
                        .iter()
                        .any(|next| next.nt_name == slot.entry.nt_name)
                {
                    let _ = host.delete(&slot.entry.nt_name);
                }
            }
        }
        let old_topics = std::mem::take(&mut self.accepted_topics);
        let mut kept_old: Vec<Option<AcceptedTopic>> = old_topics.into_iter().map(Some).collect();
        let mut next_topics = Vec::with_capacity(grouped.len());
        let mut next_rules = Vec::with_capacity(mapping.accept.len());
        for (topic_name, fields) in grouped {
            let schema: Vec<(String, FieldType)> =
                fields.iter().map(|(f, ty, _)| (f.clone(), *ty)).collect();
            let reused = kept_old.iter_mut().find_map(|slot| {
                let matches = slot.as_ref().is_some_and(|old| {
                    old.name == topic_name
                        && old.fields == schema
                        && old.max_payload == mapping.max_payload
                });
                if matches { slot.take() } else { None }
            });
            let topic_idx = next_topics.len();
            let accepted_topic = if let Some(old) = reused {
                old
            } else {
                for slot in &mut kept_old {
                    if slot.as_ref().is_some_and(|old| old.name == topic_name)
                        && let Some(old) = slot.take()
                    {
                        topics
                            .borrow_mut()
                            .withdraw_internal(old.id, sessions.as_deref_mut());
                    }
                }
                let defs: Vec<(&str, FieldType, &str)> = schema
                    .iter()
                    .map(|(fname, ty)| (fname.as_str(), *ty, ""))
                    .collect();
                let id = topics
                    .borrow_mut()
                    .declare_internal(
                        topic_name.as_str(),
                        &defs,
                        ACCEPT_HISTORY,
                        mapping.max_payload,
                        sessions.as_deref_mut(),
                    )
                    .map_err(|err| format!("topic {topic_name}: {err}"))?;
                AcceptedTopic {
                    name: topic_name,
                    id,
                    fields: schema,
                    max_payload: mapping.max_payload,
                }
            };
            next_topics.push(accepted_topic);
            for (idx, (_, ty, nt_name)) in fields.into_iter().enumerate() {
                next_rules.push(AcceptedRule {
                    nt_name,
                    topic_idx,
                    field: FieldId(idx as u16),
                    ty,
                });
            }
        }
        for old in kept_old.into_iter().flatten() {
            topics
                .borrow_mut()
                .withdraw_internal(old.id, sessions.as_deref_mut());
        }
        self.accepted_topics = next_topics;
        self.accepted_rules = next_rules;
        self.outgoing = mapping
            .publish
            .iter()
            .cloned()
            .map(|entry| OutgoingSlot {
                entry,
                attached: None,
                last_seq: None,
                last_read: None,
                published: false,
            })
            .collect();
        Ok(())
    }

    fn clear(
        &mut self,
        topics: &Rc<RefCell<HeapTopics>>,
        host: Option<&ServerHandle>,
        mut sessions: Option<&mut Sessions>,
    ) {
        if let Some(host) = host {
            for slot in &self.outgoing {
                if slot.published {
                    let _ = host.delete(&slot.entry.nt_name);
                }
            }
        }
        self.outgoing.clear();
        self.accepted_rules.clear();
        for old in self.accepted_topics.drain(..) {
            topics
                .borrow_mut()
                .withdraw_internal(old.id, sessions.as_deref_mut());
        }
    }

    fn turn(&mut self, topics: &Rc<RefCell<HeapTopics>>, host: &ServerHandle) {
        let now = Instant::now();
        let topics_ref = topics.borrow();
        for slot in &mut self.outgoing {
            let needs_attach = match &slot.attached {
                Some(att) => topics_ref
                    .get(att.topic_id)
                    .is_none_or(|topic| topic.epoch != att.epoch || topic.ring.is_none()),
                None => true,
            };
            if needs_attach {
                slot.attached = attach_field(&topics_ref, &slot.entry);
                slot.last_seq = None;
            }
            let Some(att) = &mut slot.attached else {
                continue;
            };
            if let Some(sample) = att.reader.latest(att.field) {
                if slot.last_seq != Some(sample.seq) {
                    slot.last_seq = Some(sample.seq);
                    slot.last_read = Some(now);
                    if let Some(nt_val) = to_nt4(att.ty, sample.payload, &slot.entry.nt_type) {
                        if !slot.published {
                            let _ = host.publish(
                                &slot.entry.nt_name,
                                &slot.entry.nt_type,
                                Properties::new(),
                            );
                            slot.published = true;
                        }
                        if host.set_value(&slot.entry.nt_name, nt_val).is_ok() {
                            self.counters.sent += 1;
                        }
                    }
                } else if slot.published
                    && let Some(expiry) = att.expiry
                    && slot
                        .last_read
                        .is_some_and(|at| now.duration_since(at) > expiry)
                {
                    let _ = host.delete(&slot.entry.nt_name);
                    slot.published = false;
                    self.counters.expired += 1;
                }
            }
        }
    }

    fn take(&mut self, topics: &Rc<RefCell<HeapTopics>>, comm: &Comm, name: &str, value: &Nt) {
        let Some(rule) = self.accepted_rules.iter().find(|r| r.nt_name == name) else {
            return;
        };
        let topic = &self.accepted_topics[rule.topic_idx];
        if from_nt4(value, rule.ty, &mut self.scratch).is_none()
            || self.scratch.len() > topic.max_payload as usize
        {
            self.counters.refused += 1;
            return;
        }
        let published = comm.with(|sessions, _| {
            topics.borrow_mut().publish_internal(
                topic.id,
                rule.field,
                SampleTime::now(),
                &self.scratch,
                sessions,
            )
        });
        if published.is_ok() {
            self.counters.taken += 1;
        } else {
            self.counters.refused += 1;
        }
    }
}

fn attach_field(topics: &HeapTopics, entry: &Nt4RuleEntry) -> Option<AttachedField> {
    let id = topics.find(&entry.topic)?;
    let topic = topics.get(id)?;
    let ring = topic.ring.as_ref()?;
    let declare = Declare::decode(&topic.declare).ok()?;
    let (idx, field) = declare.fields.iter().enumerate().find_map(|(idx, field)| {
        let field = field.ok()?;
        (field.name == entry.field).then_some((idx, field))
    })?;
    let reader = ring.reader().ok()?;
    let expiry =
        (declare.expiry_ms != 0).then(|| Duration::from_millis(u64::from(declare.expiry_ms)));
    Some(AttachedField {
        topic_id: id,
        epoch: topic.epoch,
        field: FieldId(idx as u16),
        ty: field.ty,
        expiry,
        reader,
    })
}

/// Newly bound NT4 server ready to be installed synchronously into [`LocalNt4`].
pub(crate) struct BoundNt4 {
    bind: SocketAddr,
    local_addr: SocketAddr,
    persist_path: Option<PathBuf>,
    server: Server,
    mapping: Nt4Mapping,
}

/// Binds an NT4 server asynchronously without borrowing [`LocalNt4`].
pub(crate) async fn bind_nt4(settings: Nt4ServerSettings) -> Result<BoundNt4, String> {
    settings.mapping.validate()?;
    let server = Server::start(ServerConfig {
        bind: settings.bind,
        listen: true,
        persist_path: settings.persist_path.clone(),
        ..ServerConfig::default()
    })
    .await
    .map_err(|err| format!("nt4 server bind {}: {err}", settings.bind))?;
    let local_addr = server.local_addr();
    Ok(BoundNt4 {
        bind: settings.bind,
        local_addr,
        persist_path: settings.persist_path,
        server,
        mapping: settings.mapping,
    })
}

/// Live NT4 server instance inside [`crate::LocalServer`].
struct RunningNt4 {
    bind: SocketAddr,
    local_addr: SocketAddr,
    persist_path: Option<PathBuf>,
    host: ServerHandle,
    _server: Server,
    wake: Rc<Notify>,
    period: Rc<RefCell<Duration>>,
    task: JoinHandle<()>,
}

impl Drop for RunningNt4 {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Manages the local NT4 server lifecycle, Orion<->NT4 bridge, and runtime configuration.
pub(crate) struct LocalNt4 {
    comm: Comm,
    topics: Rc<RefCell<HeapTopics>>,
    boot_mapping: Nt4Mapping,
    mapping: Nt4Mapping,
    bridge: Rc<RefCell<BridgeState>>,
    running: Option<RunningNt4>,
    overridden: bool,
}

impl LocalNt4 {
    pub(crate) fn new(
        comm: Comm,
        topics: Rc<RefCell<HeapTopics>>,
        boot_mapping: Nt4Mapping,
    ) -> Self {
        Self {
            comm,
            topics,
            boot_mapping: boot_mapping.clone(),
            mapping: boot_mapping,
            bridge: Rc::new(RefCell::new(BridgeState::empty())),
            running: None,
            overridden: false,
        }
    }

    pub(crate) fn matches_running(&self, settings: &Nt4ServerSettings) -> Option<SocketAddr> {
        let running = self.running.as_ref()?;
        if settings.bind.port() != 0
            && running.bind == settings.bind
            && running.persist_path == settings.persist_path
        {
            Some(running.local_addr)
        } else {
            None
        }
    }

    pub(crate) fn install(&mut self, bound: BoundNt4) -> Result<SocketAddr, String> {
        let local_addr = bound.local_addr;
        let host = bound.server.handle();
        self.comm.with(|sessions, _| {
            self.bridge.borrow_mut().reconfigure(
                &self.topics,
                Some(&host),
                &bound.mapping,
                Some(sessions),
            )
        })?;
        let period = Rc::new(RefCell::new(bound.mapping.period));
        let wake = Rc::new(Notify::new());
        let mut events = host.events();
        let bridge = self.bridge.clone();
        let topics = self.topics.clone();
        let comm = self.comm.clone();
        let task_host = host.clone();
        let task_period = period.clone();
        let task_wake = wake.clone();
        let task = tokio::task::spawn_local(async move {
            let mut interval = tokio::time::interval(*task_period.borrow());
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => bridge.borrow_mut().turn(&topics, &task_host),
                    () = task_wake.notified() => {
                        interval = tokio::time::interval(*task_period.borrow());
                        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        bridge.borrow_mut().turn(&topics, &task_host);
                    }
                    event = events.recv() => match event {
                        Ok(ServerEvent::ValueChanged { name, value, client: Some(_), .. }) => {
                            bridge.borrow_mut().take(&topics, &comm, &name, &value);
                        }
                        Ok(_) => {}
                        Err(RecvError::Lagged(missed)) => {
                            debug!("local-server nt4: {missed} events lagged; resyncing accepted");
                            let names: Vec<String> = bridge
                                .borrow()
                                .accepted_rules
                                .iter()
                                .map(|r| r.nt_name.clone())
                                .collect();
                            for name in names {
                                if let Some(val) = task_host.value(&name) {
                                    bridge.borrow_mut().take(&topics, &comm, &name, &val);
                                }
                            }
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            }
        });
        self.mapping = bound.mapping;
        self.overridden = self.mapping != self.boot_mapping;
        self.running = Some(RunningNt4 {
            bind: bound.bind,
            local_addr,
            persist_path: bound.persist_path,
            host,
            _server: bound.server,
            wake,
            period,
            task,
        });
        info!(addr = %local_addr, "local NT4 server started");
        Ok(local_addr)
    }

    pub(crate) fn stop(&mut self, sessions: Option<&mut Sessions>) {
        if let Some(running) = self.running.take() {
            let host = running.host.clone();
            match sessions {
                Some(sessions) => {
                    self.bridge
                        .borrow_mut()
                        .clear(&self.topics, Some(&host), Some(sessions));
                }
                None => self.comm.with(|sessions, _| {
                    self.bridge
                        .borrow_mut()
                        .clear(&self.topics, Some(&host), Some(sessions));
                }),
            }
            drop(running);
            info!("local NT4 server stopped");
        }
    }

    pub(crate) fn reconfigure(
        &mut self,
        mapping: Nt4Mapping,
        sessions: Option<&mut Sessions>,
    ) -> Result<(), String> {
        mapping.validate()?;
        let host = self.running.as_ref().map(|r| r.host.clone());
        match sessions {
            Some(sessions) => self.bridge.borrow_mut().reconfigure(
                &self.topics,
                host.as_ref(),
                &mapping,
                Some(sessions),
            )?,
            None => self.comm.with(|sessions, _| {
                self.bridge.borrow_mut().reconfigure(
                    &self.topics,
                    host.as_ref(),
                    &mapping,
                    Some(sessions),
                )
            })?,
        }
        self.mapping = mapping;
        self.overridden = self.mapping != self.boot_mapping;
        if let Some(running) = &self.running {
            *running.period.borrow_mut() = self.mapping.period;
            running.wake.notify_one();
        }
        Ok(())
    }

    pub(crate) fn handle(&self) -> Option<ServerHandle> {
        self.running.as_ref().map(|r| r.host.clone())
    }

    pub(crate) fn addr(&self) -> Option<SocketAddr> {
        self.running.as_ref().map(|r| r.local_addr)
    }

    pub(crate) fn status(&self) -> Nt4ServerStatus {
        Nt4ServerStatus {
            running: self.running.is_some(),
            addr: self.addr(),
            mapping: self.mapping.clone(),
            counters: self.bridge.borrow().counters,
            overridden: self.overridden,
        }
    }

    fn answer(&self, cx: &mut Cx<'_>) -> Result<(), Error> {
        let status = self.status();
        let mode = if status.running { "server" } else { "off" };
        let server = status.addr.map_or_else(String::new, |a| a.to_string());
        let pub_strings: Vec<String> = status
            .mapping
            .publish
            .iter()
            .map(ToString::to_string)
            .collect();
        let acc_strings: Vec<String> = status
            .mapping
            .accept
            .iter()
            .map(ToString::to_string)
            .collect();
        let pub_rules: Vec<Nt4Rule<'_>> =
            pub_strings.iter().map(|s| Nt4Rule { entry: s }).collect();
        let acc_rules: Vec<Nt4Rule<'_>> =
            acc_strings.iter().map(|s| Nt4Rule { entry: s }).collect();
        cx.reply(&Nt4ConfigState {
            request_seq: cx.request_seq(),
            mode,
            server: &server,
            name: "",
            period_ms: status.mapping.period.as_millis() as u32,
            max_payload: status.mapping.max_payload,
            connected: status.running,
            overridden: status.overridden,
            publish: List::new(&pub_rules),
            accept: List::new(&acc_rules),
            sent: status.counters.sent,
            taken: status.counters.taken,
            expired: status.counters.expired,
            refused: status.counters.refused,
            skipped: 0,
            missed: 0,
            fragments: List::new(&[]),
            woken: 0,
            connected_server: "",
        })
    }
}

/// Orion wire service handling `NT4_CONFIG_ASK` and `NT4_CONFIG_SET` on [`crate::LocalServer`].
pub(crate) struct Nt4ControlService(pub(crate) Rc<RefCell<LocalNt4>>);

impl Service for Nt4ControlService {
    fn kinds(&self) -> &'static [u8] {
        &[kind::NT4_CONFIG_ASK, kind::NT4_CONFIG_SET]
    }

    fn asks<'a>(&self, frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        let who = Policy::new(Admits::LOCAL.and(Admits::OPERATOR));
        Ok(if frame.kind() == kind::NT4_CONFIG_ASK {
            (What::Read("nt4"), who.without_grant())
        } else {
            (What::Run("nt4.set"), who)
        })
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let incoming = request.into_inner();
        let mut nt4 = self.0.borrow_mut();
        if incoming.kind() == kind::NT4_CONFIG_ASK {
            let _: Nt4ConfigAsk = incoming.body()?;
            return nt4.answer(cx);
        }
        let asked: Nt4ConfigSet<'_> = incoming.body()?;
        if asked.reset {
            let boot = nt4.boot_mapping.clone();
            if let Err(why) = nt4.reconfigure(boot, Some(cx.sessions())) {
                return cx.refuse(Error::Malformed, &why);
            }
            nt4.overridden = false;
            return nt4.answer(cx);
        }
        if !asked.server.trim().is_empty() {
            return cx.refuse(
                Error::Malformed,
                "local server runs NT4 in server mode: leave server empty to update mappings",
            );
        }
        let period_ms = if asked.period_ms == 0 {
            DEFAULT_PERIOD_MS
        } else {
            asked.period_ms
        };
        let max_payload = if asked.max_payload == 0 {
            DEFAULT_MAX_PAYLOAD
        } else {
            asked.max_payload
        };
        let mut publish = Vec::new();
        for item in asked.publish.iter() {
            let rule = item.map_err(|_| Error::Malformed)?;
            match rule.entry.trim().parse::<Nt4RuleEntry>() {
                Ok(entry) => publish.push(entry),
                Err(why) => return cx.refuse(Error::Malformed, &why),
            }
        }
        let mut accept = Vec::new();
        for item in asked.accept.iter() {
            let rule = item.map_err(|_| Error::Malformed)?;
            match rule.entry.trim().parse::<Nt4RuleEntry>() {
                Ok(entry) => accept.push(entry),
                Err(why) => return cx.refuse(Error::Malformed, &why),
            }
        }
        let mapping = Nt4Mapping {
            period: Duration::from_millis(u64::from(period_ms)),
            publish,
            accept,
            max_payload,
        };
        if let Err(why) = nt4.reconfigure(mapping, Some(cx.sessions())) {
            return cx.refuse(Error::Malformed, &why);
        }
        nt4.overridden = true;
        nt4.answer(cx)
    }

    fn closed(&mut self, _session: SessionId, _sessions: &mut Sessions) {}

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
