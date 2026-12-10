//! The server's topic table, client table and fan-out rules. Every method runs under the
//! server mutex, so each change and the messages that announce it are ordered consistently.
//!
//! Each client has one outbox ([`crate::mailbox`]). Control messages (announce, unannounce,
//! properties, RTT replies) are queued in order and never dropped; a client whose control backlog
//! overflows is disconnected. Values are keyed by topic id, so a client that is behind keeps only
//! the latest value per topic. Frames and text are shared (`Arc<[u8]>` / `Arc<str>`), so fan-out to
//! N clients is N reference-count bumps.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::broadcast;

use super::persist;
use super::{ClientInfo, ServerEvent, TopicOwner, TopicSnapshot};
use crate::codec::encode_frame_shared;
use crate::error::{Error, Result};
use crate::mailbox::{self, CONTROL_CAPACITY, PushError};
use crate::message::{
    AnnounceParams, Control, Properties, PropertiesParams, SubscribeOptions, UnannounceParams,
    name_matches,
};
use crate::time::now_micros;
use crate::value::{Value, type_id_for_name};

/// A message queued for one client's connection task. Cloning is a reference-count bump.
#[derive(Clone, Debug)]
pub(super) enum Outgoing {
    Text(Arc<str>),
    Binary(Arc<[u8]>),
}

/// The sending half of one client's outbox. Values are keyed by topic id.
pub(super) type Outbox = mailbox::Sender<i32, Outgoing>;

/// Who owns a topic's values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Owner {
    /// Retained or persistent, with no publisher right now.
    Unpublished,
    /// The host app, through the local API.
    Local,
    /// A connected client, by its publisher uid.
    Client { id: u64, pubuid: u32 },
}

pub(super) struct Topic {
    pub id: i32,
    pub type_name: String,
    pub type_id: u8,
    pub properties: Properties,
    pub value: Option<(i64, Value)>,
    pub owner: Owner,
}

/// One subscription of a client, as sent in `subscribe`.
#[derive(Clone, Debug)]
pub(super) struct Sub {
    pub topics: Vec<String>,
    pub options: SubscribeOptions,
}

/// Cached per-announced-topic value-interest flags on [`ClientEntry::announced`], avoiding
/// O(subscriptions) string prefix matching on every `store_value` fanout.
const WANTS_NON_OWNER: u8 = 1 << 0;
const WANTS_OWNER: u8 = 1 << 1;

pub(super) struct ClientEntry {
    pub name: String,
    pub tx: Outbox,
    pub subs: BTreeMap<u32, Sub>,
    /// Publisher uid -> topic name.
    pub pubs: HashMap<u32, Arc<str>>,
    /// Topic ids this client has been sent an announce for and not an unannounce, mapped to
    /// cached `WANTS_*` value-interest bitflags.
    pub announced: HashMap<i32, u8>,
}

pub(super) struct State {
    pub topics: BTreeMap<String, Topic>,
    names: HashMap<i32, String>,
    next_id: i32,
    pub clients: BTreeMap<u64, ClientEntry>,
    next_client: u64,
    persist_path: Option<PathBuf>,
    /// A persistent topic changed since the last write. Cleared when the writer takes the job.
    persist_dirty: bool,
    events: broadcast::Sender<ServerEvent>,
    emit_local_values: bool,
    /// The recipients of the value being fanned out, kept between values.
    fanout: Vec<u64>,
}

/// Whether `name` is selected by a subscription's topic list.
pub(super) fn matches(sub: &Sub, name: &str) -> bool {
    name_matches(&sub.topics, sub.options.prefix, name)
}

fn flag(properties: &Properties, key: &str) -> bool {
    properties
        .get(key)
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

fn json(control: &Control) -> Result<String> {
    Ok(serde_json::to_string(&[control])?)
}

impl State {
    pub fn new(
        persist_path: Option<PathBuf>,
        events: broadcast::Sender<ServerEvent>,
        emit_local_values: bool,
    ) -> Self {
        Self {
            topics: BTreeMap::new(),
            names: HashMap::new(),
            next_id: 0,
            clients: BTreeMap::new(),
            next_client: 1,
            persist_path,
            persist_dirty: false,
            events,
            emit_local_values,
            fanout: Vec::new(),
        }
    }

    pub fn event_receiver(&self) -> broadcast::Receiver<ServerEvent> {
        self.events.subscribe()
    }

    fn emit(&self, event: impl FnOnce() -> ServerEvent) {
        if self.events.receiver_count() > 0 {
            let _ = self.events.send(event());
        }
    }

    /// Restores persistent topics from the persistence file, if one is configured.
    pub fn load_persisted(&mut self) -> Result<()> {
        let Some(path) = self.persist_path.clone() else {
            return Ok(());
        };
        for entry in persist::load(&path)? {
            if type_id_for_name(&entry.type_name).is_none() {
                continue;
            }
            let value = entry.value.map(|v| (now_micros(), v));
            self.insert_topic(
                &entry.name,
                entry.type_name,
                entry.properties,
                value,
                Owner::Unpublished,
            );
        }
        Ok(())
    }

    fn insert_topic(
        &mut self,
        name: &str,
        type_name: String,
        properties: Properties,
        value: Option<(i64, Value)>,
        owner: Owner,
    ) -> i32 {
        let id = self.next_id;
        self.next_id += 1;
        let type_id = type_id_for_name(&type_name).unwrap_or(crate::value::RAW);
        self.names.insert(id, name.to_owned());
        self.topics.insert(
            name.to_owned(),
            Topic {
                id,
                type_name,
                type_id,
                properties,
                value,
                owner,
            },
        );
        id
    }

    pub fn add_client(&mut self, name: String, tx: Outbox) -> u64 {
        let id = self.next_client;
        self.next_client += 1;
        self.clients.insert(
            id,
            ClientEntry {
                name: name.clone(),
                tx,
                subs: BTreeMap::new(),
                pubs: HashMap::new(),
                announced: HashMap::new(),
            },
        );
        self.emit(|| ServerEvent::ClientConnected { id, name });
        id
    }

    /// Drops a client and aborts its outbox. Topics it published are unpublished (kept only if
    /// retained or persistent).
    pub fn remove_client(&mut self, id: u64) {
        let Some(client) = self.clients.remove(&id) else {
            return;
        };
        client.tx.abort();
        let owned: Vec<String> = self
            .topics
            .iter()
            .filter(|(_, t)| matches!(t.owner, Owner::Client { id: owner, .. } if owner == id))
            .map(|(name, _)| name.clone())
            .collect();
        for name in owned {
            self.unpublish(&name);
        }
        let name = client.name;
        self.emit(|| ServerEvent::ClientDisconnected { id, name });
    }

    /// Queues a message for one client. A keyed value never fails; a control message fails only
    /// when the client's backlog is full, and then the client is disconnected, because a control
    /// message cannot be dropped without desynchronising its topic table.
    fn queue(&mut self, client: u64, item: Outgoing, key: Option<i32>) {
        let Some(entry) = self.clients.get(&client) else {
            return;
        };
        match entry.tx.push(item, key) {
            Ok(()) | Err(PushError::Closed(_)) => {}
            Err(PushError::Full(_)) => {
                self.warn(
                    Some(client),
                    format!(
                        "client fell more than {CONTROL_CAPACITY} control messages behind; disconnected"
                    ),
                );
                self.remove_client(client);
            }
        }
    }

    /// Queues a value a client is to get even if a newer one follows ([`mailbox::Sender::push_kept`]).
    fn queue_kept(&mut self, client: u64, item: Outgoing, key: i32) {
        if let Some(entry) = self.clients.get(&client) {
            // Never full: past half the cap it is queued as the newest only.
            let _ = entry.tx.push_kept(item, key);
        }
    }

    /// Creates or takes over a topic. Clients that knew the old definition get a fresh announce.
    pub fn publish(
        &mut self,
        name: &str,
        type_name: &str,
        properties: Properties,
        owner: Owner,
    ) -> Result<()> {
        let type_id = type_id_for_name(type_name)
            .ok_or_else(|| Error::UnsupportedType(type_name.to_owned()))?;
        self.unannounce_all(name);
        match self.topics.get_mut(name) {
            Some(topic) => {
                if topic.type_id != type_id {
                    topic.value = None;
                }
                topic.type_name = type_name.to_owned();
                topic.type_id = type_id;
                topic.owner = owner;
                topic.properties.extend(properties);
            }
            None => {
                self.insert_topic(name, type_name.to_owned(), properties, None, owner);
            }
        }
        if let Owner::Client { id, pubuid } = owner
            && let Some(client) = self.clients.get_mut(&id)
        {
            client.pubs.insert(pubuid, Arc::from(name));
        }
        self.announce_all(name);
        self.emit(|| ServerEvent::TopicPublished {
            name: name.to_owned(),
            type_name: type_name.to_owned(),
        });
        self.persist();
        Ok(())
    }

    /// Gives up a topic's publisher. Retained or persistent topics stay (and stay announced);
    /// others are removed for everyone.
    pub fn unpublish(&mut self, name: &str) {
        let Some(topic) = self.topics.get_mut(name) else {
            return;
        };
        topic.owner = Owner::Unpublished;
        let keep = flag(&topic.properties, "retained") || flag(&topic.properties, "persistent");
        if !keep {
            self.delete(name);
            return;
        }
        self.emit(|| ServerEvent::TopicUnpublished {
            name: name.to_owned(),
        });
        self.persist();
    }

    /// Removes a topic completely, unannouncing it to every client.
    pub fn delete(&mut self, name: &str) {
        self.unannounce_all(name);
        if let Some(topic) = self.topics.remove(name) {
            self.names.remove(&topic.id);
        }
        self.emit(|| ServerEvent::TopicUnpublished {
            name: name.to_owned(),
        });
        self.persist();
    }

    pub fn client_publish(
        &mut self,
        client: u64,
        name: &str,
        type_name: &str,
        pubuid: u32,
        properties: Properties,
    ) -> Result<()> {
        self.publish(
            name,
            type_name,
            properties,
            Owner::Client { id: client, pubuid },
        )
    }

    pub fn client_unpublish(&mut self, client: u64, pubuid: u32) {
        let Some(name) = self
            .clients
            .get_mut(&client)
            .and_then(|c| c.pubs.remove(&pubuid))
        else {
            return;
        };
        let owned = matches!(
            self.topics.get(&*name).map(|t| t.owner),
            Some(Owner::Client { id, pubuid: p }) if id == client && p == pubuid
        );
        if owned {
            self.unpublish(&name);
        }
    }

    /// A value from a client, on its publisher uid, with the time the client gave it. Ignored
    /// (with an error) unless the client owns the topic and the type matches.
    pub fn client_value(
        &mut self,
        client: u64,
        pubuid: u32,
        value: Value,
        timestamp_us: i64,
    ) -> Result<()> {
        let name = self
            .clients
            .get(&client)
            .and_then(|c| c.pubs.get(&pubuid))
            .cloned()
            .ok_or_else(|| Error::Decode(format!("unknown publisher uid {pubuid}")))?;
        let topic = self
            .topics
            .get(&*name)
            .ok_or_else(|| Error::UnknownTopic(name.to_string()))?;
        if topic.owner != (Owner::Client { id: client, pubuid }) {
            return Err(Error::Decode(format!(
                "publisher uid {pubuid} no longer owns {name}"
            )));
        }
        if topic.type_id != value.type_id() {
            return Err(Error::TypeMismatch {
                topic: name.to_string(),
                expected: topic.type_name.clone(),
                got: value.default_type_name(),
            });
        }
        self.store_value::<false>(&name, value, timestamp_us, Some(client))
    }

    /// Stores a value, stamped `timestamp_us` on this server's clock, and fans it out to every
    /// client that wants it. A client's value keeps the time the client gave it, whatever that
    /// is (zero, or ahead of this clock), as ntcore keeps it: it is when the value was
    /// measured. If `KEEP`, every client is sent this value even if a newer one follows before
    /// the client takes it; otherwise a client that falls behind gets only the newest.
    pub fn store_value<const KEEP: bool>(
        &mut self,
        name: &str,
        value: Value,
        timestamp_us: i64,
        from_client: Option<u64>,
    ) -> Result<()> {
        let (id, owner, persistent) = {
            let topic = self
                .topics
                .get(name)
                .ok_or_else(|| Error::UnknownTopic(name.into()))?;
            (topic.id, topic.owner, flag(&topic.properties, "persistent"))
        };
        // The recipients, in a buffer kept between values. Check cached per-topic interest flags
        // before MessagePack encoding so unsubscribed topics pay zero encode CPU and zero
        // `Arc<[u8]>` allocation, and subscribed fanout pays O(1) per client with zero string match.
        let mut targets = std::mem::take(&mut self.fanout);
        targets.clear();
        for (&cid, client) in &self.clients {
            if let Some(&mask) = client.announced.get(&id) {
                let need = if matches!(owner, Owner::Client { id: o, .. } if o == cid) {
                    WANTS_OWNER
                } else {
                    WANTS_NON_OWNER
                };
                if mask & need != 0 {
                    targets.push(cid);
                }
            }
        }
        if !targets.is_empty() {
            let frame = encode_frame_shared(id, timestamp_us, &value)?;
            for &cid in &targets {
                if KEEP {
                    self.queue_kept(cid, Outgoing::Binary(frame.clone()), id);
                } else {
                    self.queue(cid, Outgoing::Binary(frame.clone()), Some(id));
                }
            }
        }
        self.fanout = targets;
        if self.emit_local_values || from_client.is_some() {
            self.emit(|| ServerEvent::ValueChanged {
                name: name.to_owned(),
                value: value.clone(),
                timestamp_us,
                client: from_client,
            });
        }
        if let Some(topic) = self.topics.get_mut(name) {
            topic.value = Some((timestamp_us, value));
        }
        if persistent {
            self.persist();
        }
        Ok(())
    }

    /// Merges into a topic's properties (`null` removes a key) and tells announced clients.
    pub fn update_properties(&mut self, name: &str, update: Properties) -> Result<()> {
        let topic = self
            .topics
            .get_mut(name)
            .ok_or_else(|| Error::UnknownTopic(name.into()))?;
        for (key, value) in &update {
            if value.is_null() {
                topic.properties.remove(key);
            } else {
                topic.properties.insert(key.clone(), value.clone());
            }
        }
        let id = topic.id;
        let message = Control::Properties(PropertiesParams {
            name: name.to_owned(),
            update: update.clone(),
        });
        let text = Arc::<str>::from(json(&message)?);
        for cid in self.announced_clients(id) {
            self.queue(cid, Outgoing::Text(text.clone()), None);
        }
        self.emit(|| ServerEvent::PropertiesChanged {
            name: name.to_owned(),
            update,
        });
        self.persist();
        Ok(())
    }

    pub fn subscribe(&mut self, client: u64, subuid: u32, sub: Sub) {
        let Some(entry) = self.clients.get_mut(&client) else {
            return;
        };
        if !sub.options.topics_only {
            let bits = if sub.options.all {
                WANTS_NON_OWNER | WANTS_OWNER
            } else {
                WANTS_NON_OWNER
            };
            for (&id, mask) in &mut entry.announced {
                if let Some(name) = self.names.get(&id)
                    && matches(&sub, name)
                {
                    *mask |= bits;
                }
            }
        }
        entry.subs.insert(subuid, sub.clone());
        let names: Vec<String> = self
            .topics
            .keys()
            .filter(|name| matches(&sub, name))
            .cloned()
            .collect();
        for name in names {
            self.announce_to(client, &name);
            self.send_current(client, &name);
        }
    }

    pub fn unsubscribe(&mut self, client: u64, subuid: u32) {
        if let Some(entry) = self.clients.get_mut(&client) {
            entry.subs.remove(&subuid);
            for (&id, mask) in &mut entry.announced {
                *mask = self
                    .names
                    .get(&id)
                    .map_or(0, |name| value_mask(&entry.subs, name));
            }
        }
    }

    /// Sends a client a binary RTT reply (`[-1, now, int, client_time]`).
    pub fn reply_rtt(&mut self, client: u64, value: &Value) -> Result<()> {
        let frame = encode_frame_shared(-1, now_micros(), value)?;
        self.queue(client, Outgoing::Binary(frame), None);
        Ok(())
    }

    fn announced_clients(&self, id: i32) -> Vec<u64> {
        self.clients
            .iter()
            .filter(|(_, c)| c.announced.contains_key(&id))
            .map(|(cid, _)| *cid)
            .collect()
    }

    fn announce_all(&mut self, name: &str) {
        let ids: Vec<u64> = self.clients.keys().copied().collect();
        for id in ids {
            self.announce_to(id, name);
        }
    }

    /// Announces `name` to one client if a subscription selects it and it was not announced yet.
    fn announce_to(&mut self, client: u64, name: &str) {
        let Some(topic) = self.topics.get(name) else {
            return;
        };
        let Some(entry) = self.clients.get_mut(&client) else {
            return;
        };
        if entry.announced.contains_key(&topic.id) || !entry.subs.values().any(|s| matches(s, name))
        {
            return;
        }
        let pubuid = match topic.owner {
            Owner::Client { id, pubuid } if id == client => Some(pubuid),
            _ => None,
        };
        let message = Control::Announce(AnnounceParams {
            name: name.to_owned(),
            id: topic.id,
            type_name: topic.type_name.clone(),
            pubuid,
            properties: topic.properties.clone(),
        });
        let mask = value_mask(&entry.subs, name);
        entry.announced.insert(topic.id, mask);
        if let Ok(text) = json(&message) {
            self.queue(client, Outgoing::Text(Arc::<str>::from(text)), None);
        }
    }

    fn unannounce_all(&mut self, name: &str) {
        let Some(id) = self.topics.get(name).map(|t| t.id) else {
            return;
        };
        let message = Control::Unannounce(UnannounceParams {
            name: name.to_owned(),
            id,
        });
        let Ok(text) = json(&message) else { return };
        let text = Arc::<str>::from(text);
        // A value still queued for this id must not follow its unannounce.
        let targets: Vec<u64> = self
            .clients
            .iter_mut()
            .filter_map(|(cid, entry)| {
                entry.announced.remove(&id).map(|_| {
                    entry.tx.purge(&id);
                    *cid
                })
            })
            .collect();
        for cid in targets {
            self.queue(cid, Outgoing::Text(text.clone()), None);
        }
    }

    /// The current value to a client that just subscribed (late joiners get the last value).
    fn send_current(&mut self, client: u64, name: &str) {
        let Some(topic) = self.topics.get(name) else {
            return;
        };
        let Some((timestamp_us, value)) = &topic.value else {
            return;
        };
        let Some(entry) = self.clients.get(&client) else {
            return;
        };
        let need = if matches!(topic.owner, Owner::Client { id, .. } if id == client) {
            WANTS_OWNER
        } else {
            WANTS_NON_OWNER
        };
        if !entry
            .announced
            .get(&topic.id)
            .is_some_and(|&mask| mask & need != 0)
        {
            return;
        }
        let id = topic.id;
        if let Ok(frame) = encode_frame_shared(id, *timestamp_us, value) {
            self.queue(client, Outgoing::Binary(frame), Some(id));
        }
    }

    pub fn snapshot(&self, name: &str, topic: &Topic) -> TopicSnapshot {
        TopicSnapshot {
            id: topic.id,
            name: name.to_owned(),
            type_name: topic.type_name.clone(),
            properties: topic.properties.clone(),
            value: topic.value.as_ref().map(|(_, v)| v.clone()),
            timestamp_us: topic.value.as_ref().map(|(t, _)| *t),
            owner: match topic.owner {
                Owner::Unpublished => TopicOwner::Unpublished,
                Owner::Local => TopicOwner::Local,
                Owner::Client { id, .. } => TopicOwner::Client(id),
            },
        }
    }

    pub fn client_infos(&self) -> Vec<ClientInfo> {
        self.clients
            .iter()
            .map(|(&id, c)| ClientInfo {
                id,
                name: c.name.clone(),
                subscriptions: c.subs.len(),
                publications: c.pubs.len(),
            })
            .collect()
    }

    pub fn warn(&self, client: Option<u64>, message: String) {
        self.emit(|| ServerEvent::ProtocolWarning { client, message });
    }

    /// Marks the persistence file stale. The writer task rewrites it within about a second, so a
    /// burst of changes costs one write.
    fn persist(&mut self) {
        if self.persist_path.is_some() {
            self.persist_dirty = true;
        }
    }

    /// Takes the pending write: the file path and the compact JSON to write there. `None` when
    /// nothing changed since the last write.
    pub fn take_persist_job(&mut self) -> Option<(PathBuf, Vec<u8>)> {
        if !self.persist_dirty {
            return None;
        }
        let path = self.persist_path.clone()?;
        self.persist_dirty = false;
        let entries: Vec<persist::Entry> = self
            .topics
            .iter()
            .filter(|(_, t)| flag(&t.properties, "persistent"))
            .map(|(name, t)| persist::Entry {
                name: name.clone(),
                type_name: t.type_name.clone(),
                properties: t.properties.clone(),
                value: t.value.as_ref().map(|(_, v)| v.clone()),
            })
            .collect();
        match persist::encode(&entries) {
            Ok(bytes) => Some((path, bytes)),
            Err(e) => {
                self.persist_failed(e.to_string());
                None
            }
        }
    }

    /// A write failed: retry on the next tick and tell the host.
    pub fn persist_failed(&mut self, message: String) {
        self.persist_dirty = true;
        self.emit(|| ServerEvent::PersistFailed { message });
    }
}

/// Computes cached `WANTS_*` value-interest bitflags for `name` across a client's subscriptions.
/// The owner of a topic gets its own values back only with `all`; `topicsonly` subscriptions get
/// announces but no values.
fn value_mask(subs: &BTreeMap<u32, Sub>, name: &str) -> u8 {
    let mut mask = 0;
    for sub in subs.values() {
        if !sub.options.topics_only && matches(sub, name) {
            mask |= WANTS_NON_OWNER;
            if sub.options.all {
                mask |= WANTS_OWNER;
                break;
            }
        }
    }
    mask
}
