//! The table of topics.

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::rc::Rc;

use orion_config::{ConfigError, Source};
use orion_server::{Admits, Policy, SessionId, Sessions};
use orion_types::{Error, NodeName, TopicName};
use shm_ring::{Ring, Spec};

mod held;

/// A topic's number: the handle its publisher and subscribers know it by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicId(pub u32);

impl TopicId {
    const fn new(slot: usize, generation: u16) -> Self {
        Self((slot as u32 + 1) | (generation as u32) << 16)
    }

    /// Dense slot index of this topic handle.
    #[must_use]
    pub const fn slot(self) -> usize {
        ((self.0 & 0xFFFF) as usize).wrapping_sub(1)
    }

    const fn generation(self) -> u16 {
        (self.0 >> 16) as u16
    }
}

/// What the broker allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BrokerConfig {
    /// `topics.max_bytes`: all ring memory on the board, together.
    pub max_bytes: usize,
    /// `topics.max`: how many topics there can be.
    pub max_topics: u32,
    /// Who may declare a topic.
    pub declare: Policy,
    /// Who may subscribe to one.
    pub subscribe: Policy,
}

/// Every program on the board.
const LOCAL_OR_APP: Admits = Admits::LOCAL.and(Admits::APP);

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            max_bytes: 16 << 20,
            max_topics: 1024,
            // Programs on the board, apps among them, other nodes and devices publish. People's
            // tools read.
            declare: Policy::new(LOCAL_OR_APP.and(Admits::PEER).and(Admits::DEVICE)),
            subscribe: Policy::new(LOCAL_OR_APP.and(Admits::PEER).and(Admits::OPERATOR)),
        }
    }
}

impl BrokerConfig {
    /// Takes the broker's settings out of `source`.
    ///
    /// # Errors
    ///
    /// A value that doesn't parse.
    pub fn from_source(source: &mut Source) -> Result<Self, ConfigError> {
        let default = Self::default();
        Ok(Self {
            max_bytes: source.get("topics.max_bytes", default.max_bytes)?,
            max_topics: source.get("topics.max", default.max_topics)?,
            ..default
        })
    }
}

/// One subscriber of a topic.
#[derive(Debug)]
pub struct Subscription {
    /// Its session.
    pub session: SessionId,
    /// The `seq` of its subscribe, which its `Opened` names.
    pub request_seq: u16,
    /// Its doorbell: the eventfd and the page, read-only. Kept so a publisher that comes back
    /// can be given it again.
    pub bell: Option<(OwnedFd, OwnedFd)>,
    /// For a frame topic: its page of hold marks, read-only. Kept for the same reason.
    pub marks: Option<OwnedFd>,
    /// What it asked of the publisher, passed on unread.
    pub request: Vec<u8>,
    /// For a frame topic: how many buffers it may hold. Zero for no limit.
    pub max_held: u32,
    /// For a frame topic: how long it may hold one, in milliseconds. Zero for no limit.
    pub max_hold_ms: u32,
    /// Whether it was given the ring. If not, samples must be sent to it as messages.
    pub shared: bool,
    /// What it asked of the topic's history, if it is sent samples as messages.
    pub history: History,
}

/// What a subscriber asked of what was published before it subscribed: the history fields of
/// its `Subscribe`. The same type the client plans with on the board (`orion-backfill`).
pub use orion_backfill::Ask as History;

/// One topic.
pub struct Topic {
    /// Its number.
    pub id: TopicId,
    /// Its name.
    pub name: TopicName,
    /// The node it is published on, for another node's topic that is asked for here. Such a
    /// topic has no publisher on this board: what carries it across declares it and writes
    /// its ring. `None` for a topic of this board.
    pub node: Option<NodeName>,
    /// Its declaration, as the publisher sent it. Empty until someone declares it.
    pub declare: Vec<u8>,
    /// Its ring. `None` while subscribers wait for a publisher.
    pub ring: Option<Ring>,
    /// The app, by user id, whose declaration the ring is, if it is an app's: it has the
    /// ring's write end, and no other program is given it.
    pub(crate) app: Option<u32>,
    /// The session publishing it, if one is.
    pub publisher: Option<SessionId>,
    /// Whether the publisher was given the ring. If not, it sends samples as messages.
    pub publisher_shared: bool,
    /// Its subscribers.
    pub subscribers: Vec<Subscription>,
    /// Whether the comm core itself publishes it: its own state. Such a topic has no publisher
    /// session, is never removed, and cannot be declared by anyone else.
    pub internal: bool,
    /// For another node's topic: whether what carries it across has it now.
    pub mirror_live: bool,
    /// Goes up whenever the ring, the publisher, the subscribers or the wakers change. What
    /// builds on the broker keeps its own state per topic and rebuilds it when this moves.
    pub epoch: u64,
    /// Goes up whenever the topic is given another ring, or loses it. A reader whose ring is
    /// still the topic's carries on from where it was when only [`Topic::epoch`] moves.
    pub rings: u64,
    /// The doorbells of the wakers that name this topic ([`Topics::add_waker`]): its publisher
    /// rings them as it rings its subscribers', and they are not subscribers. By key.
    pub(crate) wakers: Vec<(u32, OwnedFd, OwnedFd)>,
    /// In-process wake callback for off-board fanout (`Outbound`) so same-process writers
    /// (`BrokerProxy`, `TopicPeers`, `LocalPublisher`) wake `Outbound` with zero syscalls.
    pub(crate) offboard_wake: Option<Rc<dyn Fn()>>,
    /// How many holders count as subscribers of it ([`Topics::hold`]).
    pub(crate) held: u32,
}

impl std::fmt::Debug for Topic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Topic")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("node", &self.node)
            .field("subscribers", &self.subscribers.len())
            .field("epoch", &self.epoch)
            .field("wakers", &self.wakers.len())
            .finish()
    }
}

impl Topic {
    /// How many subscribers it has: those subscribed, and one for each holder that holds it
    /// ([`Topics::hold`]).
    #[must_use]
    pub fn subscriber_count(&self) -> u32 {
        self.subscribers.len() as u32 + self.held
    }

    fn bytes(&self) -> usize {
        self.ring.as_ref().map_or(0, Ring::mapped_bytes)
    }
}

/// Something that is told when a topic changes hands, for what builds on the broker and has
/// its own things to hand over: a frame topic's buffers.
pub trait TopicWatch {
    /// `topic` has a publisher and a ring: it was declared, declared again, or its publisher
    /// came back. Every subscriber it has was just sent the ring or told the topic is live.
    fn declared(&mut self, topic: &Topic, sessions: &mut Sessions);
    /// `session` subscribed to `topic` and was just sent its ring.
    fn subscribed(&mut self, topic: &Topic, session: SessionId, sessions: &mut Sessions);
    /// `session` no longer subscribes to `topic`.
    fn left(&mut self, topic: &Topic, session: SessionId, sessions: &mut Sessions);
    /// `session` subscribed to `topic`, which nobody has declared: it waits. For what can
    /// do something about that, as what carries another node's topics across can.
    fn waiting(&mut self, topic: &Topic, session: SessionId, sessions: &mut Sessions) {
        let _ = (topic, session, sessions);
    }
}

/// Every topic on the board. The broker's services share one of these.
pub struct Topics {
    pub(crate) node: NodeName,
    pub(crate) config: BrokerConfig,
    slots: Vec<Option<Topic>>,
    generations: Vec<u16>,
    /// Zero-alloc O(1) lookup for local topics (`node == None`) by topic name.
    local_by_name: HashMap<String, TopicId>,
    /// Zero-alloc O(1) lookup for remote topics (`node == Some(..)`) by topic name.
    remote_by_name: HashMap<String, Vec<(NodeName, TopicId)>>,
    live: usize,
    bytes: usize,
    pub(crate) watchers: Vec<Box<dyn TopicWatch>>,
    /// The doorbell of whatever carries samples to subscribers that were not given the
    /// ring: its eventfd and its page, read-only.
    offboard_bell: Option<(OwnedFd, OwnedFd)>,
    /// In-process wake callback for `Outbound`, avoiding eventfd syscalls for same-process writers.
    offboard_wake: Option<Rc<dyn Fn()>>,
    /// Whether something here carries other nodes' topics across. Without it, a subscription
    /// to one is refused.
    carries_remote: bool,
    /// Each session's watches on the names under a prefix (`names`).
    pub(crate) prefixes: Vec<(SessionId, String)>,
    /// Doorbells rung by the publishers of the topics they name, for what is in the comm core
    /// and reads rings itself: [`Topics::add_waker`].
    wakers: Vec<Waker>,
    /// What counts as a subscriber of the topics it names, without being one.
    holders: Vec<held::Holder>,
}

/// A doorbell that the publishers of the topics it names ring, by name, so that a topic made
/// again later has it too.
#[derive(Debug)]
struct Waker {
    key: u32,
    eventfd: OwnedFd,
    page: OwnedFd,
    names: Vec<String>,
}

/// The highest key a waker is given; keys go down from it. A session's own number is below
/// `u16::MAX`, and `u32::MAX` stands for the off-board doorbell.
const FIRST_WAKER: u32 = u32::MAX - 1;

impl std::fmt::Debug for Topics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Topics({} topics, {} bytes)", self.len(), self.bytes)
    }
}

impl Topics {
    /// An empty table for the board `node`.
    #[must_use]
    pub fn new(node: NodeName, config: BrokerConfig) -> Self {
        Self {
            node,
            config,
            slots: Vec::new(),
            generations: Vec::new(),
            local_by_name: HashMap::new(),
            remote_by_name: HashMap::new(),
            live: 0,
            bytes: 0,
            watchers: Vec::new(),
            offboard_bell: None,
            offboard_wake: None,
            carries_remote: false,
            prefixes: Vec::new(),
            wakers: Vec::new(),
            holders: Vec::new(),
        }
    }

    /// Sets the doorbell that stands in for every subscriber that was not given the ring. A
    /// program on another board cannot be rung; what carries its samples to it can, and
    /// publishers ring this one as they would the subscriber's own.
    pub fn set_offboard_bell(&mut self, eventfd: OwnedFd, page: OwnedFd) {
        self.offboard_bell = Some((eventfd, page));
    }

    /// Sets an in-process wake callback for off-board fanout (`Outbound`). Same-process writers
    /// call this instead of ringing the kernel eventfd, eliminating two syscalls per sample.
    pub fn set_offboard_wake(&mut self, wake: Rc<dyn Fn()>) {
        self.offboard_wake = Some(Rc::clone(&wake));
        for topic in self.slots.iter_mut().flatten() {
            topic.offboard_wake = Some(Rc::clone(&wake));
        }
    }

    /// A copy of the doorbell for a subscriber that was not given the ring, if one is set.
    pub(crate) fn offboard_bell(&self) -> Option<(OwnedFd, OwnedFd)> {
        let (eventfd, page) = self.offboard_bell.as_ref()?;
        Some((eventfd.try_clone().ok()?, page.try_clone().ok()?))
    }

    /// Adds something to be told when topics change hands.
    pub fn watch(&mut self, watcher: impl TopicWatch + 'static) {
        self.watchers.push(Box::new(watcher));
    }

    /// Tells every watcher about `id`.
    pub(crate) fn tell(&mut self, id: TopicId, mut tell: impl FnMut(&mut dyn TopicWatch, &Topic)) {
        let mut watchers = std::mem::take(&mut self.watchers);
        if let Some(topic) = self.get(id) {
            for watcher in &mut watchers {
                tell(&mut **watcher, topic);
            }
        }
        self.watchers = watchers;
    }

    /// How many topics there are, declared or waited for.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.live
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// All ring memory in use, in bytes.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Every topic.
    pub fn iter(&self) -> impl Iterator<Item = &Topic> {
        self.slots.iter().flatten()
    }

    /// Every topic, to change.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut Topic> {
        self.slots.iter_mut().flatten()
    }

    /// The topic with this number.
    #[must_use]
    pub fn get(&self, id: TopicId) -> Option<&Topic> {
        self.slots
            .get(id.slot())?
            .as_ref()
            .filter(|topic| topic.id == id)
    }

    /// Whether this table ever gave out `id`. One it did not came from before the comm core
    /// started, or was made up.
    #[must_use]
    pub fn issued(&self, id: TopicId) -> bool {
        self.generations
            .get(id.slot())
            .is_some_and(|newest| (1..=*newest).contains(&id.generation()))
    }

    /// The topic with this number, to change.
    pub fn get_mut(&mut self, id: TopicId) -> Option<&mut Topic> {
        self.slots
            .get_mut(id.slot())?
            .as_mut()
            .filter(|topic| topic.id == id)
    }

    /// This board's topic with this name.
    #[must_use]
    pub fn find(&self, name: &TopicName) -> Option<TopicId> {
        self.find_on(None, name)
    }

    /// The topic `name` of `node`, or of this board for `None`.
    #[must_use]
    pub fn find_on(&self, node: Option<&NodeName>, name: &TopicName) -> Option<TopicId> {
        match node {
            None => self.local_by_name.get(name.as_str()).copied(),
            Some(node) => self
                .remote_by_name
                .get(name.as_str())?
                .iter()
                .find(|(n, _)| n == node)
                .map(|(_, id)| *id),
        }
    }

    /// Says that something here carries other nodes' topics across: a subscription to
    /// `<node>/<topic>` is then taken, and waits for that to declare it.
    pub fn carry_remote(&mut self) {
        self.carries_remote = true;
    }

    /// Whether another node's topics can be subscribed to here.
    #[must_use]
    pub const fn carries_remote(&self) -> bool {
        self.carries_remote
    }

    /// This board's name.
    #[must_use]
    pub const fn node(&self) -> &NodeName {
        &self.node
    }

    /// This board's topic with this name, made if it isn't there.
    pub(crate) fn find_or_add(&mut self, name: &TopicName) -> Result<TopicId, Error> {
        self.find_or_add_on(None, name)
    }

    /// The topic `name` of `node`, made if it isn't there.
    pub(crate) fn find_or_add_on(
        &mut self,
        node: Option<&NodeName>,
        name: &TopicName,
    ) -> Result<TopicId, Error> {
        if let Some(id) = self.find_on(node, name) {
            return Ok(id);
        }
        if self.len() >= self.config.max_topics as usize {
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
        self.slots[slot] = Some(Topic {
            id,
            name: name.clone(),
            node: node.cloned(),
            declare: Vec::new(),
            ring: None,
            app: None,
            publisher: None,
            publisher_shared: false,
            subscribers: Vec::new(),
            internal: false,
            mirror_live: false,
            epoch: 0,
            rings: 0,
            wakers: match node {
                None => self
                    .wakers
                    .iter()
                    .filter(|waker| waker.names.iter().any(|n| n == name.as_str()))
                    .filter_map(|waker| waker_fds(waker).map(|(e, p)| (waker.key, e, p)))
                    .collect(),
                Some(_) => Vec::new(),
            },
            offboard_wake: self.offboard_wake.clone(),
            held: match node {
                None => self.holding(name.as_str()),
                Some(_) => 0,
            },
        });
        match node {
            None => {
                self.local_by_name.insert(name.as_str().to_owned(), id);
            }
            Some(node) => {
                self.remote_by_name
                    .entry(name.as_str().to_owned())
                    .or_default()
                    .push((node.clone(), id));
            }
        }
        self.live += 1;
        Ok(id)
    }

    /// Gives `id` a ring: a new one of shape `spec`, or `offered`, a ring its publisher kept
    /// (checked with [`adopt`]). Any ring it had is dropped.
    pub(crate) fn set_ring(
        &mut self,
        id: TopicId,
        spec: &Spec,
        offered: Option<Ring>,
    ) -> Result<(), Error> {
        let had = self.get(id).ok_or(Error::NotFound)?.bytes();
        let ring = match offered {
            Some(ring) => ring,
            None => {
                let wanted = shm_ring::Geometry::for_spec(spec).map_err(|_| Error::Unsupported)?;
                // Rounded to pages, as it will be mapped: checked before it is made.
                let bytes = wanted.bytes().next_multiple_of(4096);
                if self.bytes - had + bytes > self.config.max_bytes {
                    return Err(Error::Busy);
                }
                Ring::create(spec).map_err(|_| Error::Internal)?
            }
        };
        if self.bytes - had + ring.mapped_bytes() > self.config.max_bytes {
            return Err(Error::Busy);
        }
        self.bytes = self.bytes - had + ring.mapped_bytes();
        if let Some(topic) = self.get_mut(id) {
            topic.ring = Some(ring);
            topic.epoch += 1;
            topic.rings += 1;
        }
        Ok(())
    }

    /// Declares a topic that the comm core itself publishes. `declare` is its declaration as it
    /// would come off the wire, which subscribers are sent.
    ///
    /// # Errors
    ///
    /// [`Error::AlreadyExists`] if someone has declared the name, [`Error::Busy`] if there is no
    /// room for the topic or its ring.
    pub fn declare_internal(
        &mut self,
        name: &TopicName,
        declare: &[u8],
        spec: &Spec,
    ) -> Result<TopicId, Error> {
        let id = self.find_or_add(name)?;
        let taken = self
            .get(id)
            .is_some_and(|topic| topic.ring.is_some() || topic.publisher.is_some());
        if taken {
            return Err(Error::AlreadyExists);
        }
        if let Err(error) = self.set_ring(id, spec, None) {
            self.remove_if_unused(id);
            return Err(error);
        }
        let topic = self.get_mut(id).ok_or(Error::NotFound)?;
        topic.declare = declare.to_vec();
        topic.internal = true;
        topic.epoch += 1;
        Ok(id)
    }

    /// As [`Topics::declare_internal`], also handing the ring to any waiting subscribers,
    /// telling prefix watchers, and informing topic watchers.
    ///
    /// # Errors
    ///
    /// As [`Topics::declare_internal`].
    pub fn declare_internal_telling(
        &mut self,
        name: &TopicName,
        declare: &[u8],
        spec: &Spec,
        sessions: &mut Sessions,
    ) -> Result<TopicId, Error> {
        let id = self.declare_internal(name, declare, spec)?;
        if let Some(topic) = self.get(id) {
            crate::service::mirror_declared(topic, false, sessions);
        }
        crate::names::announce(self, sessions, id, true);
        self.tell(id, |watcher, topic| watcher.declared(topic, sessions));
        Ok(id)
    }

    /// Withdraws an internal topic, releasing its ring and freeing its slot if unused.
    pub fn withdraw_internal(&mut self, id: TopicId) {
        self.withdraw_internal_inner(id, None);
    }

    /// As [`Topics::withdraw_internal`], also telling active subscribers that the publisher is
    /// gone and notifying prefix watchers.
    pub fn withdraw_internal_telling(&mut self, id: TopicId, sessions: &mut Sessions) {
        self.withdraw_internal_inner(id, Some(sessions));
    }

    fn withdraw_internal_inner(&mut self, id: TopicId, sessions: Option<&mut Sessions>) {
        let freed = {
            let Some(topic) = self.get_mut(id) else {
                return;
            };
            if !topic.internal {
                return;
            }
            let freed = topic.bytes();
            topic.internal = false;
            topic.ring = None;
            topic.declare.clear();
            topic.epoch += 1;
            topic.rings += 1;
            if let Some(sessions) = sessions {
                crate::service::mirror_lost(topic, sessions);
                crate::names::announce(self, sessions, id, false);
            }
            freed
        };
        self.bytes = self.bytes.saturating_sub(freed);
        self.remove_if_unused(id);
    }

    /// Declares the local copy of another node's topic: gives it a ring of the shape the
    /// declaration says, and hands that ring to everyone here who was waiting for it. Called
    /// by what carries the topic across, with the declaration as the other node sent it.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] if nobody asked for the topic, [`Error::Busy`] if there is no room
    /// for its ring.
    pub fn declare_mirror(
        &mut self,
        id: TopicId,
        declare: &[u8],
        spec: &Spec,
        sessions: &mut Sessions,
    ) -> Result<(), Error> {
        let topic = self.get(id).ok_or(Error::NotFound)?;
        if topic.node.is_none() {
            return Err(Error::Denied);
        }
        // The same declaration again carries on in the ring that is there: the link to the
        // other node came back.
        let resumed = topic.ring.is_some() && topic.declare == declare;
        if !resumed {
            self.set_ring(id, spec, None)?;
        }
        let topic = self.get_mut(id).ok_or(Error::NotFound)?;
        topic.declare.clear();
        topic.declare.extend_from_slice(declare);
        topic.mirror_live = true;
        topic.epoch += 1;
        crate::service::mirror_declared(topic, resumed, sessions);
        self.tell(id, |watcher, topic| watcher.declared(topic, sessions));
        Ok(())
    }

    /// The other node, or the way to it, is gone: everyone here who subscribes to its topic
    /// is told its publisher is gone. The ring stays, with what it has.
    pub fn mirror_lost(&mut self, id: TopicId, sessions: &mut Sessions) {
        let Some(topic) = self.get_mut(id) else {
            return;
        };
        if !std::mem::take(&mut topic.mirror_live) {
            return;
        }
        topic.epoch += 1;
        crate::service::mirror_lost(topic, sessions);
    }

    /// Adds a doorbell for something in the comm core that reads rings itself and wants to
    /// wake when they are written: its eventfd and its page, read-only. Returns its key, for
    /// [`Topics::wake_on`]. It names no topic until told to.
    pub fn add_waker(&mut self, eventfd: OwnedFd, page: OwnedFd) -> u32 {
        let key = (0..)
            .map(|n| FIRST_WAKER - n)
            .find(|key| self.wakers.iter().all(|waker| waker.key != *key))
            .unwrap_or(FIRST_WAKER);
        self.wakers.push(Waker {
            key,
            eventfd,
            page,
            names: Vec::new(),
        });
        key
    }

    /// Has the publishers of this board's topics `names`, and only those, ring the waker
    /// `key`: each is told at once if it has the ring, and each that declares one of them
    /// later is told as it declares. A waker is not a subscriber: it is in no count a
    /// publisher or anyone else is told, it holds nothing, and it keeps no topic.
    pub fn wake_on(&mut self, key: u32, names: &[&str], sessions: &mut Sessions) {
        self.wake_on_telling(key, names, Some(sessions));
    }

    fn wake_on_telling(&mut self, key: u32, names: &[&str], mut sessions: Option<&mut Sessions>) {
        let Some(at) = self.wakers.iter().position(|waker| waker.key == key) else {
            return;
        };
        self.wakers[at].names = names.iter().map(|&name| name.to_owned()).collect();
        let fds = || waker_fds(&self.wakers[at]);
        let mut changes = Vec::new();
        for topic in self.slots.iter().flatten() {
            let wanted = topic.node.is_none() && names.contains(&topic.name.as_str());
            let has = topic.wakers.iter().any(|(k, _, _)| *k == key);
            if wanted != has {
                changes.push((topic.id, wanted.then(fds).flatten()));
            }
        }
        for (id, fds) in changes {
            let Some(topic) = self.get_mut(id) else {
                continue;
            };
            topic.wakers.retain(|(k, _, _)| *k != key);
            let added = fds.is_some();
            if let Some((eventfd, page)) = fds {
                topic.wakers.push((key, eventfd, page));
            }
            topic.epoch += 1;
            if let Some(publisher) = topic.publisher
                && topic.publisher_shared
                && let Some(sessions) = sessions.as_deref_mut()
            {
                crate::service::tell_waker(sessions, publisher, topic, key, added);
            }
        }
    }

    /// Takes the waker `key` off every topic it names, and away. Their publishers are told
    /// if `sessions` is given; one that is not rings a doorbell nobody waits on: one eventfd
    /// write at most, then a memory read each time.
    pub fn remove_waker(&mut self, key: u32, sessions: Option<&mut Sessions>) {
        self.wake_on_telling(key, &[], sessions);
        self.wakers.retain(|waker| waker.key != key);
    }

    /// Removes `id` if nobody publishes it and nobody subscribes to it.
    pub(crate) fn remove_if_unused(&mut self, id: TopicId) {
        let unused = self.get(id).is_some_and(|topic| {
            topic.publisher.is_none() && topic.subscribers.is_empty() && !topic.internal
        });
        if unused && let Some(topic) = self.slots[id.slot()].take() {
            match &topic.node {
                None => {
                    self.local_by_name.remove(topic.name.as_str());
                }
                Some(node) => {
                    if let Some(list) = self.remote_by_name.get_mut(topic.name.as_str()) {
                        list.retain(|(n, _)| n != node);
                        if list.is_empty() {
                            self.remote_by_name.remove(topic.name.as_str());
                        }
                    }
                }
            }
            self.live = self.live.saturating_sub(1);
            self.bytes -= topic.bytes();
        }
    }
}

/// The words a publisher is refused with when the ring it offers is laid out as another build
/// lays it out.
pub const REBUILD: &str = "rebuild the publisher at or after the device library's ad5bf930";

/// The ring a publisher offers on `fd`, if it is one this build reads and of the shape `spec`
/// says. Refused with [`Error::Layout`] and words naming both layouts if it is of another
/// layout, otherwise `malformed` (no words of its own).
///
/// # Errors
///
/// As above.
pub(crate) fn adopt(fd: OwnedFd, spec: &Spec) -> Result<Ring, (Error, Option<String>)> {
    let ring = Ring::adopt(fd).map_err(|error| match error {
        shm_ring::RingError::Layout { what, found, reads } => (
            Error::Layout,
            Some(format!(
                "{what} is layout {found}; this build reads layout {reads}: {REBUILD}"
            )),
        ),
        _ => (Error::Malformed, None),
    })?;
    let wanted = shm_ring::Geometry::for_spec(spec).map_err(|_| (Error::Unsupported, None))?;
    if *ring.geometry() != wanted {
        return Err((Error::Malformed, None));
    }
    Ok(ring)
}

/// Copies of a waker's doorbell, for one more topic.
fn waker_fds(waker: &Waker) -> Option<(OwnedFd, OwnedFd)> {
    Some((
        waker.eventfd.try_clone().ok()?,
        waker.page.try_clone().ok()?,
    ))
}
