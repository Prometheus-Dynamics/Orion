//! Every topic under a prefix: the comm core names them, now and as they come and go, and each
//! is subscribed to here as it is named, under the session's own permission to open it.
//!
//! None of this is linked into a program that never watches: what the comm core says of names
//! goes to a part added on the first watch, and a watch asks again by itself, the first time it
//! is used after the session was made again, so `restore` knows nothing of it.

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::rc::Rc;
use std::time::{Duration, Instant};

use orion_connect::{ClientError, Cx, Feature, Handler, Incoming};
use orion_msg_topics::{TopicAnnounce, TopicWatch};
use orion_wire::kind;
use shm_ring::{Next, Sample};

use crate::{Subscriber, TopicError, Topics, platform};

/// At most this many topics under one watch. One more is left out, and
/// [`TopicsUnder::truncated`] says so.
pub const MAX_UNDER: usize = 256;

/// What [`TopicsUnder::next`] found.
#[derive(Debug)]
pub enum Under<'a> {
    /// A topic under the prefix was declared, and is now subscribed to.
    Appeared(&'a str),
    /// A topic's publisher went. Its subscription stays, for when it is declared again.
    Gone(&'a str),
    /// A sample of a topic.
    Sample(&'a str, Sample<'a>),
    /// Samples of a topic lost for reading too slowly.
    Lost(&'a str, u64),
    /// Nothing yet.
    Empty,
}

/// One watch: its prefix, and each name told and whether it was declared (`true`) or its
/// publisher went, not yet taken.
struct Watch {
    prefix: String,
    heard: VecDeque<(String, bool)>,
    /// Reconnect generation at which this watch was last registered with the comm core.
    restored_at: u64,
    /// Present topics announced during the most recent post-reconnect `TopicWatch`, used to
    /// emit `Under::Gone` for any previously-live topic that vanished while disconnected.
    snapshot: Option<Vec<String>>,
    /// True only while `reask_watch` is collecting the initial `TopicWatch` snapshot.
    recording: bool,
}

/// This session's watches: the part that takes in what the comm core says of names.
#[derive(Default)]
struct Watches(Vec<Option<Watch>>);

impl Handler for Watches {
    fn kinds(&self) -> &'static [u8] {
        &[kind::TOPIC_ANNOUNCE]
    }

    fn handle(&mut self, frame: &Incoming<'_>, _cx: &mut Cx<'_>) -> Result<(), ClientError> {
        let announce: TopicAnnounce<'_> = frame.body()?;
        for watch in self.0.iter_mut().flatten() {
            if announce.name.starts_with(watch.prefix.as_str()) {
                if announce.present
                    && watch.recording
                    && let Some(snapshot) = &mut watch.snapshot
                {
                    snapshot.push(announce.name.to_owned());
                }
                watch
                    .heard
                    .push_back((announce.name.to_owned(), announce.present));
            }
        }
        Ok(())
    }
}

/// Re-registers watch `index` after a reconnect, clearing stale pre-reconnect queue entries
/// and recording the new present-topic snapshot for `TopicsUnder::again` to reconcile.
fn reask_watch(
    topics: &Topics,
    watches: &Rc<RefCell<Watches>>,
    index: usize,
    now: u64,
) -> Result<(), ClientError> {
    let prefix = {
        let mut list = watches.borrow_mut();
        let Some(watch) = list.0.get_mut(index).and_then(Option::as_mut) else {
            return Ok(());
        };
        if watch.restored_at == now {
            return Ok(());
        }
        watch.heard.clear();
        watch.snapshot = Some(Vec::new());
        watch.recording = true;
        watch.prefix.clone()
    };
    let result = ask(topics, &prefix);
    let mut list = watches.borrow_mut();
    if let Some(watch) = list.0.get_mut(index).and_then(Option::as_mut) {
        watch.recording = false;
        if result.is_ok() {
            watch.restored_at = now;
        } else {
            watch.snapshot = None;
        }
    }
    result
}

/// The session's watches, added as a part on the first watch.
fn watches(topics: &Topics) -> Rc<RefCell<Watches>> {
    let kept = topics.state.borrow().watches.clone();
    if let Some(Ok(watches)) = kept.map(Rc::downcast::<RefCell<Watches>>) {
        return watches;
    }
    let watches = Rc::new(RefCell::new(Watches::default()));
    topics.client.add(watches.clone());
    let mut state = topics.state.borrow_mut();
    state.watches = Some(watches.clone() as Rc<dyn Any>);
    let restoring = watches.clone();
    state.restore_watches = Some(Box::new(move |topics| {
        let now = topics.client.session(|session| session.reconnects());
        let indices: Vec<usize> = restoring
            .borrow()
            .0
            .iter()
            .enumerate()
            .filter_map(|(i, watch)| watch.as_ref().map(|_| i))
            .collect();
        for index in indices {
            reask_watch(topics, &restoring, index, now)?;
        }
        Ok(())
    }));
    watches
}

/// Asks the comm core for a watch on `prefix` and waits for its answer.
fn ask(topics: &Topics, prefix: &str) -> Result<(), ClientError> {
    // Clear any prior `answered` sequence (which could match `seq` after reconnect resets
    // `session.seq` to 1) before waiting for this watch's answer.
    topics.state.borrow_mut().answered = 0;
    let seq = topics.client.send(&TopicWatch { prefix, end: false })?;
    topics
        .client
        .answered(seq, || topics.state.borrow().answered == seq)
}

/// One topic under a watch.
struct Topic {
    name: String,
    subscriber: Subscriber,
    present: bool,
}

/// A watch on every topic of this board under a prefix: see [`Topics::watch`].
pub struct TopicsUnder {
    topics: Topics,
    watches: Rc<RefCell<Watches>>,
    index: usize,
    /// How many times the session had been made again when the watch was last asked for.
    asked: u64,
    under: Vec<Topic>,
    truncated: bool,
    /// Where the next look for a sample starts, so that no topic starves the others.
    turn: usize,
}

impl fmt::Debug for TopicsUnder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TopicsUnder({} topics)", self.under.len())
    }
}

impl Topics {
    /// Watches every topic of this board whose name starts with `prefix`: those there now
    /// and those declared later, each subscribed to as it is named. A topic this session may
    /// not open is left out.
    ///
    /// # Errors
    ///
    /// On a node below level 9, `ClientError::Level`, and nothing is sent. If the comm core
    /// refuses, or the connection broke.
    pub fn watch(&self, prefix: &str) -> Result<TopicsUnder, TopicError> {
        self.client.needs(Feature::TopicWatch)?;
        let watches = watches(self);
        let asked = self.client.session(|session| session.reconnects());
        // Kept before asking: the names come before the answer.
        let index = {
            let mut list = watches.borrow_mut();
            list.0.push(Some(Watch {
                prefix: prefix.to_owned(),
                heard: VecDeque::new(),
                restored_at: asked,
                snapshot: None,
                recording: false,
            }));
            list.0.len() - 1
        };
        if let Err(error) = ask(self, prefix) {
            watches.borrow_mut().0[index] = None;
            return Err(error.into());
        }
        Ok(TopicsUnder {
            topics: self.clone(),
            watches,
            index,
            asked,
            under: Vec::new(),
            truncated: false,
            turn: 0,
        })
    }
}

impl TopicsUnder {
    /// The names of the topics under the watch, declared or gone.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.under.iter().map(|topic| topic.name.as_str())
    }

    /// Whether a topic was left out for there being [`MAX_UNDER`] already.
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }

    /// The next thing to happen under the watch: a topic named or gone, first, then a sample
    /// of any of them, in turn.
    // Not an iterator: what it gives borrows the watch.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Under<'_> {
        // A failure is tried again on the next call; the session says why on its own calls.
        let _ = self.again();
        if let Some(at) = self.heard() {
            return match at {
                Ok(at) => Under::Appeared(&self.under[at].name),
                Err(at) => Under::Gone(&self.under[at].name),
            };
        }
        let count = self.under.len();
        let Some(at) = (0..count)
            .map(|step| (self.turn + step) % count)
            .find(|&at| self.under[at].subscriber.pending())
        else {
            return Under::Empty;
        };
        self.turn = at + 1;
        let topic = &mut self.under[at];
        match topic.subscriber.next() {
            Next::Sample(sample) => Under::Sample(&topic.name, sample),
            Next::Skipped(lost) => Under::Lost(&topic.name, lost),
            Next::Empty => Under::Empty,
        }
    }

    /// Asks for the watch again if the session was made again since it was asked for: a comm
    /// core that restarted, or a new session, knows nothing of it. Reconciles any previously
    /// present topics that vanished while disconnected so `Under::Gone` is emitted cleanly.
    fn again(&mut self) -> Result<(), ClientError> {
        let now = self.topics.client.session(|session| session.reconnects());
        if now != self.asked {
            reask_watch(&self.topics, &self.watches, self.index, now)?;
            let snapshot = self.watches.borrow_mut().0[self.index]
                .as_mut()
                .and_then(|watch| watch.snapshot.take());
            if let Some(present_now) = snapshot {
                let mut list = self.watches.borrow_mut();
                if let Some(watch) = list.0[self.index].as_mut() {
                    for topic in &self.under {
                        if topic.present && !present_now.iter().any(|name| name == &topic.name) {
                            watch.heard.push_front((topic.name.clone(), false));
                        }
                    }
                }
            }
            self.asked = now;
        }
        Ok(())
    }

    /// The next name the comm core told this watch, if any.
    fn told(&self) -> Option<(String, bool)> {
        self.watches.borrow_mut().0[self.index]
            .as_mut()?
            .heard
            .pop_front()
    }

    /// Takes in what the comm core said of the names: `Ok` with the topic that appeared,
    /// `Err` with the one that went, `None` once nothing is left that changes anything.
    fn heard(&mut self) -> Option<Result<usize, usize>> {
        loop {
            let (name, present) = self.told()?;
            let known = self.under.iter().position(|topic| topic.name == name);
            match (known, present) {
                // Named again after a reconnect, or declared again after it went.
                (Some(at), true) if !self.under[at].present => {
                    self.under[at].present = true;
                    return Some(Ok(at));
                }
                (Some(at), false) if self.under[at].present => {
                    self.under[at].present = false;
                    return Some(Err(at));
                }
                (None, true) if self.under.len() >= MAX_UNDER => self.truncated = true,
                // A name this session may not open is left out.
                (None, true) => {
                    if let Ok(subscriber) = self.topics.subscribe(&name, &[]) {
                        self.under.push(Topic {
                            name,
                            subscriber,
                            present: true,
                        });
                        return Some(Ok(self.under.len() - 1));
                    }
                }
                _ => {}
            }
        }
    }

    /// Whether there is something [`TopicsUnder::next`] has not returned yet.
    fn ready(&mut self) -> bool {
        let named = self.watches.borrow().0[self.index]
            .as_ref()
            .is_some_and(|watch| !watch.heard.is_empty());
        named
            || self
                .under
                .iter_mut()
                .any(|topic| topic.subscriber.pending())
    }

    /// Sleeps until something happens under the watch, for up to `wait`. `true` if it did.
    ///
    /// # Errors
    ///
    /// If the connection broke.
    pub fn wait(&mut self, wait: Duration) -> Result<bool, TopicError> {
        let (client, state) = (self.topics.client.clone(), self.topics.state.clone());
        let deadline = Instant::now() + wait;
        self.again()?;
        loop {
            client.drain()?;
            if self.ready() {
                return Ok(true);
            }
            // As a subscriber's wait: "about to sleep", then one more look.
            platform::arm(&state, true);
            let found = self.ready();
            let now = Instant::now();
            if !found && now < deadline {
                let heartbeat = client.session(|session| session.welcomed().heartbeat);
                let sleep = deadline.saturating_duration_since(now).min(heartbeat / 2);
                platform::sleep(&client, &state, sleep)?;
            }
            platform::arm(&state, false);
            if found {
                return Ok(true);
            }
            if now >= deadline {
                return Ok(false);
            }
        }
    }
}

impl Drop for TopicsUnder {
    /// Ends the watch. Each topic's subscription ends with it, unless held otherwise.
    fn drop(&mut self) {
        if let Some(watch) = self.watches.borrow_mut().0[self.index].take() {
            let _ = self.topics.client.send(&TopicWatch {
                prefix: &watch.prefix,
                end: true,
            });
        }
    }
}
