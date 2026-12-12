//! Whether anyone on the server wants what this board sends there, told to its publishers as
//! one subscriber.
//!
//! The server publishes, for each topic, who subscribes to it: `$sub$<topic>`
//! ([`orion_nt4::meta`]). The gateway subscribes to that topic for each NT4 topic it sends.
//! While one of them has a subscription that takes values (one by a prefix of it too; one
//! for announcements only does not count), the topic here it comes from has one more
//! subscriber: the gateway's hold ([`Topics::hold`]). A publisher that reads its count, to
//! work only while somebody watches, sees the server's clients that way.
//!
//! The server keeps `$sub$<topic>` only while the topic is announced, so the gateway announces
//! each topic it sends as soon as it can, before any value.

use std::cell::RefCell;
use std::rc::Rc;

use orion_broker::Topics;
use orion_nt4::meta::{SUBSCRIBERS_OF, subscribers_topic, wanting_values};
use orion_nt4::{ClientHandle, SubscribeOptions, Subscription, TopicEvent, Value};
use orion_nt4_gateway::{CommSlot, Entry};
use orion_server::WeakComm;
use tracing::debug;

/// What the gateway knows of who wants what it sends, and what it has told the board.
pub(crate) struct Wanted {
    topics: Rc<RefCell<Topics>>,
    comm: CommSlot,
    key: u32,
    /// Each NT4 topic sent, the topic here it comes from, and whether it is wanted.
    sent: Vec<(String, String, bool)>,
    subscription: Option<Subscription>,
    /// Whether what is wanted changed since the board was last told.
    changed: bool,
}

impl Wanted {
    pub(crate) fn new(topics: &Rc<RefCell<Topics>>, comm: CommSlot) -> Self {
        let key = topics.borrow_mut().add_holder();
        Self {
            topics: topics.clone(),
            comm,
            key,
            sent: Vec::new(),
            subscription: None,
            changed: false,
        }
    }

    /// Watches the subscriptions of the NT4 topics of `publish`, and of no others.
    pub(crate) fn watch(&mut self, handle: &ClientHandle, publish: &[Entry]) {
        let mut sent: Vec<(String, String, bool)> = Vec::new();
        for entry in publish {
            if !sent.iter().any(|(nt, _, _)| *nt == entry.nt_name) {
                sent.push((
                    entry.nt_name.clone(),
                    entry.topic.as_str().to_owned(),
                    false,
                ));
            }
        }
        let names: Vec<String> = sent
            .iter()
            .map(|(nt, _, _)| subscribers_topic(nt))
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        // Before the new one is asked for: its first values are what the server has now.
        self.subscription = None;
        self.subscription = if names.is_empty() {
            None
        } else {
            match handle.subscribe(&names, SubscribeOptions::default()) {
                Ok(subscription) => Some(subscription),
                Err(error) => {
                    debug!("nt4: cannot watch who subscribes: {error}");
                    None
                }
            }
        };
        self.sent = sent;
        self.changed = true;
    }

    /// The next thing the server says of the subscriptions watched.
    pub(crate) async fn next(&mut self) -> Option<TopicEvent> {
        match &mut self.subscription {
            Some(subscription) => subscription.next().await,
            None => std::future::pending().await,
        }
    }

    /// Takes in what the server said.
    pub(crate) fn take(&mut self, event: &TopicEvent) {
        let (name, wanted) = match event {
            TopicEvent::Value {
                name,
                value: Value::Raw(list),
                ..
            } => {
                // A list that cannot be read is taken as wanted: the publisher keeps working.
                let wanted = wanting_values(list).map_or_else(
                    |error| {
                        debug!("nt4: {name}: {error}");
                        true
                    },
                    |wanting| wanting > 0,
                );
                (name, wanted)
            }
            TopicEvent::Unannounced { name, .. } => (name, false),
            _ => return,
        };
        let Some(nt) = name.strip_prefix(SUBSCRIBERS_OF) else {
            return;
        };
        if let Some(sent) = self.sent.iter_mut().find(|(n, _, _)| n == nt)
            && sent.2 != wanted
        {
            sent.2 = wanted;
            self.changed = true;
        }
    }

    /// The server is gone, and whoever wanted anything there with it.
    pub(crate) fn lost(&mut self) {
        for sent in &mut self.sent {
            if sent.2 {
                sent.2 = false;
                self.changed = true;
            }
        }
    }

    /// Holds the topics here whose NT4 topics are wanted, and only those, if that changed.
    /// Reaches the publishers through the comm core, so it waits for a later call while a
    /// service has them; without a comm core, only the rings' counts are set.
    pub(crate) fn tell(&mut self) {
        if !self.changed {
            return;
        }
        let Ok(mut topics) = self.topics.try_borrow_mut() else {
            return;
        };
        let mut names: Vec<&str> = Vec::new();
        for (_, topic, wanted) in &self.sent {
            if *wanted && !names.contains(&topic.as_str()) {
                names.push(topic);
            }
        }
        let key = self.key;
        let comm = self.comm.borrow().as_ref().and_then(WeakComm::upgrade);
        match comm {
            Some(comm) => {
                let told =
                    comm.try_with_sessions(|sessions| topics.hold(key, &names, Some(sessions)));
                if told.is_none() {
                    return;
                }
            }
            None => topics.hold(key, &names, None),
        }
        self.changed = false;
    }
}

impl Drop for Wanted {
    fn drop(&mut self) {
        let Ok(mut topics) = self.topics.try_borrow_mut() else {
            return;
        };
        let comm = self.comm.borrow().as_ref().and_then(WeakComm::upgrade);
        let told = comm.and_then(|comm| {
            comm.try_with_sessions(|sessions| topics.remove_holder(self.key, Some(sessions)))
        });
        if told.is_none() {
            topics.remove_holder(self.key, None);
        }
    }
}
