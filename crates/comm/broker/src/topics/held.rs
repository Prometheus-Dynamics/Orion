//! Holds: what in the comm core stands for subscribers it cannot name, as a gateway does for
//! the clients of a server it is one of. A hold on a topic counts as one subscriber of it, in
//! the count its publisher reads ([`Topic::subscriber_count`]), and in nothing else: it is
//! given no ring, rung by nobody and told of nothing.

use orion_server::Sessions;

use super::{Topic, Topics};

/// What a holder holds, by name, so that a topic made again later is held too.
#[derive(Debug)]
pub(super) struct Holder {
    pub(super) key: u32,
    pub(super) names: Vec<String>,
}

impl Topics {
    /// A holder that holds nothing yet: [`Topics::hold`].
    pub fn add_holder(&mut self) -> u32 {
        let key = (1..)
            .find(|key| self.holders.iter().all(|holder| holder.key != *key))
            .unwrap_or(0);
        self.holders.push(Holder {
            key,
            names: Vec::new(),
        });
        key
    }

    /// Has the holder `key` count as one subscriber of this board's topics `names`, and of no
    /// others. The publishers whose counts change are told at once if `sessions` is given; a
    /// publisher that has the ring reads its count there either way. A topic declared later
    /// under one of the names is held from the start.
    pub fn hold(&mut self, key: u32, names: &[&str], mut sessions: Option<&mut Sessions>) {
        let Some(at) = self.holders.iter().position(|holder| holder.key == key) else {
            return;
        };
        let before = std::mem::replace(
            &mut self.holders[at].names,
            names.iter().map(|&name| name.to_owned()).collect(),
        );
        let mut changes = Vec::new();
        for topic in self.slots.iter().flatten() {
            if topic.node.is_some() {
                continue;
            }
            let name = topic.name.as_str();
            let (was, is) = (before.iter().any(|n| n == name), names.contains(&name));
            if was != is {
                changes.push((topic.id, is));
            }
        }
        for (id, is) in changes {
            let Some(topic) = self.get_mut(id) else {
                continue;
            };
            topic.held = if is {
                topic.held + 1
            } else {
                topic.held.saturating_sub(1)
            };
            told(topic, sessions.as_deref_mut());
        }
    }

    /// Takes away the holder `key` and everything it holds.
    pub fn remove_holder(&mut self, key: u32, sessions: Option<&mut Sessions>) {
        self.hold(key, &[], sessions);
        self.holders.retain(|holder| holder.key != key);
    }

    /// How many holders hold this board's topic `name`.
    pub(super) fn holding(&self, name: &str) -> u32 {
        self.holders
            .iter()
            .filter(|holder| holder.names.iter().any(|n| n == name))
            .count() as u32
    }
}

/// Puts `topic`'s count where its publisher reads it: in the ring, and to a publisher, which
/// also reads it from a message when it was not given the ring.
fn told(topic: &mut Topic, sessions: Option<&mut Sessions>) {
    topic.epoch += 1;
    let count = topic.subscriber_count();
    if let Some(ring) = &topic.ring {
        ring.set_subscribers(count);
    }
    if let (Some(publisher), Some(sessions)) = (topic.publisher, sessions) {
        crate::service::tell_count(sessions, publisher, topic.id, count);
    }
}
