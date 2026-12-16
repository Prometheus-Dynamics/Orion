//! The names of the topics under a prefix: told to a session that watches the prefix, now and
//! as topics are declared and their publishers go. Only names: a session that wants a topic's
//! samples subscribes to it, under its own check.

use orion_msg_topics::{TopicAnnounce, TopicState, TopicStatus, TopicWatch};
use orion_server::{Cx, Delivery, Error, SessionId, Sessions};

use crate::topics::{Topic, TopicId, Topics};

/// Whether `topic` is one a watch names: this board's, with something publishing it. A topic
/// only waited for has neither.
fn named(topic: &Topic) -> bool {
    topic.node.is_none() && (topic.publisher.is_some() || topic.internal)
}

/// Starts or ends the caller's watch on a prefix. Starting it names each topic under the prefix
/// now; both are answered with a [`TopicState`] that names the request.
pub(crate) fn watch(
    topics: &mut Topics,
    cx: &mut Cx<'_>,
    watch: &TopicWatch<'_>,
) -> Result<(), Error> {
    let from = cx.from();
    let had = topics
        .prefixes
        .iter()
        .position(|(session, prefix)| *session == from && prefix == watch.prefix);
    match (watch.end, had) {
        (true, Some(at)) => {
            topics.prefixes.swap_remove(at);
        }
        (true, None) => return Err(Error::NotFound),
        (false, Some(_)) => {}
        (false, None) => topics.prefixes.push((from, watch.prefix.to_owned())),
    }
    if !watch.end {
        let sessions = cx.sessions();
        for topic in topics.iter().filter(|topic| named(topic)) {
            if topic.name.as_str().starts_with(watch.prefix) {
                let announce = TopicAnnounce {
                    name: topic.name.as_str(),
                    present: true,
                };
                sessions.send(from, &announce, Delivery::Must)?;
            }
        }
    }
    cx.reply(&TopicState {
        request_seq: cx.request_seq(),
        handle: 0,
        status: TopicStatus::Live,
    })
}

/// Tells each session watching a prefix of topic `id`'s name that it was declared (`present`)
/// or that its publisher went. A session watching two prefixes of it is told once.
pub(crate) fn announce(topics: &Topics, sessions: &mut Sessions, id: TopicId, present: bool) {
    let Some(topic) = topics.get(id).filter(|topic| topic.node.is_none()) else {
        return;
    };
    let name = topic.name.as_str();
    let mut told: Vec<SessionId> = Vec::new();
    for (session, prefix) in &topics.prefixes {
        if name.starts_with(prefix.as_str()) && !told.contains(session) {
            told.push(*session);
            let _ = sessions.send(*session, &TopicAnnounce { name, present }, Delivery::Must);
        }
    }
}

/// Forgets every watch of `session`, whose session ended.
pub(crate) fn closed(topics: &mut Topics, session: SessionId) {
    topics.prefixes.retain(|(watcher, _)| *watcher != session);
}
