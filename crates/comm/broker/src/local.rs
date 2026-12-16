//! Writing a topic's ring from inside the comm core: for a publisher that cannot map shared
//! memory, and for the comm core's own topics.

use std::cell::RefCell;
use std::rc::Rc;

use orion_msg_topics::{Declare, Field, FieldType, OnSubscribe};
use orion_server::{Error, Sessions};
use orion_types::TopicName;
use orion_wire::List;
use orion_wire::body::encode_fields;
use shm_ring::{FieldId, Flags, SampleTime, Spec, Writer};
use shm_ring_doorbell::Bell;

use crate::topics::{Topic, TopicId, Topics};

/// The writer of a topic's ring and its subscribers' doorbells, as of one epoch of the topic.
pub struct Writing {
    /// The topic.
    pub topic: TopicId,
    /// The epoch this was made at. When the topic's moves on, make another.
    pub epoch: u64,
    writer: Writer,
    bells: Vec<Bell>,
    offboard_wake: Option<Rc<dyn Fn()>>,
}

impl std::fmt::Debug for Writing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writing")
            .field("topic", &self.topic)
            .field("epoch", &self.epoch)
            .field("bells", &self.bells.len())
            .field("offboard_wake", &self.offboard_wake.is_some())
            .finish()
    }
}

impl Writing {
    /// A writer for `topic` as it is now.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] if the topic has no ring, [`Error::Internal`] if the ring can't be
    /// mapped.
    pub fn new(topic: &Topic) -> Result<Self, Error> {
        let ring = topic.ring.as_ref().ok_or(Error::NotFound)?;
        let writer = ring.writer().map_err(|_| Error::Internal)?;
        // Off-board subscribers all share one `Outbound` task on this thread. When an
        // in-process wake callback is wired, wake it directly with zero eventfd syscalls and
        // zero dup'd FDs/mmaps; otherwise attach the shared offboard doorbell at most once.
        let mut offboard_wake: Option<Rc<dyn Fn()>> = None;
        let mut offboard_attached = false;
        let bells = topic
            .subscribers
            .iter()
            .filter_map(|subscription| {
                if !subscription.shared {
                    if let Some(wake) = &topic.offboard_wake {
                        if offboard_wake.is_none() {
                            offboard_wake = Some(Rc::clone(wake));
                        }
                        return None;
                    }
                    if offboard_attached {
                        return None;
                    }
                    offboard_attached = true;
                }
                let (eventfd, page) = subscription.bell.as_ref()?;
                Bell::attach(eventfd.try_clone().ok()?, page.try_clone().ok()?).ok()
            })
            .chain(topic.wakers.iter().filter_map(|(_, eventfd, page)| {
                Bell::attach(eventfd.try_clone().ok()?, page.try_clone().ok()?).ok()
            }))
            .collect();
        Ok(Self {
            topic: topic.id,
            epoch: topic.epoch,
            writer,
            bells,
            offboard_wake,
        })
    }

    /// Writes one sample. Does not wake anyone: call [`Writing::wake`] after the last one.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] if the field or the size is outside the declaration.
    pub fn publish(
        &mut self,
        field: FieldId,
        time: SampleTime,
        flags: Flags,
        payload: &[u8],
    ) -> Result<(), Error> {
        self.writer
            .publish(field, time, flags, payload)
            .map(|_| ())
            .map_err(|_| Error::Malformed)
    }

    /// Rings every subscriber that is asleep.
    pub fn wake(&mut self) {
        if let Some(wake) = &self.offboard_wake {
            wake();
        }
        for bell in &mut self.bells {
            bell.ring();
        }
    }
}

/// A topic the comm core publishes itself. Dropping it withdraws the topic and frees its ring.
#[derive(Debug)]
pub struct LocalPublisher {
    topics: Rc<RefCell<Topics>>,
    id: TopicId,
    writing: Option<Writing>,
    withdrawn: bool,
}

impl Drop for LocalPublisher {
    fn drop(&mut self) {
        if !self.withdrawn {
            self.withdrawn = true;
            self.writing = None;
            self.topics.borrow_mut().withdraw_internal(self.id);
        }
    }
}

impl LocalPublisher {
    /// A publisher for the internal topic `id`.
    #[must_use]
    pub const fn new(topics: Rc<RefCell<Topics>>, id: TopicId) -> Self {
        Self {
            topics,
            id,
            writing: None,
            withdrawn: false,
        }
    }

    /// Declares a topic the comm core publishes itself and returns its publisher. `fields` are
    /// name, type and unit; every field keeps `history` values of up to `max_payload` bytes.
    ///
    /// # Errors
    ///
    /// As [`Topics::declare_internal`], and [`Error::Malformed`] for a name that is not one.
    pub fn declare(
        topics: &Rc<RefCell<Topics>>,
        name: &str,
        fields: &[(&str, FieldType, &str)],
        history: u32,
        max_payload: u32,
    ) -> Result<Self, Error> {
        Self::declare_telling(topics, name, fields, history, max_payload, None)
    }

    /// As [`LocalPublisher::declare`], notifying waiting subscribers and watchers when
    /// `sessions` is given.
    ///
    /// # Errors
    ///
    /// As [`LocalPublisher::declare`].
    pub fn declare_telling(
        topics: &Rc<RefCell<Topics>>,
        name: &str,
        fields: &[(&str, FieldType, &str)],
        history: u32,
        max_payload: u32,
        sessions: Option<&mut Sessions>,
    ) -> Result<Self, Error> {
        let name: TopicName = name.parse()?;
        let fields: Vec<Field<'_>> = fields
            .iter()
            .map(|(name, ty, unit)| Field {
                name,
                ty: *ty,
                unit,
                type_name: "",
            })
            .collect();
        let declare = Declare {
            topic: name.clone(),
            fields: List::new(&fields),
            history,
            expiry_ms: 0,
            max_payload,
            on_subscribe: OnSubscribe::FromNow,
        };
        let mut bytes = vec![0_u8; 64 + fields.len() * 96];
        let len = encode_fields(&declare, &mut bytes)?;
        let spec = Spec {
            fields: fields.len() as u32,
            history,
            max_payload,
            expiry_ms: 0,
        };
        let id = match sessions {
            Some(sessions) => topics.borrow_mut().declare_internal_telling(
                &name,
                &bytes[..len],
                &spec,
                sessions,
            )?,
            None => topics
                .borrow_mut()
                .declare_internal(&name, &bytes[..len], &spec)?,
        };
        Ok(Self::new(topics.clone(), id))
    }

    /// Withdraws this topic and tells active subscribers and prefix watchers.
    pub fn withdraw(mut self, sessions: &mut Sessions) {
        if !self.withdrawn {
            self.withdrawn = true;
            self.writing = None;
            self.topics
                .borrow_mut()
                .withdraw_internal_telling(self.id, sessions);
        }
    }

    /// The topic.
    #[must_use]
    pub const fn id(&self) -> TopicId {
        self.id
    }

    /// How many subscribers the topic has.
    #[must_use]
    pub fn subscribers(&self) -> u32 {
        self.topics
            .borrow()
            .get(self.id)
            .map_or(0, Topic::subscriber_count)
    }

    /// Publishes `samples` (field and payload, all at `time`) and wakes sleeping subscribers.
    ///
    /// Must not be called from inside a [`crate::TopicWatch`]: the table is in use there.
    ///
    /// # Errors
    ///
    /// As [`Writing::new`] and [`Writing::publish`].
    pub fn publish(&mut self, time: SampleTime, samples: &[(FieldId, &[u8])]) -> Result<(), Error> {
        let topics = self.topics.borrow();
        let topic = topics.get(self.id).ok_or(Error::NotFound)?;
        if self
            .writing
            .as_ref()
            .is_none_or(|writing| writing.epoch != topic.epoch)
        {
            self.writing = Some(Writing::new(topic)?);
        }
        drop(topics);
        let writing = self.writing.as_mut().ok_or(Error::Internal)?;
        for (field, payload) in samples {
            writing.publish(*field, time, Flags::NONE, payload)?;
        }
        writing.wake();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BrokerConfig;

    #[test]
    fn dropping_a_local_publisher_frees_its_ring_and_allows_redeclare() {
        let topics = Rc::new(RefCell::new(Topics::new(
            "board".parse().expect("node"),
            BrokerConfig::default(),
        )));
        let first =
            LocalPublisher::declare(&topics, "nt4.in", &[("a", FieldType::Float, "")], 4, 8)
                .expect("first declare");
        assert!(topics.borrow().bytes() > 0);
        // While held, redeclaring the same name fails with AlreadyExists.
        assert_eq!(
            LocalPublisher::declare(&topics, "nt4.in", &[("a", FieldType::Float, "")], 4, 8)
                .unwrap_err(),
            Error::AlreadyExists
        );
        drop(first);
        assert_eq!(topics.borrow().bytes(), 0);
        assert!(
            topics
                .borrow()
                .find(&"nt4.in".parse().expect("name"))
                .is_none()
        );
        // Redeclaring with a new schema succeeds cleanly.
        let mut second = LocalPublisher::declare(
            &topics,
            "nt4.in",
            &[("a", FieldType::Bool, ""), ("b", FieldType::Int, "")],
            4,
            16,
        )
        .expect("redeclare");
        second
            .publish(SampleTime::now(), &[(FieldId(0), &[1])])
            .expect("publish after redeclare");
    }
}
