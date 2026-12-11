//! The publisher of one topic.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use orion_connect::{Client, ClientError};
use orion_msg_topics::{Sample as SampleMessage, SampleFlags, TopicWithdraw};
use orion_wire::kind;
use shm_ring::{FieldId, Flags, SampleTime};

use crate::TopicError;
use crate::state::State;

/// Withdraws the publisher at `index`.
pub(crate) fn withdraw(
    client: &Client,
    state: &Rc<RefCell<State>>,
    index: usize,
) -> Result<(), ClientError> {
    let (handle, open) = {
        let mut state = state.borrow_mut();
        let publisher = state.publisher_mut(index);
        if publisher.withdrawn {
            return Ok(());
        }
        let open = publisher.open;
        publisher.end();
        (publisher.handle, open)
    };
    // Not declared on this connection yet, after a reconnect: not declaring it is enough.
    let ended = if open {
        tell(client, state, index, handle)
    } else {
        Ok(())
    };
    state.borrow_mut().forget_ended(index);
    ended
}

/// Tells the comm core that the publisher at `index` is withdrawn, and hears its answer.
fn tell(
    client: &Client,
    state: &Rc<RefCell<State>>,
    index: usize,
    handle: u32,
) -> Result<(), ClientError> {
    let seq = client.send(&TopicWithdraw { handle })?;
    state.borrow_mut().publisher_mut(index).withdrawing = Some(seq);
    let answered = client.answered(seq, || {
        state.borrow().publisher(index).withdrawing.is_none()
    });
    state.borrow_mut().publisher_mut(index).withdrawing = None;
    answered
}

/// The publisher of one topic.
pub struct Publisher {
    pub(crate) client: Client,
    pub(crate) state: Rc<RefCell<State>>,
    pub(crate) index: usize,
}

impl fmt::Debug for Publisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Publisher({})", self.index)
    }
}

impl Drop for Publisher {
    /// The topic stays declared, unless it was withdrawn: then nothing is kept of it.
    fn drop(&mut self) {
        // Held by whoever is dropping this inside a look at the state: its place is kept.
        if let Ok(mut state) = self.state.try_borrow_mut() {
            state.let_go(self.index);
        }
    }
}

impl Publisher {
    /// Publishes one sample of `field`, belonging to `time`.
    ///
    /// On the board this is a write to shared memory and, for each subscriber that is asleep,
    /// one wake. It makes no system call when they are awake and allocates nothing.
    ///
    /// # Errors
    ///
    /// If the sample does not fit the declaration, or, off the board, the connection broke.
    pub fn publish(
        &mut self,
        field: FieldId,
        time: SampleTime,
        payload: &[u8],
    ) -> Result<(), TopicError> {
        self.publish_flagged(field, time, Flags::NONE, payload)
    }

    /// As [`Publisher::publish`], with flags on the sample.
    ///
    /// # Errors
    ///
    /// As [`Publisher::publish`].
    pub fn publish_flagged(
        &mut self,
        field: FieldId,
        time: SampleTime,
        flags: Flags,
        payload: &[u8],
    ) -> Result<(), TopicError> {
        let handle = {
            let mut state = self.state.borrow_mut();
            let publisher = state.publisher_mut(self.index);
            if publisher.withdrawn {
                return Err(TopicError::Withdrawn);
            }
            if let Some(writer) = &mut publisher.writer {
                writer
                    .publish(field, time, flags, payload)
                    .map_err(TopicError::Publish)?;
                for (_, bell) in &mut publisher.bells {
                    bell.ring();
                }
                return Ok(());
            }
            publisher.handle
        };
        // No ring to write: the comm core writes it for this program.
        let mut prefix = [0_u8; 32];
        let n = SampleMessage::encode_prefix(
            handle,
            field.0,
            time,
            SampleFlags(flags.0),
            payload.len(),
            &mut prefix,
        )
        // A sample's header, its length included, always fits 32 bytes.
        .map_err(|_| ClientError::Protocol("a sample's header over 32 bytes"))?;
        self.client
            .send_frame_parts(kind::TOPIC_SAMPLE, &prefix[..n], payload, &[])?;
        Ok(())
    }

    /// Withdraws the topic: its subscribers are told the publisher is gone, and it is not
    /// declared again after a reconnect. Another program may then declare it.
    ///
    /// # Errors
    ///
    /// If the comm core refuses, or the connection broke. Either way the topic is not
    /// declared again after a reconnect.
    pub fn withdraw(self) -> Result<(), ClientError> {
        withdraw(&self.client, &self.state, self.index)
    }

    /// Whether the topic was withdrawn, by [`Publisher::withdraw`] or [`Topics::withdraw`].
    #[must_use]
    pub fn withdrawn(&self) -> bool {
        self.state.borrow().publisher(self.index).withdrawn
    }

    /// The topic's number on this session.
    #[must_use]
    pub fn handle(&self) -> u32 {
        self.state.borrow().publisher(self.index).handle
    }

    /// Takes the ring's writer out, for a publisher that writes the ring some other way than
    /// [`Publisher::publish`]: a topic of shared buffers. `None` off the board, where there
    /// is no ring to write. Afterwards [`Publisher::wake`] is how subscribers are woken.
    pub fn take_writer(&mut self) -> Option<shm_ring::Writer> {
        let mut state = self.state.borrow_mut();
        let publisher = state.publisher_mut(self.index);
        publisher.taken = true;
        publisher.writer.take()
    }

    /// Rings every subscriber that is asleep. No system call for one that is awake.
    pub fn wake(&mut self) {
        for (_, bell) in &mut self.state.borrow_mut().publisher_mut(self.index).bells {
            bell.ring();
        }
    }

    /// How many subscribers the topic has. A publisher with none may as well not sample.
    #[must_use]
    pub fn subscribers(&self) -> u32 {
        let state = self.state.borrow();
        let publisher = state.publisher(self.index);
        match &publisher.writer {
            Some(writer) => writer.subscribers(),
            None => publisher.subscribers,
        }
    }

    /// What the newest subscriber asked for, as it sent it.
    pub fn with_request<R>(&self, with: impl FnOnce(&[u8]) -> R) -> R {
        with(&self.state.borrow().publisher(self.index).request)
    }

    /// Looks at what the comm core has sent: subscribers that came or went. A publisher that
    /// only publishes should call this now and then; it does not wait.
    ///
    /// # Errors
    ///
    /// If the connection broke.
    pub fn poll(&mut self) -> Result<(), TopicError> {
        Ok(self.client.drain()?)
    }
}
