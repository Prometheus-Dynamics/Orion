//! The facade's calls on topics and buffers: each one of `orion-topics` or `orion-buffers`.

#[cfg(all(feature = "buffers", target_os = "linux"))]
use crate::buffers;
use crate::topics;
use crate::{Error, Orion};

impl Orion {
    /// Declares a topic and returns its publisher.
    ///
    /// # Errors
    ///
    /// If the comm core refuses: another program publishes it, or there is no room. A topic
    /// whose subscribers start from its newest values, on a node below that feature's level, is
    /// not declared: `ClientError::Level`.
    pub fn declare(&self, topic: &topics::TopicDecl<'_>) -> Result<topics::Publisher, Error> {
        Ok(self.topics.declare(topic)?)
    }

    /// Makes a ring the program made and writes itself a topic, so that Orion's subscribers
    /// read the same ring: see [`Topics::adopt`](topics::Topics::adopt).
    ///
    /// # Errors
    ///
    /// If this session is not on the board, or the comm core refuses: a ring of another shape
    /// than `topic` is `malformed`.
    #[cfg(all(feature = "topics", target_os = "linux"))]
    pub fn adopt(
        &self,
        topic: &topics::TopicDecl<'_>,
        ring: &topics::Ring,
    ) -> Result<topics::Publisher, Error> {
        Ok(self.topics.adopt(topic, ring)?)
    }

    /// Subscribes to a topic. One nobody has declared yet is waited for.
    ///
    /// # Errors
    ///
    /// If the comm core refuses.
    #[inline(never)]
    pub fn subscribe(&self, topic: &str) -> Result<topics::Subscriber, Error> {
        Ok(self.topics.subscribe(topic, &[])?)
    }

    /// As [`Orion::subscribe`], starting with what was published before it: see
    /// [`topics::Back`]. A subscriber that asked for history and reconnects is given what it
    /// missed meanwhile, from its [`topics::Subscriber::cursor`].
    ///
    /// # Errors
    ///
    /// If the comm core refuses.
    #[inline(never)]
    pub fn subscribe_back(
        &self,
        topic: &str,
        back: &topics::Back,
    ) -> Result<topics::Subscriber, Error> {
        Ok(self.topics.subscribe_back(topic, &[], back)?)
    }

    /// Watches every topic of this board whose name starts with `prefix`, now and as they
    /// come and go, each subscribed to as it is named: see [`topics::TopicsUnder`].
    ///
    /// # Errors
    ///
    /// On a node below level 9, `ClientError::Level`, and nothing is sent. If the comm core
    /// refuses.
    pub fn watch(&self, prefix: &str) -> Result<topics::TopicsUnder, Error> {
        Ok(self.topics.watch(prefix)?)
    }

    /// As [`Orion::subscribe`], with a request that goes to the publisher unread: what this
    /// subscriber would like of it.
    ///
    /// # Errors
    ///
    /// If the comm core refuses.
    pub fn subscribe_asking(
        &self,
        topic: &str,
        request: &[u8],
    ) -> Result<topics::Subscriber, Error> {
        Ok(self.topics.subscribe(topic, request)?)
    }

    /// Declares a topic of frames over `pool` and returns its publisher.
    ///
    /// # Errors
    ///
    /// If this session is not on the board, or the comm core refuses.
    #[cfg(all(feature = "buffers", target_os = "linux"))]
    pub fn declare_buffers(
        &self,
        name: &str,
        history: u32,
        max_meta: u32,
        pool: buffers::Pool,
    ) -> Result<buffers::BufferPublisher, Error> {
        Ok(self.buffers.declare(name, history, max_meta, pool)?)
    }

    /// Makes a ring and pool the program made and writes itself a topic of frames: see
    /// [`Buffers::adopt`](buffers::Buffers::adopt).
    ///
    /// # Errors
    ///
    /// If this session is not on the board, or the comm core refuses.
    #[cfg(all(feature = "buffers", target_os = "linux"))]
    pub fn adopt_buffers(
        &self,
        name: &str,
        history: u32,
        max_meta: u32,
        ring: &topics::Ring,
        pool: &buffers::Pool,
        reader_slots: u64,
    ) -> Result<buffers::AdoptedBuffers, Error> {
        Ok(self
            .buffers
            .adopt(name, history, max_meta, ring, pool, reader_slots)?)
    }

    /// Subscribes to a topic of frames.
    ///
    /// # Errors
    ///
    /// If this session is not on the board, or the comm core refuses.
    #[cfg(all(feature = "buffers", target_os = "linux"))]
    pub fn subscribe_buffers(
        &self,
        topic: &str,
        request: &[u8],
        limits: buffers::HoldLimits,
    ) -> Result<buffers::BufferSubscriber, Error> {
        Ok(self.buffers.subscribe(topic, request, limits)?)
    }
}
