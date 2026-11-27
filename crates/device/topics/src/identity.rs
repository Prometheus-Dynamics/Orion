//! Zero-alloc `#![no_std]` automatic [`NodeDescriptor`] announcer for microcontrollers.
//!
//! [`IdentityAnnouncer`] automatically publishes the device's 48-byte [`NodeDescriptor`] as soon
//! as a [`Link`] session opens or reconnects, whenever firmware/capability/stream fields change
//! at run time, and optionally on a periodic re-announce cadence.
//!
//! - **Zero heap allocation, `const fn new()`**
//! - **Zero `busy_drops`:** checks [`Link::is_free`] before encoding directly into the link buffer.
//! - **Zero soft-float, zero 64-bit division.**

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::identity::{DESCRIPTOR_LEN, NodeDescriptor};

use crate::{PublishError, TopicState, Topics};

/// Scheduling configuration for [`IdentityAnnouncer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdentityAnnounceConfig {
    /// Optional periodic re-announce cadence in milliseconds (`0` = announce only on session
    /// open/reconnect and explicit descriptor updates).
    pub reannounce_ms: u32,
}

impl IdentityAnnounceConfig {
    /// Default configuration: announce immediately on session open/reconnect, subscriber demand
    /// increase, and descriptor updates, plus a 1 Hz (`1_000` ms) soft-state re-announce so
    /// late-attaching host directories always discover already-booted nodes.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            reannounce_ms: 1_000,
        }
    }
}

impl Default for IdentityAnnounceConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters kept by [`IdentityAnnouncer`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IdentityAnnouncerStats {
    /// Total descriptor announcements staged onto a [`Link`].
    pub announces_sent: u32,
    /// Link session transitions observed.
    pub session_resets: u32,
}

impl IdentityAnnouncerStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            announces_sent: 0,
            session_resets: 0,
        }
    }
}

/// Automatic `#![no_std]` [`NodeDescriptor`] publisher backed by a topic field.
#[derive(Debug)]
pub struct IdentityAnnouncer {
    descriptor: NodeDescriptor,
    cfg: IdentityAnnounceConfig,
    session: Option<u32>,
    last_subs: u32,
    due_now: bool,
    next_due_ms: u32,
    stats: IdentityAnnouncerStats,
}

impl IdentityAnnouncer {
    /// Creates an announcer for `descriptor` that announces on session open/reconnect and updates.
    #[must_use]
    pub const fn new(descriptor: NodeDescriptor) -> Self {
        Self::with_config(descriptor, IdentityAnnounceConfig::new())
    }

    /// Creates an announcer with explicit [`IdentityAnnounceConfig`].
    #[must_use]
    pub const fn with_config(descriptor: NodeDescriptor, cfg: IdentityAnnounceConfig) -> Self {
        Self {
            descriptor,
            cfg,
            session: None,
            last_subs: 0,
            due_now: true,
            next_due_ms: 0,
            stats: IdentityAnnouncerStats::new(),
        }
    }

    /// Current descriptor being announced.
    #[must_use]
    pub const fn descriptor(&self) -> NodeDescriptor {
        self.descriptor
    }

    /// Cumulative counters.
    #[must_use]
    pub const fn stats(&self) -> IdentityAnnouncerStats {
        self.stats
    }

    /// Resets cumulative counters without altering announcement state.
    pub fn reset_stats(&mut self) {
        self.stats = IdentityAnnouncerStats::new();
    }

    /// Requests an immediate announcement on the next [`Self::poll`].
    pub fn trigger_now(&mut self) {
        self.due_now = true;
    }

    /// Replaces the descriptor and schedules an immediate re-announcement if it changed.
    pub fn set_descriptor(&mut self, descriptor: NodeDescriptor) {
        if self.descriptor != descriptor {
            self.descriptor = descriptor;
            self.due_now = true;
        }
    }

    /// Updates `firmware_version` and `ofw1_hash` and triggers an immediate announcement if changed.
    pub fn set_firmware(&mut self, version: u32, ofw1_hash: u32) {
        if self.descriptor.firmware_version != version || self.descriptor.ofw1_hash != ofw1_hash {
            self.descriptor.firmware_version = version;
            self.descriptor.ofw1_hash = ofw1_hash;
            self.due_now = true;
        }
    }

    /// Updates `cap_bits` and triggers an immediate announcement if changed.
    pub fn set_caps(&mut self, cap_bits: u32) {
        if self.descriptor.cap_bits != cap_bits {
            self.descriptor.cap_bits = cap_bits;
            self.due_now = true;
        }
    }

    /// Updates primary stream dimensions and FourCC and triggers an immediate announcement if
    /// changed.
    pub fn set_stream(&mut self, width: u16, height: u16, fourcc: [u8; 4]) {
        if self.descriptor.stream_w != width
            || self.descriptor.stream_h != height
            || self.descriptor.fourcc != fourcc
        {
            self.descriptor.stream_w = width;
            self.descriptor.stream_h = height;
            self.descriptor.fourcc = fourcc;
            self.due_now = true;
        }
    }

    /// Whether an announcement is due at monotonic `now_ms`.
    #[must_use]
    pub const fn is_due(&self, now_ms: u32) -> bool {
        self.due_now
            || (self.cfg.reannounce_ms > 0 && (now_ms.wrapping_sub(self.next_due_ms) as i32) >= 0)
    }

    /// Stages the 48-byte [`NodeDescriptor`] onto `link` as one sample of `(topic, field)` at
    /// `host_time_ns` when due, `topic` is open, and `link.is_free()`.
    ///
    /// Automatically triggers on every new [`Link::session`] (open or reconnect). Never
    /// increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is invalid, refused, or the descriptor fails validation.
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        let cur_session = link.session();
        if cur_session != self.session {
            let had = self.session.is_some();
            self.session = cur_session;
            self.last_subs = 0;
            if had {
                self.stats.session_resets = self.stats.session_resets.wrapping_add(1);
            }
            if cur_session.is_some() {
                self.due_now = true;
            }
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if subscribers > self.last_subs {
                    self.due_now = true;
                }
                self.last_subs = subscribers;
            }
        }
        if !self.is_due(now_ms) {
            return Ok(false);
        }
        if !link.is_free() {
            return Ok(false);
        }
        let desc = self.descriptor;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            DESCRIPTOR_LEN,
            |dst| desc.encode(dst).map(|_| ()),
        )?;
        self.due_now = false;
        if self.cfg.reannounce_ms > 0 {
            self.next_due_ms = now_ms.wrapping_add(self.cfg.reannounce_ms);
        }
        self.stats.announces_sent = self.stats.announces_sent.wrapping_add(1);
        Ok(true)
    }
}
