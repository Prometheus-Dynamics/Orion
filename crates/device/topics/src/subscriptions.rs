//! Subscribing to topics from a microcontroller.
//!
//! A firmware describes the topics it listens to once, as constants, and [`Subscriptions`]
//! does the rest: it subscribes to each when a session starts, asks again if no answer comes,
//! tracks waiting/live/gone transitions, and hands out arriving samples borrowed straight from
//! the receive buffer with no allocation.

use orion_device_core::codec::{Reader, Writer};
use orion_device_core::{Link, Request, Requests};
use orion_msg_topics::{SampleFlags, TopicStatus};
use orion_wire::{FrameView, kind};

/// One topic a device subscribes to, kept in flash as a constant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscribeSpec {
    /// The node that holds the topic, or `None` for the host this device is connected to.
    pub node: Option<&'static str>,
    /// The topic's name.
    pub topic: &'static str,
    /// Passed to the publisher unread when subscribing. Empty for none.
    pub request: &'static [u8],
}

impl SubscribeSpec {
    /// Subscribes to `topic` on the connected host, with no request payload.
    #[must_use]
    pub const fn new(topic: &'static str) -> Self {
        Self {
            node: None,
            topic,
            request: &[],
        }
    }

    /// Subscribes to `topic` on another node `node`, with no request payload.
    #[must_use]
    pub const fn on(node: &'static str, topic: &'static str) -> Self {
        Self {
            node: Some(node),
            topic,
            request: &[],
        }
    }

    /// Attaches an opaque request payload passed unread to the publisher.
    #[must_use]
    pub const fn with_request(mut self, request: &'static [u8]) -> Self {
        self.request = request;
        self
    }

    /// Writes the subscribe body's payload into `out` and says how long it is, or `None`
    /// if it does not fit.
    pub(crate) fn write_subscribe(&self, out: &mut [u8]) -> Option<usize> {
        let mut w = Writer::new(out);
        match self.node {
            Some(node) => {
                w.u8(1).bytes(node.as_bytes());
            }
            None => {
                w.u8(0);
            }
        }
        w.bytes(self.topic.as_bytes())
            .bytes(self.request)
            // Devices have no shared-memory buffer pool: zero means no hold limits.
            .varint(0)
            .varint(0)
            .finish()
    }
}

/// Where one subscription stands in this session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionState {
    /// Not subscribed in this session, or subscribed with no answer yet.
    Subscribing(Request),
    /// The host took the subscription.
    Subscribed {
        /// The host's number for it, which arriving samples carry.
        handle: u32,
        /// Whether a publisher is live, gone, or has not declared the topic yet.
        status: TopicStatus,
    },
    /// The host said no, with an error code. It is not asked again in this session.
    Refused {
        /// The error's code.
        code: u16,
    },
}

/// One sample that arrived for a subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sample<'a> {
    /// Its index in the subscription list.
    pub topic: usize,
    /// The field's number.
    pub field: u16,
    /// When it was taken, in nanoseconds on the host's clock.
    pub time_ns: u64,
    /// Its flags.
    pub flags: SampleFlags,
    /// The raw payload bytes, borrowed from the receive buffer.
    pub payload: &'a [u8],
}

impl<'a> Sample<'a> {
    /// Reads a `Float` field's payload (8 bytes little-endian).
    #[must_use]
    pub fn as_f64(&self) -> Option<f64> {
        let bytes: [u8; 8] = self.payload.try_into().ok()?;
        Some(f64::from_le_bytes(bytes))
    }

    /// Reads an `Int` field's payload (8 bytes little-endian).
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        let bytes: [u8; 8] = self.payload.try_into().ok()?;
        Some(i64::from_le_bytes(bytes))
    }

    /// Reads a `Bool` field's payload (1 byte, 0 or 1).
    #[must_use]
    pub const fn as_bool(&self) -> Option<bool> {
        match self.payload {
            [0] => Some(false),
            [1] => Some(true),
            _ => None,
        }
    }

    /// Reads a `Text` field's payload as UTF-8.
    #[must_use]
    pub fn as_str(&self) -> Option<&'a str> {
        core::str::from_utf8(self.payload).ok()
    }
}

/// What a frame from the host meant to the subscriptions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionHeard<'a> {
    /// Not about a subscription of this device: for another layer.
    Other,
    /// The host opened subscription `topic`.
    Open {
        /// Its index in the subscription list.
        topic: usize,
    },
    /// The host reported the status of subscription `topic`.
    State {
        /// Its index in the subscription list.
        topic: usize,
        /// Where the topic stands now.
        status: TopicStatus,
    },
    /// The host refused subscription `topic`.
    Refused {
        /// Its index in the subscription list.
        topic: usize,
        /// The error's code.
        code: u16,
    },
    /// A sample arrived for one of this device's subscriptions.
    Sample(Sample<'a>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Slot {
    handle: u32,
    request_seq: u16,
    status: TopicStatus,
}

/// The subscriptions of a device, `N` of them.
#[derive(Debug)]
pub struct Subscriptions<const N: usize> {
    specs: &'static [SubscribeSpec],
    subscribed: Requests<N>,
    slots: [Option<Slot>; N],
    last_topic: usize,
}

impl<const N: usize> Subscriptions<N> {
    /// Subscriptions that have not been asked yet.
    #[must_use]
    pub const fn new(specs: &'static [SubscribeSpec; N]) -> Self {
        Self::from_slice(specs)
    }

    /// Subscriptions from a slice, up to `N` of them; any after the `N`th are left out.
    #[must_use]
    pub const fn from_slice(specs: &'static [SubscribeSpec]) -> Self {
        Self {
            specs,
            subscribed: Requests::new(),
            slots: [None; N],
            last_topic: 0,
        }
    }

    /// Where subscription `topic` stands.
    #[must_use]
    pub fn state(&self, topic: usize) -> Option<SubscriptionState> {
        let request = self.subscribed.get(topic)?;
        Some(match (request, self.slots.get(topic).copied().flatten()) {
            (Request::Answered, Some(slot)) => SubscriptionState::Subscribed {
                handle: slot.handle,
                status: slot.status,
            },
            (Request::Refused { code }, _) => SubscriptionState::Refused { code },
            (request, _) => SubscriptionState::Subscribing(request),
        })
    }

    /// The status of subscription `topic`, once the host has taken it.
    #[must_use]
    pub fn status(&self, topic: usize) -> Option<TopicStatus> {
        self.slots
            .get(topic)
            .copied()
            .flatten()
            .map(|slot| slot.status)
    }

    /// Subscribes to what is not subscribed in this session, and asks again for what went
    /// unanswered for [`crate::RETRY_MS`], one frame a call while the link has room. A new
    /// session starts every subscription over. Call it after [`Link::poll`], with the same
    /// counter.
    pub fn poll<const TX: usize>(&mut self, link: &mut Link<TX>, now_ms: u32) {
        let specs = self.specs;
        let new_session =
            self.subscribed
                .poll(link, now_ms, kind::TOPIC_SUBSCRIBE, |topic, out| {
                    specs.get(topic)?.write_subscribe(out)
                });
        if new_session {
            self.slots = [None; N];
        }
    }

    /// Reads a frame the session did not take: an open answer, a state update, a refusal,
    /// or an incoming sample.
    pub fn handle<'a>(&mut self, frame: &FrameView<'a>) -> SubscriptionHeard<'a> {
        let mut r = Reader::new(frame.payload());
        match frame.kind() {
            kind::TOPIC_OPENED => {
                let (Some(seq), Some(handle)) = (r.u16(), r.u32()) else {
                    return SubscriptionHeard::Other;
                };
                if let Some(topic) = self.subscribed.answer(seq) {
                    if let Some(slot) = self.slots.get_mut(topic) {
                        *slot = Some(Slot {
                            handle,
                            request_seq: seq,
                            status: TopicStatus::Live,
                        });
                    }
                    return SubscriptionHeard::Open { topic };
                }
                // A subscription that began as `Waiting` receives `TOPIC_OPENED` with its
                // original `request_seq` once a publisher declares the topic.
                for (topic, slot) in self.slots.iter_mut().enumerate() {
                    if let Some(existing) = slot
                        && existing.handle == handle
                        && existing.request_seq == seq
                    {
                        existing.status = TopicStatus::Live;
                        return SubscriptionHeard::Open { topic };
                    }
                }
                SubscriptionHeard::Other
            }
            kind::TOPIC_STATE => {
                let (Some(seq), Some(handle), Some(code)) = (r.u16(), r.u32(), r.u8()) else {
                    return SubscriptionHeard::Other;
                };
                let status = TopicStatus::from_code(code);
                if seq != 0
                    && let Some(topic) = self.subscribed.answer(seq)
                {
                    if let Some(slot) = self.slots.get_mut(topic) {
                        *slot = Some(Slot {
                            handle,
                            request_seq: seq,
                            status,
                        });
                    }
                    return SubscriptionHeard::State { topic, status };
                }
                for (topic, slot) in self.slots.iter_mut().enumerate() {
                    if let Some(existing) = slot
                        && existing.handle == handle
                    {
                        existing.status = status;
                        return SubscriptionHeard::State { topic, status };
                    }
                }
                SubscriptionHeard::Other
            }
            kind::REFUSAL => {
                let (Some(seq), Some(code)) = (r.u16(), r.u16()) else {
                    return SubscriptionHeard::Other;
                };
                match self.subscribed.refuse(seq, code) {
                    Some(topic) => SubscriptionHeard::Refused { topic, code },
                    None => SubscriptionHeard::Other,
                }
            }
            kind::TOPIC_SAMPLE => {
                let (Some(handle), Some(field), Some(time_ns), Some(flags), Some(payload)) =
                    (r.u32(), r.u16(), r.varint(), r.u8(), r.bytes())
                else {
                    return SubscriptionHeard::Other;
                };
                if let Some(Some(existing)) = self.slots.get(self.last_topic)
                    && existing.handle == handle
                {
                    return SubscriptionHeard::Sample(Sample {
                        topic: self.last_topic,
                        field,
                        time_ns,
                        flags: SampleFlags(flags),
                        payload,
                    });
                }
                for (topic, slot) in self.slots.iter().enumerate() {
                    if let Some(existing) = slot
                        && existing.handle == handle
                    {
                        self.last_topic = topic;
                        return SubscriptionHeard::Sample(Sample {
                            topic,
                            field,
                            time_ns,
                            flags: SampleFlags(flags),
                            payload,
                        });
                    }
                }
                SubscriptionHeard::Other
            }
            _ => SubscriptionHeard::Other,
        }
    }
}
