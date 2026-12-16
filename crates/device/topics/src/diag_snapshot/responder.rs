//! Node-side zero-alloc `#![no_std]` binary diagnostic snapshot responder
//! ([`DiagNodeResponder`]).

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::diag_snapshot::{
    DIAG_KIND_COUNT, DIAG_REPLY_MAX_PAYLOAD, DQ_FLAG_REQUIRE_FRESH, DiagQueryFrame, DiagReplyFrame,
    DiagReplyStatus, DiagSnapshotError, DiagSnapshotKind,
};

use crate::{PublishError, TopicState, Topics};

const REPLY_RING_CAP: usize = 16;
const REPLY_RING_MASK: usize = REPLY_RING_CAP - 1;

#[derive(Clone, Copy, Debug)]
struct KindSlot {
    status: DiagReplyStatus,
    payload_len: u16,
    payload: [u8; DIAG_REPLY_MAX_PAYLOAD],
}

impl KindSlot {
    const fn unsupported() -> Self {
        Self {
            status: DiagReplyStatus::Unsupported,
            payload_len: 0,
            payload: [0; DIAG_REPLY_MAX_PAYLOAD],
        }
    }
}

/// Outcome returned by [`DiagNodeResponder::handle_query_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagQueryOutcome {
    /// Query matched this node (unicast or broadcast) and a `"DR"` reply was queued.
    Replied {
        /// Original requester node ID.
        requester_id: u32,
        /// Correlated query sequence.
        query_seq: u32,
        /// Queried kind.
        kind: DiagSnapshotKind,
        /// Reply status emitted.
        status: DiagReplyStatus,
    },
    /// Valid query addressed to a different unicast target node (ignored).
    OtherTarget {
        /// Unicast target ID inside the query.
        target_node_id: u32,
    },
}

/// Cumulative counters kept by [`DiagNodeResponder`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiagResponderStats {
    /// Total queries answered for this node.
    pub queries_answered: u32,
    /// Total malformed or bad-CRC `"DQ"` frames rejected fail-closed.
    pub queries_bad: u32,
    /// Total `"DR"` v1 replies published onto a [`Link`].
    pub replies_sent: u32,
    /// Total publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` node-side `"DQ"` responder storing per-kind `0..=128 B` binary
/// diagnostic snapshots inline.
#[derive(Clone, Debug)]
pub struct DiagNodeResponder {
    node_id: u32,
    kinds: [KindSlot; DIAG_KIND_COUNT],
    reply_ring: [Option<DiagReplyFrame>; REPLY_RING_CAP],
    reply_head: usize,
    reply_len: usize,
    stats: DiagResponderStats,
}

impl DiagNodeResponder {
    /// Creates a responder for `node_id` (`!= 0`), defaulting all kinds to `Unsupported`.
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            kinds: [KindSlot::unsupported(); DIAG_KIND_COUNT],
            reply_ring: [None; REPLY_RING_CAP],
            reply_head: 0,
            reply_len: 0,
            stats: DiagResponderStats {
                queries_answered: 0,
                queries_bad: 0,
                replies_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Node identifier.
    #[must_use]
    pub const fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Cumulative responder statistics.
    #[must_use]
    pub const fn stats(&self) -> DiagResponderStats {
        self.stats
    }

    /// Updates the cached binary snapshot for `kind` (`status` + `0..=128 B` payload).
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError::PayloadTooLarge`] if `payload.len() > 128`.
    pub fn set_snapshot(
        &mut self,
        kind: DiagSnapshotKind,
        status: DiagReplyStatus,
        payload: &[u8],
    ) -> Result<(), DiagSnapshotError> {
        if payload.len() > DIAG_REPLY_MAX_PAYLOAD {
            return Err(DiagSnapshotError::PayloadTooLarge(payload.len()));
        }
        let slot = &mut self.kinds[kind.index()];
        slot.status = status;
        slot.payload_len = payload.len() as u16;
        slot.payload[..payload.len()].copy_from_slice(payload);
        Ok(())
    }

    /// Updates only the status of `kind` (e.g. `Busy`, `Stale`, `Unsupported`, or back to `Ok`).
    pub fn set_status(&mut self, kind: DiagSnapshotKind, status: DiagReplyStatus) {
        self.kinds[kind.index()].status = status;
    }

    /// Decodes a raw `"DQ"` v1 query fail-closed and enqueues a `"DR"` v1 reply when targeted
    /// (unicast match or `0xFFFF` broadcast).
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] on bad length, magic, version, or CRC-32C mismatch.
    pub fn handle_query_bytes(
        &mut self,
        raw: &[u8],
    ) -> Result<DiagQueryOutcome, DiagSnapshotError> {
        let q = match DiagQueryFrame::decode(raw) {
            Ok(q) => q,
            Err(e) => {
                self.stats.queries_bad = self.stats.queries_bad.wrapping_add(1);
                return Err(e);
            }
        };
        if !q.is_broadcast() && q.target_node_id != self.node_id {
            return Ok(DiagQueryOutcome::OtherTarget {
                target_node_id: q.target_node_id,
            });
        }

        let slot = &self.kinds[q.kind.index()];
        let status = match slot.status {
            DiagReplyStatus::Stale
                if (q.flags & DQ_FLAG_REQUIRE_FRESH) == 0 && slot.payload_len > 0 =>
            {
                DiagReplyStatus::Ok
            }
            other => other,
        };
        let payload = if matches!(status, DiagReplyStatus::Ok | DiagReplyStatus::Stale) {
            &slot.payload[..(slot.payload_len as usize).min(DIAG_REPLY_MAX_PAYLOAD)]
        } else {
            &[]
        };

        let reply = DiagReplyFrame::new(
            self.node_id,
            q.requester_id,
            q.query_seq,
            q.kind,
            status,
            payload,
        )?;
        self.enqueue_reply(reply);
        self.stats.queries_answered = self.stats.queries_answered.wrapping_add(1);
        Ok(DiagQueryOutcome::Replied {
            requester_id: q.requester_id,
            query_seq: q.query_seq,
            kind: q.kind,
            status,
        })
    }

    /// Pops the next queued `"DR"` v1 reply without publishing (useful for unit tests).
    pub fn pop_reply(&mut self) -> Option<DiagReplyFrame> {
        if self.reply_len == 0 {
            return None;
        }
        let item = self.reply_ring[self.reply_head].take();
        self.reply_head = (self.reply_head + 1) & REPLY_RING_MASK;
        self.reply_len -= 1;
        item
    }

    /// Publishes the next queued `"DR"` v1 reply onto `topics` / `link` with zero heap allocations.
    /// Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_reply<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        if self.reply_len == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let Some(reply) = self.reply_ring[self.reply_head] else {
            return Ok(false);
        };
        let wire_len = reply.wire_len();
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            wire_len,
            |dst| reply.encode(dst).ok().map(|_| ()),
        )?;
        let _ = self.pop_reply();
        self.stats.replies_sent = self.stats.replies_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_reply(&mut self, reply: DiagReplyFrame) {
        if self.reply_len == REPLY_RING_CAP {
            self.reply_ring[self.reply_head] = Some(reply);
            self.reply_head = (self.reply_head + 1) & REPLY_RING_MASK;
        } else {
            let tail = (self.reply_head + self.reply_len) & REPLY_RING_MASK;
            self.reply_ring[tail] = Some(reply);
            self.reply_len += 1;
        }
    }
}
