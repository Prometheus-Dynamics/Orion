//! Zero-alloc `#![no_std]` binary diagnostic snapshot router ([`FleetDiagRouter`]) and node
//! responder ([`DiagNodeResponder`]).
//!
//! Correlates unicast and broadcast (`0xFFFF`) `"DQ"` v1 diagnostic queries with `"DR"` v1 binary
//! snapshot replies by `query_seq`, supports partial-response deadline timeouts (never blocks
//! waiting for an offline node), deduplicates duplicate replies per node, rejects corrupted CRC-32C
//! frames fail-closed, and allocates zero heap in steady state.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

mod responder;

pub use responder::{DiagNodeResponder, DiagQueryOutcome, DiagResponderStats};

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::diag_snapshot::{
    DIAG_QUERY_LEN, DIAG_REPLY_MAX_PAYLOAD, DIAG_TARGET_BROADCAST, DiagQueryFrame, DiagReplyStatus,
    DiagSnapshotError, DiagSnapshotKind, decode_diag_reply,
};

use crate::{PublishError, TopicState, Topics};

/// Type alias matching the descriptive module name.
pub type FleetDiagSnapshotRouter<const NODES: usize = 8> = FleetDiagRouter<NODES>;

/// Errors returned when starting a diagnostic query/sweep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagRouterError {
    /// Wire validation failed on the constructed `"DQ"` query.
    Wire(DiagSnapshotError),
    /// Another diagnostic sweep/query is already active.
    SweepBusy,
    /// Broadcast sweep requested before any fleet nodes were registered.
    NoNodesRegistered,
}

/// Configuration for [`FleetDiagRouter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagRouterConfig {
    /// Partial-response deadline (ms) after which an active sweep completes cleanly with whoever
    /// replied, never blocking on offline nodes.
    pub sweep_deadline_ms: u32,
    /// Defer `"DQ"` transmits until at least one subscriber is attached.
    pub require_subscriber: bool,
}

impl DiagRouterConfig {
    /// Balanced defaults for multi-MCU diagnostic sweeps.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            sweep_deadline_ms: 250,
            require_subscriber: true,
        }
    }

    const fn normalized(self) -> Self {
        let sweep_deadline_ms = if self.sweep_deadline_ms < 20 {
            20
        } else {
            self.sweep_deadline_ms
        };
        Self {
            sweep_deadline_ms,
            require_subscriber: self.require_subscriber,
        }
    }
}

impl Default for DiagRouterConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// One node's binary snapshot receipt captured during a sweep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagSweepReceipt {
    /// Responding node ID.
    pub node_id: u32,
    /// Reply status (`Ok | Unsupported | Stale | Busy`).
    pub status: DiagReplyStatus,
    /// Measured query-to-reply RTT in microseconds.
    pub rtt_us: u32,
    /// Valid bytes in `payload[..payload_len as usize]`.
    pub payload_len: u16,
    /// Inline fixed-size snapshot payload buffer (`0..=128 B`).
    pub payload: [u8; DIAG_REPLY_MAX_PAYLOAD],
}

impl DiagSweepReceipt {
    /// Borrowed active binary snapshot bytes.
    #[must_use]
    pub fn payload_slice(&self) -> &[u8] {
        &self.payload[..(self.payload_len as usize).min(DIAG_REPLY_MAX_PAYLOAD)]
    }
}

/// Summary produced when a unicast query or broadcast sweep completes (full or partial timeout).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiagSweepSummary<const NODES: usize = 8> {
    /// Correlated query sequence.
    pub query_seq: u32,
    /// Target node ID (`0xFFFF` for broadcast).
    pub target_node_id: u32,
    /// Queried snapshot kind.
    pub kind: DiagSnapshotKind,
    /// Total nodes expected to answer (`1` for unicast, registered node count for broadcast).
    pub expected_nodes: u16,
    /// Total distinct nodes that replied before completion/deadline.
    pub received_nodes: u16,
    /// Nodes that did not reply before deadline (`expected_nodes - received_nodes`).
    pub missing_nodes: u16,
    /// Replies with [`DiagReplyStatus::Ok`].
    pub ok_count: u16,
    /// Replies with [`DiagReplyStatus::Unsupported`].
    pub unsupported_count: u16,
    /// Replies with [`DiagReplyStatus::Stale`].
    pub stale_count: u16,
    /// Replies with [`DiagReplyStatus::Busy`].
    pub busy_count: u16,
    /// True if the sweep finished due to partial-response deadline timeout.
    pub timed_out: bool,
    /// Worst observed reply RTT in microseconds across received nodes (`0` if none).
    pub worst_rtt_us: u32,
    /// Inline list of missing node IDs (valid entries in `..missing_nodes as usize`).
    pub missing_node_ids: [u32; NODES],
}

impl<const NODES: usize> DiagSweepSummary<NODES> {
    /// Borrowed slice of missing node IDs that timed out in this sweep.
    #[must_use]
    pub fn missing_ids(&self) -> &[u32] {
        &self.missing_node_ids[..(self.missing_nodes as usize).min(NODES)]
    }
}

/// Outcome returned by [`FleetDiagRouter::ingest_reply_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagReplyIngestOutcome<const NODES: usize = 8> {
    /// Valid reply recorded; active sweep still awaiting remaining nodes.
    Accepted {
        /// Responding node ID.
        node_id: u32,
        /// Reply status.
        status: DiagReplyStatus,
        /// Measured query-to-reply RTT in microseconds.
        rtt_us: u32,
        /// Distinct replies received so far in this sweep.
        received_nodes: u16,
    },
    /// Final expected reply received; active sweep completed cleanly!
    SweepCompleted {
        /// Responding node ID.
        node_id: u32,
        /// Reply status.
        status: DiagReplyStatus,
        /// Measured query-to-reply RTT in microseconds.
        rtt_us: u32,
        /// Final sweep summary.
        summary: DiagSweepSummary<NODES>,
    },
    /// Duplicate reply from a node that already answered this `query_seq` (deduplicated).
    DuplicateReply {
        /// Duplicate node ID.
        node_id: u32,
        /// Correlated query sequence.
        query_seq: u32,
    },
    /// Reply for an inactive, stale, or mismatched `query_seq` / `kind`.
    StaleOrUnknownSeq {
        /// Responding node ID.
        node_id: u32,
        /// Reply sequence.
        query_seq: u32,
    },
    /// Reply addressed to a different requester ID.
    WrongRequester {
        /// Requester ID inside reply.
        requester_id: u32,
    },
}

/// Cumulative counters kept by [`FleetDiagRouter`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiagRouterStats {
    /// Total `"DQ"` queries started (broadcast + unicast).
    pub queries_started: u32,
    /// Total `"DQ"` packets transmitted onto a [`Link`].
    pub queries_sent: u32,
    /// Total sweeps completed with 100% of expected nodes replying before deadline.
    pub sweeps_completed_full: u32,
    /// Total sweeps finalized by partial-response deadline timeout.
    pub sweeps_completed_partial: u32,
    /// Total distinct valid `"DR"` replies accepted.
    pub replies_ok: u32,
    /// Total duplicate `"DR"` replies deduplicated without double-counting.
    pub duplicate_replies: u32,
    /// Total stale/unknown-seq `"DR"` replies ignored.
    pub replies_stale_seq: u32,
    /// Total malformed or bad-CRC `"DR"` replies rejected fail-closed.
    pub replies_bad: u32,
    /// Cumulative offline/missing node count across partial timeouts.
    pub missing_node_timeouts: u32,
    /// Total publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

#[derive(Clone, Copy, Debug)]
struct ActiveSweep<const NODES: usize> {
    query: DiagQueryFrame,
    tx_pending: bool,
    started_ms: u32,
    started_us: u64,
    deadline_ms: u32,
    expected_ids: [u32; NODES],
    expected_len: usize,
    receipts: [Option<DiagSweepReceipt>; NODES],
    received_len: usize,
    ok_count: u16,
    unsupported_count: u16,
    stale_count: u16,
    busy_count: u16,
    worst_rtt_us: u32,
}

/// Zero-alloc `#![no_std]` binary diagnostic snapshot router (`"DQ"` / `"DR"` v1).
#[derive(Clone, Debug)]
pub struct FleetDiagRouter<const NODES: usize = 8> {
    requester_id: u32,
    cfg: DiagRouterConfig,
    next_query_seq: u32,
    registered: [u32; NODES],
    registered_len: usize,
    active: Option<ActiveSweep<NODES>>,
    last_receipts: [Option<DiagSweepReceipt>; NODES],
    last_summary: Option<DiagSweepSummary<NODES>>,
    stats: DiagRouterStats,
}

impl<const NODES: usize> FleetDiagRouter<NODES> {
    /// Creates a diagnostic router for `requester_id` (`!= 0`) with default config.
    #[must_use]
    pub const fn new(requester_id: u32) -> Self {
        Self::with_config(requester_id, DiagRouterConfig::new())
    }

    /// Creates a diagnostic router with custom [`DiagRouterConfig`].
    #[must_use]
    pub const fn with_config(requester_id: u32, cfg: DiagRouterConfig) -> Self {
        Self {
            requester_id,
            cfg: cfg.normalized(),
            next_query_seq: 1,
            registered: [0; NODES],
            registered_len: 0,
            active: None,
            last_receipts: [None; NODES],
            last_summary: None,
            stats: DiagRouterStats {
                queries_started: 0,
                queries_sent: 0,
                sweeps_completed_full: 0,
                sweeps_completed_partial: 0,
                replies_ok: 0,
                duplicate_replies: 0,
                replies_stale_seq: 0,
                replies_bad: 0,
                missing_node_timeouts: 0,
                busy_skips: 0,
            },
        }
    }

    /// Requester node identifier.
    #[must_use]
    pub const fn requester_id(&self) -> u32 {
        self.requester_id
    }

    /// Whether a sweep/query is currently in flight.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.active.is_some()
    }

    /// Cumulative router statistics.
    #[must_use]
    pub const fn stats(&self) -> DiagRouterStats {
        self.stats
    }

    /// Most recently completed sweep summary, if any.
    #[must_use]
    pub const fn last_summary(&self) -> Option<DiagSweepSummary<NODES>> {
        self.last_summary
    }

    /// Looks up a node's binary receipt from the most recently completed sweep (or active sweep).
    #[must_use]
    pub fn last_receipt(&self, node_id: u32) -> Option<DiagSweepReceipt> {
        let mut i = 0;
        while i < NODES {
            if let Some(r) = self.last_receipts[i]
                && r.node_id == node_id
            {
                return Some(r);
            }
            i += 1;
        }
        None
    }

    /// Registers an expected fleet node ID (`!= 0`) for broadcast sweep correlation.
    pub fn register_node(&mut self, node_id: u32) -> bool {
        if node_id == 0 || node_id == DIAG_TARGET_BROADCAST {
            return false;
        }
        let mut i = 0;
        while i < self.registered_len {
            if self.registered[i] == node_id {
                return true;
            }
            i += 1;
        }
        if self.registered_len >= NODES {
            return false;
        }
        self.registered[self.registered_len] = node_id;
        self.registered_len += 1;
        true
    }

    /// Starts a fleet-wide broadcast (`0xFFFF`) diagnostic sweep for `kind`.
    ///
    /// # Errors
    ///
    /// Returns [`DiagRouterError::SweepBusy`] if a sweep is already active, or
    /// [`DiagRouterError::NoNodesRegistered`] if no nodes have been registered.
    pub fn start_broadcast_sweep(
        &mut self,
        kind: DiagSnapshotKind,
        flags: u8,
        now_ms: u32,
        now_us: u64,
    ) -> Result<DiagQueryFrame, DiagRouterError> {
        if self.registered_len == 0 {
            return Err(DiagRouterError::NoNodesRegistered);
        }
        self.start_query(DIAG_TARGET_BROADCAST, kind, flags, now_ms, now_us)
    }

    /// Starts a unicast diagnostic query targeting a single `target_node_id`.
    ///
    /// # Errors
    ///
    /// Returns [`DiagRouterError`] if another sweep is active or the query fails validation.
    pub fn start_unicast_query(
        &mut self,
        target_node_id: u32,
        kind: DiagSnapshotKind,
        flags: u8,
        now_ms: u32,
        now_us: u64,
    ) -> Result<DiagQueryFrame, DiagRouterError> {
        self.start_query(target_node_id, kind, flags, now_ms, now_us)
    }

    fn start_query(
        &mut self,
        target_node_id: u32,
        kind: DiagSnapshotKind,
        flags: u8,
        now_ms: u32,
        now_us: u64,
    ) -> Result<DiagQueryFrame, DiagRouterError> {
        if self.active.is_some() {
            return Err(DiagRouterError::SweepBusy);
        }
        let query = DiagQueryFrame {
            requester_id: self.requester_id,
            target_node_id,
            query_seq: self.next_query_seq,
            kind,
            flags,
        };
        query.validate().map_err(DiagRouterError::Wire)?;

        let mut expected_ids = [0_u32; NODES];
        let expected_len = if query.is_broadcast() {
            let mut i = 0;
            while i < self.registered_len {
                expected_ids[i] = self.registered[i];
                i += 1;
            }
            self.registered_len
        } else if NODES > 0 {
            expected_ids[0] = target_node_id;
            1
        } else {
            0
        };

        self.next_query_seq = self.next_query_seq.wrapping_add(1).max(1);
        self.active = Some(ActiveSweep {
            query,
            tx_pending: true,
            started_ms: now_ms,
            started_us: now_us,
            deadline_ms: self.cfg.sweep_deadline_ms,
            expected_ids,
            expected_len,
            receipts: [None; NODES],
            received_len: 0,
            ok_count: 0,
            unsupported_count: 0,
            stale_count: 0,
            busy_count: 0,
            worst_rtt_us: 0,
        });
        self.stats.queries_started = self.stats.queries_started.wrapping_add(1);
        Ok(query)
    }

    /// Encodes the pending `"DQ"` v1 query into `dst` (useful for unit tests).
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] if `dst` is too small.
    pub fn next_query_into(
        &mut self,
        now_ms: u32,
        now_us: u64,
        dst: &mut [u8],
    ) -> Result<Option<(DiagQueryFrame, usize)>, DiagSnapshotError> {
        let Some(sw) = self.active.as_mut() else {
            return Ok(None);
        };
        if !sw.tx_pending {
            return Ok(None);
        }
        let q = sw.query;
        let n = q.encode(dst)?;
        sw.tx_pending = false;
        sw.started_ms = now_ms;
        sw.started_us = now_us;
        self.stats.queries_sent = self.stats.queries_sent.wrapping_add(1);
        Ok(Some((q, n)))
    }

    /// Publishes the pending `"DQ"` v1 query onto `topics` / `link` with zero heap allocations.
    /// Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] if `topic` is invalid/refused or TX buffer is too small.
    pub fn poll_query<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        now_us: u64,
        host_time_ns: u64,
    ) -> Result<Option<DiagQueryFrame>, PublishError> {
        let Some(sw) = self.active.as_ref() else {
            return Ok(None);
        };
        if !sw.tx_pending {
            return Ok(None);
        }
        let query = sw.query;
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(None),
            Some(TopicState::Open { subscribers, .. }) => {
                if self.cfg.require_subscriber && subscribers == 0 {
                    return Ok(None);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(None);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            DIAG_QUERY_LEN,
            |dst| query.encode(dst).ok().map(|_| ()),
        )?;
        if let Some(sw_mut) = self.active.as_mut() {
            sw_mut.tx_pending = false;
            sw_mut.started_ms = now_ms;
            sw_mut.started_us = now_us;
        }
        self.stats.queries_sent = self.stats.queries_sent.wrapping_add(1);
        Ok(Some(query))
    }

    /// Checks whether the active sweep has reached `sweep_deadline_ms`, finalizing it cleanly with
    /// partial responses if so (never blocks on offline nodes).
    pub fn poll_timeout(&mut self, now_ms: u32) -> Option<DiagSweepSummary<NODES>> {
        let timed_out = match self.active.as_ref() {
            Some(sw) if !sw.tx_pending => now_ms.wrapping_sub(sw.started_ms) >= sw.deadline_ms,
            _ => false,
        };
        if !timed_out {
            return None;
        }
        let sw = self.active.take()?;
        let summary = build_summary(&sw, true);
        self.last_receipts = sw.receipts;
        self.last_summary = Some(summary);
        self.stats.sweeps_completed_partial = self.stats.sweeps_completed_partial.wrapping_add(1);
        self.stats.missing_node_timeouts = self
            .stats
            .missing_node_timeouts
            .wrapping_add(u32::from(summary.missing_nodes));
        Some(summary)
    }

    /// Decodes and correlates a raw `"DR"` v1 reply fail-closed with per-node deduplication.
    ///
    /// # Errors
    ///
    /// Returns [`DiagSnapshotError`] on bad length, magic, CRC-32C, or invariant failure
    /// (`replies_bad += 1`).
    pub fn ingest_reply_bytes(
        &mut self,
        now_us: u64,
        raw: &[u8],
    ) -> Result<DiagReplyIngestOutcome<NODES>, DiagSnapshotError> {
        let view = match decode_diag_reply(raw) {
            Ok(v) => v,
            Err(e) => {
                self.stats.replies_bad = self.stats.replies_bad.wrapping_add(1);
                return Err(e);
            }
        };
        if view.header.requester_id != self.requester_id {
            return Ok(DiagReplyIngestOutcome::WrongRequester {
                requester_id: view.header.requester_id,
            });
        }
        let Some(sw) = self.active.as_mut() else {
            self.stats.replies_stale_seq = self.stats.replies_stale_seq.wrapping_add(1);
            return Ok(DiagReplyIngestOutcome::StaleOrUnknownSeq {
                node_id: view.header.node_id,
                query_seq: view.header.query_seq,
            });
        };
        if view.header.query_seq != sw.query.query_seq || view.header.kind != sw.query.kind {
            self.stats.replies_stale_seq = self.stats.replies_stale_seq.wrapping_add(1);
            return Ok(DiagReplyIngestOutcome::StaleOrUnknownSeq {
                node_id: view.header.node_id,
                query_seq: view.header.query_seq,
            });
        }
        if !sw.query.is_broadcast() && view.header.node_id != sw.query.target_node_id {
            self.stats.replies_stale_seq = self.stats.replies_stale_seq.wrapping_add(1);
            return Ok(DiagReplyIngestOutcome::StaleOrUnknownSeq {
                node_id: view.header.node_id,
                query_seq: view.header.query_seq,
            });
        }

        // Deduplicate by node_id within this query_seq!
        let mut i = 0;
        while i < sw.received_len {
            if let Some(r) = &sw.receipts[i]
                && r.node_id == view.header.node_id
            {
                self.stats.duplicate_replies = self.stats.duplicate_replies.wrapping_add(1);
                return Ok(DiagReplyIngestOutcome::DuplicateReply {
                    node_id: view.header.node_id,
                    query_seq: view.header.query_seq,
                });
            }
            i += 1;
        }

        let rtt = now_us.saturating_sub(sw.started_us);
        let rtt_us = if rtt > u64::from(u32::MAX) {
            u32::MAX
        } else {
            rtt as u32
        };
        if rtt_us > sw.worst_rtt_us {
            sw.worst_rtt_us = rtt_us;
        }

        let mut payload = [0_u8; DIAG_REPLY_MAX_PAYLOAD];
        payload[..view.payload.len()].copy_from_slice(view.payload);
        if sw.received_len < NODES {
            sw.receipts[sw.received_len] = Some(DiagSweepReceipt {
                node_id: view.header.node_id,
                status: view.header.status,
                rtt_us,
                payload_len: view.header.payload_len,
                payload,
            });
            sw.received_len += 1;
        }
        match view.header.status {
            DiagReplyStatus::Ok => sw.ok_count = sw.ok_count.saturating_add(1),
            DiagReplyStatus::Unsupported => {
                sw.unsupported_count = sw.unsupported_count.saturating_add(1);
            }
            DiagReplyStatus::Stale => sw.stale_count = sw.stale_count.saturating_add(1),
            DiagReplyStatus::Busy => sw.busy_count = sw.busy_count.saturating_add(1),
        }
        self.stats.replies_ok = self.stats.replies_ok.wrapping_add(1);

        let done = sw.expected_len > 0 && sw.received_len >= sw.expected_len;
        let received_nodes = sw.received_len as u16;
        if done {
            let finished = self.active.take();
            if let Some(finished_sw) = finished {
                let summary = build_summary(&finished_sw, false);
                self.last_receipts = finished_sw.receipts;
                self.last_summary = Some(summary);
                self.stats.sweeps_completed_full = self.stats.sweeps_completed_full.wrapping_add(1);
                return Ok(DiagReplyIngestOutcome::SweepCompleted {
                    node_id: view.header.node_id,
                    status: view.header.status,
                    rtt_us,
                    summary,
                });
            }
        }

        Ok(DiagReplyIngestOutcome::Accepted {
            node_id: view.header.node_id,
            status: view.header.status,
            rtt_us,
            received_nodes,
        })
    }
}

fn build_summary<const NODES: usize>(
    sw: &ActiveSweep<NODES>,
    timed_out: bool,
) -> DiagSweepSummary<NODES> {
    let mut missing_node_ids = [0_u32; NODES];
    let mut missing_len = 0_usize;
    let mut ei = 0;
    while ei < sw.expected_len {
        let want_id = sw.expected_ids[ei];
        let mut found = false;
        let mut ri = 0;
        while ri < sw.received_len {
            if let Some(r) = &sw.receipts[ri]
                && r.node_id == want_id
            {
                found = true;
                break;
            }
            ri += 1;
        }
        if !found && missing_len < NODES {
            missing_node_ids[missing_len] = want_id;
            missing_len += 1;
        }
        ei += 1;
    }

    DiagSweepSummary {
        query_seq: sw.query.query_seq,
        target_node_id: sw.query.target_node_id,
        kind: sw.query.kind,
        expected_nodes: sw.expected_len as u16,
        received_nodes: sw.received_len as u16,
        missing_nodes: missing_len as u16,
        ok_count: sw.ok_count,
        unsupported_count: sw.unsupported_count,
        stale_count: sw.stale_count,
        busy_count: sw.busy_count,
        timed_out,
        worst_rtt_us: sw.worst_rtt_us,
        missing_node_ids,
    }
}
