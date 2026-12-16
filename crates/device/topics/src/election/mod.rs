//! Zero-alloc `#![no_std]` deterministic fleet coordinator election & instant fault-triggered
//! failover ([`FleetCoordinatorElector`]) over `"EL"` v1 [`CoordinatorLeaseFrame`] and `"EA"` v1
//! [`CoordinatorVoteAckFrame`].
//!
//! - Deterministic priority + `peer_id` ordering with strict monotonic `term` and one-vote-per-term
//!   quorum safety (zero split-brain): two never lead at once while frames take less than a
//!   lease. A coordinator cut off from the rest goes on leading, and the rest elect another
//!   once its lease has ended.
//! - Direct [`McuFaultFrame`] / [`FleetHealthAggregator`] integration: instant step-down and
//!   sub-millisecond failover the moment the active coordinator reports a `Critical` fault without
//!   waiting for lease TTL expiry.
//! - Clean higher-term rejoin & graceful step-down handoff on fault recovery.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

pub use orion_wire::election::{
    COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN, CoordinatorLeaseFrame, CoordinatorLeaseState,
    CoordinatorVoteAckFrame, CoordinatorVoteStatus, ELECT_HEALTH_CLOCK_LOCKED,
    ELECT_HEALTH_FAULTED, ELECT_HEALTH_OK, ElectionError, candidate_outranks,
};
use orion_wire::fault::{
    FaultError, FaultSeverity, FleetHealthAggregator, McuFaultFrame, fault_triggers_failover,
};

const LEASE_RING_CAP: usize = 8;
const ACK_RING_CAP: usize = 16;

/// Local role of a peer inside [`FleetCoordinatorElector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinatorRole {
    /// Following the elected coordinator (or waiting for election).
    Follower,
    /// Actively claiming a monotonic term and gathering quorum votes.
    Candidate,
    /// Active elected fleet coordinator holding quorum for `current_term`.
    Coordinator,
}

/// Configuration for [`FleetCoordinatorElector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ElectorConfig {
    /// Lease duration in milliseconds (`100..=30_000`; default `2_000`).
    pub lease_ttl_ms: u32,
    /// Periodic lease renewal cadence while `Coordinator` (default `250 ms`).
    pub renew_period_ms: u32,
    /// Retry interval if a `Candidate` has not yet reached quorum (default `60 ms`).
    pub claim_retry_ms: u32,
    /// Strict majority quorum required to promote `Candidate -> Coordinator` (e.g. `3` of `5`).
    pub quorum_size: usize,
}

impl ElectorConfig {
    /// Default 5-MCU quorum settings (`2_000 ms` TTL, `250 ms` renew, `60 ms` claim retry,
    /// quorum `3`).
    #[must_use]
    pub const fn new(quorum_size: usize) -> Self {
        Self {
            lease_ttl_ms: 2_000,
            renew_period_ms: 250,
            claim_retry_ms: 60,
            quorum_size: if quorum_size == 0 { 1 } else { quorum_size },
        }
    }
}

/// State transition events emitted by [`FleetCoordinatorElector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElectorEvent {
    /// Local peer won quorum and became the active fleet coordinator.
    Elected {
        /// Elected coordinator `peer_id` (`self_peer_id`).
        peer_id: u32,
        /// Term won.
        term: u32,
        /// Number of votes gathered (including self).
        votes: u8,
    },
    /// Local peer recognized a remote peer as active coordinator for `term`.
    Following {
        /// Recognized coordinator `peer_id`.
        peer_id: u32,
        /// Term recognized.
        term: u32,
    },
    /// Active coordinator stepped down (graceful handoff or self-fault).
    SteppedDown {
        /// Peer that stepped down.
        peer_id: u32,
        /// Term exited.
        term: u32,
    },
    /// Active coordinator faulted via [`McuFaultFrame`] — instant re-election triggered.
    FaultFailoverTriggered {
        /// Faulted coordinator `peer_id`.
        faulted_peer_id: u32,
        /// Next election term started (if eligible).
        next_term: u32,
    },
    /// Active coordinator lease expired without renewal — re-election triggered.
    LeaseExpired {
        /// Expired coordinator `peer_id`.
        expired_peer_id: u32,
        /// Next election term started.
        next_term: u32,
    },
}

/// Cumulative counters kept by [`FleetCoordinatorElector`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ElectorStats {
    /// Total `"EL"` v1 lease frames transmitted.
    pub leases_sent: u32,
    /// Total `"EA"` v1 vote ACKs transmitted.
    pub votes_sent: u32,
    /// Valid `"EL"` v1 lease frames ingested.
    pub leases_rx: u32,
    /// Valid `"EA"` v1 vote ACKs ingested.
    pub votes_rx: u32,
    /// Malformed or bad-CRC frames rejected fail-closed.
    pub bad_frames: u32,
    /// Votes granted to a valid candidate.
    pub votes_granted: u32,
    /// Claims denied due to strictly older `term`.
    pub denied_stale_term: u32,
    /// Claims denied due to lower `(priority, peer_id)` or existing vote in term.
    pub denied_lower_priority: u32,
    /// Claims denied because candidate was faulted.
    pub denied_faulted: u32,
    /// Times local peer promoted to `Coordinator`.
    pub elections_won: u32,
    /// Instant failovers triggered by `McuFaultFrame`.
    pub fault_failovers: u32,
    /// Lease expirations detected.
    pub lease_expiries: u32,
    /// Clean step-down transitions performed by local peer.
    pub step_downs: u32,
}

impl ElectorStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            leases_sent: 0,
            votes_sent: 0,
            leases_rx: 0,
            votes_rx: 0,
            bad_frames: 0,
            votes_granted: 0,
            denied_stale_term: 0,
            denied_lower_priority: 0,
            denied_faulted: 0,
            elections_won: 0,
            fault_failovers: 0,
            lease_expiries: 0,
            step_downs: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` deterministic fleet coordinator elector (`MAX_PEERS` fixed capacity).
#[derive(Clone, Debug)]
pub struct FleetCoordinatorElector<const MAX_PEERS: usize> {
    self_peer_id: u32,
    self_priority: u16,
    self_faulted: bool,
    cfg: ElectorConfig,
    role: CoordinatorRole,
    current_term: u32,
    voted_for: Option<(u32, u32)>,
    elected_peer_id: Option<u32>,
    elected_priority: u16,
    lease_expiry_ms: u32,
    last_tx_ms: u32,
    handoff_wait_peer: Option<u32>,
    /// Whom this one last voted for, until that one says it leads no more, is faulted, or
    /// [`Self::promise_expiry_ms`] passes: it may be leading on that vote.
    promised_peer: Option<u32>,
    promise_expiry_ms: u32,
    /// A claim that came while another had this one's promise.
    held_claim: Option<CoordinatorLeaseFrame>,
    faulted_peers: [u32; MAX_PEERS],
    votes_received: [u32; MAX_PEERS],
    votes_count: usize,
    lease_ring: [Option<CoordinatorLeaseFrame>; LEASE_RING_CAP],
    lease_head: usize,
    lease_len: usize,
    ack_ring: [Option<CoordinatorVoteAckFrame>; ACK_RING_CAP],
    ack_head: usize,
    ack_len: usize,
    stats: ElectorStats,
}

impl<const MAX_PEERS: usize> FleetCoordinatorElector<MAX_PEERS> {
    /// Creates an elector for `(self_peer_id, self_priority)` with `cfg`.
    #[must_use]
    pub const fn new(self_peer_id: u32, self_priority: u16, cfg: ElectorConfig) -> Self {
        Self {
            self_peer_id,
            self_priority,
            self_faulted: false,
            cfg,
            role: CoordinatorRole::Follower,
            current_term: 0,
            voted_for: None,
            elected_peer_id: None,
            elected_priority: 0,
            lease_expiry_ms: 0,
            last_tx_ms: 0,
            handoff_wait_peer: None,
            promised_peer: None,
            promise_expiry_ms: 0,
            held_claim: None,
            faulted_peers: [0_u32; MAX_PEERS],
            votes_received: [0_u32; MAX_PEERS],
            votes_count: 0,
            lease_ring: [None; LEASE_RING_CAP],
            lease_head: 0,
            lease_len: 0,
            ack_ring: [None; ACK_RING_CAP],
            ack_head: 0,
            ack_len: 0,
            stats: ElectorStats::new(),
        }
    }

    /// Local MCU `peer_id`.
    #[must_use]
    pub const fn self_peer_id(&self) -> u32 {
        self.self_peer_id
    }

    /// Local compute priority.
    #[must_use]
    pub const fn self_priority(&self) -> u16 {
        self.self_priority
    }

    /// Current local role (`Follower`, `Candidate`, or `Coordinator`).
    #[must_use]
    pub const fn role(&self) -> CoordinatorRole {
        self.role
    }

    /// Returns `true` iff this peer currently holds the active `Coordinator` role.
    #[must_use]
    pub const fn is_coordinator(&self) -> bool {
        matches!(self.role, CoordinatorRole::Coordinator)
    }

    /// Current monotonic election term.
    #[must_use]
    pub const fn current_term(&self) -> u32 {
        self.current_term
    }

    /// Currently recognized fleet coordinator `peer_id`, if any.
    #[must_use]
    pub const fn elected_peer_id(&self) -> Option<u32> {
        self.elected_peer_id
    }

    /// Cumulative elector statistics.
    #[must_use]
    pub const fn stats(&self) -> ElectorStats {
        self.stats
    }

    /// Returns `true` if `peer_id` is currently marked faulted.
    #[must_use]
    pub fn is_peer_faulted(&self, peer_id: u32) -> bool {
        if peer_id == self.self_peer_id {
            return self.self_faulted;
        }
        peer_id != 0 && self.faulted_peers.contains(&peer_id)
    }

    /// Marks or clears `peer_id` as faulted. If `peer_id` is the local coordinator, immediately
    /// steps down; if `peer_id` is the remote active coordinator, invalidates its lease and
    /// triggers instant failover re-election without waiting for `lease_ttl_ms`.
    pub fn set_peer_faulted(
        &mut self,
        peer_id: u32,
        faulted: bool,
        now_ms: u32,
        timestamp_us: u64,
    ) -> Option<ElectorEvent> {
        if peer_id == 0 {
            return None;
        }
        if peer_id == self.self_peer_id {
            self.self_faulted = faulted;
            if faulted && (self.is_coordinator() || self.role == CoordinatorRole::Candidate) {
                return Some(self.step_down_inner(now_ms, timestamp_us, true));
            }
            return None;
        }

        if faulted {
            self.insert_faulted(peer_id);
            if self.promised_peer == Some(peer_id) {
                self.promised_peer = None;
            }
            if self.handoff_wait_peer == Some(peer_id) {
                self.handoff_wait_peer = None;
            }
            if self.elected_peer_id == Some(peer_id) {
                self.elected_peer_id = None;
                self.elected_priority = 0;
                self.stats.fault_failovers = self.stats.fault_failovers.wrapping_add(1);
                if !self.self_faulted {
                    self.start_claim(now_ms, timestamp_us);
                }
                return Some(ElectorEvent::FaultFailoverTriggered {
                    faulted_peer_id: peer_id,
                    next_term: self.current_term,
                });
            }
        } else {
            self.clear_faulted(peer_id);
        }
        None
    }

    /// Integrates an [`McuFaultFrame`]: critical failover faults immediately exclude the peer (and
    /// step down / fail over if it was coordinator); [`FaultSeverity::Cleared`] restores it.
    pub fn observe_fault(
        &mut self,
        fault: &McuFaultFrame,
        now_ms: u32,
        timestamp_us: u64,
    ) -> Option<ElectorEvent> {
        if fault.severity == FaultSeverity::Cleared {
            self.set_peer_faulted(fault.node_id, false, now_ms, timestamp_us)
        } else if fault_triggers_failover(fault.fault_code, fault.severity) {
            self.set_peer_faulted(fault.node_id, true, now_ms, timestamp_us)
        } else {
            None
        }
    }

    /// Decodes a raw `"FE"` v1 [`McuFaultFrame`] fail-closed and applies [`Self::observe_fault`].
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn observe_fault_bytes(
        &mut self,
        payload: &[u8],
        now_ms: u32,
        timestamp_us: u64,
    ) -> Result<Option<ElectorEvent>, FaultError> {
        let f = McuFaultFrame::decode(payload)?;
        Ok(self.observe_fault(&f, now_ms, timestamp_us))
    }

    /// Synchronizes peer fault flags from a [`FleetHealthAggregator`].
    pub fn sync_health<const N: usize>(
        &mut self,
        health: &FleetHealthAggregator<N>,
        now_ms: u32,
        timestamp_us: u64,
    ) -> Option<ElectorEvent> {
        if let Some(eid) = self.elected_peer_id
            && health.is_peer_faulted(eid)
        {
            return self.set_peer_faulted(eid, true, now_ms, timestamp_us);
        }
        None
    }

    /// Starts a new strictly higher-term coordinator claim if locally healthy.
    pub fn start_claim(&mut self, now_ms: u32, timestamp_us: u64) {
        if self.self_faulted {
            return;
        }
        // If another healthy coordinator currently holds an active lease, wait for its explicit
        // `Granted` or `StepDown` before promoting to `Coordinator` (strict 0 split-brain!).
        let promised = self.promised(self.self_peer_id, now_ms);
        self.handoff_wait_peer = match promised.or(self.elected_peer_id) {
            Some(prev) if promised == Some(prev) => promised,
            Some(prev)
                if prev != self.self_peer_id
                    && !self.is_peer_faulted(prev)
                    && now_ms < self.lease_expiry_ms =>
            {
                Some(prev)
            }
            _ => None,
        };
        self.current_term = self.current_term.saturating_add(1).max(1);
        self.role = CoordinatorRole::Candidate;
        self.voted_for = Some((self.current_term, self.self_peer_id));
        self.votes_received.fill(0);
        self.votes_received[0] = self.self_peer_id;
        self.votes_count = 1;
        self.last_tx_ms = now_ms;

        let claim = self.make_lease_frame(CoordinatorLeaseState::Claim, timestamp_us);
        self.enqueue_lease(claim);
        self.maybe_promote(now_ms, timestamp_us);
    }

    /// Voluntarily steps down from `Coordinator` / `Candidate`, broadcasting `StepDown`.
    pub fn step_down(&mut self, now_ms: u32, timestamp_us: u64) -> Option<ElectorEvent> {
        if self.role == CoordinatorRole::Follower {
            return None;
        }
        Some(self.step_down_inner(now_ms, timestamp_us, self.self_faulted))
    }

    /// Periodic maintenance: initiates boot claim, renews active coordinator lease, retries
    /// incomplete candidate claims, and fails over if an active lease expires.
    pub fn tick(&mut self, now_ms: u32, timestamp_us: u64) -> Option<ElectorEvent> {
        if self.self_faulted {
            return None;
        }
        match self.role {
            CoordinatorRole::Coordinator => {
                if now_ms.wrapping_sub(self.last_tx_ms) >= self.cfg.renew_period_ms {
                    self.last_tx_ms = now_ms;
                    let renew = self.make_lease_frame(CoordinatorLeaseState::Renew, timestamp_us);
                    self.enqueue_lease(renew);
                }
                None
            }
            CoordinatorRole::Candidate => {
                if now_ms.wrapping_sub(self.last_tx_ms) >= self.cfg.claim_retry_ms {
                    // Bump to a fresh monotonic term so any split vote resolves cleanly.
                    let saved_wait = self.handoff_wait_peer;
                    self.start_claim(now_ms, timestamp_us);
                    if saved_wait.is_some() && !saved_wait.is_some_and(|p| self.is_peer_faulted(p))
                    {
                        self.handoff_wait_peer = saved_wait;
                    }
                }
                None
            }
            CoordinatorRole::Follower => {
                if let Some(eid) = self.elected_peer_id {
                    if now_ms >= self.lease_expiry_ms {
                        self.elected_peer_id = None;
                        self.elected_priority = 0;
                        self.stats.lease_expiries = self.stats.lease_expiries.wrapping_add(1);
                        self.start_claim(now_ms, timestamp_us);
                        return Some(ElectorEvent::LeaseExpired {
                            expired_peer_id: eid,
                            next_term: self.current_term,
                        });
                    }
                } else if self.current_term == 0
                    || now_ms.wrapping_sub(self.last_tx_ms) >= self.cfg.claim_retry_ms
                {
                    self.start_claim(now_ms, timestamp_us);
                }
                None
            }
        }
    }
}

mod engine;
