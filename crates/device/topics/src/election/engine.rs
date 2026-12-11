//! Incoming lease/vote processing and transport polling for [`FleetCoordinatorElector`].

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::election::{
    COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN, CoordinatorLeaseFrame, CoordinatorLeaseState,
    CoordinatorVoteAckFrame, CoordinatorVoteStatus, ELECT_HEALTH_CLOCK_LOCKED,
    ELECT_HEALTH_FAULTED, ELECT_HEALTH_OK, ElectionError, candidate_outranks,
};

use crate::{PublishError, TopicState, Topics};

use super::{ACK_RING_CAP, CoordinatorRole, ElectorEvent, FleetCoordinatorElector, LEASE_RING_CAP};

impl<const MAX_PEERS: usize> FleetCoordinatorElector<MAX_PEERS> {
    /// Decodes and processes an incoming `"EL"` v1 [`CoordinatorLeaseFrame`] fail-closed, queuing
    /// the exact `"EA"` v1 [`CoordinatorVoteAckFrame`] response.
    ///
    /// # Errors
    ///
    /// [`ElectionError`].
    pub fn ingest_lease(
        &mut self,
        payload: &[u8],
        now_ms: u32,
    ) -> Result<Option<ElectorEvent>, ElectionError> {
        let frame = match CoordinatorLeaseFrame::decode(payload) {
            Ok(f) => f,
            Err(err) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                return Err(err);
            }
        };
        self.stats.leases_rx = self.stats.leases_rx.wrapping_add(1);
        if frame.candidate_peer_id == self.self_peer_id {
            return Ok(None);
        }
        if frame.state == CoordinatorLeaseState::StepDown {
            return Ok(self.stepped_down(&frame, now_ms));
        }
        Ok(self.consider(&frame, now_ms))
    }

    /// `frame`'s sender neither leads nor claims any more, whatever the term it says so in:
    /// its frames come in the order it sent them. What was promised to it is free again.
    fn stepped_down(&mut self, frame: &CoordinatorLeaseFrame, now_ms: u32) -> Option<ElectorEvent> {
        let peer = frame.candidate_peer_id;
        if frame.term > self.current_term {
            self.current_term = frame.term;
            self.voted_for = None;
        }
        self.held_claim = self
            .held_claim
            .filter(|held| held.candidate_peer_id != peer);
        let freed = self.promised_peer == Some(peer);
        if freed {
            self.promised_peer = None;
        }
        let mut event = None;
        if self.elected_peer_id == Some(peer) {
            self.elected_peer_id = None;
            self.elected_priority = 0;
            // Whoever it stepped down for is about to be heard: time for that, before a claim
            // of this one's own.
            self.last_tx_ms = now_ms;
            event = Some(ElectorEvent::SteppedDown {
                peer_id: peer,
                term: frame.term,
            });
        }
        if self.handoff_wait_peer == Some(peer) {
            self.handoff_wait_peer = None;
            if let Some(promoted) = self.maybe_promote(now_ms, frame.timestamp_us) {
                return Some(promoted);
            }
        }
        // A claim that came while the promise held is answered now.
        if freed && let Some(held) = self.held_claim.take() {
            return self.consider(&held, now_ms).or(event);
        }
        event
    }

    /// Answers a claim or a renewal.
    fn consider(&mut self, frame: &CoordinatorLeaseFrame, now_ms: u32) -> Option<ElectorEvent> {
        let peer = frame.candidate_peer_id;

        // Rule 1: Refuse faulted candidates fail-closed.
        if (frame.health_flags & ELECT_HEALTH_FAULTED) != 0 || self.is_peer_faulted(peer) {
            self.stats.denied_faulted = self.stats.denied_faulted.wrapping_add(1);
            self.enqueue_ack(CoordinatorVoteAckFrame {
                voter_peer_id: self.self_peer_id,
                elected_peer_id: self.elected_peer_id.unwrap_or(0),
                term: self.current_term.max(1),
                candidate_id: peer,
                status: CoordinatorVoteStatus::DeniedFaulted,
                echo_ts_us: frame.timestamp_us,
            });
            return None;
        }

        // Rule 2: Strictly reject stale terms (anti-split-brain invariant!).
        if frame.term < self.current_term {
            self.stats.denied_stale_term = self.stats.denied_stale_term.wrapping_add(1);
            self.enqueue_ack(CoordinatorVoteAckFrame {
                voter_peer_id: self.self_peer_id,
                elected_peer_id: self.elected_peer_id.unwrap_or(0),
                term: self.current_term,
                candidate_id: peer,
                status: CoordinatorVoteStatus::DeniedStaleTerm,
                echo_ts_us: frame.timestamp_us,
            });
            return None;
        }

        // Rule 3: Higher term — yield if candidate outranks us (or we are faulted), else assert
        // priority dominance via DeniedLowerPriority and bully-preempt cleanly with zero
        // split-brain (waiting for the lower-priority peer's Granted/StepDown before promoting).
        if frame.term > self.current_term {
            let self_outranks = !self.self_faulted
                && candidate_outranks(self.self_priority, self.self_peer_id, frame.priority, peer);
            if self_outranks {
                self.current_term = frame.term;
                self.voted_for = None;
                self.stats.denied_lower_priority = self.stats.denied_lower_priority.wrapping_add(1);
                self.enqueue_ack(CoordinatorVoteAckFrame {
                    voter_peer_id: self.self_peer_id,
                    elected_peer_id: self.elected_peer_id.unwrap_or(self.self_peer_id),
                    term: self.current_term,
                    candidate_id: peer,
                    status: CoordinatorVoteStatus::DeniedLowerPriority,
                    echo_ts_us: frame.timestamp_us,
                });
                // If we are not currently Coordinator (and not following a superior peer),
                // immediately claim `frame.term + 1` waiting for `peer` to
                // step down/grant so we deterministically win without waiting for lease expiry!
                let superior_active = self.elected_peer_id.is_some_and(|eid| {
                    eid != self.self_peer_id
                        && eid != peer
                        && !self.is_peer_faulted(eid)
                        && candidate_outranks(
                            self.elected_priority,
                            eid,
                            self.self_priority,
                            self.self_peer_id,
                        )
                });
                if self.is_coordinator() {
                    // Immediately re-broadcast `Renew` at the newly adopted term so a slower
                    // lower-priority candidate yields to `Follower` instead of bumping terms
                    // faster than `renew_period_ms`.
                    self.last_tx_ms = now_ms;
                    let renew =
                        self.make_lease_frame(CoordinatorLeaseState::Renew, frame.timestamp_us);
                    self.enqueue_lease(renew);
                } else if !superior_active {
                    self.start_claim(now_ms, frame.timestamp_us);
                    if frame.state == CoordinatorLeaseState::Renew
                        || self.elected_peer_id == Some(peer)
                    {
                        self.handoff_wait_peer = self.handoff_wait_peer.or(Some(peer));
                    }
                }
                return None;
            }

            // A vote is also a promise: another may lead on it, so it is not given again until
            // that one is known to lead no more.
            if let Some(promised) = self.promised(peer, now_ms) {
                self.yield_claim(frame.timestamp_us);
                self.hold(frame, promised);
                return None;
            }
            self.yield_claim(frame.timestamp_us);
            self.grant(frame, now_ms);
            return Some(ElectorEvent::Following {
                peer_id: peer,
                term: frame.term,
            });
        }

        // Rule 4: Same term (`frame.term == self.current_term`) — strict one-vote-per-term rule!
        let promised = self.promised(peer, now_ms);
        if self.voted_for == Some((frame.term, peer))
            || (frame.state == CoordinatorLeaseState::Renew
                && promised.is_none()
                // Not one this peer outranks and only heard of: it did not vote for it, and
                // claims the lead itself, unless it is faulted.
                && (self.promised_peer == Some(peer)
                    || self.self_faulted
                    || (!self.is_coordinator()
                        && candidate_outranks(
                            frame.priority,
                            peer,
                            self.self_priority,
                            self.self_peer_id,
                        ))))
        {
            self.yield_claim(frame.timestamp_us);
            self.grant(frame, now_ms);
            return None;
        }

        // A peer that has not yet granted a remote vote in this term (either unvoted, or a
        // Candidate holding only its own self-vote) yields immediately to a strictly higher-ranked
        // candidate in the same term — enabling 1-RTT bully convergence while preserving the
        // strict one-remote-vote-per-term zero-split-brain invariant.
        let only_self_or_none = self.voted_for.is_none()
            || (self.role == CoordinatorRole::Candidate
                && self.voted_for == Some((frame.term, self.self_peer_id)));
        let can_grant_same_term = only_self_or_none
            && (self.self_faulted
                || candidate_outranks(frame.priority, peer, self.self_priority, self.self_peer_id));
        if can_grant_same_term && let Some(promised) = promised {
            self.yield_claim(frame.timestamp_us);
            self.hold(frame, promised);
            return None;
        }
        if can_grant_same_term {
            self.yield_claim(frame.timestamp_us);
            self.grant(frame, now_ms);
            return Some(ElectorEvent::Following {
                peer_id: peer,
                term: frame.term,
            });
        }

        self.stats.denied_lower_priority = self.stats.denied_lower_priority.wrapping_add(1);
        self.enqueue_ack(CoordinatorVoteAckFrame {
            voter_peer_id: self.self_peer_id,
            elected_peer_id: self.elected_peer_id.unwrap_or(self.self_peer_id),
            term: self.current_term,
            candidate_id: peer,
            status: CoordinatorVoteStatus::DeniedLowerPriority,
            echo_ts_us: frame.timestamp_us,
        });
        if !self.self_faulted
            && !self.is_coordinator()
            && frame.state == CoordinatorLeaseState::Renew
            && candidate_outranks(self.self_priority, self.self_peer_id, frame.priority, peer)
        {
            self.start_claim(now_ms, frame.timestamp_us);
            self.handoff_wait_peer = self.handoff_wait_peer.or(Some(peer));
        }
        None
    }

    /// The peer, other than `peer`, that may lead on a vote given by this one.
    pub(super) fn promised(&self, peer: u32, now_ms: u32) -> Option<u32> {
        self.promised_peer
            .filter(|promised| *promised != peer && now_ms < self.promise_expiry_ms)
    }

    /// Does not vote for `frame`'s sender yet: `promised` has this one's vote. Its claim is
    /// kept, to be answered as soon as that is free.
    fn hold(&mut self, frame: &CoordinatorLeaseFrame, promised: u32) {
        let outranked = self.held_claim.is_some_and(|held| {
            held.candidate_peer_id != frame.candidate_peer_id
                && candidate_outranks(
                    held.priority,
                    held.candidate_peer_id,
                    frame.priority,
                    frame.candidate_peer_id,
                )
        });
        if !outranked {
            self.held_claim = Some(*frame);
        }
        self.stats.denied_lower_priority = self.stats.denied_lower_priority.wrapping_add(1);
        self.enqueue_ack(CoordinatorVoteAckFrame {
            voter_peer_id: self.self_peer_id,
            elected_peer_id: promised,
            term: self.current_term.max(1),
            candidate_id: frame.candidate_peer_id,
            status: CoordinatorVoteStatus::DeniedLowerPriority,
            echo_ts_us: frame.timestamp_us,
        });
    }

    /// Votes for `frame`'s sender and follows it.
    fn grant(&mut self, frame: &CoordinatorLeaseFrame, now_ms: u32) {
        let peer = frame.candidate_peer_id;
        self.current_term = frame.term;
        self.role = CoordinatorRole::Follower;
        self.handoff_wait_peer = None;
        self.voted_for = Some((frame.term, peer));
        self.elected_peer_id = Some(peer);
        self.elected_priority = frame.priority;
        self.lease_expiry_ms = now_ms.saturating_add(frame.lease_ttl_ms);
        self.promised_peer = Some(peer);
        self.promise_expiry_ms = self.lease_expiry_ms;
        self.held_claim = None;
        self.stats.votes_granted = self.stats.votes_granted.wrapping_add(1);
        self.enqueue_ack(CoordinatorVoteAckFrame {
            voter_peer_id: self.self_peer_id,
            elected_peer_id: peer,
            term: frame.term,
            candidate_id: peer,
            status: CoordinatorVoteStatus::Granted,
            echo_ts_us: frame.timestamp_us,
        });
    }

    /// Leads and claims no more, and says so if it did either: those that voted for this one
    /// may vote for another.
    fn yield_claim(&mut self, timestamp_us: u64) {
        if self.role == CoordinatorRole::Follower {
            return;
        }
        if self.is_coordinator() {
            self.stats.step_downs = self.stats.step_downs.wrapping_add(1);
        }
        self.role = CoordinatorRole::Follower;
        self.handoff_wait_peer = None;
        let mut frame = self.make_lease_frame(CoordinatorLeaseState::StepDown, timestamp_us);
        frame.lease_ttl_ms = 0;
        frame.health_flags = if self.self_faulted {
            ELECT_HEALTH_FAULTED
        } else {
            ELECT_HEALTH_OK
        };
        self.enqueue_lease(frame);
    }

    /// Decodes and processes an incoming `"EA"` v1 [`CoordinatorVoteAckFrame`] fail-closed.
    ///
    /// # Errors
    ///
    /// [`ElectionError`].
    pub fn ingest_vote_ack(
        &mut self,
        payload: &[u8],
        now_ms: u32,
    ) -> Result<Option<ElectorEvent>, ElectionError> {
        let ack = match CoordinatorVoteAckFrame::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                return Err(err);
            }
        };
        self.stats.votes_rx = self.stats.votes_rx.wrapping_add(1);
        if ack.voter_peer_id == self.self_peer_id || ack.candidate_id != self.self_peer_id {
            return Ok(None);
        }

        match ack.status {
            CoordinatorVoteStatus::Granted => {
                if self.role == CoordinatorRole::Candidate && ack.term == self.current_term {
                    self.record_vote(ack.voter_peer_id);
                    if self.handoff_wait_peer == Some(ack.voter_peer_id) {
                        self.handoff_wait_peer = None;
                    }
                    if self.promised_peer == Some(ack.voter_peer_id) {
                        self.promised_peer = None;
                    }
                    return Ok(self.maybe_promote(now_ms, ack.echo_ts_us));
                }
            }
            CoordinatorVoteStatus::DeniedStaleTerm | CoordinatorVoteStatus::DeniedLowerPriority => {
                if ack.term > self.current_term {
                    self.yield_claim(ack.echo_ts_us);
                    self.current_term = ack.term;
                    self.voted_for = None;
                    if ack.elected_peer_id != 0 && !self.is_peer_faulted(ack.elected_peer_id) {
                        self.elected_peer_id = Some(ack.elected_peer_id);
                        self.lease_expiry_ms = now_ms.saturating_add(self.cfg.lease_ttl_ms);
                    }
                }
            }
            CoordinatorVoteStatus::DeniedFaulted => {
                if self.role == CoordinatorRole::Candidate {
                    self.yield_claim(ack.echo_ts_us);
                }
            }
        }
        Ok(None)
    }

    /// Emits the next queued 32-byte `"EL"` v1 lease frame when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_lease_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_lease_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued 32-byte `"EL"` v1 lease frame when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_lease<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_lease_inner(topics, link, target, host_time_ns, false)
    }

    /// Emits the next queued 32-byte `"EA"` v1 vote ACK frame when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_vote_ack_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued 32-byte `"EA"` v1 vote ACK frame when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_vote_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, false)
    }

    fn poll_lease_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.lease_len == 0 {
            return Ok(false);
        }
        if !topic_ready(topics, topic, require_subscriber)? || !link.is_free() {
            return Ok(false);
        }
        let Some(frame) = self.lease_ring[self.lease_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            COORDINATOR_LEASE_LEN,
            |dst| {
                frame
                    .encode(dst)
                    .ok()
                    .filter(|&n| n == COORDINATOR_LEASE_LEN)
                    .map(|_| ())
            },
        )?;
        self.lease_ring[self.lease_head] = None;
        self.lease_head = (self.lease_head + 1) & (LEASE_RING_CAP - 1);
        self.lease_len -= 1;
        self.stats.leases_sent = self.stats.leases_sent.wrapping_add(1);
        Ok(true)
    }

    fn poll_ack_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.ack_len == 0 {
            return Ok(false);
        }
        if !topic_ready(topics, topic, require_subscriber)? || !link.is_free() {
            return Ok(false);
        }
        let Some(ack) = self.ack_ring[self.ack_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            COORDINATOR_VOTE_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == COORDINATOR_VOTE_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ack_head] = None;
        self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
        self.ack_len -= 1;
        self.stats.votes_sent = self.stats.votes_sent.wrapping_add(1);
        Ok(true)
    }

    pub(super) fn step_down_inner(
        &mut self,
        now_ms: u32,
        timestamp_us: u64,
        faulted: bool,
    ) -> ElectorEvent {
        let term = self.current_term.max(1);
        self.role = CoordinatorRole::Follower;
        self.handoff_wait_peer = None;
        if self.elected_peer_id == Some(self.self_peer_id) {
            self.elected_peer_id = None;
            self.elected_priority = 0;
        }
        self.last_tx_ms = now_ms;
        self.stats.step_downs = self.stats.step_downs.wrapping_add(1);
        self.enqueue_lease(CoordinatorLeaseFrame {
            candidate_peer_id: self.self_peer_id,
            term,
            priority: self.self_priority,
            lease_ttl_ms: 0,
            health_flags: if faulted {
                ELECT_HEALTH_FAULTED
            } else {
                ELECT_HEALTH_OK
            },
            state: CoordinatorLeaseState::StepDown,
            timestamp_us,
        });
        ElectorEvent::SteppedDown {
            peer_id: self.self_peer_id,
            term,
        }
    }

    pub(super) fn maybe_promote(&mut self, now_ms: u32, timestamp_us: u64) -> Option<ElectorEvent> {
        if self.role == CoordinatorRole::Candidate
            && !self.self_faulted
            && self.votes_count >= self.cfg.quorum_size
            && self.handoff_wait_peer.is_none()
        {
            self.role = CoordinatorRole::Coordinator;
            self.elected_peer_id = Some(self.self_peer_id);
            self.elected_priority = self.self_priority;
            self.promised_peer = None;
            self.held_claim = None;
            self.last_tx_ms = now_ms;
            self.stats.elections_won = self.stats.elections_won.wrapping_add(1);
            let renew = self.make_lease_frame(CoordinatorLeaseState::Renew, timestamp_us);
            self.enqueue_lease(renew);
            return Some(ElectorEvent::Elected {
                peer_id: self.self_peer_id,
                term: self.current_term,
                votes: self.votes_count as u8,
            });
        }
        None
    }

    pub(super) fn make_lease_frame(
        &self,
        state: CoordinatorLeaseState,
        timestamp_us: u64,
    ) -> CoordinatorLeaseFrame {
        CoordinatorLeaseFrame {
            candidate_peer_id: self.self_peer_id,
            term: self.current_term.max(1),
            priority: self.self_priority,
            lease_ttl_ms: self.cfg.lease_ttl_ms,
            health_flags: ELECT_HEALTH_OK | ELECT_HEALTH_CLOCK_LOCKED,
            state,
            timestamp_us,
        }
    }

    fn record_vote(&mut self, voter: u32) {
        if self.votes_received[..self.votes_count].contains(&voter) {
            return;
        }
        if self.votes_count < MAX_PEERS {
            self.votes_received[self.votes_count] = voter;
            self.votes_count += 1;
        }
    }

    pub(super) fn insert_faulted(&mut self, peer_id: u32) {
        let mut free = None;
        for (i, &id) in self.faulted_peers.iter().enumerate() {
            if id == peer_id {
                return;
            }
            if id == 0 && free.is_none() {
                free = Some(i);
            }
        }
        if let Some(i) = free {
            self.faulted_peers[i] = peer_id;
        }
    }

    pub(super) fn clear_faulted(&mut self, peer_id: u32) {
        for slot in &mut self.faulted_peers {
            if *slot == peer_id {
                *slot = 0;
            }
        }
    }

    pub(super) fn enqueue_lease(&mut self, frame: CoordinatorLeaseFrame) {
        if self.lease_len == LEASE_RING_CAP {
            self.lease_head = (self.lease_head + 1) & (LEASE_RING_CAP - 1);
            self.lease_len -= 1;
        }
        let tail = (self.lease_head + self.lease_len) & (LEASE_RING_CAP - 1);
        self.lease_ring[tail] = Some(frame);
        self.lease_len += 1;
    }

    fn enqueue_ack(&mut self, ack: CoordinatorVoteAckFrame) {
        if self.ack_len == ACK_RING_CAP {
            self.ack_head = (self.ack_head + 1) & (ACK_RING_CAP - 1);
            self.ack_len -= 1;
        }
        let tail = (self.ack_head + self.ack_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ack_len += 1;
    }
}

fn topic_ready<const N: usize>(
    topics: &Topics<N>,
    topic: usize,
    require_subscriber: bool,
) -> Result<bool, PublishError> {
    match topics.state(topic) {
        None => Err(PublishError::NoSuchTopic),
        Some(TopicState::Refused { .. }) => Err(PublishError::NotOpen),
        Some(TopicState::Declaring(_)) => Ok(false),
        Some(TopicState::Open { subscribers, .. }) => Ok(!require_subscriber || subscribers > 0),
    }
}
