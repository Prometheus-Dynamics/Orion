//! Zero-alloc fleet-wide chunked OTA staging coordinator ([`FleetOtaStagingCoordinator`]) and
//! device-side stager ([`OtaNodeStager`]).
//!
//! Coordinates `"OM"` v1 manifest distribution, broadcast `"OC"` v1 chunk streaming, selective
//! unicast retransmission driven by each node's 64-bit `missing_window_mask` in `"OA"` v1 acks,
//! full-image Castagnoli CRC-32C verification prior to [`OtaStagingStatus::VerifiedReady`], and
//! atomic fleet-wide `Commit` or fail-closed `AbortRollback` if any node fails verification or
//! misses its staging/commit deadline.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

mod stager;
mod types;

pub use stager::{
    OtaChunkIngestOutcome, OtaManifestIngestOutcome, OtaNodeStager, OtaStagerState, OtaStagerStats,
};
pub use types::{
    OtaAckIngestOutcome, OtaCoordStats, OtaCoordinatorConfig, OtaNodeSnapshot, OtaRolloutState,
    OtaRolloutSummary, OtaStagingCoordError,
};

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::crc32c;
use orion_wire::ota_staging::{
    OM_FLAGS_MASK, OTA_MANIFEST_LEN, OTA_MISSING_WINDOW_BITS, OTA_STAGING_CHUNK_MAX_PAYLOAD,
    OTA_STAGING_CHUNK_OVERHEAD, OTA_TARGET_BROADCAST, OtaAckFrame, OtaChunkHeader,
    OtaManifestFrame, OtaStagingPhase, OtaStagingStatus, encode_ota_chunk,
};

use crate::{PublishError, Topics};
use types::OtaNodeSlot;

/// Zero-alloc fleet-wide chunked OTA staging coordinator supporting up to `NODES` peers.
pub struct FleetOtaStagingCoordinator<const NODES: usize = 8> {
    cfg: OtaCoordinatorConfig,
    slots: [Option<OtaNodeSlot>; NODES],
    state: OtaRolloutState,
    active_manifest: Option<OtaManifestFrame>,
    next_initial_chunk: u16,
    retransmit_cursor: usize,
    phase_started_ns: u64,
    last_nudge_ns: u64,
    stats: OtaCoordStats,
}

impl<const NODES: usize> FleetOtaStagingCoordinator<NODES> {
    /// Create a new coordinator with empty fleet roster.
    pub const fn new(cfg: OtaCoordinatorConfig) -> Self {
        Self {
            cfg,
            slots: [None; NODES],
            state: OtaRolloutState::Idle,
            active_manifest: None,
            next_initial_chunk: 0,
            retransmit_cursor: 0,
            phase_started_ns: 0,
            last_nudge_ns: 0,
            stats: OtaCoordStats {
                rollouts_started: 0,
                rollouts_committed: 0,
                rollouts_rolled_back: 0,
                rollbacks_triggered: 0,
                stage_timeouts: 0,
                commit_timeouts: 0,
                manifests_tx: 0,
                initial_chunks_tx: 0,
                selective_retransmits_tx: 0,
                acks_rx: 0,
                acks_bad: 0,
                acks_ignored: 0,
                busy_drops: 0,
            },
        }
    }

    /// Return coordinator configuration.
    pub const fn config(&self) -> OtaCoordinatorConfig {
        self.cfg
    }

    /// Return current rollout lifecycle state.
    pub const fn state(&self) -> OtaRolloutState {
        self.state
    }

    /// Return active rollout manifest, if any.
    pub const fn active_manifest(&self) -> Option<&OtaManifestFrame> {
        self.active_manifest.as_ref()
    }

    /// Return coordinator diagnostic counters.
    pub const fn stats(&self) -> OtaCoordStats {
        self.stats
    }

    /// Register a peer `node_id` in the fleet roster.
    pub fn register_node(&mut self, node_id: u32) -> Result<(), OtaStagingCoordError> {
        if node_id == 0 || node_id == OTA_TARGET_BROADCAST {
            return Err(OtaStagingCoordError::InvalidIdentifier);
        }
        let mut free_idx = None;
        let mut i = 0;
        while i < NODES {
            match self.slots[i] {
                Some(slot) if slot.node_id == node_id => {
                    return Err(OtaStagingCoordError::DuplicateNode);
                }
                None if free_idx.is_none() => free_idx = Some(i),
                _ => {}
            }
            i += 1;
        }
        let Some(idx) = free_idx else {
            return Err(OtaStagingCoordError::TableFull);
        };
        self.slots[idx] = Some(OtaNodeSlot::new(node_id));
        Ok(())
    }

    /// Remove a peer `node_id` from the fleet roster.
    pub fn unregister_node(&mut self, node_id: u32) -> bool {
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i]
                && slot.node_id == node_id
            {
                self.slots[i] = None;
                return true;
            }
            i += 1;
        }
        false
    }

    /// Return count of currently registered fleet nodes.
    pub fn node_count(&self) -> usize {
        let mut count = 0;
        let mut i = 0;
        while i < NODES {
            if self.slots[i].is_some() {
                count += 1;
            }
            i += 1;
        }
        count
    }

    /// Return a snapshot of a single registered node's progress.
    pub fn node_snapshot(&self, node_id: u32) -> Option<OtaNodeSnapshot> {
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i]
                && slot.node_id == node_id
            {
                return Some(slot.snapshot());
            }
            i += 1;
        }
        None
    }

    /// Return a fleet-wide rollout summary.
    pub fn summary(&self) -> OtaRolloutSummary {
        let mut registered = 0u8;
        let mut staging = 0u8;
        let mut verified = 0u8;
        let mut committed = 0u8;
        let mut rolled_back = 0u8;
        let mut failed = 0u8;
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i] {
                registered = registered.saturating_add(1);
                match slot.last_status {
                    Some(OtaStagingStatus::ManifestAccepted)
                    | Some(OtaStagingStatus::ChunkProgress) => {
                        staging = staging.saturating_add(1);
                    }
                    Some(OtaStagingStatus::VerifiedReady) => {
                        verified = verified.saturating_add(1);
                    }
                    Some(OtaStagingStatus::Committed) => {
                        committed = committed.saturating_add(1);
                    }
                    Some(OtaStagingStatus::RolledBack) => {
                        rolled_back = rolled_back.saturating_add(1);
                    }
                    Some(OtaStagingStatus::CrcMismatch) | Some(OtaStagingStatus::Rejected) => {
                        failed = failed.saturating_add(1);
                    }
                    None => {}
                }
            }
            i += 1;
        }
        let (rollout_id, image_version) = match self.active_manifest {
            Some(m) => (m.rollout_id, m.image_version),
            None => (0, 0),
        };
        OtaRolloutSummary {
            state: self.state,
            rollout_id,
            image_version,
            registered_nodes: registered,
            staging_nodes: staging,
            verified_nodes: verified,
            committed_nodes: committed,
            rolled_back_nodes: rolled_back,
            failed_nodes: failed,
        }
    }

    /// Begin a new fleet-wide chunked OTA rollout for `image`.
    ///
    /// Computes `total_chunks` using repeated addition (zero integer division on RV32IMC) and
    /// computes `image_crc32c` using Castagnoli CRC-32C.
    pub fn begin_rollout(
        &mut self,
        rollout_id: u32,
        image_version: u32,
        image: &[u8],
        chunk_size: u16,
        flags: u8,
        now_ns: u64,
    ) -> Result<OtaManifestFrame, OtaStagingCoordError> {
        if self.cfg.coordinator_id == 0 || rollout_id == 0 {
            return Err(OtaStagingCoordError::InvalidIdentifier);
        }
        if (flags & !OM_FLAGS_MASK) != 0 {
            return Err(OtaStagingCoordError::UnknownFlags(flags & !OM_FLAGS_MASK));
        }
        if self.node_count() == 0 {
            return Err(OtaStagingCoordError::NoRegisteredNodes);
        }
        if image.is_empty()
            || chunk_size == 0
            || (chunk_size as usize) > OTA_STAGING_CHUNK_MAX_PAYLOAD
            || image.len() > (u32::MAX as usize)
        {
            return Err(OtaStagingCoordError::InvalidGeometry);
        }
        let total_bytes = image.len() as u32;
        let cs = chunk_size as u32;
        let mut total_chunks = 0u16;
        let mut covered = 0u32;
        while covered < total_bytes {
            total_chunks = total_chunks
                .checked_add(1)
                .ok_or(OtaStagingCoordError::InvalidGeometry)?;
            covered = covered.saturating_add(cs);
        }
        let manifest = OtaManifestFrame {
            coordinator_id: self.cfg.coordinator_id,
            target_node_id: OTA_TARGET_BROADCAST,
            rollout_id,
            image_version,
            total_bytes,
            chunk_size,
            total_chunks,
            image_crc32c: crc32c(image),
            phase: OtaStagingPhase::Stage,
            flags,
        };
        if manifest.validate().is_err() {
            return Err(OtaStagingCoordError::InvalidGeometry);
        }
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i].as_mut() {
                slot.reset_for_rollout(now_ns);
            }
            i += 1;
        }
        self.active_manifest = Some(manifest);
        self.state = OtaRolloutState::Staging;
        self.next_initial_chunk = 0;
        self.retransmit_cursor = 0;
        self.phase_started_ns = now_ns;
        self.last_nudge_ns = now_ns;
        self.stats.rollouts_started = self.stats.rollouts_started.saturating_add(1);
        Ok(manifest)
    }

    /// Return `true` while initial broadcast chunks remain to be transmitted.
    pub fn has_initial_chunks_remaining(&self) -> bool {
        match self.active_manifest {
            Some(m) if self.state == OtaRolloutState::Staging => {
                self.next_initial_chunk < m.total_chunks
            }
            _ => false,
        }
    }

    /// Build a phase manifest (`Stage`, `Commit`, or `AbortRollback`) for the active rollout.
    pub fn build_phase_manifest(
        &self,
        phase: OtaStagingPhase,
        target_node_id: u32,
    ) -> Option<OtaManifestFrame> {
        let mut m = self.active_manifest?;
        m.phase = phase;
        m.target_node_id = target_node_id;
        Some(m)
    }

    /// Manually trigger a fail-closed fleet `AbortRollback` and return the manifest to broadcast.
    pub fn trigger_abort_rollback(&mut self, now_ns: u64) -> Option<OtaManifestFrame> {
        let m = self.build_phase_manifest(OtaStagingPhase::AbortRollback, OTA_TARGET_BROADCAST)?;
        if self.state != OtaRolloutState::AbortingRollback
            && self.state != OtaRolloutState::CompletedRolledBack
        {
            self.state = OtaRolloutState::AbortingRollback;
            self.phase_started_ns = now_ns;
            self.last_nudge_ns = now_ns;
            self.stats.rollbacks_triggered = self.stats.rollbacks_triggered.saturating_add(1);
        }
        Some(m)
    }

    /// Encode and publish an `"OM"` v1 manifest directly into the link TX frame (zero heap alloc).
    pub fn publish_manifest<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        host_time_ns: u64,
        manifest: &OtaManifestFrame,
    ) -> Result<(), PublishError> {
        let res = topics.publish_bytes_flagged_with(
            link,
            self.cfg.manifest_topic as usize,
            self.cfg.manifest_field,
            (host_time_ns, SampleFlags::NONE),
            OTA_MANIFEST_LEN,
            |dst| manifest.encode(dst).ok().map(|_| ()),
        );
        match res {
            Ok(_) => {
                self.stats.manifests_tx = self.stats.manifests_tx.saturating_add(1);
                Ok(())
            }
            Err(err) => {
                if err == PublishError::Link(SendError::Busy) {
                    self.stats.busy_drops = self.stats.busy_drops.saturating_add(1);
                }
                Err(err)
            }
        }
    }

    /// Encode and publish a single `"OC"` v1 chunk directly from `image` into the link TX frame.
    pub fn publish_chunk<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        host_time_ns: u64,
        target_node_id: u32,
        chunk_idx: u16,
        image: &[u8],
    ) -> Result<(), PublishError> {
        let Some(manifest) = self.active_manifest else {
            return Err(PublishError::NotOpen);
        };
        let Some((offset, len)) = manifest.chunk_span(chunk_idx) else {
            return Err(PublishError::NotOpen);
        };
        if offset.saturating_add(len) > image.len() {
            return Err(PublishError::NotOpen);
        }
        let header = OtaChunkHeader {
            coordinator_id: self.cfg.coordinator_id,
            target_node_id,
            rollout_id: manifest.rollout_id,
            chunk_idx,
            payload_len: len as u16,
        };
        let wire_len = OTA_STAGING_CHUNK_OVERHEAD + len;
        let slice = &image[offset..offset + len];
        let res = topics.publish_bytes_flagged_with(
            link,
            self.cfg.chunk_topic as usize,
            self.cfg.chunk_field,
            (host_time_ns, SampleFlags::NONE),
            wire_len,
            |dst| encode_ota_chunk(&header, slice, dst).ok().map(|_| ()),
        );
        match res {
            Ok(_) => Ok(()),
            Err(err) => {
                if err == PublishError::Link(SendError::Busy) {
                    self.stats.busy_drops = self.stats.busy_drops.saturating_add(1);
                }
                Err(err)
            }
        }
    }

    /// Broadcast the next initial `"OC"` v1 chunk if any remain, advancing the initial cursor.
    pub fn pump_initial_chunk<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        host_time_ns: u64,
        image: &[u8],
    ) -> Result<Option<u16>, PublishError> {
        let Some(manifest) = self.active_manifest else {
            return Ok(None);
        };
        if self.state != OtaRolloutState::Staging
            || self.next_initial_chunk >= manifest.total_chunks
        {
            return Ok(None);
        }
        let idx = self.next_initial_chunk;
        self.publish_chunk(topics, link, host_time_ns, OTA_TARGET_BROADCAST, idx, image)?;
        self.next_initial_chunk = self.next_initial_chunk.saturating_add(1);
        self.stats.initial_chunks_tx = self.stats.initial_chunks_tx.saturating_add(1);
        Ok(Some(idx))
    }

    /// Select the next `(target_node_id, chunk_idx)` needing selective unicast retransmission
    /// according to peer `missing_window_mask` reports, advancing round-robin across nodes.
    pub fn pop_selective_retransmit(&mut self, now_ns: u64) -> Option<(u32, u16)> {
        let manifest = self.active_manifest?;
        if self.state != OtaRolloutState::Staging {
            return None;
        }
        let mut checked = 0;
        while checked < NODES {
            let slot_idx = self.retransmit_cursor;
            self.retransmit_cursor += 1;
            if self.retransmit_cursor >= NODES {
                self.retransmit_cursor = 0;
            }
            checked += 1;

            if let Some(slot) = self.slots[slot_idx].as_mut() {
                let needs_chunks = matches!(
                    slot.last_status,
                    Some(OtaStagingStatus::ManifestAccepted)
                        | Some(OtaStagingStatus::ChunkProgress)
                );
                if !needs_chunks {
                    continue;
                }
                if slot.pending_retransmit_mask == 0
                    && slot.missing_window_mask != 0
                    && now_ns.saturating_sub(slot.last_rearm_ns) >= self.cfg.retransmit_interval_ns
                {
                    let mut arm_mask = 0u64;
                    let mut bit = 0;
                    while bit < OTA_MISSING_WINDOW_BITS {
                        if (slot.missing_window_mask & (1u64 << bit)) != 0 {
                            let cidx = slot.first_missing_chunk.saturating_add(bit as u16);
                            if cidx < self.next_initial_chunk {
                                arm_mask |= 1u64 << bit;
                            }
                        }
                        bit += 1;
                    }
                    slot.pending_retransmit_mask = arm_mask;
                    slot.last_rearm_ns = now_ns;
                }
                if slot.pending_retransmit_mask == 0 {
                    continue;
                }
                let bit = slot.pending_retransmit_mask.trailing_zeros() as usize;
                if bit >= OTA_MISSING_WINDOW_BITS {
                    slot.pending_retransmit_mask = 0;
                    continue;
                }
                slot.pending_retransmit_mask &= !slot.pending_retransmit_mask.isolate_lowest_one();
                let chunk_idx = slot.first_missing_chunk.saturating_add(bit as u16);
                if chunk_idx < manifest.total_chunks {
                    slot.selective_retransmits = slot.selective_retransmits.saturating_add(1);
                    return Some((slot.node_id, chunk_idx));
                }
            }
        }
        None
    }

    /// Transmit one selective unicast missing-chunk retransmit if any node reported missing bits.
    pub fn pump_selective_retransmit<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        host_time_ns: u64,
        image: &[u8],
    ) -> Result<Option<(u32, u16)>, PublishError> {
        let Some((node_id, chunk_idx)) = self.pop_selective_retransmit(host_time_ns) else {
            return Ok(None);
        };
        match self.publish_chunk(topics, link, host_time_ns, node_id, chunk_idx, image) {
            Ok(()) => {
                self.stats.selective_retransmits_tx =
                    self.stats.selective_retransmits_tx.saturating_add(1);
                Ok(Some((node_id, chunk_idx)))
            }
            Err(err) => {
                // Restore the pending bit so backpressure does not drop the retransmit.
                let mut i = 0;
                while i < NODES {
                    if let Some(slot) = self.slots[i].as_mut()
                        && slot.node_id == node_id
                        && chunk_idx >= slot.first_missing_chunk
                    {
                        let delta = (chunk_idx - slot.first_missing_chunk) as usize;
                        if delta < OTA_MISSING_WINDOW_BITS {
                            slot.pending_retransmit_mask |= 1u64 << delta;
                        }
                        slot.selective_retransmits = slot.selective_retransmits.saturating_sub(1);
                        break;
                    }
                    i += 1;
                }
                Err(err)
            }
        }
    }

    /// Return a periodic manifest nudge if nodes have not yet confirmed the current phase.
    ///
    /// During `Staging`, re-broadcasting `OM (Stage)` prompts any node that reconnected after a
    /// hot-unplug to immediately reply with its preserved `(first_missing_chunk, missing_window_mask)`.
    pub fn poll_manifest_nudge(&mut self, now_ns: u64) -> Option<OtaManifestFrame> {
        if now_ns.saturating_sub(self.last_nudge_ns) < self.cfg.retransmit_interval_ns {
            return None;
        }
        let phase = match self.state {
            OtaRolloutState::Staging => OtaStagingPhase::Stage,
            OtaRolloutState::Committing => OtaStagingPhase::Commit,
            OtaRolloutState::AbortingRollback => OtaStagingPhase::AbortRollback,
            OtaRolloutState::Idle
            | OtaRolloutState::CompletedCommitted
            | OtaRolloutState::CompletedRolledBack => return None,
        };
        self.last_nudge_ns = now_ns;
        self.build_phase_manifest(phase, OTA_TARGET_BROADCAST)
    }

    /// Enforce staging and commit deadlines fail-closed.
    ///
    /// If any registered node fails to reach `VerifiedReady` before `stage_timeout_ns` (or fails
    /// to confirm `Committed` before `commit_timeout_ns`), transitions to `AbortingRollback` and
    /// returns the `AbortRollback` manifest to broadcast.
    pub fn poll_deadlines(&mut self, now_ns: u64) -> Option<OtaManifestFrame> {
        match self.state {
            OtaRolloutState::Staging
                if now_ns.saturating_sub(self.phase_started_ns) >= self.cfg.stage_timeout_ns =>
            {
                self.stats.stage_timeouts = self.stats.stage_timeouts.saturating_add(1);
                self.trigger_abort_rollback(now_ns)
            }
            OtaRolloutState::Committing
                if now_ns.saturating_sub(self.phase_started_ns) >= self.cfg.commit_timeout_ns =>
            {
                self.stats.commit_timeouts = self.stats.commit_timeouts.saturating_add(1);
                self.trigger_abort_rollback(now_ns)
            }
            OtaRolloutState::AbortingRollback
                if now_ns.saturating_sub(self.phase_started_ns) >= self.cfg.commit_timeout_ns =>
            {
                self.state = OtaRolloutState::CompletedRolledBack;
                self.stats.rollouts_rolled_back = self.stats.rollouts_rolled_back.saturating_add(1);
                None
            }
            _ => None,
        }
    }

    /// Ingest a raw `"OA"` v1 ack frame from a fleet peer.
    pub fn ingest_ack(&mut self, raw: &[u8], now_ns: u64) -> OtaAckIngestOutcome {
        let ack = match OtaAckFrame::decode(raw) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.saturating_add(1);
                return OtaAckIngestOutcome::BadFrame(err);
            }
        };
        if ack.coordinator_id != self.cfg.coordinator_id {
            self.stats.acks_ignored = self.stats.acks_ignored.saturating_add(1);
            return OtaAckIngestOutcome::WrongCoordinator;
        }
        let Some(manifest) = self.active_manifest else {
            self.stats.acks_ignored = self.stats.acks_ignored.saturating_add(1);
            return OtaAckIngestOutcome::StaleRollout;
        };
        if ack.rollout_id != manifest.rollout_id {
            self.stats.acks_ignored = self.stats.acks_ignored.saturating_add(1);
            return OtaAckIngestOutcome::StaleRollout;
        }

        let mut found_idx = None;
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i]
                && slot.node_id == ack.node_id
            {
                found_idx = Some(i);
                break;
            }
            i += 1;
        }
        let Some(idx) = found_idx else {
            self.stats.acks_ignored = self.stats.acks_ignored.saturating_add(1);
            return OtaAckIngestOutcome::UnknownNode(ack.node_id);
        };

        self.stats.acks_rx = self.stats.acks_rx.saturating_add(1);
        if let Some(slot) = self.slots[idx].as_mut() {
            slot.last_status = Some(ack.status);
            slot.received_chunks = ack.received_chunks;
            slot.first_missing_chunk = ack.first_missing_chunk;
            slot.missing_window_mask = ack.missing_window_mask;
            slot.last_ack_ns = now_ns;
            slot.acks_received = slot.acks_received.saturating_add(1);
            match ack.status {
                OtaStagingStatus::ManifestAccepted | OtaStagingStatus::ChunkProgress => {
                    // Only arm selective retransmits once initial broadcast has passed those chunks
                    // or if the node reports missing chunks behind `next_initial_chunk`.
                    let mut arm_mask = 0u64;
                    let mut bit = 0;
                    while bit < OTA_MISSING_WINDOW_BITS {
                        if (ack.missing_window_mask & (1u64 << bit)) != 0 {
                            let cidx = ack.first_missing_chunk.saturating_add(bit as u16);
                            if cidx < self.next_initial_chunk {
                                arm_mask |= 1u64 << bit;
                            }
                        }
                        bit += 1;
                    }
                    slot.pending_retransmit_mask = arm_mask;
                    slot.last_rearm_ns = now_ns;
                }
                _ => {
                    slot.pending_retransmit_mask = 0;
                }
            }
        }

        match self.state {
            OtaRolloutState::Staging => {
                if matches!(
                    ack.status,
                    OtaStagingStatus::CrcMismatch | OtaStagingStatus::Rejected
                ) && let Some(abort_manifest) = self.trigger_abort_rollback(now_ns)
                {
                    return OtaAckIngestOutcome::TriggeredRollback {
                        node_id: ack.node_id,
                        status: ack.status,
                        abort_manifest,
                    };
                }
                if self.all_nodes_in_status(OtaStagingStatus::VerifiedReady) {
                    self.state = OtaRolloutState::Committing;
                    self.phase_started_ns = now_ns;
                    self.last_nudge_ns = now_ns;
                    if let Some(commit_manifest) =
                        self.build_phase_manifest(OtaStagingPhase::Commit, OTA_TARGET_BROADCAST)
                    {
                        return OtaAckIngestOutcome::AllVerifiedReadyToCommit(commit_manifest);
                    }
                }
            }
            OtaRolloutState::Committing => {
                if matches!(
                    ack.status,
                    OtaStagingStatus::CrcMismatch | OtaStagingStatus::Rejected
                ) && let Some(abort_manifest) = self.trigger_abort_rollback(now_ns)
                {
                    return OtaAckIngestOutcome::TriggeredRollback {
                        node_id: ack.node_id,
                        status: ack.status,
                        abort_manifest,
                    };
                }
                if self.all_nodes_in_status(OtaStagingStatus::Committed) {
                    self.state = OtaRolloutState::CompletedCommitted;
                    self.stats.rollouts_committed = self.stats.rollouts_committed.saturating_add(1);
                    return OtaAckIngestOutcome::FleetCommitted;
                }
            }
            OtaRolloutState::AbortingRollback => {
                if self.all_nodes_in_status(OtaStagingStatus::RolledBack) {
                    self.state = OtaRolloutState::CompletedRolledBack;
                    self.stats.rollouts_rolled_back =
                        self.stats.rollouts_rolled_back.saturating_add(1);
                    return OtaAckIngestOutcome::FleetRolledBack;
                }
            }
            OtaRolloutState::Idle
            | OtaRolloutState::CompletedCommitted
            | OtaRolloutState::CompletedRolledBack => {}
        }

        OtaAckIngestOutcome::Progress {
            node_id: ack.node_id,
            status: ack.status,
            received_chunks: ack.received_chunks,
            first_missing_chunk: ack.first_missing_chunk,
        }
    }

    fn all_nodes_in_status(&self, expected: OtaStagingStatus) -> bool {
        let mut count = 0usize;
        let mut i = 0;
        while i < NODES {
            if let Some(slot) = self.slots[i] {
                count += 1;
                if slot.last_status != Some(expected) {
                    return false;
                }
            }
            i += 1;
        }
        count > 0
    }
}
