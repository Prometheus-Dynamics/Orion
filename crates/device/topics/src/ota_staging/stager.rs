//! Zero-alloc device-side chunked OTA staging receiver ([`OtaNodeStager`]).
//!
//! Receives `"OM"` v1 manifests and `"OC"` v1 chunks (unicast or broadcast `0xFFFF`), stages
//! out-of-order chunk bytes into a caller-supplied staging slice, computes selective NACK
//! `(first_missing_chunk, missing_window_mask)` bitmasks in `"OA"` v1 acks, verifies full-image
//! Castagnoli CRC-32C before [`OtaStagingStatus::VerifiedReady`], and enforces fail-closed
//! `Commit` / `AbortRollback` semantics.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::crc32c;
use orion_wire::ota_staging::{
    OM_FLAG_FORCE_REWRITE, OTA_MISSING_WINDOW_BITS, OTA_STAGING_ACK_LEN, OtaAckFrame,
    OtaManifestFrame, OtaStagingError, OtaStagingPhase, OtaStagingStatus, decode_ota_chunk,
};

use crate::{PublishError, Topics};

/// Lifecycle state of an [`OtaNodeStager`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaStagerState {
    /// No rollout staged yet.
    Idle,
    /// Receiving chunks into the staging buffer.
    Staging,
    /// All chunks received and full-image Castagnoli CRC-32C verified.
    VerifiedReady,
    /// Staged image was atomically committed and promoted to `active_version`.
    Committed,
    /// Staged image was aborted/rolled back; `active_version` remained untouched.
    RolledBack,
    /// All chunks arrived, but full-image CRC-32C failed verification (fail-closed).
    FaultedCrc,
}

/// Counters for [`OtaNodeStager`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OtaStagerStats {
    /// Valid `"OM"` manifests addressed to this node.
    pub manifests_rx: u32,
    /// Malformed or bad-CRC `"OM"` manifests rejected fail-closed.
    pub manifests_bad: u32,
    /// Valid `"OM"` manifests rejected (capacity overflow or invalid commit state).
    pub manifests_rejected: u32,
    /// Unique valid `"OC"` chunks staged.
    pub chunks_rx: u32,
    /// Duplicate `"OC"` chunks ignored idempotently.
    pub chunks_dup: u32,
    /// Corrupt-CRC `"OC"` chunks rejected fail-closed.
    pub chunks_bad_crc: u32,
    /// Other malformed `"OC"` frames rejected fail-closed.
    pub chunks_bad: u32,
    /// Out-of-state or bad-geometry `"OC"` chunks rejected.
    pub chunks_rejected: u32,
    /// `"OA"` acks published.
    pub acks_tx: u32,
    /// Full-image CRC-32C verifications succeeded.
    pub verified_ready: u32,
    /// Full-image CRC-32C verifications failed (fail-closed).
    pub crc_mismatches: u32,
    /// Atomic commits completed.
    pub commits_ok: u32,
    /// Unverified or mismatched commits refused fail-closed.
    pub commits_rejected: u32,
    /// Clean abort/rollbacks completed.
    pub rollbacks_ok: u32,
    /// `"OA"` publish calls dropped due to link backpressure (`SendError::Busy`).
    pub busy_drops: u32,
}

/// Outcome of ingesting a raw `"OM"` v1 manifest payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaManifestIngestOutcome {
    /// Manifest failed decode or CRC-32C verification (fail-closed).
    BadFrame(OtaStagingError),
    /// Manifest targeted a different unicast `node_id`.
    IgnoredForOtherNode,
    /// Manifest processed; caller should publish the returned `"OA"` v1 ack.
    Reply(OtaAckFrame),
}

/// Outcome of ingesting a raw `"OC"` v1 chunk payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaChunkIngestOutcome {
    /// Chunk failed decode or CRC-32C verification (fail-closed).
    BadFrame(OtaStagingError),
    /// Chunk targeted a different unicast `node_id`.
    IgnoredForOtherNode,
    /// Chunk did not match an active `Staging` rollout.
    UnexpectedRolloutOrState,
    /// Chunk index or payload length did not match manifest geometry or buffer capacity.
    InvalidChunkGeometry,
    /// Chunk was already received; returns current progress ack.
    Duplicate(OtaAckFrame),
    /// Chunk staged; more chunks remain (`ChunkProgress` ack with `missing_window_mask`).
    Accepted(OtaAckFrame),
    /// Final chunk staged and full-image Castagnoli CRC-32C verified (`VerifiedReady` ack).
    VerifiedReady(OtaAckFrame),
    /// Final chunk staged, but full-image CRC-32C did NOT match (`CrcMismatch` fail-closed ack).
    ImageCrcMismatch {
        /// Expected CRC-32C from the `"OM"` manifest.
        expected: u32,
        /// Actual CRC-32C computed over the staged image bytes.
        actual: u32,
        /// Fail-closed `"OA"` ack (`status == CrcMismatch`).
        ack: OtaAckFrame,
    },
}

/// Zero-alloc device-side OTA chunk stager with up to `MAX_CHUNKS` tracked chunks.
pub struct OtaNodeStager<const MAX_CHUNKS: usize = 64> {
    node_id: u32,
    ack_topic: u16,
    ack_field: u16,
    active_version: u32,
    state: OtaStagerState,
    active_manifest: Option<OtaManifestFrame>,
    received_mask: [bool; MAX_CHUNKS],
    received_chunks: u16,
    stats: OtaStagerStats,
}

impl<const MAX_CHUNKS: usize> OtaNodeStager<MAX_CHUNKS> {
    /// Create a new stager for `node_id` currently running `initial_version`.
    pub const fn new(node_id: u32, initial_version: u32, ack_topic: u16, ack_field: u16) -> Self {
        Self {
            node_id,
            ack_topic,
            ack_field,
            active_version: initial_version,
            state: OtaStagerState::Idle,
            active_manifest: None,
            received_mask: [false; MAX_CHUNKS],
            received_chunks: 0,
            stats: OtaStagerStats {
                manifests_rx: 0,
                manifests_bad: 0,
                manifests_rejected: 0,
                chunks_rx: 0,
                chunks_dup: 0,
                chunks_bad_crc: 0,
                chunks_bad: 0,
                chunks_rejected: 0,
                acks_tx: 0,
                verified_ready: 0,
                crc_mismatches: 0,
                commits_ok: 0,
                commits_rejected: 0,
                rollbacks_ok: 0,
                busy_drops: 0,
            },
        }
    }

    /// Return this node's identifier.
    pub const fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Return the currently active (committed) firmware version.
    pub const fn active_version(&self) -> u32 {
        self.active_version
    }

    /// Return the current staging lifecycle state.
    pub const fn state(&self) -> OtaStagerState {
        self.state
    }

    /// Return the active rollout manifest, if any.
    pub const fn active_manifest(&self) -> Option<&OtaManifestFrame> {
        self.active_manifest.as_ref()
    }

    /// Return how many unique chunks have been staged for the active rollout.
    pub const fn received_chunks(&self) -> u16 {
        self.received_chunks
    }

    /// Return diagnostic counters.
    pub const fn stats(&self) -> OtaStagerStats {
        self.stats
    }

    /// Compute `(first_missing_chunk, missing_window_mask)` for the active manifest.
    pub fn missing_window(&self) -> (u16, u64) {
        let Some(manifest) = self.active_manifest else {
            return (0, 0);
        };
        let total = manifest.total_chunks as usize;
        let bound = if total < MAX_CHUNKS {
            total
        } else {
            MAX_CHUNKS
        };
        let mut first = bound;
        let mut i = 0;
        while i < bound {
            if !self.received_mask[i] {
                first = i;
                break;
            }
            i += 1;
        }
        if first >= bound {
            return (manifest.total_chunks, 0);
        }
        let mut mask = 0u64;
        let mut bit = 0;
        while bit < OTA_MISSING_WINDOW_BITS && (first + bit) < bound {
            if !self.received_mask[first + bit] {
                mask |= 1u64 << bit;
            }
            bit += 1;
        }
        (first as u16, mask)
    }

    /// Build an `"OA"` ack reflecting current progress for `manifest`.
    pub fn build_ack(&self, manifest: &OtaManifestFrame, status: OtaStagingStatus) -> OtaAckFrame {
        let (first_missing_chunk, missing_window_mask) = match status {
            OtaStagingStatus::VerifiedReady
            | OtaStagingStatus::Committed
            | OtaStagingStatus::CrcMismatch => (manifest.total_chunks, 0),
            OtaStagingStatus::RolledBack | OtaStagingStatus::Rejected => (0, 0),
            OtaStagingStatus::ManifestAccepted | OtaStagingStatus::ChunkProgress => {
                self.missing_window()
            }
        };
        OtaAckFrame {
            node_id: self.node_id,
            coordinator_id: manifest.coordinator_id,
            rollout_id: manifest.rollout_id,
            status,
            received_chunks: self.received_chunks,
            first_missing_chunk,
            missing_window_mask,
        }
    }

    /// Ingest a raw `"OM"` v1 manifest frame.
    ///
    /// Preserves already-staged chunks when a duplicate `Stage` manifest arrives for the same
    /// `rollout_id` without [`OM_FLAG_FORCE_REWRITE`], enabling seamless resume after link
    /// hot-unplug / reconnect.
    pub fn ingest_manifest(
        &mut self,
        raw: &[u8],
        staging_capacity: usize,
    ) -> OtaManifestIngestOutcome {
        let manifest = match OtaManifestFrame::decode(raw) {
            Ok(m) => m,
            Err(err) => {
                self.stats.manifests_bad = self.stats.manifests_bad.saturating_add(1);
                return OtaManifestIngestOutcome::BadFrame(err);
            }
        };
        if !manifest.matches_node(self.node_id) {
            return OtaManifestIngestOutcome::IgnoredForOtherNode;
        }
        self.stats.manifests_rx = self.stats.manifests_rx.saturating_add(1);

        match manifest.phase {
            OtaStagingPhase::Stage => self.handle_stage_manifest(manifest, staging_capacity),
            OtaStagingPhase::Commit => self.handle_commit_manifest(manifest),
            OtaStagingPhase::AbortRollback => self.handle_abort_manifest(manifest),
        }
    }

    fn handle_stage_manifest(
        &mut self,
        manifest: OtaManifestFrame,
        staging_capacity: usize,
    ) -> OtaManifestIngestOutcome {
        if (manifest.total_chunks as usize) > MAX_CHUNKS
            || (manifest.total_bytes as usize) > staging_capacity
        {
            self.stats.manifests_rejected = self.stats.manifests_rejected.saturating_add(1);
            return OtaManifestIngestOutcome::Reply(
                self.build_ack(&manifest, OtaStagingStatus::Rejected),
            );
        }

        let force = (manifest.flags & OM_FLAG_FORCE_REWRITE) != 0;
        let same_rollout = self
            .active_manifest
            .map(|m| m.rollout_id == manifest.rollout_id && m.image_crc32c == manifest.image_crc32c)
            .unwrap_or(false);

        if same_rollout && !force {
            let status = match self.state {
                OtaStagerState::Committed => OtaStagingStatus::Committed,
                OtaStagerState::VerifiedReady => OtaStagingStatus::VerifiedReady,
                OtaStagerState::FaultedCrc => OtaStagingStatus::CrcMismatch,
                OtaStagerState::Staging => {
                    if self.received_chunks == 0 {
                        OtaStagingStatus::ManifestAccepted
                    } else {
                        OtaStagingStatus::ChunkProgress
                    }
                }
                OtaStagerState::Idle | OtaStagerState::RolledBack => {
                    self.reset_staging(manifest);
                    OtaStagingStatus::ManifestAccepted
                }
            };
            return OtaManifestIngestOutcome::Reply(self.build_ack(&manifest, status));
        }

        self.reset_staging(manifest);
        OtaManifestIngestOutcome::Reply(
            self.build_ack(&manifest, OtaStagingStatus::ManifestAccepted),
        )
    }

    fn handle_commit_manifest(&mut self, manifest: OtaManifestFrame) -> OtaManifestIngestOutcome {
        let Some(active) = self.active_manifest else {
            self.stats.commits_rejected = self.stats.commits_rejected.saturating_add(1);
            return OtaManifestIngestOutcome::Reply(
                self.build_ack(&manifest, OtaStagingStatus::Rejected),
            );
        };
        let matches = active.rollout_id == manifest.rollout_id
            && active.image_crc32c == manifest.image_crc32c
            && active.image_version == manifest.image_version;
        if !matches {
            self.stats.commits_rejected = self.stats.commits_rejected.saturating_add(1);
            return OtaManifestIngestOutcome::Reply(
                self.build_ack(&manifest, OtaStagingStatus::Rejected),
            );
        }
        match self.state {
            OtaStagerState::Committed => OtaManifestIngestOutcome::Reply(
                self.build_ack(&manifest, OtaStagingStatus::Committed),
            ),
            OtaStagerState::VerifiedReady => {
                self.state = OtaStagerState::Committed;
                self.active_version = manifest.image_version;
                self.stats.commits_ok = self.stats.commits_ok.saturating_add(1);
                OtaManifestIngestOutcome::Reply(
                    self.build_ack(&manifest, OtaStagingStatus::Committed),
                )
            }
            _ => {
                self.stats.commits_rejected = self.stats.commits_rejected.saturating_add(1);
                OtaManifestIngestOutcome::Reply(
                    self.build_ack(&manifest, OtaStagingStatus::Rejected),
                )
            }
        }
    }

    fn handle_abort_manifest(&mut self, manifest: OtaManifestFrame) -> OtaManifestIngestOutcome {
        let already_rolled_back = self.state == OtaStagerState::RolledBack
            && self
                .active_manifest
                .map(|m| m.rollout_id == manifest.rollout_id)
                .unwrap_or(false);
        self.clear_bitmap();
        self.active_manifest = Some(manifest);
        self.state = OtaStagerState::RolledBack;
        if !already_rolled_back {
            self.stats.rollbacks_ok = self.stats.rollbacks_ok.saturating_add(1);
        }
        OtaManifestIngestOutcome::Reply(self.build_ack(&manifest, OtaStagingStatus::RolledBack))
    }

    fn reset_staging(&mut self, manifest: OtaManifestFrame) {
        self.clear_bitmap();
        self.active_manifest = Some(manifest);
        self.state = OtaStagerState::Staging;
    }

    fn clear_bitmap(&mut self) {
        let mut i = 0;
        while i < MAX_CHUNKS {
            self.received_mask[i] = false;
            i += 1;
        }
        self.received_chunks = 0;
    }

    /// Ingest a raw `"OC"` v1 chunk frame into `staging_buf`.
    ///
    /// Performs zero-copy Castagnoli CRC-32C chunk verification and, once the final missing chunk
    /// arrives, performs full-image Castagnoli CRC-32C verification before returning
    /// [`OtaChunkIngestOutcome::VerifiedReady`].
    pub fn ingest_chunk(&mut self, raw: &[u8], staging_buf: &mut [u8]) -> OtaChunkIngestOutcome {
        let view = match decode_ota_chunk(raw) {
            Ok(v) => v,
            Err(err) => {
                if err == OtaStagingError::BadCrc {
                    self.stats.chunks_bad_crc = self.stats.chunks_bad_crc.saturating_add(1);
                } else {
                    self.stats.chunks_bad = self.stats.chunks_bad.saturating_add(1);
                }
                return OtaChunkIngestOutcome::BadFrame(err);
            }
        };
        if !view.header.matches_node(self.node_id) {
            return OtaChunkIngestOutcome::IgnoredForOtherNode;
        }
        let Some(manifest) = self.active_manifest else {
            self.stats.chunks_rejected = self.stats.chunks_rejected.saturating_add(1);
            return OtaChunkIngestOutcome::UnexpectedRolloutOrState;
        };
        if view.header.rollout_id != manifest.rollout_id
            || view.header.coordinator_id != manifest.coordinator_id
        {
            self.stats.chunks_rejected = self.stats.chunks_rejected.saturating_add(1);
            return OtaChunkIngestOutcome::UnexpectedRolloutOrState;
        }
        match self.state {
            OtaStagerState::VerifiedReady => {
                self.stats.chunks_dup = self.stats.chunks_dup.saturating_add(1);
                return OtaChunkIngestOutcome::Duplicate(
                    self.build_ack(&manifest, OtaStagingStatus::VerifiedReady),
                );
            }
            OtaStagerState::Committed => {
                self.stats.chunks_dup = self.stats.chunks_dup.saturating_add(1);
                return OtaChunkIngestOutcome::Duplicate(
                    self.build_ack(&manifest, OtaStagingStatus::Committed),
                );
            }
            OtaStagerState::Staging => {}
            _ => {
                self.stats.chunks_rejected = self.stats.chunks_rejected.saturating_add(1);
                return OtaChunkIngestOutcome::UnexpectedRolloutOrState;
            }
        }

        let Some((offset, expected_len)) = manifest.chunk_span(view.header.chunk_idx) else {
            self.stats.chunks_rejected = self.stats.chunks_rejected.saturating_add(1);
            return OtaChunkIngestOutcome::InvalidChunkGeometry;
        };
        let idx = view.header.chunk_idx as usize;
        if idx >= MAX_CHUNKS
            || view.payload.len() != expected_len
            || offset.saturating_add(expected_len) > staging_buf.len()
        {
            self.stats.chunks_rejected = self.stats.chunks_rejected.saturating_add(1);
            return OtaChunkIngestOutcome::InvalidChunkGeometry;
        }

        if self.received_mask[idx] {
            self.stats.chunks_dup = self.stats.chunks_dup.saturating_add(1);
            return OtaChunkIngestOutcome::Duplicate(
                self.build_ack(&manifest, OtaStagingStatus::ChunkProgress),
            );
        }

        staging_buf[offset..offset + expected_len].copy_from_slice(view.payload);
        self.received_mask[idx] = true;
        self.received_chunks = self.received_chunks.saturating_add(1);
        self.stats.chunks_rx = self.stats.chunks_rx.saturating_add(1);

        if self.received_chunks == manifest.total_chunks {
            let total_bytes = manifest.total_bytes as usize;
            let actual = crc32c(&staging_buf[..total_bytes]);
            if actual == manifest.image_crc32c {
                self.state = OtaStagerState::VerifiedReady;
                self.stats.verified_ready = self.stats.verified_ready.saturating_add(1);
                OtaChunkIngestOutcome::VerifiedReady(
                    self.build_ack(&manifest, OtaStagingStatus::VerifiedReady),
                )
            } else {
                self.state = OtaStagerState::FaultedCrc;
                self.stats.crc_mismatches = self.stats.crc_mismatches.saturating_add(1);
                OtaChunkIngestOutcome::ImageCrcMismatch {
                    expected: manifest.image_crc32c,
                    actual,
                    ack: self.build_ack(&manifest, OtaStagingStatus::CrcMismatch),
                }
            }
        } else {
            OtaChunkIngestOutcome::Accepted(
                self.build_ack(&manifest, OtaStagingStatus::ChunkProgress),
            )
        }
    }

    /// Encode and publish an `"OA"` v1 ack directly into the link TX frame (zero heap allocation).
    pub fn publish_ack<const T: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<T>,
        link: &mut Link<TX>,
        host_time_ns: u64,
        ack: &OtaAckFrame,
    ) -> Result<(), PublishError> {
        let res = topics.publish_bytes_flagged_with(
            link,
            self.ack_topic as usize,
            self.ack_field,
            (host_time_ns, SampleFlags::NONE),
            OTA_STAGING_ACK_LEN,
            |dst| ack.encode(dst).ok().map(|_| ()),
        );
        match res {
            Ok(_) => {
                self.stats.acks_tx = self.stats.acks_tx.saturating_add(1);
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
}
