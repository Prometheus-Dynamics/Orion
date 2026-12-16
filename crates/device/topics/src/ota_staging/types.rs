//! Shared configuration, state, stats, and outcome types for [`super::FleetOtaStagingCoordinator`].

use orion_wire::ota_staging::{OtaManifestFrame, OtaStagingError, OtaStagingStatus};

/// Errors returned by [`super::FleetOtaStagingCoordinator`] configuration and rollout setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaStagingCoordError {
    /// Required node/coordinator/rollout identifier was zero or reserved broadcast.
    InvalidIdentifier,
    /// Registered node table is full (`NODES` slots occupied).
    TableFull,
    /// Node is already registered.
    DuplicateNode,
    /// Cannot start a rollout with zero registered nodes.
    NoRegisteredNodes,
    /// Image length or chunk size violated `"OM"` v1 geometry bounds.
    InvalidGeometry,
    /// Unknown manifest flag bits set.
    UnknownFlags(u8),
}

/// Static configuration for [`super::FleetOtaStagingCoordinator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaCoordinatorConfig {
    /// Coordinator node identifier embedded in `"OM"` and `"OC"` frames.
    pub coordinator_id: u32,
    /// Topic index for publishing `"OM"` v1 manifests.
    pub manifest_topic: u16,
    /// Field index for `"OM"` v1 manifests.
    pub manifest_field: u16,
    /// Topic index for publishing `"OC"` v1 chunks.
    pub chunk_topic: u16,
    /// Field index for `"OC"` v1 chunks.
    pub chunk_field: u16,
    /// Maximum staging duration before fail-closed `AbortRollback` (`ns`).
    pub stage_timeout_ns: u64,
    /// Maximum commit/rollback confirmation window (`ns`).
    pub commit_timeout_ns: u64,
    /// Re-arm interval for selective missing-chunk retransmits & manifest nudges (`ns`).
    pub retransmit_interval_ns: u64,
}

impl OtaCoordinatorConfig {
    /// Construct a default configuration with `2 s` staging timeout, `1 s` commit timeout, and
    /// `40 ms` retransmit re-arm interval.
    pub const fn new(
        coordinator_id: u32,
        manifest_topic: u16,
        manifest_field: u16,
        chunk_topic: u16,
        chunk_field: u16,
    ) -> Self {
        Self {
            coordinator_id,
            manifest_topic,
            manifest_field,
            chunk_topic,
            chunk_field,
            stage_timeout_ns: 2_000_000_000,
            commit_timeout_ns: 1_000_000_000,
            retransmit_interval_ns: 40_000_000,
        }
    }
}

/// Fleet-wide rollout lifecycle state inside [`super::FleetOtaStagingCoordinator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaRolloutState {
    /// No active rollout.
    Idle,
    /// Distributing chunks and performing selective missing-chunk retransmits.
    Staging,
    /// All registered nodes reached `VerifiedReady`; awaiting `Committed` acks.
    Committing,
    /// Fail-closed rollback triggered; awaiting `RolledBack` acks.
    AbortingRollback,
    /// Every registered node confirmed `Committed`.
    CompletedCommitted,
    /// Every registered node confirmed `RolledBack` (or rollback window closed).
    CompletedRolledBack,
}

/// Diagnostic counters for [`super::FleetOtaStagingCoordinator`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OtaCoordStats {
    /// Rollouts initiated via `begin_rollout`.
    pub rollouts_started: u32,
    /// Rollouts completed in `CompletedCommitted`.
    pub rollouts_committed: u32,
    /// Rollouts completed in `CompletedRolledBack`.
    pub rollouts_rolled_back: u32,
    /// Fail-closed rollbacks triggered (by `CrcMismatch`, `Rejected`, timeout, or manual abort).
    pub rollbacks_triggered: u32,
    /// Staging deadline expirations.
    pub stage_timeouts: u32,
    /// Commit deadline expirations.
    pub commit_timeouts: u32,
    /// `"OM"` manifests published.
    pub manifests_tx: u32,
    /// Initial broadcast `"OC"` chunks published.
    pub initial_chunks_tx: u32,
    /// Selective unicast missing-chunk `"OC"` retransmits published.
    pub selective_retransmits_tx: u32,
    /// Valid `"OA"` acks ingested for the active rollout.
    pub acks_rx: u32,
    /// Corrupt or malformed `"OA"` frames rejected fail-closed.
    pub acks_bad: u32,
    /// `"OA"` acks ignored due to wrong coordinator, stale rollout, or unregistered node.
    pub acks_ignored: u32,
    /// Publish calls dropped due to link backpressure (`SendError::Busy`).
    pub busy_drops: u32,
}

/// Per-node progress snapshot returned by [`super::FleetOtaStagingCoordinator::node_snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaNodeSnapshot {
    /// Registered node identifier.
    pub node_id: u32,
    /// Most recent `"OA"` status received from this node for the current rollout.
    pub last_status: Option<OtaStagingStatus>,
    /// Unique chunks received by this node.
    pub received_chunks: u16,
    /// Lowest missing chunk index reported by this node.
    pub first_missing_chunk: u16,
    /// Latest 64-bit selective NACK mask reported by this node.
    pub missing_window_mask: u64,
    /// Total valid acks received from this node for the active rollout.
    pub acks_received: u32,
    /// Selective unicast retransmits sent to this node for the active rollout.
    pub selective_retransmits: u32,
}

/// Fleet-wide rollout summary snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaRolloutSummary {
    /// Current coordinator rollout state.
    pub state: OtaRolloutState,
    /// Active rollout identifier (`0` if `Idle`).
    pub rollout_id: u32,
    /// Active target firmware version (`0` if `Idle`).
    pub image_version: u32,
    /// Number of registered fleet nodes.
    pub registered_nodes: u8,
    /// Number of nodes currently staging (`ManifestAccepted | ChunkProgress`).
    pub staging_nodes: u8,
    /// Number of nodes verified ready (`VerifiedReady`).
    pub verified_nodes: u8,
    /// Number of nodes confirmed committed (`Committed`).
    pub committed_nodes: u8,
    /// Number of nodes confirmed rolled back (`RolledBack`).
    pub rolled_back_nodes: u8,
    /// Number of nodes that reported `CrcMismatch` or `Rejected`.
    pub failed_nodes: u8,
}

/// Outcome of ingesting a raw `"OA"` v1 ack payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaAckIngestOutcome {
    /// Ack failed decode or Castagnoli CRC-32C check (fail-closed).
    BadFrame(OtaStagingError),
    /// Ack belonged to another coordinator.
    WrongCoordinator,
    /// Ack did not match the active rollout identifier.
    StaleRollout,
    /// Ack came from an unregistered node.
    UnknownNode(u32),
    /// Normal per-node progress update.
    Progress {
        /// Reporting node identifier.
        node_id: u32,
        /// Status reported in the ack.
        status: OtaStagingStatus,
        /// Unique chunks staged so far.
        received_chunks: u16,
        /// First missing chunk index.
        first_missing_chunk: u16,
    },
    /// Every registered node reached `VerifiedReady`; coordinator transitioned to `Committing`
    /// and caller should broadcast the returned `Commit` manifest.
    AllVerifiedReadyToCommit(OtaManifestFrame),
    /// A node reported `CrcMismatch` or `Rejected`; coordinator transitioned fail-closed to
    /// `AbortingRollback` and caller should broadcast the returned `AbortRollback` manifest.
    TriggeredRollback {
        /// Faulting node identifier.
        node_id: u32,
        /// Failure status (`CrcMismatch` or `Rejected`).
        status: OtaStagingStatus,
        /// Fail-closed `AbortRollback` manifest to broadcast.
        abort_manifest: OtaManifestFrame,
    },
    /// Every registered node confirmed `Committed`.
    FleetCommitted,
    /// Every registered node confirmed `RolledBack`.
    FleetRolledBack,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct OtaNodeSlot {
    pub(crate) node_id: u32,
    pub(crate) last_status: Option<OtaStagingStatus>,
    pub(crate) received_chunks: u16,
    pub(crate) first_missing_chunk: u16,
    pub(crate) missing_window_mask: u64,
    pub(crate) pending_retransmit_mask: u64,
    pub(crate) last_ack_ns: u64,
    pub(crate) last_rearm_ns: u64,
    pub(crate) acks_received: u32,
    pub(crate) selective_retransmits: u32,
}

impl OtaNodeSlot {
    pub(crate) const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            last_status: None,
            received_chunks: 0,
            first_missing_chunk: 0,
            missing_window_mask: 0,
            pending_retransmit_mask: 0,
            last_ack_ns: 0,
            last_rearm_ns: 0,
            acks_received: 0,
            selective_retransmits: 0,
        }
    }

    pub(crate) fn reset_for_rollout(&mut self, now_ns: u64) {
        self.last_status = None;
        self.received_chunks = 0;
        self.first_missing_chunk = 0;
        self.missing_window_mask = 0;
        self.pending_retransmit_mask = 0;
        self.last_ack_ns = now_ns;
        self.last_rearm_ns = now_ns;
        self.acks_received = 0;
        self.selective_retransmits = 0;
    }

    pub(crate) const fn snapshot(&self) -> OtaNodeSnapshot {
        OtaNodeSnapshot {
            node_id: self.node_id,
            last_status: self.last_status,
            received_chunks: self.received_chunks,
            first_missing_chunk: self.first_missing_chunk,
            missing_window_mask: self.missing_window_mask,
            acks_received: self.acks_received,
            selective_retransmits: self.selective_retransmits,
        }
    }
}
