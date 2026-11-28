//! Zero-float `#![no_std]` fleet-wide real-time vision telemetry synchronization wire codecs
//! (`"VS"` v1 peer announce + `"VA"` v1 coordinator acknowledgement).
//!
//! Carries per-node FPS, detection/loop `AVG / P99 / MAX` timing (intentionally omitting `min`),
//! detected fiducial tag bitmask, reprojection error, and board pose validity across a multi-MCU
//! vision fleet with strict bounds and Castagnoli CRC-32C integrity.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::crc32c;

/// Magic bytes for `"VS"` v1 peer vision telemetry announcements.
pub const VISION_SYNC_MAGIC: [u8; 2] = *b"VS";
/// Magic bytes for `"VA"` v1 coordinator vision telemetry acknowledgements.
pub const VISION_SYNC_ACK_MAGIC: [u8; 2] = *b"VA";
/// Protocol version for `"VS"` / `"VA"` frames.
pub const VISION_SYNC_VERSION: u8 = 1;

/// Exact wire length of a `"VS"` v1 [`VisionSyncAnnounceFrame`] (`60 B` body + `4 B` CRC-32C).
pub const VISION_SYNC_LEN: usize = 64;
/// Exact wire length of a `"VA"` v1 [`VisionSyncAckFrame`] (`32 B` body + `4 B` CRC-32C).
pub const VISION_SYNC_ACK_LEN: usize = 36;

/// Flag bit indicating `board_pose_valid == true`.
pub const VISION_SYNC_FLAG_POSE_VALID: u8 = 1 << 0;
/// Valid mask for `"VS"` `flags`.
pub const VISION_SYNC_FLAGS_MASK: u8 = VISION_SYNC_FLAG_POSE_VALID;

/// Maximum allowed `fps_x10` (`1000.0 FPS`).
pub const VISION_SYNC_MAX_FPS_X10: u16 = 10_000;
/// Maximum allowed `det_*_us` / `loop_*_us` (`2_000_000 us` = 2 s).
pub const VISION_SYNC_MAX_LAT_US: u32 = 2_000_000;
/// Maximum allowed `reproj_err_x100_px` (`500.00 px`).
pub const VISION_SYNC_MAX_REPROJ_X100: u16 = 50_000;
/// Maximum allowed `active_nodes` count in `"VA"`.
pub const VISION_SYNC_MAX_NODES: u16 = 64;

/// Validation and codec errors for `"VS"` / `"VA"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionSyncError {
    /// Destination buffer too short for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact wire length.
    InvalidLength,
    /// Magic bytes did not match `"VS"` or `"VA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C mismatch (tampered or corrupted frame).
    BadCrc,
    /// Zero node ID, coordinator ID, epoch, or sequence number.
    ZeroIdentifier,
    /// Unknown flag bits set.
    UnknownFlags(u8),
    /// `fps_x10` above [`VISION_SYNC_MAX_FPS_X10`].
    FpsOutOfRange(u16),
    /// Latency metric above [`VISION_SYNC_MAX_LAT_US`] or `avg`/`p99` exceeded `max`.
    LatencyOutOfRange,
    /// `reproj_err_x100_px` above [`VISION_SYNC_MAX_REPROJ_X100`].
    ReprojOutOfRange(u16),
    /// Reserved bytes were non-zero.
    NonZeroReserved,
    /// Unknown [`VisionSyncAckStatus`] discriminant.
    InvalidAckStatus(u8),
    /// `active_nodes` above limit or `pose_valid_nodes > active_nodes`.
    InvalidNodeCounts,
}

/// Coordinator outcome carried by `"VA"` v1 [`VisionSyncAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum VisionSyncAckStatus {
    /// Telemetry sample accepted and merged into fleet tracker.
    Accepted = 0,
    /// Duplicate or out-of-order sequence rejected without mutating state.
    DuplicateOrOutOfOrder = 1,
    /// Stale coordinator epoch rejected fail-closed.
    StaleEpochRejected = 2,
}

impl VisionSyncAckStatus {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError::InvalidAckStatus`].
    pub const fn from_u8(v: u8) -> Result<Self, VisionSyncError> {
        match v {
            0 => Ok(Self::Accepted),
            1 => Ok(Self::DuplicateOrOutOfOrder),
            2 => Ok(Self::StaleEpochRejected),
            other => Err(VisionSyncError::InvalidAckStatus(other)),
        }
    }
}

/// `"VS"` v1 peer-to-coordinator real-time vision telemetry announcement (`64 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionSyncAnnounceFrame {
    /// Reporting camera node ID (`!= 0`).
    pub node_id: u32,
    /// Coordinator authority epoch (`!= 0`).
    pub epoch: u32,
    /// Strictly increasing per-node sequence number (`!= 0`).
    pub seq: u32,
    /// Node monotonic uptime in milliseconds.
    pub uptime_ms: u64,
    /// Frame rate in tenths of Hz (`0..=10_000`).
    pub fps_x10: u16,
    /// Detection pipeline average latency in microseconds (`<= det_max_us`).
    pub det_avg_us: u32,
    /// Detection pipeline P99 latency in microseconds (`<= det_max_us`).
    pub det_p99_us: u32,
    /// Detection pipeline MAX latency in microseconds (`<= 2_000_000`).
    pub det_max_us: u32,
    /// Main vision loop average latency in microseconds (`<= loop_max_us`).
    pub loop_avg_us: u32,
    /// Main vision loop P99 latency in microseconds (`<= loop_max_us`).
    pub loop_p99_us: u32,
    /// Main vision loop MAX latency in microseconds (`<= 2_000_000`).
    pub loop_max_us: u32,
    /// Bitmask of fiducial tag IDs (0..31) currently detected by this node.
    pub detected_tag_mask: u32,
    /// Mean reprojection error in hundredths of a pixel (`0..=50_000`).
    pub reproj_err_x100_px: u16,
    /// Whether this node's latest chassis/board pose solution is valid.
    pub board_pose_valid: bool,
}

impl VisionSyncAnnounceFrame {
    /// Validates all bounds and latency invariants fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub const fn validate(&self) -> Result<(), VisionSyncError> {
        if self.node_id == 0 || self.epoch == 0 || self.seq == 0 {
            return Err(VisionSyncError::ZeroIdentifier);
        }
        if self.fps_x10 > VISION_SYNC_MAX_FPS_X10 {
            return Err(VisionSyncError::FpsOutOfRange(self.fps_x10));
        }
        if self.det_max_us > VISION_SYNC_MAX_LAT_US
            || self.det_avg_us > self.det_max_us
            || self.det_p99_us > self.det_max_us
            || self.loop_max_us > VISION_SYNC_MAX_LAT_US
            || self.loop_avg_us > self.loop_max_us
            || self.loop_p99_us > self.loop_max_us
        {
            return Err(VisionSyncError::LatencyOutOfRange);
        }
        if self.reproj_err_x100_px > VISION_SYNC_MAX_REPROJ_X100 {
            return Err(VisionSyncError::ReprojOutOfRange(self.reproj_err_x100_px));
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 64 B`), returning `64`.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, VisionSyncError> {
        self.validate()?;
        if out.len() < VISION_SYNC_LEN {
            return Err(VisionSyncError::BufferTooSmall);
        }
        out[0..2].copy_from_slice(&VISION_SYNC_MAGIC);
        out[2] = VISION_SYNC_VERSION;
        out[3] = if self.board_pose_valid {
            VISION_SYNC_FLAG_POSE_VALID
        } else {
            0
        };
        out[4..8].copy_from_slice(&self.node_id.to_le_bytes());
        out[8..12].copy_from_slice(&self.epoch.to_le_bytes());
        out[12..16].copy_from_slice(&self.seq.to_le_bytes());
        out[16..24].copy_from_slice(&self.uptime_ms.to_le_bytes());
        out[24..28].copy_from_slice(&self.det_avg_us.to_le_bytes());
        out[28..32].copy_from_slice(&self.det_p99_us.to_le_bytes());
        out[32..36].copy_from_slice(&self.det_max_us.to_le_bytes());
        out[36..40].copy_from_slice(&self.loop_avg_us.to_le_bytes());
        out[40..44].copy_from_slice(&self.loop_p99_us.to_le_bytes());
        out[44..48].copy_from_slice(&self.loop_max_us.to_le_bytes());
        out[48..52].copy_from_slice(&self.detected_tag_mask.to_le_bytes());
        out[52..54].copy_from_slice(&self.fps_x10.to_le_bytes());
        out[54..56].copy_from_slice(&self.reproj_err_x100_px.to_le_bytes());
        out[56..60].copy_from_slice(&[0_u8; 4]);
        let crc = crc32c(&out[..60]);
        out[60..64].copy_from_slice(&crc.to_le_bytes());
        Ok(VISION_SYNC_LEN)
    }

    /// Decodes a `64`-byte `"VS"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, VisionSyncError> {
        if bytes.len() != VISION_SYNC_LEN {
            return Err(VisionSyncError::InvalidLength);
        }
        if bytes[0..2] != VISION_SYNC_MAGIC {
            return Err(VisionSyncError::BadMagic);
        }
        if bytes[2] != VISION_SYNC_VERSION {
            return Err(VisionSyncError::UnsupportedVersion(bytes[2]));
        }
        let expected = u32::from_le_bytes([bytes[60], bytes[61], bytes[62], bytes[63]]);
        if crc32c(&bytes[..60]) != expected {
            return Err(VisionSyncError::BadCrc);
        }
        if (bytes[3] & !VISION_SYNC_FLAGS_MASK) != 0 {
            return Err(VisionSyncError::UnknownFlags(bytes[3]));
        }
        if bytes[56..60] != [0, 0, 0, 0] {
            return Err(VisionSyncError::NonZeroReserved);
        }
        let frame = Self {
            node_id: u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            epoch: u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            seq: u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            uptime_ms: u64::from_le_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
            det_avg_us: u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]),
            det_p99_us: u32::from_le_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]),
            det_max_us: u32::from_le_bytes([bytes[32], bytes[33], bytes[34], bytes[35]]),
            loop_avg_us: u32::from_le_bytes([bytes[36], bytes[37], bytes[38], bytes[39]]),
            loop_p99_us: u32::from_le_bytes([bytes[40], bytes[41], bytes[42], bytes[43]]),
            loop_max_us: u32::from_le_bytes([bytes[44], bytes[45], bytes[46], bytes[47]]),
            detected_tag_mask: u32::from_le_bytes([bytes[48], bytes[49], bytes[50], bytes[51]]),
            fps_x10: u16::from_le_bytes([bytes[52], bytes[53]]),
            reproj_err_x100_px: u16::from_le_bytes([bytes[54], bytes[55]]),
            board_pose_valid: (bytes[3] & VISION_SYNC_FLAG_POSE_VALID) != 0,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// `"VA"` v1 coordinator-to-peer vision telemetry acknowledgement & fleet-worst summary (`36 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionSyncAckFrame {
    /// Active coordinator peer ID (`!= 0`).
    pub coordinator_peer_id: u32,
    /// Reporting node ID being acknowledged (`!= 0`).
    pub target_node_id: u32,
    /// Coordinator authority epoch (`!= 0`).
    pub epoch: u32,
    /// Sequence number of the `"VS"` announcement being acknowledged (`!= 0`).
    pub ack_seq: u32,
    /// Acknowledgement status.
    pub status: VisionSyncAckStatus,
    /// Worst `loop_max_us` across all active (non-stale) fleet nodes.
    pub worst_loop_max_us: u32,
    /// Worst `det_max_us` across all active (non-stale) fleet nodes.
    pub worst_det_max_us: u32,
    /// Number of currently active (non-stale) tracked nodes.
    pub active_nodes: u16,
    /// Number of currently active nodes reporting `board_pose_valid == true`.
    pub pose_valid_nodes: u16,
}

impl VisionSyncAckFrame {
    /// Validates all fields fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub const fn validate(&self) -> Result<(), VisionSyncError> {
        if self.coordinator_peer_id == 0
            || self.target_node_id == 0
            || self.epoch == 0
            || self.ack_seq == 0
        {
            return Err(VisionSyncError::ZeroIdentifier);
        }
        if self.worst_loop_max_us > VISION_SYNC_MAX_LAT_US
            || self.worst_det_max_us > VISION_SYNC_MAX_LAT_US
        {
            return Err(VisionSyncError::LatencyOutOfRange);
        }
        if self.active_nodes > VISION_SYNC_MAX_NODES || self.pose_valid_nodes > self.active_nodes {
            return Err(VisionSyncError::InvalidNodeCounts);
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 36 B`), returning `36`.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, VisionSyncError> {
        self.validate()?;
        if out.len() < VISION_SYNC_ACK_LEN {
            return Err(VisionSyncError::BufferTooSmall);
        }
        out[0..2].copy_from_slice(&VISION_SYNC_ACK_MAGIC);
        out[2] = VISION_SYNC_VERSION;
        out[3] = self.status as u8;
        out[4..8].copy_from_slice(&self.coordinator_peer_id.to_le_bytes());
        out[8..12].copy_from_slice(&self.target_node_id.to_le_bytes());
        out[12..16].copy_from_slice(&self.epoch.to_le_bytes());
        out[16..20].copy_from_slice(&self.ack_seq.to_le_bytes());
        out[20..24].copy_from_slice(&self.worst_loop_max_us.to_le_bytes());
        out[24..28].copy_from_slice(&self.worst_det_max_us.to_le_bytes());
        out[28..30].copy_from_slice(&self.active_nodes.to_le_bytes());
        out[30..32].copy_from_slice(&self.pose_valid_nodes.to_le_bytes());
        let crc = crc32c(&out[..32]);
        out[32..36].copy_from_slice(&crc.to_le_bytes());
        Ok(VISION_SYNC_ACK_LEN)
    }

    /// Decodes a `36`-byte `"VA"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`VisionSyncError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, VisionSyncError> {
        if bytes.len() != VISION_SYNC_ACK_LEN {
            return Err(VisionSyncError::InvalidLength);
        }
        if bytes[0..2] != VISION_SYNC_ACK_MAGIC {
            return Err(VisionSyncError::BadMagic);
        }
        if bytes[2] != VISION_SYNC_VERSION {
            return Err(VisionSyncError::UnsupportedVersion(bytes[2]));
        }
        let expected = u32::from_le_bytes([bytes[32], bytes[33], bytes[34], bytes[35]]);
        if crc32c(&bytes[..32]) != expected {
            return Err(VisionSyncError::BadCrc);
        }
        let status = VisionSyncAckStatus::from_u8(bytes[3])?;
        let frame = Self {
            coordinator_peer_id: u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            target_node_id: u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            epoch: u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            ack_seq: u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]),
            status,
            worst_loop_max_us: u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]),
            worst_det_max_us: u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]),
            active_nodes: u16::from_le_bytes([bytes[28], bytes[29]]),
            pose_valid_nodes: u16::from_le_bytes([bytes[30], bytes[31]]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_sync_announce_and_ack_round_trip_and_reject_tamper_and_bad_bounds() {
        let vs = VisionSyncAnnounceFrame {
            node_id: 103,
            epoch: 2,
            seq: 17,
            uptime_ms: 123_456,
            fps_x10: 600,
            det_avg_us: 3_200,
            det_p99_us: 4_800,
            det_max_us: 5_400,
            loop_avg_us: 4_100,
            loop_p99_us: 6_200,
            loop_max_us: 7_000,
            detected_tag_mask: 0x0000_000F,
            reproj_err_x100_px: 42,
            board_pose_valid: true,
        };
        let mut buf = [0_u8; VISION_SYNC_LEN];
        assert_eq!(vs.encode(&mut buf), Ok(VISION_SYNC_LEN));
        assert_eq!(VisionSyncAnnounceFrame::decode(&buf), Ok(vs));

        // CRC tamper rejected fail-closed.
        let mut bad = buf;
        bad[30] ^= 0x04;
        assert_eq!(
            VisionSyncAnnounceFrame::decode(&bad),
            Err(VisionSyncError::BadCrc)
        );

        // Non-zero reserved rejected even with valid CRC.
        let mut bad_res = buf;
        bad_res[58] = 1;
        let c = crc32c(&bad_res[..60]);
        bad_res[60..64].copy_from_slice(&c.to_le_bytes());
        assert_eq!(
            VisionSyncAnnounceFrame::decode(&bad_res),
            Err(VisionSyncError::NonZeroReserved)
        );

        // Bounds checks.
        let mut b = vs;
        b.det_p99_us = b.det_max_us + 1;
        assert_eq!(b.encode(&mut buf), Err(VisionSyncError::LatencyOutOfRange));
        b = vs;
        b.loop_avg_us = b.loop_max_us + 1;
        assert_eq!(b.encode(&mut buf), Err(VisionSyncError::LatencyOutOfRange));
        b = vs;
        b.fps_x10 = 12_000;
        assert_eq!(
            b.encode(&mut buf),
            Err(VisionSyncError::FpsOutOfRange(12_000))
        );
        b = vs;
        b.reproj_err_x100_px = 60_000;
        assert_eq!(
            b.encode(&mut buf),
            Err(VisionSyncError::ReprojOutOfRange(60_000))
        );

        // Ack round-trip and validation.
        let va = VisionSyncAckFrame {
            coordinator_peer_id: 101,
            target_node_id: 103,
            epoch: 2,
            ack_seq: 17,
            status: VisionSyncAckStatus::Accepted,
            worst_loop_max_us: 8_900,
            worst_det_max_us: 6_100,
            active_nodes: 4,
            pose_valid_nodes: 3,
        };
        let mut abuf = [0_u8; VISION_SYNC_ACK_LEN];
        assert_eq!(va.encode(&mut abuf), Ok(VISION_SYNC_ACK_LEN));
        assert_eq!(VisionSyncAckFrame::decode(&abuf), Ok(va));

        let mut bad_va = va;
        bad_va.pose_valid_nodes = 5;
        assert_eq!(
            bad_va.encode(&mut abuf),
            Err(VisionSyncError::InvalidNodeCounts)
        );
        abuf[10] ^= 0x80;
        assert_eq!(
            VisionSyncAckFrame::decode(&abuf),
            Err(VisionSyncError::BadCrc)
        );
    }
}
