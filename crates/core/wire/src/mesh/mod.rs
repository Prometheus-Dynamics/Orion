//! Zero-alloc `#![no_std]` multi-MCU mesh peer discovery (`"MB"` v1) and dense 64-tag vision
//! batch framing (`"DT"` v1).
//!
//! - [`McuPeerBeacon`]: compact 32-byte little-endian binary beacon with trailing Castagnoli
//!   CRC-32C carrying `node_id`, [`McuTransportKind`] (`USB-NCM`, `Ethernet`, `Wi-Fi`,
//!   `USB-UART`), IPv4 address + port, capabilities bitmask, election priority, uptime, and
//!   revision.
//! - [`McuPeerTable`]: fixed-capacity peer directory (default `16` peers) with automatic lease
//!   expiry, reboot detection, and deterministic primary camera-host election across all peers.
//! - [`DenseTagBatchFrame`] / [`DenseTagBatchView`]: zero-alloc fixed-point wire codec carrying
//!   up to 64 fiducial tag detections and a `u64` pose bitmask for optional compact 6-DOF poses.
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `McuPeerBeacon` wire layout (32 bytes, little-endian)
//! ```text
//! [0..2]   magic        = *b"MB"
//! [2]      version      = 1
//! [3]      transport    = u8 (1=UsbNcm, 2=Ethernet, 3=Wifi, 4=UsbUart)
//! [4]      flags        = u8 (MESH_FLAG_*, upper bits 0)
//! [5]      priority     = u8 (camera-host election priority hint; higher wins)
//! [6..8]   port         = u16 LE
//! [8..12]  node_id      = u32 LE (!= 0)
//! [12..16] ipv4         = [u8; 4]
//! [16..20] capabilities = u32 LE (MESH_CAP_*, unknown bits rejected)
//! [20..24] uptime_s     = u32 LE
//! [24..28] revision     = u32 LE
//! [28..32] crc32c       = u32 LE covering [0..28]
//! ```

use crate::codec_io::{WireWriter, has_magic, rd_array, rd_u8, rd_u16, rd_u32, verify_crc32c};

mod dense_tags;
mod table;

pub use dense_tags::{
    DENSE_TAG_2D_LEN, DENSE_TAG_BATCH_MAGIC, DENSE_TAG_BATCH_MAX_LEN, DENSE_TAG_BATCH_VERSION,
    DENSE_TAG_FLAG_CLOCK_LOCKED, DENSE_TAG_FLAG_EXPOSURE_VALID, DENSE_TAG_FLAG_MULTI_FAMILY,
    DENSE_TAG_FLAG_TRUNCATED, DENSE_TAG_FLAGS_MASK, DENSE_TAG_HEADER_LEN, DENSE_TAG_MAX_DETECTIONS,
    DENSE_TAG_POSE_LEN, DenseTag2d, DenseTagBatchFrame, DenseTagBatchHeader, DenseTagBatchView,
    DenseTagEntry, DenseTagIter, DenseTagPose, dense_tag_batch_len, tag_family,
};
pub use table::{
    McuPeerEntry, McuPeerTable, McuPeerTableConfig, McuPeerTableStats, PeerTableEvent,
};

/// Magic bytes starting every encoded [`McuPeerBeacon`]: `"MB"`.
pub const MCU_PEER_BEACON_MAGIC: [u8; 2] = *b"MB";

/// Current [`McuPeerBeacon`] wire format version.
pub const MCU_PEER_BEACON_VERSION: u8 = 1;

/// Fixed byte length of an encoded [`McuPeerBeacon`] including trailing CRC-32C.
pub const MCU_PEER_BEACON_LEN: usize = 32;

/// Fixed byte length of the trailing Castagnoli CRC-32C on mesh frames.
pub const MESH_CRC_LEN: usize = 4;

/// Default peer table capacity matching typical multi-MCU subnets.
pub const MESH_DEFAULT_PEERS: usize = 16;

/// Default camera-host election priority hint.
pub const MESH_DEFAULT_PRIORITY: u8 = 100;

/// Capability bit: node has an active image capture sensor.
pub const MESH_CAP_CAMERA: u32 = 1 << 0;
/// Capability bit: node drives a local display surface.
pub const MESH_CAP_DISPLAY: u32 = 1 << 1;
/// Capability bit: node runs on-device visual / fiducial detection.
pub const MESH_CAP_VISION: u32 = 1 << 2;
/// Capability bit: node serves an on-device web UI / HTTP dashboard.
pub const MESH_CAP_WEB_UI: u32 = 1 << 3;
/// Capability bit: node bridges between transports (e.g. Ethernet <-> USB-UART).
pub const MESH_CAP_GATEWAY: u32 = 1 << 4;
/// Capability bit: node supports 2-way `ClockSync`.
pub const MESH_CAP_CLOCKSYNC: u32 = 1 << 5;
/// Capability bit: node supports OTA firmware updates.
pub const MESH_CAP_OTA: u32 = 1 << 6;
/// Capability bit: node streams telemetry topics.
pub const MESH_CAP_TELEMETRY: u32 = 1 << 7;

/// Bitmask of all defined `MESH_CAP_*` capability bits.
pub const MESH_CAPS_MASK: u32 = MESH_CAP_CAMERA
    | MESH_CAP_DISPLAY
    | MESH_CAP_VISION
    | MESH_CAP_WEB_UI
    | MESH_CAP_GATEWAY
    | MESH_CAP_CLOCKSYNC
    | MESH_CAP_OTA
    | MESH_CAP_TELEMETRY;

/// Beacon flag: node clock is locked via 2-way `ClockSync`.
pub const MESH_FLAG_CLOCK_LOCKED: u8 = 0x01;
/// Beacon flag: node is currently streaming live frames.
pub const MESH_FLAG_STREAMING: u8 = 0x02;
/// Beacon flag: node is thermally or link degraded (deprioritized for primary election).
pub const MESH_FLAG_DEGRADED: u8 = 0x04;
/// Beacon flag: node currently believes it is the elected primary camera host.
pub const MESH_FLAG_PRIMARY_CLAIM: u8 = 0x08;

/// Bitmask of all defined `MESH_FLAG_*` beacon flags.
pub const MESH_FLAGS_MASK: u8 =
    MESH_FLAG_CLOCK_LOCKED | MESH_FLAG_STREAMING | MESH_FLAG_DEGRADED | MESH_FLAG_PRIMARY_CLAIM;

/// Errors produced when validating, encoding, decoding, or tracking mesh frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MeshError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required by header, records, or CRC trailer.
    Truncated,
    /// Input slice contains unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match the expected frame type.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Unrecognized [`McuTransportKind`] discriminant.
    InvalidTransport,
    /// Zero `node_id` or non-zero reserved capability/flag bits in [`McuPeerBeacon`].
    InvalidBeacon,
    /// Invalid header dimensions, flags, `tag_count`, `pose_count`, or `pose_mask`.
    InvalidHeader,
    /// Invalid Hamming distance or non-zero reserved bytes in [`DenseTag2d`].
    InvalidTag,
    /// Non-unit Q14 quaternion or non-zero reserved bytes in [`DenseTagPose`].
    InvalidPose,
    /// Attempted to encode more than [`DENSE_TAG_MAX_DETECTIONS`] (64) detections.
    TooManyTags,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// [`McuPeerTable`] has no free slots available.
    TableFull,
}

/// Physical or logical transport carried by an [`McuPeerBeacon`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum McuTransportKind {
    /// USB Network Control Model (CDC-NCM) IP link.
    UsbNcm = 1,
    /// Wired 10/100/1000 Ethernet MAC/PHY link.
    Ethernet = 2,
    /// IEEE 802.11 Wi-Fi STA/AP link.
    Wifi = 3,
    /// Framed COBS USB-UART / USB-CDC serial link.
    UsbUart = 4,
}

impl McuTransportKind {
    /// Parses a wire discriminant into [`McuTransportKind`].
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidTransport`].
    pub const fn from_u8(raw: u8) -> Result<Self, MeshError> {
        match raw {
            1 => Ok(Self::UsbNcm),
            2 => Ok(Self::Ethernet),
            3 => Ok(Self::Wifi),
            4 => Ok(Self::UsbUart),
            _ => Err(MeshError::InvalidTransport),
        }
    }

    /// Deterministic bandwidth/reliability preference rank used as a camera-host election
    /// tie-breaker (higher is preferred: `Ethernet > UsbNcm > Wifi > UsbUart`).
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Ethernet => 4,
            Self::UsbNcm => 3,
            Self::Wifi => 2,
            Self::UsbUart => 1,
        }
    }

    /// Returns `true` when this transport carries native IPv4/UDP/TCP framing.
    #[must_use]
    pub const fn is_ip_transport(self) -> bool {
        !matches!(self, Self::UsbUart)
    }
}

/// Compact 32-byte multi-MCU peer discovery beacon (`"MB"` v1 + Castagnoli CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPeerBeacon {
    /// Unique non-zero MCU node identifier (e.g. truncated hardware MAC/UID).
    pub node_id: u32,
    /// Transport over which this node is reachable.
    pub transport: McuTransportKind,
    /// IPv4 address in network byte order (`[0, 0, 0, 0]` when unassigned or USB-UART).
    pub ipv4: [u8; 4],
    /// Service port (`0` when unassigned or USB-UART).
    pub port: u16,
    /// Bitmask of `MESH_CAP_*` capabilities.
    pub capabilities: u32,
    /// Monotonic uptime in whole seconds since boot (used for reboot detection).
    pub uptime_s: u32,
    /// Firmware / mesh interface revision number.
    pub revision: u32,
    /// Camera-host election priority hint (higher preferred; default [`MESH_DEFAULT_PRIORITY`]).
    pub priority: u8,
    /// Status flag bitmask (`MESH_FLAG_*`).
    pub flags: u8,
}

impl McuPeerBeacon {
    /// Builds a beacon with default priority (`100`) and zero flags.
    #[must_use]
    pub const fn new(
        node_id: u32,
        transport: McuTransportKind,
        ipv4: [u8; 4],
        port: u16,
        capabilities: u32,
        uptime_s: u32,
        revision: u32,
    ) -> Self {
        Self {
            node_id,
            transport,
            ipv4,
            port,
            capabilities,
            uptime_s,
            revision,
            priority: MESH_DEFAULT_PRIORITY,
            flags: 0,
        }
    }

    /// Sets the camera-host election priority hint.
    #[must_use]
    pub const fn with_priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    /// Sets the `MESH_FLAG_*` bitmask.
    #[must_use]
    pub const fn with_flags(mut self, flags: u8) -> Self {
        self.flags = flags;
        self
    }

    /// Returns `true` if all bits in `cap` are advertised.
    #[must_use]
    pub const fn has_cap(&self, cap: u32) -> bool {
        (self.capabilities & cap) == cap
    }

    /// Returns `true` if this node advertises [`MESH_CAP_CAMERA`].
    #[must_use]
    pub const fn is_camera_capable(&self) -> bool {
        self.has_cap(MESH_CAP_CAMERA)
    }

    /// Returns `true` if [`MESH_FLAG_DEGRADED`] is set.
    #[must_use]
    pub const fn is_degraded(&self) -> bool {
        (self.flags & MESH_FLAG_DEGRADED) != 0
    }

    /// Validates all fail-closed beacon invariants.
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidBeacon`].
    pub const fn validate(&self) -> Result<(), MeshError> {
        if self.node_id == 0
            || (self.flags & !MESH_FLAGS_MASK) != 0
            || (self.capabilities & !MESH_CAPS_MASK) != 0
        {
            return Err(MeshError::InvalidBeacon);
        }
        Ok(())
    }

    /// Encodes this beacon as exactly 32 little-endian bytes with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MeshError::InvalidBeacon`] or [`MeshError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, MeshError> {
        self.validate()?;
        let out = dst
            .get_mut(..MCU_PEER_BEACON_LEN)
            .ok_or(MeshError::BufferTooSmall)?;
        let mut w = WireWriter::new(out);
        w.bytes(&MCU_PEER_BEACON_MAGIC)
            .and_then(|()| w.u8(MCU_PEER_BEACON_VERSION))
            .and_then(|()| w.u8(self.transport as u8))
            .and_then(|()| w.u8(self.flags))
            .and_then(|()| w.u8(self.priority))
            .and_then(|()| w.u16(self.port))
            .and_then(|()| w.u32(self.node_id))
            .and_then(|()| w.bytes(&self.ipv4))
            .and_then(|()| w.u32(self.capabilities))
            .and_then(|()| w.u32(self.uptime_s))
            .and_then(|()| w.u32(self.revision))
            .and_then(|()| w.finish_crc32c())
            .ok_or(MeshError::BufferTooSmall)
    }

    /// Decodes and validates a 32-byte [`McuPeerBeacon`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`MeshError`].
    pub fn decode(src: &[u8]) -> Result<Self, MeshError> {
        if src.len() < MCU_PEER_BEACON_LEN {
            return Err(MeshError::Truncated);
        }
        if src.len() > MCU_PEER_BEACON_LEN {
            return Err(MeshError::TrailingBytes);
        }
        if !has_magic(src, MCU_PEER_BEACON_MAGIC) {
            return Err(MeshError::BadMagic);
        }
        if rd_u8(src, 2) != Some(MCU_PEER_BEACON_VERSION) {
            return Err(MeshError::UnsupportedVersion);
        }
        if !verify_crc32c(src, 28) {
            return Err(MeshError::BadCrc);
        }
        let transport = McuTransportKind::from_u8(rd_u8(src, 3).ok_or(MeshError::Truncated)?)?;
        let beacon = Self {
            node_id: rd_u32(src, 8).ok_or(MeshError::Truncated)?,
            transport,
            ipv4: rd_array::<4>(src, 12).ok_or(MeshError::Truncated)?,
            port: rd_u16(src, 6).ok_or(MeshError::Truncated)?,
            capabilities: rd_u32(src, 16).ok_or(MeshError::Truncated)?,
            uptime_s: rd_u32(src, 20).ok_or(MeshError::Truncated)?,
            revision: rd_u32(src, 24).ok_or(MeshError::Truncated)?,
            priority: rd_u8(src, 5).ok_or(MeshError::Truncated)?,
            flags: rd_u8(src, 4).ok_or(MeshError::Truncated)?,
        };
        beacon.validate()?;
        Ok(beacon)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crc32c;

    #[test]
    fn peer_beacon_round_trips_and_rejects_corruption_or_invalid_fields() {
        let beacon = McuPeerBeacon::new(
            0x1020_3040,
            McuTransportKind::Ethernet,
            [192, 168, 50, 11],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION | MESH_CAP_WEB_UI,
            420,
            7,
        )
        .with_priority(180)
        .with_flags(MESH_FLAG_CLOCK_LOCKED | MESH_FLAG_STREAMING);

        let mut buf = [0_u8; MCU_PEER_BEACON_LEN];
        let n = beacon.encode(&mut buf).unwrap();
        assert_eq!(n, MCU_PEER_BEACON_LEN);
        assert_eq!(McuPeerBeacon::decode(&buf).unwrap(), beacon);

        // Flip any bit -> BadCrc.
        let mut bad = buf;
        bad[14] ^= 0x04;
        assert_eq!(McuPeerBeacon::decode(&bad), Err(MeshError::BadCrc));

        // Truncated / trailing bytes rejected.
        assert_eq!(McuPeerBeacon::decode(&buf[..31]), Err(MeshError::Truncated));
        let mut over = [0_u8; 33];
        over[..32].copy_from_slice(&buf);
        assert_eq!(McuPeerBeacon::decode(&over), Err(MeshError::TrailingBytes));

        // Invalid transport discriminant rejected even with recomputed CRC.
        let mut bad_tr = buf;
        bad_tr[3] = 9;
        let crc = crc32c(&bad_tr[..28]);
        bad_tr[28..32].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            McuPeerBeacon::decode(&bad_tr),
            Err(MeshError::InvalidTransport)
        );

        // Zero node_id and unknown capability bits rejected.
        let mut zero_id = beacon;
        zero_id.node_id = 0;
        assert_eq!(zero_id.encode(&mut buf), Err(MeshError::InvalidBeacon));
        let mut bad_cap = beacon;
        bad_cap.capabilities |= 1 << 30;
        assert_eq!(bad_cap.encode(&mut buf), Err(MeshError::InvalidBeacon));
    }

    fn sample_dense_header(seq: u32) -> DenseTagBatchHeader {
        DenseTagBatchHeader {
            source_node_id: 101,
            sensor_id: 1,
            seq,
            capture_ts_us: 12_345_678,
            detect_us: 2_100,
            frame_w: 1280,
            frame_h: 800,
            flags: DENSE_TAG_FLAG_CLOCK_LOCKED | DENSE_TAG_FLAG_EXPOSURE_VALID,
            tag_count: 0,
            pose_count: 0,
            pose_mask: 0,
        }
    }

    #[test]
    fn dense_tag_batch_round_trips_full_64_tags_with_sparse_and_full_poses() {
        let mut frame = DenseTagBatchFrame::new(sample_dense_header(42)).unwrap();
        for i in 0..DENSE_TAG_MAX_DETECTIONS {
            let tag = DenseTag2d {
                tag_id: (i as u16) + 1,
                family_id: tag_family::TAG_36H11,
                hamming: (i & 1) as u8,
                decision_margin_q4: 600 + (i as u16) * 4,
                corners_q4: [100, 100, 200, 100, 200, 200, 100, 200],
            };
            let pose = (i % 4 == 0).then_some(DenseTagPose {
                translation_q12_mm: [
                    ((i as i32) * 100) << 12,
                    -250 << 12,
                    (1_500 + (i as i32) * 20) << 12,
                ],
                quat_q14: [16_384, 0, 0, 0],
                reproj_err_q8: 48,
            });
            frame.push(tag, pose).unwrap();
        }
        assert_eq!(frame.tags().len(), 64);
        assert_eq!(frame.poses().len(), 16);
        assert_eq!(frame.encoded_len(), dense_tag_batch_len(64, 16));
        assert_eq!(
            frame.push(DenseTag2d::EMPTY, None),
            Err(MeshError::TooManyTags)
        );

        let mut buf = [0_u8; DENSE_TAG_BATCH_MAX_LEN];
        let n = frame.encode(&mut buf).unwrap();
        assert_eq!(n, dense_tag_batch_len(64, 16));

        let view = DenseTagBatchFrame::decode_view(&buf[..n]).unwrap();
        assert_eq!(view.tag_count(), 64);
        assert_eq!(view.pose_count(), 16);
        assert_eq!(view.header().source_node_id, 101);
        assert!(view.pose(0).is_some());
        assert!(view.pose(1).is_none());
        assert_eq!(
            view.pose(60).unwrap().translation_q12_mm[0],
            (60 * 100) << 12
        );
        assert_eq!(view.iter().count(), 64);
        assert_eq!(DenseTagBatchFrame::decode(&buf[..n]).unwrap(), frame);

        let mut full = DenseTagBatchFrame::new(sample_dense_header(43)).unwrap();
        for i in 0..64 {
            full.push(
                DenseTag2d {
                    tag_id: i as u16,
                    ..DenseTag2d::EMPTY
                },
                Some(DenseTagPose::IDENTITY),
            )
            .unwrap();
        }
        let n_full = full.encode(&mut buf).unwrap();
        assert_eq!(n_full, DENSE_TAG_BATCH_MAX_LEN);
        assert_eq!(n_full, 3_116);
        let full_view = DenseTagBatchView::decode(&buf[..n_full]).unwrap();
        assert_eq!(full_view.tag_count(), 64);
        assert_eq!(full_view.pose_count(), 64);
        assert_eq!(full_view.header().pose_mask, u64::MAX);

        buf[n_full - 10] ^= 0x10;
        assert_eq!(
            DenseTagBatchView::decode(&buf[..n_full]),
            Err(MeshError::BadCrc)
        );
    }

    #[test]
    fn dense_tag_batch_rejects_bad_pose_mask_and_non_unit_quaternion() {
        let bad_hdr = DenseTagBatchHeader {
            tag_count: 2,
            pose_count: 1,
            pose_mask: 1 << 5,
            ..sample_dense_header(1)
        };
        assert_eq!(bad_hdr.validate(), Err(MeshError::InvalidHeader));

        let bad_pose = DenseTagPose {
            translation_q12_mm: [0; 3],
            quat_q14: [1_000, 0, 0, 0],
            reproj_err_q8: 0,
        };
        assert_eq!(bad_pose.validate(), Err(MeshError::InvalidPose));
    }
}
