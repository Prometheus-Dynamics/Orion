//! Zero-alloc `#![no_std]` fleet camera & vision pipeline control command (`"CC"` v1
//! [`FleetControlCmd`]) and acknowledgement (`"CA"` v1 [`FleetControlAck`]).
//!
//! ## `FleetControlCmd` wire layout (`"CC"` v1, 32 bytes LE + Castagnoli CRC-32C)
//! ```text
//! [0..2]   magic            = *b"CC"
//! [2]      version          = 1
//! [3]      flags            = u8 (FCTRL_FLAG_*, upper bits 0)
//! [4..8]   target_node_id   = u32 LE (0 = fleet broadcast, != 0 = unicast MCU)
//! [8..12]  cmd_seq          = u32 LE (!= 0, idempotent sequence)
//! [12..14] apply_mask       = u16 LE (FCTRL_FIELD_*, != 0, upper bits 0)
//! [14..16] gain_q8          = u16 LE (Q8.8 gain; 256 == 1.0x)
//! [16..20] exposure_us      = u32 LE (camera exposure in microseconds)
//! [20..22] tag_size_mm      = u16 LE (physical fiducial marker side length in mm)
//! [22]     dictionary       = u8 (`FiducialDict`)
//! [23]     bool_bits        = u8 (bit 0 = ae_enable, bit 1 = pipeline_enabled, bits 2..7 = 0)
//! [24..28] issued_ts_us     = u32 LE (issuer timestamp low 32 bits in us)
//! [28..32] crc32c           = u32 LE covering [0..28]
//! ```
//!
//! ## `FleetControlAck` wire layout (`"CA"` v1, 32 bytes LE + Castagnoli CRC-32C)
//! ```text
//! [0..2]   magic            = *b"CA"
//! [2]      version          = 1
//! [3]      status           = u8 (`FleetControlStatus`)
//! [4..8]   node_id          = u32 LE (!= 0)
//! [8..12]  cmd_seq          = u32 LE (echoed command seq, or 0 on BadCrc)
//! [12..16] applied_seq      = u32 LE (highest cmd_seq applied on this node)
//! [16..20] active_exposure  = u32 LE (active exposure_us)
//! [20..22] active_gain_q8   = u16 LE (active gain_q8)
//! [22..24] active_tag_mm    = u16 LE (active tag_size_mm)
//! [24]     active_dict      = u8 (`FiducialDict`)
//! [25]     active_bool_bits = u8 (bit 0 = ae_enable, bit 1 = pipeline_enabled, bits 2..7 = 0)
//! [26..28] reserved         = [0, 0]
//! [28..32] crc32c           = u32 LE covering [0..28]
//! ```

use crate::codec_io::{WireWriter, has_magic, rd_u8, rd_u16, rd_u32, verify_crc32c};

use super::FleetCtrlError;

/// Magic bytes starting every encoded [`FleetControlCmd`]: `"CC"`.
pub const FLEET_CTRL_CMD_MAGIC: [u8; 2] = *b"CC";
/// Current [`FleetControlCmd`] wire version.
pub const FLEET_CTRL_CMD_VERSION: u8 = 1;
/// Fixed byte length of an encoded [`FleetControlCmd`] including trailing CRC-32C.
pub const FLEET_CTRL_CMD_LEN: usize = 32;

/// Magic bytes starting every encoded [`FleetControlAck`]: `"CA"`.
pub const FLEET_CTRL_ACK_MAGIC: [u8; 2] = *b"CA";
/// Current [`FleetControlAck`] wire version.
pub const FLEET_CTRL_ACK_VERSION: u8 = 1;
/// Fixed byte length of an encoded [`FleetControlAck`] including trailing CRC-32C.
pub const FLEET_CTRL_ACK_LEN: usize = 32;

/// Apply-mask bit: update `exposure_us`.
pub const FCTRL_FIELD_EXPOSURE: u16 = 1 << 0;
/// Apply-mask bit: update `gain_q8`.
pub const FCTRL_FIELD_GAIN: u16 = 1 << 1;
/// Apply-mask bit: update `ae_enable`.
pub const FCTRL_FIELD_AE: u16 = 1 << 2;
/// Apply-mask bit: update `dictionary`.
pub const FCTRL_FIELD_DICT: u16 = 1 << 3;
/// Apply-mask bit: update `tag_size_mm`.
pub const FCTRL_FIELD_TAG_SIZE: u16 = 1 << 4;
/// Apply-mask bit: update `pipeline_enabled`.
pub const FCTRL_FIELD_PIPELINE: u16 = 1 << 5;
/// Apply-mask selecting all 6 camera/pipeline control fields.
pub const FCTRL_FIELDS_ALL: u16 = FCTRL_FIELD_EXPOSURE
    | FCTRL_FIELD_GAIN
    | FCTRL_FIELD_AE
    | FCTRL_FIELD_DICT
    | FCTRL_FIELD_TAG_SIZE
    | FCTRL_FIELD_PIPELINE;

/// Command flag: allow applying even if `cmd_seq` is older than `applied_seq` (master recovery).
pub const FCTRL_FLAG_FORCE_APPLY: u8 = 0x01;
/// Command flag: hint to persist applied settings to non-volatile storage.
pub const FCTRL_FLAG_PERSIST: u8 = 0x02;
/// Bitmask of all defined `FCTRL_FLAG_*` bits.
pub const FCTRL_FLAGS_MASK: u8 = FCTRL_FLAG_FORCE_APPLY | FCTRL_FLAG_PERSIST;

/// Minimum valid manual exposure time in microseconds (`50 us`).
pub const FCTRL_EXPOSURE_MIN_US: u32 = 50;
/// Maximum valid manual exposure time in microseconds (`100_000 us` = 100 ms).
pub const FCTRL_EXPOSURE_MAX_US: u32 = 100_000;

/// Unity Q8.8 sensor gain (`1.0x == 256`).
pub const FCTRL_GAIN_Q8_ONE: u16 = 256;
/// Minimum valid Q8.8 sensor gain (`0.25x == 64`).
pub const FCTRL_GAIN_MIN_Q8: u16 = 64;
/// Maximum valid Q8.8 sensor gain (`64.0x == 16_384`).
pub const FCTRL_GAIN_MAX_Q8: u16 = 16_384;

/// Minimum valid physical fiducial side length in millimeters (`10 mm`).
pub const FCTRL_TAG_SIZE_MIN_MM: u16 = 10;
/// Maximum valid physical fiducial side length in millimeters (`2_000 mm`).
pub const FCTRL_TAG_SIZE_MAX_MM: u16 = 2_000;

const BOOL_BIT_AE: u8 = 0x01;
const BOOL_BIT_PIPELINE: u8 = 0x02;
const BOOL_BITS_MASK: u8 = BOOL_BIT_AE | BOOL_BIT_PIPELINE;

/// Fiducial marker dictionary selectable over [`FleetControlCmd`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FiducialDict {
    /// Compact 16h5 dictionary.
    Tag16h5 = 1,
    /// 25h9 dictionary.
    Tag25h9 = 2,
    /// Standard 36h11 dictionary.
    Tag36h11 = 3,
    /// Standard 41h12 dictionary.
    TagStandard41h12 = 4,
    /// Circle 21h7 dictionary.
    TagCircle21h7 = 5,
}

impl FiducialDict {
    /// Decodes a wire discriminant into [`FiducialDict`].
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidKind`].
    pub const fn from_u8(raw: u8) -> Result<Self, FleetCtrlError> {
        match raw {
            1 => Ok(Self::Tag16h5),
            2 => Ok(Self::Tag25h9),
            3 => Ok(Self::Tag36h11),
            4 => Ok(Self::TagStandard41h12),
            5 => Ok(Self::TagCircle21h7),
            _ => Err(FleetCtrlError::InvalidKind),
        }
    }
}

/// Active camera sensor and fiducial vision pipeline settings held on an MCU.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraPipelineConfig {
    /// Manual exposure time in microseconds (`50..=100_000`).
    pub exposure_us: u32,
    /// Sensor gain in Q8.8 fixed-point (`256 == 1.0x`, `64..=16_384`).
    pub gain_q8: u16,
    /// Whether auto-exposure is enabled.
    pub ae_enable: bool,
    /// Active fiducial marker dictionary (`16h5`, `36h11`, etc.).
    pub dictionary: FiducialDict,
    /// Physical fiducial marker side length in millimeters (`10..=2_000`).
    pub tag_size_mm: u16,
    /// Whether the on-device vision detection pipeline is enabled.
    pub pipeline_enabled: bool,
}

impl CameraPipelineConfig {
    /// Sensible power-on default: `exposure=6000 us`, `gain=1.0x`, `ae=true`, `36h11`,
    /// `tag_size_mm=165`, `pipeline_enabled=true`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            exposure_us: 6_000,
            gain_q8: FCTRL_GAIN_Q8_ONE,
            ae_enable: true,
            dictionary: FiducialDict::Tag36h11,
            tag_size_mm: 165,
            pipeline_enabled: true,
        }
    }

    /// Validates all field bounds (fail-closed).
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`].
    pub const fn validate(&self) -> Result<(), FleetCtrlError> {
        if self.exposure_us < FCTRL_EXPOSURE_MIN_US
            || self.exposure_us > FCTRL_EXPOSURE_MAX_US
            || self.gain_q8 < FCTRL_GAIN_MIN_Q8
            || self.gain_q8 > FCTRL_GAIN_MAX_Q8
            || self.tag_size_mm < FCTRL_TAG_SIZE_MIN_MM
            || self.tag_size_mm > FCTRL_TAG_SIZE_MAX_MM
        {
            return Err(FleetCtrlError::InvalidFields);
        }
        Ok(())
    }

    #[must_use]
    const fn bool_bits(&self) -> u8 {
        (if self.ae_enable { BOOL_BIT_AE } else { 0 })
            | (if self.pipeline_enabled {
                BOOL_BIT_PIPELINE
            } else {
                0
            })
    }

    /// Applies the fields selected by `cmd.apply_mask` atomically.
    pub fn apply_cmd(&mut self, cmd: &FleetControlCmd) {
        if (cmd.apply_mask & FCTRL_FIELD_EXPOSURE) != 0 {
            self.exposure_us = cmd.exposure_us;
        }
        if (cmd.apply_mask & FCTRL_FIELD_GAIN) != 0 {
            self.gain_q8 = cmd.gain_q8;
        }
        if (cmd.apply_mask & FCTRL_FIELD_AE) != 0 {
            self.ae_enable = cmd.ae_enable;
        }
        if (cmd.apply_mask & FCTRL_FIELD_DICT) != 0 {
            self.dictionary = cmd.dictionary;
        }
        if (cmd.apply_mask & FCTRL_FIELD_TAG_SIZE) != 0 {
            self.tag_size_mm = cmd.tag_size_mm;
        }
        if (cmd.apply_mask & FCTRL_FIELD_PIPELINE) != 0 {
            self.pipeline_enabled = cmd.pipeline_enabled;
        }
    }
}

impl Default for CameraPipelineConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// 32-byte `"CC"` v1 idempotent camera & vision pipeline control command with Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetControlCmd {
    /// Target MCU `node_id` (`0` = fleet-wide broadcast to all MCUs).
    pub target_node_id: u32,
    /// Monotonic idempotent command sequence (`!= 0`).
    pub cmd_seq: u32,
    /// Bitmask of `FCTRL_FIELD_*` fields to apply (must be non-zero).
    pub apply_mask: u16,
    /// Camera exposure in microseconds (validated when [`FCTRL_FIELD_EXPOSURE`] is set).
    pub exposure_us: u32,
    /// Sensor gain in Q8.8 (validated when [`FCTRL_FIELD_GAIN`] is set).
    pub gain_q8: u16,
    /// Auto-exposure enable flag (applied when [`FCTRL_FIELD_AE`] is set).
    pub ae_enable: bool,
    /// Fiducial dictionary (validated when [`FCTRL_FIELD_DICT`] is set).
    pub dictionary: FiducialDict,
    /// Physical fiducial side length in mm (validated when [`FCTRL_FIELD_TAG_SIZE`] is set).
    pub tag_size_mm: u16,
    /// On-device vision pipeline enable (applied when [`FCTRL_FIELD_PIPELINE`] is set).
    pub pipeline_enabled: bool,
    /// Command flag bitmask (`FCTRL_FLAG_*`).
    pub flags: u8,
    /// Low 32 bits of issuer fleet timestamp in microseconds.
    pub issued_ts_us: u32,
}

impl FleetControlCmd {
    /// Builds a full-update command applying all 6 fields from `cfg`.
    #[must_use]
    pub const fn from_config(
        target_node_id: u32,
        cmd_seq: u32,
        cfg: CameraPipelineConfig,
        issued_ts_us: u32,
    ) -> Self {
        Self {
            target_node_id,
            cmd_seq,
            apply_mask: FCTRL_FIELDS_ALL,
            exposure_us: cfg.exposure_us,
            gain_q8: cfg.gain_q8,
            ae_enable: cfg.ae_enable,
            dictionary: cfg.dictionary,
            tag_size_mm: cfg.tag_size_mm,
            pipeline_enabled: cfg.pipeline_enabled,
            flags: 0,
            issued_ts_us,
        }
    }

    /// Validates command invariants and bounds for every selected field (fail-closed).
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`].
    pub const fn validate(&self) -> Result<(), FleetCtrlError> {
        if self.cmd_seq == 0
            || self.apply_mask == 0
            || (self.apply_mask & !FCTRL_FIELDS_ALL) != 0
            || (self.flags & !FCTRL_FLAGS_MASK) != 0
        {
            return Err(FleetCtrlError::InvalidFields);
        }
        if (self.apply_mask & FCTRL_FIELD_EXPOSURE) != 0
            && (self.exposure_us < FCTRL_EXPOSURE_MIN_US
                || self.exposure_us > FCTRL_EXPOSURE_MAX_US)
        {
            return Err(FleetCtrlError::InvalidFields);
        }
        if (self.apply_mask & FCTRL_FIELD_GAIN) != 0
            && (self.gain_q8 < FCTRL_GAIN_MIN_Q8 || self.gain_q8 > FCTRL_GAIN_MAX_Q8)
        {
            return Err(FleetCtrlError::InvalidFields);
        }
        if (self.apply_mask & FCTRL_FIELD_TAG_SIZE) != 0
            && (self.tag_size_mm < FCTRL_TAG_SIZE_MIN_MM
                || self.tag_size_mm > FCTRL_TAG_SIZE_MAX_MM)
        {
            return Err(FleetCtrlError::InvalidFields);
        }
        Ok(())
    }

    /// Encodes this command as exactly 32 little-endian bytes with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`] or [`FleetCtrlError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, FleetCtrlError> {
        self.validate()?;
        let out = dst
            .get_mut(..FLEET_CTRL_CMD_LEN)
            .ok_or(FleetCtrlError::BufferTooSmall)?;
        let bool_bits = (if self.ae_enable { BOOL_BIT_AE } else { 0 })
            | (if self.pipeline_enabled {
                BOOL_BIT_PIPELINE
            } else {
                0
            });
        let mut w = WireWriter::new(out);
        w.bytes(&FLEET_CTRL_CMD_MAGIC)
            .and_then(|()| w.u8(FLEET_CTRL_CMD_VERSION))
            .and_then(|()| w.u8(self.flags))
            .and_then(|()| w.u32(self.target_node_id))
            .and_then(|()| w.u32(self.cmd_seq))
            .and_then(|()| w.u16(self.apply_mask))
            .and_then(|()| w.u16(self.gain_q8))
            .and_then(|()| w.u32(self.exposure_us))
            .and_then(|()| w.u16(self.tag_size_mm))
            .and_then(|()| w.u8(self.dictionary as u8))
            .and_then(|()| w.u8(bool_bits))
            .and_then(|()| w.u32(self.issued_ts_us))
            .and_then(|()| w.finish_crc32c())
            .ok_or(FleetCtrlError::BufferTooSmall)
    }

    /// Decodes and validates a 32-byte [`FleetControlCmd`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError`].
    pub fn decode(src: &[u8]) -> Result<Self, FleetCtrlError> {
        if src.len() < FLEET_CTRL_CMD_LEN {
            return Err(FleetCtrlError::Truncated);
        }
        if src.len() > FLEET_CTRL_CMD_LEN {
            return Err(FleetCtrlError::TrailingBytes);
        }
        if !has_magic(src, FLEET_CTRL_CMD_MAGIC) {
            return Err(FleetCtrlError::BadMagic);
        }
        if rd_u8(src, 2) != Some(FLEET_CTRL_CMD_VERSION) {
            return Err(FleetCtrlError::UnsupportedVersion);
        }
        if !verify_crc32c(src, 28) {
            return Err(FleetCtrlError::BadCrc);
        }
        let bool_bits = rd_u8(src, 23).ok_or(FleetCtrlError::Truncated)?;
        if (bool_bits & !BOOL_BITS_MASK) != 0 {
            return Err(FleetCtrlError::InvalidFields);
        }
        let dictionary = FiducialDict::from_u8(rd_u8(src, 22).ok_or(FleetCtrlError::Truncated)?)?;
        let cmd = Self {
            target_node_id: rd_u32(src, 4).ok_or(FleetCtrlError::Truncated)?,
            cmd_seq: rd_u32(src, 8).ok_or(FleetCtrlError::Truncated)?,
            apply_mask: rd_u16(src, 12).ok_or(FleetCtrlError::Truncated)?,
            exposure_us: rd_u32(src, 16).ok_or(FleetCtrlError::Truncated)?,
            gain_q8: rd_u16(src, 14).ok_or(FleetCtrlError::Truncated)?,
            ae_enable: (bool_bits & BOOL_BIT_AE) != 0,
            dictionary,
            tag_size_mm: rd_u16(src, 20).ok_or(FleetCtrlError::Truncated)?,
            pipeline_enabled: (bool_bits & BOOL_BIT_PIPELINE) != 0,
            flags: rd_u8(src, 3).ok_or(FleetCtrlError::Truncated)?,
            issued_ts_us: rd_u32(src, 24).ok_or(FleetCtrlError::Truncated)?,
        };
        cmd.validate()?;
        Ok(cmd)
    }
}

/// Result status returned inside a `"CA"` v1 [`FleetControlAck`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FleetControlStatus {
    /// New command applied cleanly to the MCU's active [`CameraPipelineConfig`].
    Applied = 0,
    /// Idempotent duplicate (`cmd_seq == applied_seq`); config untouched.
    AlreadyApplied = 1,
    /// Stale sequence (`cmd_seq < applied_seq` without `FCTRL_FLAG_FORCE_APPLY`); ignored.
    StaleSeq = 2,
    /// Command addressed a different `target_node_id`; ignored.
    WrongTarget = 3,
    /// One or more parameter bounds failed validation; config untouched.
    InvalidParam = 4,
    /// Command failed Castagnoli CRC-32C or wire framing check; config untouched.
    BadCrc = 5,
}

impl FleetControlStatus {
    /// Decodes a wire discriminant into [`FleetControlStatus`].
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidKind`].
    pub const fn from_u8(raw: u8) -> Result<Self, FleetCtrlError> {
        match raw {
            0 => Ok(Self::Applied),
            1 => Ok(Self::AlreadyApplied),
            2 => Ok(Self::StaleSeq),
            3 => Ok(Self::WrongTarget),
            4 => Ok(Self::InvalidParam),
            5 => Ok(Self::BadCrc),
            _ => Err(FleetCtrlError::InvalidKind),
        }
    }

    /// Returns `true` for [`Self::Applied`] or [`Self::AlreadyApplied`].
    #[must_use]
    pub const fn is_ok(self) -> bool {
        matches!(self, Self::Applied | Self::AlreadyApplied)
    }
}

/// 32-byte `"CA"` v1 command acknowledgement with active config readback and Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetControlAck {
    /// Responding MCU `node_id` (`!= 0`).
    pub node_id: u32,
    /// Echoed `cmd_seq` (or `0` when the command failed CRC before decode).
    pub cmd_seq: u32,
    /// Highest `cmd_seq` applied on this MCU.
    pub applied_seq: u32,
    /// Outcome status.
    pub status: FleetControlStatus,
    /// Active [`CameraPipelineConfig`] readback after handling the command.
    pub active: CameraPipelineConfig,
}

impl FleetControlAck {
    /// Validates fail-closed invariants.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`].
    pub const fn validate(&self) -> Result<(), FleetCtrlError> {
        if self.node_id == 0 {
            return Err(FleetCtrlError::InvalidFields);
        }
        self.active.validate()
    }

    /// Encodes this ACK as exactly 32 little-endian bytes with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`] or [`FleetCtrlError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, FleetCtrlError> {
        self.validate()?;
        let out = dst
            .get_mut(..FLEET_CTRL_ACK_LEN)
            .ok_or(FleetCtrlError::BufferTooSmall)?;
        let mut w = WireWriter::new(out);
        w.bytes(&FLEET_CTRL_ACK_MAGIC)
            .and_then(|()| w.u8(FLEET_CTRL_ACK_VERSION))
            .and_then(|()| w.u8(self.status as u8))
            .and_then(|()| w.u32(self.node_id))
            .and_then(|()| w.u32(self.cmd_seq))
            .and_then(|()| w.u32(self.applied_seq))
            .and_then(|()| w.u32(self.active.exposure_us))
            .and_then(|()| w.u16(self.active.gain_q8))
            .and_then(|()| w.u16(self.active.tag_size_mm))
            .and_then(|()| w.u8(self.active.dictionary as u8))
            .and_then(|()| w.u8(self.active.bool_bits()))
            .and_then(|()| w.bytes(&[0, 0]))
            .and_then(|()| w.finish_crc32c())
            .ok_or(FleetCtrlError::BufferTooSmall)
    }

    /// Decodes and validates a 32-byte [`FleetControlAck`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError`].
    pub fn decode(src: &[u8]) -> Result<Self, FleetCtrlError> {
        if src.len() < FLEET_CTRL_ACK_LEN {
            return Err(FleetCtrlError::Truncated);
        }
        if src.len() > FLEET_CTRL_ACK_LEN {
            return Err(FleetCtrlError::TrailingBytes);
        }
        if !has_magic(src, FLEET_CTRL_ACK_MAGIC) {
            return Err(FleetCtrlError::BadMagic);
        }
        if rd_u8(src, 2) != Some(FLEET_CTRL_ACK_VERSION) {
            return Err(FleetCtrlError::UnsupportedVersion);
        }
        if rd_u8(src, 26) != Some(0) || rd_u8(src, 27) != Some(0) {
            return Err(FleetCtrlError::InvalidFields);
        }
        if !verify_crc32c(src, 28) {
            return Err(FleetCtrlError::BadCrc);
        }
        let bool_bits = rd_u8(src, 25).ok_or(FleetCtrlError::Truncated)?;
        if (bool_bits & !BOOL_BITS_MASK) != 0 {
            return Err(FleetCtrlError::InvalidFields);
        }
        let status = FleetControlStatus::from_u8(rd_u8(src, 3).ok_or(FleetCtrlError::Truncated)?)?;
        let dictionary = FiducialDict::from_u8(rd_u8(src, 24).ok_or(FleetCtrlError::Truncated)?)?;
        let ack = Self {
            node_id: rd_u32(src, 4).ok_or(FleetCtrlError::Truncated)?,
            cmd_seq: rd_u32(src, 8).ok_or(FleetCtrlError::Truncated)?,
            applied_seq: rd_u32(src, 12).ok_or(FleetCtrlError::Truncated)?,
            status,
            active: CameraPipelineConfig {
                exposure_us: rd_u32(src, 16).ok_or(FleetCtrlError::Truncated)?,
                gain_q8: rd_u16(src, 20).ok_or(FleetCtrlError::Truncated)?,
                ae_enable: (bool_bits & BOOL_BIT_AE) != 0,
                dictionary,
                tag_size_mm: rd_u16(src, 22).ok_or(FleetCtrlError::Truncated)?,
                pipeline_enabled: (bool_bits & BOOL_BIT_PIPELINE) != 0,
            },
        };
        ack.validate()?;
        Ok(ack)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fleet_control_cmd_and_ack_round_trip_and_reject_tamper_or_bad_bounds() {
        let cfg = CameraPipelineConfig {
            exposure_us: 4_500,
            gain_q8: 512,
            ae_enable: false,
            dictionary: FiducialDict::Tag36h11,
            tag_size_mm: 165,
            pipeline_enabled: true,
        };
        let cmd = FleetControlCmd::from_config(0, 1, cfg, 987_654);
        let mut buf = [0_u8; FLEET_CTRL_CMD_LEN];
        assert_eq!(cmd.encode(&mut buf).unwrap(), FLEET_CTRL_CMD_LEN);
        assert_eq!(FleetControlCmd::decode(&buf).unwrap(), cmd);

        // Tamper 1 bit -> BadCrc.
        let mut bad = buf;
        bad[18] ^= 0x04;
        assert_eq!(FleetControlCmd::decode(&bad), Err(FleetCtrlError::BadCrc));

        // Out-of-bounds exposure rejected.
        let mut bad_exp = cmd;
        bad_exp.exposure_us = 10;
        assert_eq!(bad_exp.encode(&mut buf), Err(FleetCtrlError::InvalidFields));

        let ack = FleetControlAck {
            node_id: 102,
            cmd_seq: 1,
            applied_seq: 1,
            status: FleetControlStatus::Applied,
            active: cfg,
        };
        let mut abuf = [0_u8; FLEET_CTRL_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf).unwrap(), FLEET_CTRL_ACK_LEN);
        assert_eq!(FleetControlAck::decode(&abuf).unwrap(), ack);

        abuf[10] ^= 0x01;
        assert_eq!(FleetControlAck::decode(&abuf), Err(FleetCtrlError::BadCrc));
    }
}
