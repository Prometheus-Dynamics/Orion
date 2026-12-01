//! Zero-float `#![no_std]` closed-loop fleet VTS/FPS pacing wire codecs
//! (`"PC"` v1 pacing command + `"PA"` v1 pacing acknowledgement).
//!
//! Coordinates per-node sensor vertical-total-size (VTS), target frame period, slice count, and
//! safe exposure-first throttling across a multi-MCU vision fleet with strict bounds and
//! Castagnoli CRC-32C fail-closed integrity.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division, strictly zero
//! `min` fields.

use crate::codec_io::{WireWriter, has_magic, rd_u8, rd_u16, rd_u32, verify_crc32c};

/// Magic bytes for `"PC"` v1 coordinator-to-node pacing commands.
pub const PACING_CMD_MAGIC: [u8; 2] = *b"PC";
/// Magic bytes for `"PA"` v1 node-to-coordinator pacing acknowledgements.
pub const PACING_ACK_MAGIC: [u8; 2] = *b"PA";
/// Protocol version for `"PC"` / `"PA"` frames.
pub const PACING_VERSION: u8 = 1;

/// Exact wire length of a `"PC"` v1 [`PacingCommandFrame`] (`28 B` body + `4 B` CRC-32C).
pub const PACING_CMD_LEN: usize = 32;
/// Exact wire length of a `"PA"` v1 [`PacingAckFrame`] (`32 B` body + `4 B` CRC-32C).
pub const PACING_ACK_LEN: usize = 36;

/// `"PC"` flag: dispatch command on the urgent lane immediately.
pub const PC_FLAG_URGENT: u8 = 1 << 0;
/// `"PC"` flag: node must emit a `"PA"` acknowledgement for this command.
pub const PC_FLAG_REQUIRE_ACK: u8 = 1 << 1;
/// `"PC"` flag: clamp/apply safe exposure before changing VTS/period to avoid frame over-exposure.
pub const PC_FLAG_SAFE_EXPOSURE_FIRST: u8 = 1 << 2;
/// Valid bitmask for `"PC"` `flags`.
pub const PC_FLAGS_MASK: u8 = PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST;

/// Upper bound on sensor VTS register value (`16-bit` register space).
pub const PACING_VTS_HI: u32 = 65_535;
/// Lower bound on valid non-zero frame period in microseconds (`1000 Hz`).
pub const PACING_PERIOD_LO_US: u32 = 1_000;
/// Upper bound on valid frame period in microseconds (`0.5 Hz` / `2 s`).
pub const PACING_PERIOD_HI_US: u32 = 2_000_000;
/// Upper bound on exposure time in microseconds (`2 s`).
pub const PACING_EXPOSURE_HI_US: u32 = 2_000_000;
/// Upper bound on frame headroom in microseconds (`2 s`).
pub const PACING_HEADROOM_HI_US: u32 = 2_000_000;
/// Maximum allowed `requested_slices` count (`0..=64`).
pub const PACING_MAX_SLICES: u16 = 64;

/// Validation and codec errors for `"PC"` / `"PA"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacingError {
    /// Destination buffer is too small for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact wire length.
    InvalidLength,
    /// Magic bytes did not match `"PC"` or `"PA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C verification failed (corrupted or tampered frame).
    BadCrc,
    /// Unknown [`PacingAction`] discriminant.
    InvalidAction(u8),
    /// Unknown [`PacingAckStatus`] discriminant.
    InvalidAckStatus(u8),
    /// Unknown flag bits set.
    UnknownFlags(u8),
    /// Reserved byte(s) were non-zero.
    NonZeroReserved,
    /// Required identifier (`coordinator_id`, `target_node_id`, `node_id`, or `cmd_seq`) was zero.
    ZeroIdentifier,
    /// `requested_vts` or `applied_vts` out of valid range.
    VtsOutOfRange(u32),
    /// `requested_period_us` or `applied_period_us` out of valid range.
    PeriodOutOfRange(u32),
    /// `requested_slices` exceeded [`PACING_MAX_SLICES`].
    SlicesOutOfRange(u16),
    /// `applied_exposure_us` exceeded `applied_period_us` or [`PACING_EXPOSURE_HI_US`].
    ExposureOutOfRange(u32),
    /// `headroom_us` exceeded [`PACING_HEADROOM_HI_US`].
    HeadroomOutOfRange(u32),
}

/// Pacing control action carried by `"PC"` v1 [`PacingCommandFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PacingAction {
    /// Keep current VTS/period unchanged (heartbeat / status probe).
    Hold = 0,
    /// Apply explicit sensor VTS register value (`requested_vts != 0`).
    SetVts = 1,
    /// Apply explicit target frame period in microseconds (`requested_period_us != 0`).
    SetTargetPeriodUs = 2,
    /// Throttle frame rate using `requested_vts` and/or `requested_period_us`.
    ThrottleFps = 3,
    /// Restore node default VTS, period, and exposure settings.
    RestoreDefault = 4,
}

impl PacingAction {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`PacingError::InvalidAction`].
    pub const fn from_u8(v: u8) -> Result<Self, PacingError> {
        match v {
            0 => Ok(Self::Hold),
            1 => Ok(Self::SetVts),
            2 => Ok(Self::SetTargetPeriodUs),
            3 => Ok(Self::ThrottleFps),
            4 => Ok(Self::RestoreDefault),
            other => Err(PacingError::InvalidAction(other)),
        }
    }
}

/// Outcome status carried by `"PA"` v1 [`PacingAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PacingAckStatus {
    /// Requested pacing settings applied exactly.
    Applied = 0,
    /// Requested VTS/period exceeded hardware bounds and was safely clamped.
    Clamped = 1,
    /// Command rejected without mutating hardware state.
    Rejected = 2,
    /// Node was already operating at the requested target settings (or `Hold`).
    AlreadyAtTarget = 3,
}

impl PacingAckStatus {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`PacingError::InvalidAckStatus`].
    pub const fn from_u8(v: u8) -> Result<Self, PacingError> {
        match v {
            0 => Ok(Self::Applied),
            1 => Ok(Self::Clamped),
            2 => Ok(Self::Rejected),
            3 => Ok(Self::AlreadyAtTarget),
            other => Err(PacingError::InvalidAckStatus(other)),
        }
    }
}

/// `"PC"` v1 coordinator-to-node closed-loop pacing command (`32 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacingCommandFrame {
    /// Issuing coordinator node ID (`!= 0`).
    pub coordinator_id: u32,
    /// Target camera node ID (`!= 0`).
    pub target_node_id: u32,
    /// Strictly increasing per-node command sequence (`!= 0`).
    pub cmd_seq: u32,
    /// Requested pacing action.
    pub action: PacingAction,
    /// Requested sensor VTS (`<= PACING_VTS_HI`; `!= 0` required for `SetVts`).
    pub requested_vts: u32,
    /// Requested frame period in microseconds (`0` or `1_000..=2_000_000`).
    pub requested_period_us: u32,
    /// Requested rolling/capture slice count (`0..=64`).
    pub requested_slices: u16,
    /// Bitmask of `PC_FLAG_*`.
    pub flags: u8,
}

impl PacingCommandFrame {
    /// Validates all fields fail-closed.
    ///
    /// # Errors
    ///
    /// Returns a [`PacingError`] describing the first violated invariant.
    pub const fn validate(&self) -> Result<(), PacingError> {
        if (self.flags & !PC_FLAGS_MASK) != 0 {
            return Err(PacingError::UnknownFlags(self.flags));
        }
        if self.coordinator_id == 0 || self.target_node_id == 0 || self.cmd_seq == 0 {
            return Err(PacingError::ZeroIdentifier);
        }
        if self.requested_slices > PACING_MAX_SLICES {
            return Err(PacingError::SlicesOutOfRange(self.requested_slices));
        }
        if self.requested_vts > PACING_VTS_HI {
            return Err(PacingError::VtsOutOfRange(self.requested_vts));
        }
        if self.requested_period_us != 0
            && (self.requested_period_us < PACING_PERIOD_LO_US
                || self.requested_period_us > PACING_PERIOD_HI_US)
        {
            return Err(PacingError::PeriodOutOfRange(self.requested_period_us));
        }
        match self.action {
            PacingAction::SetVts => {
                if self.requested_vts == 0 {
                    return Err(PacingError::VtsOutOfRange(0));
                }
            }
            PacingAction::SetTargetPeriodUs => {
                if self.requested_period_us == 0 {
                    return Err(PacingError::PeriodOutOfRange(0));
                }
            }
            PacingAction::ThrottleFps => {
                if self.requested_vts == 0 && self.requested_period_us == 0 {
                    return Err(PacingError::PeriodOutOfRange(0));
                }
            }
            PacingAction::Hold | PacingAction::RestoreDefault => {}
        }
        Ok(())
    }

    /// Encodes this `"PC"` v1 frame (`32 B`) into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] if validation fails or `dst.len() < PACING_CMD_LEN`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, PacingError> {
        self.validate()?;
        if dst.len() < PACING_CMD_LEN {
            return Err(PacingError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&PACING_CMD_MAGIC)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u8(PACING_VERSION).ok_or(PacingError::BufferTooSmall)?;
        w.u8(self.action as u8).ok_or(PacingError::BufferTooSmall)?;
        w.u8(self.flags).ok_or(PacingError::BufferTooSmall)?;
        w.u8(0).ok_or(PacingError::BufferTooSmall)?;
        w.u16(self.requested_slices)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.coordinator_id)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.target_node_id)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.cmd_seq).ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.requested_vts)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.requested_period_us)
            .ok_or(PacingError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(PacingError::BufferTooSmall)
    }

    /// Decodes and validates a `"PC"` v1 frame (`32 B`) from `src`.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] on bad length, magic, version, CRC-32C, or invariant violation.
    pub fn decode(src: &[u8]) -> Result<Self, PacingError> {
        if src.len() != PACING_CMD_LEN {
            return Err(PacingError::InvalidLength);
        }
        if !has_magic(src, PACING_CMD_MAGIC) {
            return Err(PacingError::BadMagic);
        }
        let version = rd_u8(src, 2).ok_or(PacingError::InvalidLength)?;
        if version != PACING_VERSION {
            return Err(PacingError::UnsupportedVersion(version));
        }
        if !verify_crc32c(src, 28) {
            return Err(PacingError::BadCrc);
        }
        if rd_u8(src, 5) != Some(0) {
            return Err(PacingError::NonZeroReserved);
        }
        let frame = Self {
            coordinator_id: rd_u32(src, 8).ok_or(PacingError::InvalidLength)?,
            target_node_id: rd_u32(src, 12).ok_or(PacingError::InvalidLength)?,
            cmd_seq: rd_u32(src, 16).ok_or(PacingError::InvalidLength)?,
            action: PacingAction::from_u8(rd_u8(src, 3).ok_or(PacingError::InvalidLength)?)?,
            requested_vts: rd_u32(src, 20).ok_or(PacingError::InvalidLength)?,
            requested_period_us: rd_u32(src, 24).ok_or(PacingError::InvalidLength)?,
            requested_slices: rd_u16(src, 6).ok_or(PacingError::InvalidLength)?,
            flags: rd_u8(src, 4).ok_or(PacingError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// `"PA"` v1 node-to-coordinator pacing acknowledgement (`36 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacingAckFrame {
    /// Responding node ID (`!= 0`).
    pub node_id: u32,
    /// Coordinator node ID (`!= 0`).
    pub coordinator_id: u32,
    /// Command sequence acknowledged (`!= 0`).
    pub acked_cmd_seq: u32,
    /// Application outcome status.
    pub status: PacingAckStatus,
    /// Active applied sensor VTS (`1..=PACING_VTS_HI`).
    pub applied_vts: u32,
    /// Active applied frame period in microseconds (`1_000..=2_000_000`).
    pub applied_period_us: u32,
    /// Active applied exposure time in microseconds (`<= applied_period_us`).
    pub applied_exposure_us: u32,
    /// Remaining frame timing headroom in microseconds (`<= PACING_HEADROOM_HI_US`).
    pub headroom_us: u32,
}

impl PacingAckFrame {
    /// Validates all fields fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] on zero IDs or out-of-range VTS/period/exposure/headroom.
    pub const fn validate(&self) -> Result<(), PacingError> {
        if self.node_id == 0 || self.coordinator_id == 0 || self.acked_cmd_seq == 0 {
            return Err(PacingError::ZeroIdentifier);
        }
        if self.applied_vts == 0 || self.applied_vts > PACING_VTS_HI {
            return Err(PacingError::VtsOutOfRange(self.applied_vts));
        }
        if self.applied_period_us < PACING_PERIOD_LO_US
            || self.applied_period_us > PACING_PERIOD_HI_US
        {
            return Err(PacingError::PeriodOutOfRange(self.applied_period_us));
        }
        if self.applied_exposure_us > PACING_EXPOSURE_HI_US
            || self.applied_exposure_us > self.applied_period_us
        {
            return Err(PacingError::ExposureOutOfRange(self.applied_exposure_us));
        }
        if self.headroom_us > PACING_HEADROOM_HI_US {
            return Err(PacingError::HeadroomOutOfRange(self.headroom_us));
        }
        Ok(())
    }

    /// Encodes this `"PA"` v1 frame (`36 B`) into `dst`.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] if validation fails or `dst.len() < PACING_ACK_LEN`.
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, PacingError> {
        self.validate()?;
        if dst.len() < PACING_ACK_LEN {
            return Err(PacingError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&PACING_ACK_MAGIC)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u8(PACING_VERSION).ok_or(PacingError::BufferTooSmall)?;
        w.u8(self.status as u8).ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.node_id).ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.coordinator_id)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.acked_cmd_seq)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.applied_vts).ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.applied_period_us)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.applied_exposure_us)
            .ok_or(PacingError::BufferTooSmall)?;
        w.u32(self.headroom_us).ok_or(PacingError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(PacingError::BufferTooSmall)
    }

    /// Decodes and validates a `"PA"` v1 frame (`36 B`) from `src`.
    ///
    /// # Errors
    ///
    /// Returns [`PacingError`] on bad length, magic, version, CRC-32C, or invariant violation.
    pub fn decode(src: &[u8]) -> Result<Self, PacingError> {
        if src.len() != PACING_ACK_LEN {
            return Err(PacingError::InvalidLength);
        }
        if !has_magic(src, PACING_ACK_MAGIC) {
            return Err(PacingError::BadMagic);
        }
        let version = rd_u8(src, 2).ok_or(PacingError::InvalidLength)?;
        if version != PACING_VERSION {
            return Err(PacingError::UnsupportedVersion(version));
        }
        if !verify_crc32c(src, 32) {
            return Err(PacingError::BadCrc);
        }
        let frame = Self {
            node_id: rd_u32(src, 4).ok_or(PacingError::InvalidLength)?,
            coordinator_id: rd_u32(src, 8).ok_or(PacingError::InvalidLength)?,
            acked_cmd_seq: rd_u32(src, 12).ok_or(PacingError::InvalidLength)?,
            status: PacingAckStatus::from_u8(rd_u8(src, 3).ok_or(PacingError::InvalidLength)?)?,
            applied_vts: rd_u32(src, 16).ok_or(PacingError::InvalidLength)?,
            applied_period_us: rd_u32(src, 20).ok_or(PacingError::InvalidLength)?,
            applied_exposure_us: rd_u32(src, 24).ok_or(PacingError::InvalidLength)?,
            headroom_us: rd_u32(src, 28).ok_or(PacingError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crc32c;

    #[test]
    fn pacing_command_and_ack_round_trip_and_reject_tamper_and_bad_bounds() {
        let cmd = PacingCommandFrame {
            coordinator_id: 101,
            target_node_id: 103,
            cmd_seq: 9,
            action: PacingAction::ThrottleFps,
            requested_vts: 2_400,
            requested_period_us: 33_333,
            requested_slices: 4,
            flags: PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
        };
        let mut cbuf = [0_u8; PACING_CMD_LEN];
        assert_eq!(cmd.encode(&mut cbuf), Ok(PACING_CMD_LEN));
        assert_eq!(PacingCommandFrame::decode(&cbuf), Ok(cmd));

        // CRC tamper rejection
        let mut cbad = cbuf;
        cbad[16] ^= 0x01;
        assert_eq!(PacingCommandFrame::decode(&cbad), Err(PacingError::BadCrc));

        // Non-zero reserved rejection (re-signed)
        let mut cres = cbuf;
        cres[5] = 0x01;
        let crc = crc32c(&cres[..28]);
        cres[28..32].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            PacingCommandFrame::decode(&cres),
            Err(PacingError::NonZeroReserved)
        );

        // Action/bounds invariant rejections
        assert_eq!(
            PacingCommandFrame {
                action: PacingAction::SetVts,
                requested_vts: 0,
                ..cmd
            }
            .validate(),
            Err(PacingError::VtsOutOfRange(0))
        );
        assert_eq!(
            PacingCommandFrame {
                requested_period_us: 500,
                ..cmd
            }
            .validate(),
            Err(PacingError::PeriodOutOfRange(500))
        );
        assert_eq!(
            PacingCommandFrame {
                requested_slices: PACING_MAX_SLICES + 1,
                ..cmd
            }
            .validate(),
            Err(PacingError::SlicesOutOfRange(PACING_MAX_SLICES + 1))
        );

        // PA v1 round-trip
        let ack = PacingAckFrame {
            node_id: 103,
            coordinator_id: 101,
            acked_cmd_seq: 9,
            status: PacingAckStatus::Clamped,
            applied_vts: 2_400,
            applied_period_us: 33_333,
            applied_exposure_us: 12_000,
            headroom_us: 21_333,
        };
        let mut abuf = [0_u8; PACING_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf), Ok(PACING_ACK_LEN));
        assert_eq!(PacingAckFrame::decode(&abuf), Ok(ack));

        // PA CRC tamper & exposure > period rejection
        let mut abad = abuf;
        abad[20] ^= 0x40;
        assert_eq!(PacingAckFrame::decode(&abad), Err(PacingError::BadCrc));
        assert_eq!(
            PacingAckFrame {
                applied_exposure_us: 40_000,
                ..ack
            }
            .validate(),
            Err(PacingError::ExposureOutOfRange(40_000))
        );
    }
}
