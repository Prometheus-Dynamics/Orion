//! Zero-float `#![no_std]` fleet-wide exposure/gain & AWB synchronization wire codecs
//! (`"EX"` v1 coordinator broadcast + `"EA"` v1 follower acknowledgement).
//!
//! Used by multi-camera vision rigs so all cameras share identical motion-blur, brightness,
//! anti-flicker, and white-balance locks across synchronized capture epochs, while reporting local
//! sensor clamping or fault gates deterministically back to the coordinator.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{WireWriter, has_magic, rd_u8, rd_u16, rd_u32, verify_crc32c};

/// Magic bytes for `"EX"` v1 exposure/gain/AWB broadcast frames.
pub const EXPOSURE_SYNC_MAGIC: [u8; 2] = *b"EX";
/// Magic bytes for `"EA"` v1 exposure/gain/AWB acknowledgement frames.
pub const EXPOSURE_ACK_MAGIC: [u8; 2] = *b"EA";
/// Protocol version for `"EX"` / `"EA"` frames.
pub const EXPOSURE_SYNC_VERSION: u8 = 1;

/// Exact wire length of an `"EX"` v1 [`ExposureSyncFrame`] (32 B body + 4 B CRC-32C).
pub const EXPOSURE_SYNC_LEN: usize = 36;
/// Exact wire length of an `"EA"` v1 [`ExposureAckFrame`] (32 B body + 4 B CRC-32C).
pub const EXPOSURE_ACK_LEN: usize = 36;

/// Minimum allowed exposure duration in microseconds (`10 us`).
pub const EXPOSURE_MIN_US: u32 = 10;
/// Maximum allowed exposure duration in microseconds (`1_000_000 us` = 1 s).
pub const EXPOSURE_MAX_US: u32 = 1_000_000;

/// Unity Q8.8 gain (`1.0x = 256`).
pub const EXPOSURE_Q8_8_ONE: u16 = 256;
/// Minimum allowed Q8.8 sensor gain (`0.25x = 64`).
pub const EXPOSURE_GAIN_MIN_Q8_8: u16 = 64;
/// Maximum allowed Q8.8 sensor gain (`64.0x = 16_384`).
pub const EXPOSURE_GAIN_MAX_Q8_8: u16 = 16_384;

/// Minimum allowed Q8.8 AWB channel gain (`0.25x = 64`).
pub const AWB_GAIN_MIN_Q8_8: u16 = 64;
/// Maximum allowed Q8.8 AWB channel gain (`8.0x = 2_048`).
pub const AWB_GAIN_MAX_Q8_8: u16 = 2_048;

/// Lock manual exposure (disable per-camera auto-exposure).
pub const EXP_LOCK_EXPOSURE: u16 = 1 << 0;
/// Lock manual sensor gain (disable per-camera auto-gain).
pub const EXP_LOCK_GAIN: u16 = 1 << 1;
/// Lock manual white balance gains (disable per-camera AWB drift).
pub const EXP_LOCK_AWB: u16 = 1 << 2;
/// Lock anti-flicker mains banding filter.
pub const EXP_LOCK_ANTI_FLICKER: u16 = 1 << 3;
/// Force re-application even if sensor already holds identical settings.
pub const EXP_FLAG_FORCE_APPLY: u16 = 1 << 4;
/// Valid mask of `"EX"` `lock_flags`.
pub const EXP_LOCK_FLAGS_MASK: u16 =
    EXP_LOCK_EXPOSURE | EXP_LOCK_GAIN | EXP_LOCK_AWB | EXP_LOCK_ANTI_FLICKER | EXP_FLAG_FORCE_APPLY;

/// Follower clamped `exposure_us` to local sensor range.
pub const EXP_ACK_CLAMP_EXPOSURE: u16 = 1 << 0;
/// Follower clamped `gain_q8_8` to local sensor range.
pub const EXP_ACK_CLAMP_GAIN: u16 = 1 << 1;
/// Follower clamped one or more AWB R/G/B gains to local sensor range.
pub const EXP_ACK_CLAMP_AWB: u16 = 1 << 2;
/// Follower sensor does not support requested `anti_flicker_hz`.
pub const EXP_ACK_ANTI_FLICKER_UNSUPPORTED: u16 = 1 << 3;
/// Follower skipped update due to local sensor/camera fault.
pub const EXP_ACK_SENSOR_FAULT: u16 = 1 << 4;
/// Follower rejected broadcast due to stale coordinator epoch.
pub const EXP_ACK_STALE_EPOCH: u16 = 1 << 5;
/// Follower rejected broadcast because coordinator peer ID conflicted in active epoch.
pub const EXP_ACK_WRONG_COORDINATOR: u16 = 1 << 6;
/// Valid mask of `"EA"` `clamp_fault_flags`.
pub const EXP_ACK_FLAGS_MASK: u16 = EXP_ACK_CLAMP_EXPOSURE
    | EXP_ACK_CLAMP_GAIN
    | EXP_ACK_CLAMP_AWB
    | EXP_ACK_ANTI_FLICKER_UNSUPPORTED
    | EXP_ACK_SENSOR_FAULT
    | EXP_ACK_STALE_EPOCH
    | EXP_ACK_WRONG_COORDINATOR;
/// Mask of clamp-only flags in `"EA"`.
pub const EXP_ACK_CLAMP_MASK: u16 = EXP_ACK_CLAMP_EXPOSURE
    | EXP_ACK_CLAMP_GAIN
    | EXP_ACK_CLAMP_AWB
    | EXP_ACK_ANTI_FLICKER_UNSUPPORTED;

/// Validation and codec errors for `"EX"` / `"EA"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExposureSyncError {
    /// Destination buffer too short for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact fixed wire length.
    InvalidLength,
    /// Magic bytes did not match `"EX"` or `"EA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C mismatch (tampered or corrupted frame).
    BadCrc,
    /// Zero peer/coordinator ID, epoch, or sequence number.
    ZeroIdentifier,
    /// `anti_flicker_hz` not in `{0, 50, 60}`.
    InvalidAntiFlicker(u8),
    /// `exposure_us` outside `10..=1_000_000` (when required).
    ExposureOutOfRange(u32),
    /// `gain_q8_8` outside `64..=16_384` (when required).
    GainOutOfRange(u16),
    /// One of `awb_{r,g,b}_q8_8` outside `64..=2_048` (when required).
    AwbOutOfRange(u16),
    /// Unknown flag bits set.
    UnknownFlags(u16),
    /// Reserved bytes were non-zero.
    NonZeroReserved(u16),
    /// Unknown [`ExposureAckStatus`] discriminant.
    InvalidStatus(u8),
    /// `"EA"` status inconsistent with `clamp_fault_flags` or applied values.
    InconsistentAck,
}

/// Follower outcome carried by `"EA"` v1 [`ExposureAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ExposureAckStatus {
    /// Broadcast applied exactly as requested with zero clamping.
    Applied = 0,
    /// Broadcast applied after clamping one or more parameters to local sensor limits.
    AppliedClamped = 1,
    /// Broadcast rejected fail-closed due to stale epoch or conflicting coordinator ID.
    StaleEpochRejected = 2,
    /// Broadcast skipped cleanly because the follower sensor is locally faulted.
    FaultedSkipped = 3,
}

impl ExposureAckStatus {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError::InvalidStatus`].
    pub const fn from_u8(v: u8) -> Result<Self, ExposureSyncError> {
        match v {
            0 => Ok(Self::Applied),
            1 => Ok(Self::AppliedClamped),
            2 => Ok(Self::StaleEpochRejected),
            3 => Ok(Self::FaultedSkipped),
            other => Err(ExposureSyncError::InvalidStatus(other)),
        }
    }
}

/// `"EX"` v1 coordinator-to-fleet exposure, gain, anti-flicker, and AWB lock broadcast (`36 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureSyncFrame {
    /// Active coordinator peer ID (`!= 0`).
    pub coordinator_peer_id: u32,
    /// Coordinator authority epoch / election term (`!= 0`).
    pub epoch: u32,
    /// Monotonic broadcast sequence number (`!= 0`).
    pub seq: u32,
    /// Target manual exposure duration in microseconds (`10..=1_000_000`).
    pub exposure_us: u32,
    /// Target Q8.8 sensor gain (`64..=16_384`; `256 = 1.0x`).
    pub gain_q8_8: u16,
    /// Anti-flicker mains frequency (`0` = off, `50` = 50 Hz, `60` = 60 Hz).
    pub anti_flicker_hz: u8,
    /// Target Q8.8 AWB red channel gain (`64..=2_048`; `256 = 1.0x`).
    pub awb_r_q8_8: u16,
    /// Target Q8.8 AWB green channel gain (`64..=2_048`; `256 = 1.0x`).
    pub awb_g_q8_8: u16,
    /// Target Q8.8 AWB blue channel gain (`64..=2_048`; `256 = 1.0x`).
    pub awb_b_q8_8: u16,
    /// Lock control bitmask (`EXP_LOCK_*`).
    pub lock_flags: u16,
}

impl ExposureSyncFrame {
    /// Validates all fields strictly fail-closed.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub const fn validate(&self) -> Result<(), ExposureSyncError> {
        if self.coordinator_peer_id == 0 || self.epoch == 0 || self.seq == 0 {
            return Err(ExposureSyncError::ZeroIdentifier);
        }
        if self.anti_flicker_hz != 0 && self.anti_flicker_hz != 50 && self.anti_flicker_hz != 60 {
            return Err(ExposureSyncError::InvalidAntiFlicker(self.anti_flicker_hz));
        }
        if self.exposure_us < EXPOSURE_MIN_US || self.exposure_us > EXPOSURE_MAX_US {
            return Err(ExposureSyncError::ExposureOutOfRange(self.exposure_us));
        }
        if self.gain_q8_8 < EXPOSURE_GAIN_MIN_Q8_8 || self.gain_q8_8 > EXPOSURE_GAIN_MAX_Q8_8 {
            return Err(ExposureSyncError::GainOutOfRange(self.gain_q8_8));
        }
        if self.awb_r_q8_8 < AWB_GAIN_MIN_Q8_8 || self.awb_r_q8_8 > AWB_GAIN_MAX_Q8_8 {
            return Err(ExposureSyncError::AwbOutOfRange(self.awb_r_q8_8));
        }
        if self.awb_g_q8_8 < AWB_GAIN_MIN_Q8_8 || self.awb_g_q8_8 > AWB_GAIN_MAX_Q8_8 {
            return Err(ExposureSyncError::AwbOutOfRange(self.awb_g_q8_8));
        }
        if self.awb_b_q8_8 < AWB_GAIN_MIN_Q8_8 || self.awb_b_q8_8 > AWB_GAIN_MAX_Q8_8 {
            return Err(ExposureSyncError::AwbOutOfRange(self.awb_b_q8_8));
        }
        if (self.lock_flags & !EXP_LOCK_FLAGS_MASK) != 0 {
            return Err(ExposureSyncError::UnknownFlags(self.lock_flags));
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 36 B`), returning `36`.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, ExposureSyncError> {
        self.validate()?;
        if out.len() < EXPOSURE_SYNC_LEN {
            return Err(ExposureSyncError::BufferTooSmall);
        }
        let mut w = WireWriter::new(out);
        w.bytes(&EXPOSURE_SYNC_MAGIC)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u8(EXPOSURE_SYNC_VERSION)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u8(self.anti_flicker_hz)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.coordinator_peer_id)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.epoch).ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.exposure_us)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.gain_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.awb_r_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.awb_g_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.awb_b_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.lock_flags)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(0).ok_or(ExposureSyncError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(ExposureSyncError::BufferTooSmall)
    }

    /// Decodes a `36`-byte `"EX"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, ExposureSyncError> {
        if bytes.len() != EXPOSURE_SYNC_LEN {
            return Err(ExposureSyncError::InvalidLength);
        }
        if !has_magic(bytes, EXPOSURE_SYNC_MAGIC) {
            return Err(ExposureSyncError::BadMagic);
        }
        let ver = rd_u8(bytes, 2).ok_or(ExposureSyncError::InvalidLength)?;
        if ver != EXPOSURE_SYNC_VERSION {
            return Err(ExposureSyncError::UnsupportedVersion(ver));
        }
        if !verify_crc32c(bytes, 32) {
            return Err(ExposureSyncError::BadCrc);
        }
        let reserved = rd_u16(bytes, 30).ok_or(ExposureSyncError::InvalidLength)?;
        if reserved != 0 {
            return Err(ExposureSyncError::NonZeroReserved(reserved));
        }
        let frame = Self {
            coordinator_peer_id: rd_u32(bytes, 4).ok_or(ExposureSyncError::InvalidLength)?,
            epoch: rd_u32(bytes, 8).ok_or(ExposureSyncError::InvalidLength)?,
            seq: rd_u32(bytes, 12).ok_or(ExposureSyncError::InvalidLength)?,
            exposure_us: rd_u32(bytes, 16).ok_or(ExposureSyncError::InvalidLength)?,
            gain_q8_8: rd_u16(bytes, 20).ok_or(ExposureSyncError::InvalidLength)?,
            anti_flicker_hz: rd_u8(bytes, 3).ok_or(ExposureSyncError::InvalidLength)?,
            awb_r_q8_8: rd_u16(bytes, 22).ok_or(ExposureSyncError::InvalidLength)?,
            awb_g_q8_8: rd_u16(bytes, 24).ok_or(ExposureSyncError::InvalidLength)?,
            awb_b_q8_8: rd_u16(bytes, 26).ok_or(ExposureSyncError::InvalidLength)?,
            lock_flags: rd_u16(bytes, 28).ok_or(ExposureSyncError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// `"EA"` v1 follower-to-coordinator exposure/gain/AWB acknowledgement (`36 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureAckFrame {
    /// Follower peer ID (`!= 0`).
    pub peer_id: u32,
    /// Epoch echoed (or follower's active epoch when rejecting a stale broadcast; `!= 0`).
    pub epoch: u32,
    /// Broadcast sequence number being acknowledged (`!= 0`).
    pub seq: u32,
    /// Actual applied exposure in microseconds (`0` if rejected/skipped).
    pub applied_exposure_us: u32,
    /// Actual applied Q8.8 sensor gain (`0` if rejected/skipped).
    pub applied_gain_q8_8: u16,
    /// Actual applied Q8.8 AWB red gain (`0` if rejected/skipped).
    pub applied_awb_r_q8_8: u16,
    /// Actual applied Q8.8 AWB green gain (`0` if rejected/skipped).
    pub applied_awb_g_q8_8: u16,
    /// Actual applied Q8.8 AWB blue gain (`0` if rejected/skipped).
    pub applied_awb_b_q8_8: u16,
    /// Clamp and fault indicator bitmask (`EXP_ACK_*`).
    pub clamp_fault_flags: u16,
    /// Follower application status.
    pub status: ExposureAckStatus,
}

impl ExposureAckFrame {
    /// Validates all fields and status/flag consistency fail-closed.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub const fn validate(&self) -> Result<(), ExposureSyncError> {
        if self.peer_id == 0 || self.epoch == 0 || self.seq == 0 {
            return Err(ExposureSyncError::ZeroIdentifier);
        }
        if (self.clamp_fault_flags & !EXP_ACK_FLAGS_MASK) != 0 {
            return Err(ExposureSyncError::UnknownFlags(self.clamp_fault_flags));
        }
        match self.status {
            ExposureAckStatus::Applied | ExposureAckStatus::AppliedClamped => {
                if self.applied_exposure_us < EXPOSURE_MIN_US
                    || self.applied_exposure_us > EXPOSURE_MAX_US
                {
                    return Err(ExposureSyncError::ExposureOutOfRange(
                        self.applied_exposure_us,
                    ));
                }
                if self.applied_gain_q8_8 < EXPOSURE_GAIN_MIN_Q8_8
                    || self.applied_gain_q8_8 > EXPOSURE_GAIN_MAX_Q8_8
                {
                    return Err(ExposureSyncError::GainOutOfRange(self.applied_gain_q8_8));
                }
                if self.applied_awb_r_q8_8 < AWB_GAIN_MIN_Q8_8
                    || self.applied_awb_r_q8_8 > AWB_GAIN_MAX_Q8_8
                {
                    return Err(ExposureSyncError::AwbOutOfRange(self.applied_awb_r_q8_8));
                }
                if self.applied_awb_g_q8_8 < AWB_GAIN_MIN_Q8_8
                    || self.applied_awb_g_q8_8 > AWB_GAIN_MAX_Q8_8
                {
                    return Err(ExposureSyncError::AwbOutOfRange(self.applied_awb_g_q8_8));
                }
                if self.applied_awb_b_q8_8 < AWB_GAIN_MIN_Q8_8
                    || self.applied_awb_b_q8_8 > AWB_GAIN_MAX_Q8_8
                {
                    return Err(ExposureSyncError::AwbOutOfRange(self.applied_awb_b_q8_8));
                }
                let has_clamp = (self.clamp_fault_flags & EXP_ACK_CLAMP_MASK) != 0;
                let has_reject = (self.clamp_fault_flags
                    & (EXP_ACK_SENSOR_FAULT | EXP_ACK_STALE_EPOCH | EXP_ACK_WRONG_COORDINATOR))
                    != 0;
                if has_reject {
                    return Err(ExposureSyncError::InconsistentAck);
                }
                if matches!(self.status, ExposureAckStatus::Applied) && has_clamp {
                    return Err(ExposureSyncError::InconsistentAck);
                }
                if matches!(self.status, ExposureAckStatus::AppliedClamped) && !has_clamp {
                    return Err(ExposureSyncError::InconsistentAck);
                }
            }
            ExposureAckStatus::StaleEpochRejected => {
                if (self.clamp_fault_flags & (EXP_ACK_STALE_EPOCH | EXP_ACK_WRONG_COORDINATOR)) == 0
                {
                    return Err(ExposureSyncError::InconsistentAck);
                }
            }
            ExposureAckStatus::FaultedSkipped => {
                if (self.clamp_fault_flags & EXP_ACK_SENSOR_FAULT) == 0 {
                    return Err(ExposureSyncError::InconsistentAck);
                }
            }
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 36 B`), returning `36`.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, ExposureSyncError> {
        self.validate()?;
        if out.len() < EXPOSURE_ACK_LEN {
            return Err(ExposureSyncError::BufferTooSmall);
        }
        let mut w = WireWriter::new(out);
        w.bytes(&EXPOSURE_ACK_MAGIC)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u8(EXPOSURE_SYNC_VERSION)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u8(self.status as u8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.peer_id)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.epoch).ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u32(self.applied_exposure_us)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.applied_gain_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.applied_awb_r_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.applied_awb_g_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.applied_awb_b_q8_8)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(self.clamp_fault_flags)
            .ok_or(ExposureSyncError::BufferTooSmall)?;
        w.u16(0).ok_or(ExposureSyncError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(ExposureSyncError::BufferTooSmall)
    }

    /// Decodes a `36`-byte `"EA"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`ExposureSyncError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, ExposureSyncError> {
        if bytes.len() != EXPOSURE_ACK_LEN {
            return Err(ExposureSyncError::InvalidLength);
        }
        if !has_magic(bytes, EXPOSURE_ACK_MAGIC) {
            return Err(ExposureSyncError::BadMagic);
        }
        let ver = rd_u8(bytes, 2).ok_or(ExposureSyncError::InvalidLength)?;
        if ver != EXPOSURE_SYNC_VERSION {
            return Err(ExposureSyncError::UnsupportedVersion(ver));
        }
        if !verify_crc32c(bytes, 32) {
            return Err(ExposureSyncError::BadCrc);
        }
        let reserved = rd_u16(bytes, 30).ok_or(ExposureSyncError::InvalidLength)?;
        if reserved != 0 {
            return Err(ExposureSyncError::NonZeroReserved(reserved));
        }
        let status =
            ExposureAckStatus::from_u8(rd_u8(bytes, 3).ok_or(ExposureSyncError::InvalidLength)?)?;
        let frame = Self {
            peer_id: rd_u32(bytes, 4).ok_or(ExposureSyncError::InvalidLength)?,
            epoch: rd_u32(bytes, 8).ok_or(ExposureSyncError::InvalidLength)?,
            seq: rd_u32(bytes, 12).ok_or(ExposureSyncError::InvalidLength)?,
            applied_exposure_us: rd_u32(bytes, 16).ok_or(ExposureSyncError::InvalidLength)?,
            applied_gain_q8_8: rd_u16(bytes, 20).ok_or(ExposureSyncError::InvalidLength)?,
            applied_awb_r_q8_8: rd_u16(bytes, 22).ok_or(ExposureSyncError::InvalidLength)?,
            applied_awb_g_q8_8: rd_u16(bytes, 24).ok_or(ExposureSyncError::InvalidLength)?,
            applied_awb_b_q8_8: rd_u16(bytes, 26).ok_or(ExposureSyncError::InvalidLength)?,
            clamp_fault_flags: rd_u16(bytes, 28).ok_or(ExposureSyncError::InvalidLength)?,
            status,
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
    fn exposure_sync_and_ack_round_trip_and_reject_tamper_and_bad_bounds() {
        let ex = ExposureSyncFrame {
            coordinator_peer_id: 101,
            epoch: 3,
            seq: 42,
            exposure_us: 1_500,
            gain_q8_8: 384,
            anti_flicker_hz: 60,
            awb_r_q8_8: 310,
            awb_g_q8_8: 256,
            awb_b_q8_8: 292,
            lock_flags: EXP_LOCK_EXPOSURE | EXP_LOCK_GAIN | EXP_LOCK_AWB | EXP_LOCK_ANTI_FLICKER,
        };
        let mut buf = [0_u8; EXPOSURE_SYNC_LEN];
        assert_eq!(ex.encode(&mut buf), Ok(EXPOSURE_SYNC_LEN));
        assert_eq!(ExposureSyncFrame::decode(&buf), Ok(ex));

        // CRC tamper rejected fail-closed.
        let mut bad = buf;
        bad[18] ^= 0x04;
        assert_eq!(
            ExposureSyncFrame::decode(&bad),
            Err(ExposureSyncError::BadCrc)
        );

        // Non-zero reserved rejected even with recomputed CRC.
        let mut bad_res = buf;
        bad_res[30] = 1;
        let c = crc32c(&bad_res[..32]);
        bad_res[32..36].copy_from_slice(&c.to_le_bytes());
        assert_eq!(
            ExposureSyncFrame::decode(&bad_res),
            Err(ExposureSyncError::NonZeroReserved(1))
        );

        // Out-of-bounds checks.
        let mut bad_ex = ex;
        bad_ex.anti_flicker_hz = 55;
        assert_eq!(
            bad_ex.encode(&mut buf),
            Err(ExposureSyncError::InvalidAntiFlicker(55))
        );
        bad_ex = ex;
        bad_ex.exposure_us = 5;
        assert_eq!(
            bad_ex.encode(&mut buf),
            Err(ExposureSyncError::ExposureOutOfRange(5))
        );
        bad_ex = ex;
        bad_ex.gain_q8_8 = 20_000;
        assert_eq!(
            bad_ex.encode(&mut buf),
            Err(ExposureSyncError::GainOutOfRange(20_000))
        );
        bad_ex = ex;
        bad_ex.awb_b_q8_8 = 4_000;
        assert_eq!(
            bad_ex.encode(&mut buf),
            Err(ExposureSyncError::AwbOutOfRange(4_000))
        );
        bad_ex = ex;
        bad_ex.lock_flags = 0x8000;
        assert_eq!(
            bad_ex.encode(&mut buf),
            Err(ExposureSyncError::UnknownFlags(0x8000))
        );

        // Ack round-trip for Applied, AppliedClamped, StaleEpochRejected, FaultedSkipped.
        let ack_ok = ExposureAckFrame {
            peer_id: 102,
            epoch: 3,
            seq: 42,
            applied_exposure_us: 1_500,
            applied_gain_q8_8: 384,
            applied_awb_r_q8_8: 310,
            applied_awb_g_q8_8: 256,
            applied_awb_b_q8_8: 292,
            clamp_fault_flags: 0,
            status: ExposureAckStatus::Applied,
        };
        let mut abuf = [0_u8; EXPOSURE_ACK_LEN];
        assert_eq!(ack_ok.encode(&mut abuf), Ok(EXPOSURE_ACK_LEN));
        assert_eq!(ExposureAckFrame::decode(&abuf), Ok(ack_ok));

        // AppliedClamped requires at least one clamp bit.
        let mut bad_ack = ack_ok;
        bad_ack.status = ExposureAckStatus::AppliedClamped;
        assert_eq!(
            bad_ack.encode(&mut abuf),
            Err(ExposureSyncError::InconsistentAck)
        );
        bad_ack.clamp_fault_flags = EXP_ACK_CLAMP_EXPOSURE | EXP_ACK_CLAMP_AWB;
        assert_eq!(bad_ack.encode(&mut abuf), Ok(EXPOSURE_ACK_LEN));
        assert_eq!(ExposureAckFrame::decode(&abuf), Ok(bad_ack));

        // StaleEpochRejected requires stale/wrong-coord flag.
        let stale_ack = ExposureAckFrame {
            peer_id: 103,
            epoch: 4,
            seq: 42,
            applied_exposure_us: 0,
            applied_gain_q8_8: 0,
            applied_awb_r_q8_8: 0,
            applied_awb_g_q8_8: 0,
            applied_awb_b_q8_8: 0,
            clamp_fault_flags: EXP_ACK_STALE_EPOCH,
            status: ExposureAckStatus::StaleEpochRejected,
        };
        assert_eq!(stale_ack.encode(&mut abuf), Ok(EXPOSURE_ACK_LEN));
        assert_eq!(ExposureAckFrame::decode(&abuf), Ok(stale_ack));

        // Tampered ACK rejected.
        abuf[9] ^= 0x80;
        assert_eq!(
            ExposureAckFrame::decode(&abuf),
            Err(ExposureSyncError::BadCrc)
        );
    }
}
