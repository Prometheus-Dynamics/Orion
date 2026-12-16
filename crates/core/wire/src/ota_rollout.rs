//! Zero-float `#![no_std]` staged canary-then-fleet OTA rollout & trial-boot health consensus
//! wire codecs (`"OR"` v1 coordinator directive + `"OA"` v1 follower trial-boot acknowledgement).
//!
//! Pairs with [`crate::sector_ota`] (sector-delta image delivery) and [`crate::election`]
//! (monotonic coordinator epochs) so a coordinator advances `Canary -> Fleet -> Commit` only once
//! canary peers confirm healthy trial boots, and halts with `AbortRollback` if any peer reports
//! `RollbackRequired`, `RolledBack`, or a latched camera/link/watchdog/flash/brownout fault.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{WireWriter, has_magic, rd_u8, rd_u16, rd_u32, rd_u64, verify_crc32c};

/// Magic bytes for `"OR"` v1 coordinator OTA rollout directive frames.
pub const OTA_ROLLOUT_MAGIC: [u8; 2] = *b"OR";
/// Magic bytes for `"OA"` v1 follower OTA rollout acknowledgement frames.
pub const OTA_ROLLOUT_ACK_MAGIC: [u8; 2] = *b"OA";
/// Protocol version for `"OR"` / `"OA"` rollout consensus frames.
pub const OTA_ROLLOUT_VERSION: u8 = 1;

/// Exact wire length of an `"OR"` v1 [`OtaRolloutDirectiveFrame`] (`32 B` body + `4 B` CRC-32C).
pub const OTA_ROLLOUT_LEN: usize = 36;
/// Exact wire length of an `"OA"` v1 [`OtaRolloutAckFrame`] (`24 B` body + `4 B` CRC-32C).
pub const OTA_ROLLOUT_ACK_LEN: usize = 28;

/// Minimum required healthy ticks before confirming a trial boot (`1`).
pub const OTA_ROLLOUT_MIN_HEALTHY_TICKS: u16 = 1;
/// Maximum allowed healthy ticks threshold (`10_000`).
pub const OTA_ROLLOUT_MAX_HEALTHY_TICKS: u16 = 10_000;
/// Minimum phase deadline in milliseconds (`100 ms`).
pub const OTA_ROLLOUT_MIN_DEADLINE_MS: u32 = 100;
/// Maximum phase deadline in milliseconds (`3_600_000 ms` = 1 hour).
pub const OTA_ROLLOUT_MAX_DEADLINE_MS: u32 = 3_600_000;
/// Maximum allowed trial boot attempt counter (`64`).
pub const OTA_ROLLOUT_MAX_BOOT_ATTEMPT: u16 = 64;

/// Follower latched camera / CSI sensor fault during trial boot.
pub const ROLLOUT_FAULT_CAMERA: u16 = 1 << 0;
/// Follower latched transport / link health fault during trial boot.
pub const ROLLOUT_FAULT_LINK: u16 = 1 << 1;
/// Follower suffered watchdog reset during trial boot.
pub const ROLLOUT_FAULT_WATCHDOG: u16 = 1 << 2;
/// Follower flash verification or write error.
pub const ROLLOUT_FAULT_FLASH: u16 = 1 << 3;
/// Follower brownout / power rail trip during trial boot.
pub const ROLLOUT_FAULT_BROWNOUT: u16 = 1 << 4;
/// Follower rejected `"OR"` directive due to stale coordinator epoch.
pub const ROLLOUT_FAULT_STALE_EPOCH: u16 = 1 << 5;
/// Follower rejected `"OR"` directive due to conflicting coordinator peer ID.
pub const ROLLOUT_FAULT_WRONG_COORDINATOR: u16 = 1 << 6;
/// Mask of hardware / runtime fault bits that trigger automatic fleet-wide `AbortRollback`.
pub const ROLLOUT_HW_FAULT_MASK: u16 = ROLLOUT_FAULT_CAMERA
    | ROLLOUT_FAULT_LINK
    | ROLLOUT_FAULT_WATCHDOG
    | ROLLOUT_FAULT_FLASH
    | ROLLOUT_FAULT_BROWNOUT;
/// Valid mask of all `"OA"` `fault_mask` bits.
pub const ROLLOUT_FAULT_MASK: u16 =
    ROLLOUT_HW_FAULT_MASK | ROLLOUT_FAULT_STALE_EPOCH | ROLLOUT_FAULT_WRONG_COORDINATOR;

/// Validation and codec errors for `"OR"` / `"OA"` v1 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaRolloutError {
    /// Destination buffer too short for encoding.
    BufferTooSmall,
    /// Input slice length did not match exact wire length.
    InvalidLength,
    /// Magic bytes did not match `"OR"` or `"OA"`.
    BadMagic,
    /// Unsupported protocol version.
    UnsupportedVersion(u8),
    /// CRC-32C mismatch (tampered or corrupted frame).
    BadCrc,
    /// Zero peer/coordinator ID, epoch, rollout ID, release hash, or target peer mask.
    ZeroIdentifier,
    /// Unknown [`OtaRolloutPhase`] discriminant.
    InvalidPhase(u8),
    /// Unknown [`OtaSlotState`] discriminant.
    InvalidSlotState(u8),
    /// `required_healthy_ticks` or `healthy_ticks` out of bounds.
    HealthyTicksOutOfRange(u16),
    /// `deadline_ms` outside `100..=3_600_000`.
    DeadlineOutOfRange(u32),
    /// `boot_attempt` above `64`.
    BootAttemptOutOfRange(u16),
    /// Unknown `fault_mask` bits set.
    UnknownFaultBits(u16),
    /// Reserved bytes were non-zero.
    NonZeroReserved(u16),
    /// `"OA"` `slot_state` inconsistent with `fault_mask` (e.g. `Confirmed` with faults set).
    InconsistentAck,
    /// Rollout plan masks invalid (e.g. empty canary/fleet mask or canary not subset of fleet).
    InvalidRolloutPlan,
}

/// Staged fleet rollout phase broadcast in `"OR"` v1 [`OtaRolloutDirectiveFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OtaRolloutPhase {
    /// Stage 1: only canary peers (`target_peer_mask`) trial-boot the candidate release.
    Canary = 0,
    /// Stage 2: all fleet peers trial-boot after 100% of canaries confirmed healthy.
    Fleet = 1,
    /// Stage 3: all fleet peers permanently commit the candidate release.
    Commit = 2,
    /// Emergency halt: all targeted peers immediately roll back to previous known-good slot.
    AbortRollback = 3,
}

impl OtaRolloutPhase {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError::InvalidPhase`].
    pub const fn from_u8(v: u8) -> Result<Self, OtaRolloutError> {
        match v {
            0 => Ok(Self::Canary),
            1 => Ok(Self::Fleet),
            2 => Ok(Self::Commit),
            3 => Ok(Self::AbortRollback),
            other => Err(OtaRolloutError::InvalidPhase(other)),
        }
    }
}

/// Follower trial-boot slot health state reported in `"OA"` v1 [`OtaRolloutAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OtaSlotState {
    /// Running steady-state release; not in trial boot.
    Idle = 0,
    /// Booted candidate image in trial slot; accumulating `required_healthy_ticks`.
    TrialPending = 1,
    /// Candidate image passed all health ticks with zero faults and confirmed trial slot.
    Confirmed = 2,
    /// Latched camera/link/watchdog/flash/brownout fault requires immediate fleet rollback.
    RollbackRequired = 3,
    /// Rolled back cleanly to previous known-good firmware slot.
    RolledBack = 4,
}

impl OtaSlotState {
    /// Parses a wire discriminant fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError::InvalidSlotState`].
    pub const fn from_u8(v: u8) -> Result<Self, OtaRolloutError> {
        match v {
            0 => Ok(Self::Idle),
            1 => Ok(Self::TrialPending),
            2 => Ok(Self::Confirmed),
            3 => Ok(Self::RollbackRequired),
            4 => Ok(Self::RolledBack),
            other => Err(OtaRolloutError::InvalidSlotState(other)),
        }
    }
}

/// `"OR"` v1 coordinator-to-fleet staged OTA rollout directive (`36 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaRolloutDirectiveFrame {
    /// Active coordinator peer ID (`!= 0`).
    pub coordinator_peer_id: u32,
    /// Coordinator election epoch / term (`!= 0`).
    pub epoch: u32,
    /// Monotonic rollout identifier (`!= 0`).
    pub rollout_id: u32,
    /// Low 64 bits of candidate firmware release SHA-256 (`!= 0`).
    pub target_release_hash_lo64: u64,
    /// Staged rollout phase (`Canary | Fleet | Commit | AbortRollback`).
    pub phase: OtaRolloutPhase,
    /// Bitmask of targeted follower slots (`!= 0`).
    pub target_peer_mask: u16,
    /// Number of consecutive healthy camera/link ticks required to confirm trial (`1..=10_000`).
    pub required_healthy_ticks: u16,
    /// Phase convergence timeout in milliseconds (`100..=3_600_000`).
    pub deadline_ms: u32,
}

impl OtaRolloutDirectiveFrame {
    /// Validates all fields fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub const fn validate(&self) -> Result<(), OtaRolloutError> {
        if self.coordinator_peer_id == 0
            || self.epoch == 0
            || self.rollout_id == 0
            || self.target_release_hash_lo64 == 0
            || self.target_peer_mask == 0
        {
            return Err(OtaRolloutError::ZeroIdentifier);
        }
        if self.required_healthy_ticks < OTA_ROLLOUT_MIN_HEALTHY_TICKS
            || self.required_healthy_ticks > OTA_ROLLOUT_MAX_HEALTHY_TICKS
        {
            return Err(OtaRolloutError::HealthyTicksOutOfRange(
                self.required_healthy_ticks,
            ));
        }
        if self.deadline_ms < OTA_ROLLOUT_MIN_DEADLINE_MS
            || self.deadline_ms > OTA_ROLLOUT_MAX_DEADLINE_MS
        {
            return Err(OtaRolloutError::DeadlineOutOfRange(self.deadline_ms));
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 36 B`), returning `36`.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, OtaRolloutError> {
        self.validate()?;
        if out.len() < OTA_ROLLOUT_LEN {
            return Err(OtaRolloutError::BufferTooSmall);
        }
        let mut w = WireWriter::new(out);
        w.bytes(&OTA_ROLLOUT_MAGIC)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u8(OTA_ROLLOUT_VERSION)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u8(self.phase as u8)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.coordinator_peer_id)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.epoch).ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.rollout_id)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u64(self.target_release_hash_lo64)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u16(self.target_peer_mask)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u16(self.required_healthy_ticks)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.deadline_ms)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(OtaRolloutError::BufferTooSmall)
    }

    /// Decodes a `36`-byte `"OR"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, OtaRolloutError> {
        if bytes.len() != OTA_ROLLOUT_LEN {
            return Err(OtaRolloutError::InvalidLength);
        }
        if !has_magic(bytes, OTA_ROLLOUT_MAGIC) {
            return Err(OtaRolloutError::BadMagic);
        }
        let version = rd_u8(bytes, 2).ok_or(OtaRolloutError::InvalidLength)?;
        if version != OTA_ROLLOUT_VERSION {
            return Err(OtaRolloutError::UnsupportedVersion(version));
        }
        if !verify_crc32c(bytes, 32) {
            return Err(OtaRolloutError::BadCrc);
        }
        let phase =
            OtaRolloutPhase::from_u8(rd_u8(bytes, 3).ok_or(OtaRolloutError::InvalidLength)?)?;
        let frame = Self {
            coordinator_peer_id: rd_u32(bytes, 4).ok_or(OtaRolloutError::InvalidLength)?,
            epoch: rd_u32(bytes, 8).ok_or(OtaRolloutError::InvalidLength)?,
            rollout_id: rd_u32(bytes, 12).ok_or(OtaRolloutError::InvalidLength)?,
            target_release_hash_lo64: rd_u64(bytes, 16).ok_or(OtaRolloutError::InvalidLength)?,
            phase,
            target_peer_mask: rd_u16(bytes, 24).ok_or(OtaRolloutError::InvalidLength)?,
            required_healthy_ticks: rd_u16(bytes, 26).ok_or(OtaRolloutError::InvalidLength)?,
            deadline_ms: rd_u32(bytes, 28).ok_or(OtaRolloutError::InvalidLength)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// `"OA"` v1 follower-to-coordinator trial-boot health acknowledgement (`28 B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaRolloutAckFrame {
    /// Follower peer ID (`!= 0`).
    pub peer_id: u32,
    /// Epoch echoed (or follower's active epoch when rejecting stale directive; `!= 0`).
    pub epoch: u32,
    /// Rollout identifier being acknowledged (`!= 0`).
    pub rollout_id: u32,
    /// Follower trial-boot slot state.
    pub slot_state: OtaSlotState,
    /// Consecutive healthy ticks accumulated on candidate image (`0..=10_000`).
    pub healthy_ticks: u16,
    /// Latched fault or rejection bitmask (`ROLLOUT_FAULT_*`).
    pub fault_mask: u16,
    /// Trial boot attempt count (`0..=64`).
    pub boot_attempt: u16,
}

impl OtaRolloutAckFrame {
    /// Validates all fields and state/fault invariants fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub const fn validate(&self) -> Result<(), OtaRolloutError> {
        if self.peer_id == 0 || self.epoch == 0 || self.rollout_id == 0 {
            return Err(OtaRolloutError::ZeroIdentifier);
        }
        if self.healthy_ticks > OTA_ROLLOUT_MAX_HEALTHY_TICKS {
            return Err(OtaRolloutError::HealthyTicksOutOfRange(self.healthy_ticks));
        }
        if (self.fault_mask & !ROLLOUT_FAULT_MASK) != 0 {
            return Err(OtaRolloutError::UnknownFaultBits(self.fault_mask));
        }
        if self.boot_attempt > OTA_ROLLOUT_MAX_BOOT_ATTEMPT {
            return Err(OtaRolloutError::BootAttemptOutOfRange(self.boot_attempt));
        }
        if matches!(self.slot_state, OtaSlotState::Confirmed)
            && (self.fault_mask & ROLLOUT_HW_FAULT_MASK) != 0
        {
            return Err(OtaRolloutError::InconsistentAck);
        }
        Ok(())
    }

    /// Encodes into `out` (`>= 28 B`), returning `28`.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, OtaRolloutError> {
        self.validate()?;
        if out.len() < OTA_ROLLOUT_ACK_LEN {
            return Err(OtaRolloutError::BufferTooSmall);
        }
        let mut w = WireWriter::new(out);
        w.bytes(&OTA_ROLLOUT_ACK_MAGIC)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u8(OTA_ROLLOUT_VERSION)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u8(self.slot_state as u8)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.peer_id).ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.epoch).ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u32(self.rollout_id)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u16(self.healthy_ticks)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u16(self.fault_mask)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u16(self.boot_attempt)
            .ok_or(OtaRolloutError::BufferTooSmall)?;
        w.u16(0).ok_or(OtaRolloutError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(OtaRolloutError::BufferTooSmall)
    }

    /// Decodes a `28`-byte `"OA"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`OtaRolloutError`].
    pub fn decode(bytes: &[u8]) -> Result<Self, OtaRolloutError> {
        if bytes.len() != OTA_ROLLOUT_ACK_LEN {
            return Err(OtaRolloutError::InvalidLength);
        }
        if !has_magic(bytes, OTA_ROLLOUT_ACK_MAGIC) {
            return Err(OtaRolloutError::BadMagic);
        }
        let version = rd_u8(bytes, 2).ok_or(OtaRolloutError::InvalidLength)?;
        if version != OTA_ROLLOUT_VERSION {
            return Err(OtaRolloutError::UnsupportedVersion(version));
        }
        if !verify_crc32c(bytes, 24) {
            return Err(OtaRolloutError::BadCrc);
        }
        let reserved = rd_u16(bytes, 22).ok_or(OtaRolloutError::InvalidLength)?;
        if reserved != 0 {
            return Err(OtaRolloutError::NonZeroReserved(reserved));
        }
        let slot_state =
            OtaSlotState::from_u8(rd_u8(bytes, 3).ok_or(OtaRolloutError::InvalidLength)?)?;
        let frame = Self {
            peer_id: rd_u32(bytes, 4).ok_or(OtaRolloutError::InvalidLength)?,
            epoch: rd_u32(bytes, 8).ok_or(OtaRolloutError::InvalidLength)?,
            rollout_id: rd_u32(bytes, 12).ok_or(OtaRolloutError::InvalidLength)?,
            slot_state,
            healthy_ticks: rd_u16(bytes, 16).ok_or(OtaRolloutError::InvalidLength)?,
            fault_mask: rd_u16(bytes, 18).ok_or(OtaRolloutError::InvalidLength)?,
            boot_attempt: rd_u16(bytes, 20).ok_or(OtaRolloutError::InvalidLength)?,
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
    fn ota_rollout_directive_and_ack_round_trip_and_reject_tamper_and_bad_bounds() {
        let dir = OtaRolloutDirectiveFrame {
            coordinator_peer_id: 101,
            epoch: 2,
            rollout_id: 7,
            target_release_hash_lo64: 0x0123_4567_89AB_CDEF,
            phase: OtaRolloutPhase::Canary,
            target_peer_mask: 0b0001,
            required_healthy_ticks: 8,
            deadline_ms: 5_000,
        };
        let mut buf = [0_u8; OTA_ROLLOUT_LEN];
        assert_eq!(dir.encode(&mut buf), Ok(OTA_ROLLOUT_LEN));
        assert_eq!(OtaRolloutDirectiveFrame::decode(&buf), Ok(dir));

        // Tampered CRC rejected fail-closed.
        let mut bad = buf;
        bad[20] ^= 0x10;
        assert_eq!(
            OtaRolloutDirectiveFrame::decode(&bad),
            Err(OtaRolloutError::BadCrc)
        );

        // Bounds checks.
        let mut bad_dir = dir;
        bad_dir.target_peer_mask = 0;
        assert_eq!(
            bad_dir.encode(&mut buf),
            Err(OtaRolloutError::ZeroIdentifier)
        );
        bad_dir = dir;
        bad_dir.required_healthy_ticks = 0;
        assert_eq!(
            bad_dir.encode(&mut buf),
            Err(OtaRolloutError::HealthyTicksOutOfRange(0))
        );
        bad_dir = dir;
        bad_dir.deadline_ms = 50;
        assert_eq!(
            bad_dir.encode(&mut buf),
            Err(OtaRolloutError::DeadlineOutOfRange(50))
        );

        // Ack round-trip and inconsistency rejection.
        let ack = OtaRolloutAckFrame {
            peer_id: 103,
            epoch: 2,
            rollout_id: 7,
            slot_state: OtaSlotState::Confirmed,
            healthy_ticks: 8,
            fault_mask: 0,
            boot_attempt: 1,
        };
        let mut abuf = [0_u8; OTA_ROLLOUT_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf), Ok(OTA_ROLLOUT_ACK_LEN));
        assert_eq!(OtaRolloutAckFrame::decode(&abuf), Ok(ack));

        let mut bad_ack = ack;
        bad_ack.fault_mask = ROLLOUT_FAULT_CAMERA;
        assert_eq!(
            bad_ack.encode(&mut abuf),
            Err(OtaRolloutError::InconsistentAck)
        );
        bad_ack.slot_state = OtaSlotState::RollbackRequired;
        assert_eq!(bad_ack.encode(&mut abuf), Ok(OTA_ROLLOUT_ACK_LEN));
        assert_eq!(OtaRolloutAckFrame::decode(&abuf), Ok(bad_ack));

        // Non-zero reserved rejected even with valid CRC.
        let mut bad_res = abuf;
        bad_res[22] = 1;
        let c = crc32c(&bad_res[..24]);
        bad_res[24..28].copy_from_slice(&c.to_le_bytes());
        assert_eq!(
            OtaRolloutAckFrame::decode(&bad_res),
            Err(OtaRolloutError::NonZeroReserved(1))
        );

        // Tampered ACK rejected.
        abuf[5] ^= 0x80;
        assert_eq!(
            OtaRolloutAckFrame::decode(&abuf),
            Err(OtaRolloutError::BadCrc)
        );
    }
}
