//! Zero-alloc `#![no_std]` term-gated synchronized camera trigger & exposure-lock wire codecs
//! (`"TS"` v1 [`TriggerSyncFrame`] and `"TA"` v1 [`TriggerAckFrame`]) with Castagnoli CRC-32C.
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `TriggerSyncFrame` wire layout (`"TS"` v1, 36 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic                = *b"TS"
//! [2]      version              = 1
//! [3]      reserved             = 0
//! [4..8]   coordinator_peer_id  = u32 LE (!= 0)
//! [8..12]  term                 = u32 LE (!= 0, strictly monotonic coordinator term)
//! [12..16] trigger_seq          = u32 LE (!= 0, monotonic trigger pulse sequence)
//! [16..24] target_capture_ts_us = u64 LE (!= 0, fleet-aligned target capture timestamp)
//! [24..28] exposure_us          = u32 LE (10..=1_000_000 us)
//! [28..30] gain_q8              = u16 LE (64..=16_384, Q8 sensor gain: 256 = 1.0x)
//! [30..32] flags                = u16 LE (`FLAG_LOCK_EXPOSURE | FLAG_STROBE | ...`)
//! [32..36] crc32c               = u32 LE covering [0..32]
//! ```
//!
//! ## `TriggerAckFrame` wire layout (`"TA"` v1, 32 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic                = *b"TA"
//! [2]      version              = 1
//! [3]      status               = u8 (`TriggerAckStatus`)
//! [4..8]   peer_id              = u32 LE (!= 0)
//! [8..12]  trigger_seq          = u32 LE (!= 0)
//! [12..16] term                 = u32 LE (!= 0)
//! [16..24] actual_capture_ts_us = u64 LE (0 if not captured)
//! [24..28] skew_us              = i32 LE (actual_capture_ts_us - target_capture_ts_us)
//! [28..32] crc32c               = u32 LE covering [0..28]
//! ```

use crate::crc32c;

/// Magic bytes starting every encoded [`TriggerSyncFrame`]: `"TS"`.
pub const TRIGGER_SYNC_MAGIC: [u8; 2] = *b"TS";

/// Magic bytes starting every encoded [`TriggerAckFrame`]: `"TA"`.
pub const TRIGGER_ACK_MAGIC: [u8; 2] = *b"TA";

/// Current synchronized trigger wire format version.
pub const TRIGGER_SYNC_VERSION: u8 = 1;

/// Exact encoded byte length of [`TriggerSyncFrame`] (`32 B` body + `4 B` CRC-32C).
pub const TRIGGER_SYNC_LEN: usize = 36;

/// Exact encoded byte length of [`TriggerAckFrame`] (`28 B` body + `4 B` CRC-32C).
pub const TRIGGER_ACK_LEN: usize = 32;

/// Minimum allowed manual exposure time in microseconds (`10 us`).
pub const TRIGGER_MIN_EXPOSURE_US: u32 = 10;

/// Maximum allowed manual exposure time in microseconds (`1 s`).
pub const TRIGGER_MAX_EXPOSURE_US: u32 = 1_000_000;

/// Minimum allowed Q8 analog/digital gain (`0.25x`).
pub const TRIGGER_MIN_GAIN_Q8: u16 = 64;

/// Maximum allowed Q8 analog/digital gain (`64.0x`).
pub const TRIGGER_MAX_GAIN_Q8: u16 = 16_384;

/// Unity Q8 sensor gain (`1.0x = 256`).
pub const TRIGGER_GAIN_Q8_ONE: u16 = 256;

/// Trigger flag: lock manual exposure to [`TriggerSyncFrame::exposure_us`].
pub const FLAG_LOCK_EXPOSURE: u16 = 1 << 0;
/// Trigger flag: fire synchronized illumination strobe during exposure window.
pub const FLAG_STROBE: u16 = 1 << 1;
/// Trigger flag: lock sensor gain to [`TriggerSyncFrame::gain_q8`].
pub const FLAG_LOCK_GAIN: u16 = 1 << 2;
/// Trigger flag: hold white-balance coefficients across synchronized burst.
pub const FLAG_HOLD_AWB: u16 = 1 << 3;
/// Mask of all defined trigger sync flags.
pub const TRIGGER_FLAGS_MASK: u16 =
    FLAG_LOCK_EXPOSURE | FLAG_STROBE | FLAG_LOCK_GAIN | FLAG_HOLD_AWB;

/// Errors produced when validating, encoding, or decoding trigger sync wire frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TriggerSyncError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than the fixed wire frame length.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"TS"` or `b"TA"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Unrecognized [`TriggerAckStatus`] discriminant.
    InvalidStatus,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// Invalid peer/term/seq ID, timestamp, exposure/gain bounds, or undefined flags.
    InvalidHeader,
}

/// Fixed 36-byte `"TS"` v1 synchronized camera trigger & exposure-lock frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TriggerSyncFrame {
    /// Elected fleet coordinator `peer_id` (`!= 0`).
    pub coordinator_peer_id: u32,
    /// Coordinator election term (`!= 0`, strictly monotonic).
    pub term: u32,
    /// Monotonic trigger pulse sequence number (`!= 0`).
    pub trigger_seq: u32,
    /// Fleet-clock future target capture timestamp in microseconds (`!= 0`).
    pub target_capture_ts_us: u64,
    /// Unified exposure time in microseconds (`10..=1_000_000`).
    pub exposure_us: u32,
    /// Unified Q8 gain (`64..=16_384`; `256 = 1.0x`).
    pub gain_q8: u16,
    /// Trigger control flags (`FLAG_LOCK_EXPOSURE`, `FLAG_STROBE`, ...).
    pub flags: u16,
}

impl TriggerSyncFrame {
    /// Validates all fields fail-closed (zero float, zero division).
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), TriggerSyncError> {
        if self.coordinator_peer_id == 0
            || self.term == 0
            || self.trigger_seq == 0
            || self.target_capture_ts_us == 0
            || self.exposure_us < TRIGGER_MIN_EXPOSURE_US
            || self.exposure_us > TRIGGER_MAX_EXPOSURE_US
            || self.gain_q8 < TRIGGER_MIN_GAIN_Q8
            || self.gain_q8 > TRIGGER_MAX_GAIN_Q8
            || (self.flags & !TRIGGER_FLAGS_MASK) != 0
        {
            return Err(TriggerSyncError::InvalidHeader);
        }
        Ok(())
    }

    /// Encodes this 36-byte `"TS"` v1 frame into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, TriggerSyncError> {
        self.validate()?;
        if dst.len() < TRIGGER_SYNC_LEN {
            return Err(TriggerSyncError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&TRIGGER_SYNC_MAGIC);
        dst[2] = TRIGGER_SYNC_VERSION;
        dst[3] = 0;
        dst[4..8].copy_from_slice(&self.coordinator_peer_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.term.to_le_bytes());
        dst[12..16].copy_from_slice(&self.trigger_seq.to_le_bytes());
        dst[16..24].copy_from_slice(&self.target_capture_ts_us.to_le_bytes());
        dst[24..28].copy_from_slice(&self.exposure_us.to_le_bytes());
        dst[28..30].copy_from_slice(&self.gain_q8.to_le_bytes());
        dst[30..32].copy_from_slice(&self.flags.to_le_bytes());
        let crc = crc32c(&dst[..32]);
        dst[32..36].copy_from_slice(&crc.to_le_bytes());
        Ok(TRIGGER_SYNC_LEN)
    }

    /// Decodes and validates an exact 36-byte `"TS"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError`].
    pub fn decode(src: &[u8]) -> Result<Self, TriggerSyncError> {
        if src.len() < TRIGGER_SYNC_LEN {
            return Err(TriggerSyncError::Truncated);
        }
        if src.len() > TRIGGER_SYNC_LEN {
            return Err(TriggerSyncError::TrailingBytes);
        }
        if src[0..2] != TRIGGER_SYNC_MAGIC {
            return Err(TriggerSyncError::BadMagic);
        }
        if src[2] != TRIGGER_SYNC_VERSION {
            return Err(TriggerSyncError::UnsupportedVersion);
        }
        let want_crc = u32::from_le_bytes([src[32], src[33], src[34], src[35]]);
        if crc32c(&src[..32]) != want_crc {
            return Err(TriggerSyncError::BadCrc);
        }
        if src[3] != 0 {
            return Err(TriggerSyncError::InvalidHeader);
        }
        let frame = Self {
            coordinator_peer_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            term: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            trigger_seq: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            target_capture_ts_us: u64::from_le_bytes([
                src[16], src[17], src[18], src[19], src[20], src[21], src[22], src[23],
            ]),
            exposure_us: u32::from_le_bytes([src[24], src[25], src[26], src[27]]),
            gain_q8: u16::from_le_bytes([src[28], src[29]]),
            flags: u16::from_le_bytes([src[30], src[31]]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Execution outcome carried by `"TA"` v1 [`TriggerAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TriggerAckStatus {
    /// Camera fired synchronized capture at `actual_capture_ts_us`.
    Captured = 1,
    /// Trigger arrived after `target_capture_ts_us + max_late_us` and was dropped cleanly.
    LateDropped = 2,
    /// Trigger's coordinator `term` was stale or mismatched active authority; rejected fail-closed.
    StaleTermRejected = 3,
    /// Peer is locally faulted and skipped capture cleanly.
    FaultedSkipped = 4,
}

impl TriggerAckStatus {
    /// Decodes a wire discriminant into [`TriggerAckStatus`].
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError::InvalidStatus`].
    pub const fn from_u8(raw: u8) -> Result<Self, TriggerSyncError> {
        match raw {
            1 => Ok(Self::Captured),
            2 => Ok(Self::LateDropped),
            3 => Ok(Self::StaleTermRejected),
            4 => Ok(Self::FaultedSkipped),
            _ => Err(TriggerSyncError::InvalidStatus),
        }
    }
}

/// Fixed 32-byte `"TA"` v1 synchronized trigger acknowledgement frame with Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TriggerAckFrame {
    /// Responding camera MCU `peer_id` (`!= 0`).
    pub peer_id: u32,
    /// Trigger sequence number being acknowledged (`!= 0`).
    pub trigger_seq: u32,
    /// Active coordinator term (`!= 0`).
    pub term: u32,
    /// Actual fleet-clock capture timestamp in microseconds (`0` if not captured).
    pub actual_capture_ts_us: u64,
    /// Signed capture skew in microseconds (`actual_capture_ts_us - target_capture_ts_us`).
    pub skew_us: i32,
    /// Execution status (`Captured`, `LateDropped`, `StaleTermRejected`, `FaultedSkipped`).
    pub status: TriggerAckStatus,
}

impl TriggerAckFrame {
    /// Validates header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), TriggerSyncError> {
        if self.peer_id == 0 || self.trigger_seq == 0 || self.term == 0 {
            return Err(TriggerSyncError::InvalidHeader);
        }
        Ok(())
    }

    /// Encodes this 32-byte `"TA"` v1 ACK into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, TriggerSyncError> {
        self.validate()?;
        if dst.len() < TRIGGER_ACK_LEN {
            return Err(TriggerSyncError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&TRIGGER_ACK_MAGIC);
        dst[2] = TRIGGER_SYNC_VERSION;
        dst[3] = self.status as u8;
        dst[4..8].copy_from_slice(&self.peer_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.trigger_seq.to_le_bytes());
        dst[12..16].copy_from_slice(&self.term.to_le_bytes());
        dst[16..24].copy_from_slice(&self.actual_capture_ts_us.to_le_bytes());
        dst[24..28].copy_from_slice(&self.skew_us.to_le_bytes());
        let crc = crc32c(&dst[..28]);
        dst[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(TRIGGER_ACK_LEN)
    }

    /// Decodes and validates an exact 32-byte `"TA"` v1 ACK fail-closed.
    ///
    /// # Errors
    ///
    /// [`TriggerSyncError`].
    pub fn decode(src: &[u8]) -> Result<Self, TriggerSyncError> {
        if src.len() < TRIGGER_ACK_LEN {
            return Err(TriggerSyncError::Truncated);
        }
        if src.len() > TRIGGER_ACK_LEN {
            return Err(TriggerSyncError::TrailingBytes);
        }
        if src[0..2] != TRIGGER_ACK_MAGIC {
            return Err(TriggerSyncError::BadMagic);
        }
        if src[2] != TRIGGER_SYNC_VERSION {
            return Err(TriggerSyncError::UnsupportedVersion);
        }
        let want_crc = u32::from_le_bytes([src[28], src[29], src[30], src[31]]);
        if crc32c(&src[..28]) != want_crc {
            return Err(TriggerSyncError::BadCrc);
        }
        let frame = Self {
            status: TriggerAckStatus::from_u8(src[3])?,
            peer_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            trigger_seq: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            term: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            actual_capture_ts_us: u64::from_le_bytes([
                src[16], src[17], src[18], src[19], src[20], src[21], src[22], src[23],
            ]),
            skew_us: i32::from_le_bytes([src[24], src[25], src[26], src[27]]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigger_sync_and_ack_round_trip_and_reject_tamper_or_bad_bounds() {
        let trig = TriggerSyncFrame {
            coordinator_peer_id: 101,
            term: 3,
            trigger_seq: 42,
            target_capture_ts_us: 9_000_000,
            exposure_us: 1_200,
            gain_q8: TRIGGER_GAIN_Q8_ONE,
            flags: FLAG_LOCK_EXPOSURE | FLAG_STROBE | FLAG_LOCK_GAIN,
        };
        let mut tbuf = [0_u8; TRIGGER_SYNC_LEN];
        assert_eq!(trig.encode(&mut tbuf).unwrap(), TRIGGER_SYNC_LEN);
        assert_eq!(TriggerSyncFrame::decode(&tbuf).unwrap(), trig);

        // Tampered CRC rejected.
        let mut bad = tbuf;
        bad[18] ^= 0x02;
        assert_eq!(
            TriggerSyncFrame::decode(&bad),
            Err(TriggerSyncError::BadCrc)
        );

        // Out-of-range exposure / gain / flags rejected.
        let mut bad_exp = trig;
        bad_exp.exposure_us = 5;
        assert_eq!(bad_exp.validate(), Err(TriggerSyncError::InvalidHeader));
        let mut bad_gain = trig;
        bad_gain.gain_q8 = 32;
        assert_eq!(bad_gain.validate(), Err(TriggerSyncError::InvalidHeader));
        let mut bad_flags = trig;
        bad_flags.flags |= 1 << 9;
        assert_eq!(bad_flags.validate(), Err(TriggerSyncError::InvalidHeader));

        // ACK round-trip & tamper rejection.
        let ack = TriggerAckFrame {
            peer_id: 102,
            trigger_seq: 42,
            term: 3,
            actual_capture_ts_us: 9_000_120,
            skew_us: 120,
            status: TriggerAckStatus::Captured,
        };
        let mut abuf = [0_u8; TRIGGER_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf).unwrap(), TRIGGER_ACK_LEN);
        assert_eq!(TriggerAckFrame::decode(&abuf).unwrap(), ack);
        abuf[20] ^= 0x40;
        assert_eq!(
            TriggerAckFrame::decode(&abuf),
            Err(TriggerSyncError::BadCrc)
        );
    }
}
