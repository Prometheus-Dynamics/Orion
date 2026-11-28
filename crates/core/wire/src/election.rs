//! Zero-alloc `#![no_std]` deterministic fleet coordinator election wire codecs (`"EL"` v1
//! [`CoordinatorLeaseFrame`] and `"EA"` v1 [`CoordinatorVoteAckFrame`]) with Castagnoli CRC-32C.
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `CoordinatorLeaseFrame` wire layout (`"EL"` v1, 32 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic             = *b"EL"
//! [2]      version           = 1
//! [3]      state             = u8 (`CoordinatorLeaseState`: 1=Claim, 2=Renew, 3=StepDown)
//! [4..8]   candidate_peer_id = u32 LE (!= 0)
//! [8..12]  term              = u32 LE (strictly monotonic, != 0)
//! [12..14] priority          = u16 LE (higher compute priority wins; tie-broken by peer_id)
//! [14..16] health_flags      = u16 LE (`ELECT_HEALTH_*` bitmask)
//! [16..20] lease_ttl_ms      = u32 LE (100..=30_000 ms for Claim/Renew; 0 allowed for StepDown)
//! [20..28] timestamp_us      = u64 LE (sender timestamp in microseconds)
//! [28..32] crc32c            = u32 LE covering [0..28]
//! ```
//!
//! ## `CoordinatorVoteAckFrame` wire layout (`"EA"` v1, 32 B exact including 4 B CRC-32C)
//! ```text
//! [0..2]   magic           = *b"EA"
//! [2]      version         = 1
//! [3]      status          = u8 (`CoordinatorVoteStatus`)
//! [4..8]   voter_peer_id   = u32 LE (!= 0)
//! [8..12]  elected_peer_id = u32 LE (voter's recognized coordinator; 0 if none)
//! [12..16] term            = u32 LE (voter's current term, != 0)
//! [16..20] candidate_id    = u32 LE (candidate_peer_id this vote answers)
//! [20..28] echo_ts_us      = u64 LE (echoed timestamp_us for failover latency tracking)
//! [28..32] crc32c          = u32 LE covering [0..28]
//! ```

use crate::crc32c;

/// Magic bytes starting every encoded [`CoordinatorLeaseFrame`]: `"EL"`.
pub const COORDINATOR_LEASE_MAGIC: [u8; 2] = *b"EL";

/// Magic bytes starting every encoded [`CoordinatorVoteAckFrame`]: `"EA"`.
pub const COORDINATOR_VOTE_ACK_MAGIC: [u8; 2] = *b"EA";

/// Current coordinator election wire format version.
pub const COORDINATOR_ELECTION_VERSION: u8 = 1;

/// Exact encoded byte length of [`CoordinatorLeaseFrame`] (`28 B` body + `4 B` CRC-32C).
pub const COORDINATOR_LEASE_LEN: usize = 32;

/// Exact encoded byte length of [`CoordinatorVoteAckFrame`] (`28 B` body + `4 B` CRC-32C).
pub const COORDINATOR_VOTE_ACK_LEN: usize = 32;

/// Minimum allowed lease TTL in milliseconds for `Claim` / `Renew`.
pub const ELECT_MIN_LEASE_TTL_MS: u32 = 100;

/// Maximum allowed lease TTL in milliseconds.
pub const ELECT_MAX_LEASE_TTL_MS: u32 = 30_000;

/// Health flag: candidate is healthy and eligible to lead.
pub const ELECT_HEALTH_OK: u16 = 1 << 0;
/// Health flag: candidate has a locked fleet clock.
pub const ELECT_HEALTH_CLOCK_LOCKED: u16 = 1 << 1;
/// Health flag: candidate is operating in degraded mode.
pub const ELECT_HEALTH_DEGRADED: u16 = 1 << 2;
/// Health flag: candidate is faulted and ineligible to lead.
pub const ELECT_HEALTH_FAULTED: u16 = 1 << 3;
/// Mask of all defined `ELECT_HEALTH_*` bits.
pub const ELECT_HEALTH_FLAGS_MASK: u16 =
    ELECT_HEALTH_OK | ELECT_HEALTH_CLOCK_LOCKED | ELECT_HEALTH_DEGRADED | ELECT_HEALTH_FAULTED;

/// Deterministic total ordering over `(priority, peer_id)`: returns `true` iff candidate A
/// strictly outranks candidate B.
#[must_use]
pub const fn candidate_outranks(prio_a: u16, peer_a: u32, prio_b: u16, peer_b: u32) -> bool {
    prio_a > prio_b || (prio_a == prio_b && peer_a > peer_b)
}

/// Errors produced when validating, encoding, or decoding election wire frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElectionError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than `32` bytes.
    Truncated,
    /// Input slice is longer than `32` bytes.
    TrailingBytes,
    /// Magic bytes did not match `b"EL"` or `b"EA"`.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Unrecognized state or vote status discriminant.
    InvalidState,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
    /// Zero peer/term ID, invalid TTL bounds, or undefined `health_flags` bits.
    InvalidHeader,
}

/// Lease lifecycle action carried by `"EL"` v1 [`CoordinatorLeaseFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum CoordinatorLeaseState {
    /// Candidate claims the coordinator role for `term`.
    Claim = 1,
    /// Elected coordinator renews its active lease for `term`.
    Renew = 2,
    /// Active coordinator explicitly yields / steps down (graceful handoff or fault).
    StepDown = 3,
}

impl CoordinatorLeaseState {
    /// Decodes a wire discriminant into [`CoordinatorLeaseState`].
    ///
    /// # Errors
    ///
    /// [`ElectionError::InvalidState`].
    pub const fn from_u8(raw: u8) -> Result<Self, ElectionError> {
        match raw {
            1 => Ok(Self::Claim),
            2 => Ok(Self::Renew),
            3 => Ok(Self::StepDown),
            _ => Err(ElectionError::InvalidState),
        }
    }
}

/// Fixed 32-byte `"EL"` v1 coordinator lease frame with Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoordinatorLeaseFrame {
    /// Candidate or active coordinator `peer_id` (`!= 0`).
    pub candidate_peer_id: u32,
    /// Strictly monotonic election term (`!= 0`).
    pub term: u32,
    /// Compute priority (higher wins; tie-broken deterministically by `candidate_peer_id`).
    pub priority: u16,
    /// Lease duration in milliseconds (`100..=30_000` for `Claim`/`Renew`, `0..=30_000` for
    /// `StepDown`).
    pub lease_ttl_ms: u32,
    /// Candidate health bitmask (`ELECT_HEALTH_*`).
    pub health_flags: u16,
    /// Lease action (`Claim`, `Renew`, or `StepDown`).
    pub state: CoordinatorLeaseState,
    /// Sender timestamp in microseconds.
    pub timestamp_us: u64,
}

impl CoordinatorLeaseFrame {
    /// Validates all header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`ElectionError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), ElectionError> {
        if self.candidate_peer_id == 0
            || self.term == 0
            || (self.health_flags & !ELECT_HEALTH_FLAGS_MASK) != 0
            || self.lease_ttl_ms > ELECT_MAX_LEASE_TTL_MS
        {
            return Err(ElectionError::InvalidHeader);
        }
        match self.state {
            CoordinatorLeaseState::Claim | CoordinatorLeaseState::Renew => {
                if self.lease_ttl_ms < ELECT_MIN_LEASE_TTL_MS {
                    return Err(ElectionError::InvalidHeader);
                }
            }
            CoordinatorLeaseState::StepDown => {}
        }
        Ok(())
    }

    /// Encodes this 32-byte `"EL"` v1 frame into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`ElectionError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, ElectionError> {
        self.validate()?;
        if dst.len() < COORDINATOR_LEASE_LEN {
            return Err(ElectionError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&COORDINATOR_LEASE_MAGIC);
        dst[2] = COORDINATOR_ELECTION_VERSION;
        dst[3] = self.state as u8;
        dst[4..8].copy_from_slice(&self.candidate_peer_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.term.to_le_bytes());
        dst[12..14].copy_from_slice(&self.priority.to_le_bytes());
        dst[14..16].copy_from_slice(&self.health_flags.to_le_bytes());
        dst[16..20].copy_from_slice(&self.lease_ttl_ms.to_le_bytes());
        dst[20..28].copy_from_slice(&self.timestamp_us.to_le_bytes());
        let crc = crc32c(&dst[..28]);
        dst[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(COORDINATOR_LEASE_LEN)
    }

    /// Decodes and validates an exact 32-byte `"EL"` v1 frame fail-closed.
    ///
    /// # Errors
    ///
    /// [`ElectionError`].
    pub fn decode(src: &[u8]) -> Result<Self, ElectionError> {
        if src.len() < COORDINATOR_LEASE_LEN {
            return Err(ElectionError::Truncated);
        }
        if src.len() > COORDINATOR_LEASE_LEN {
            return Err(ElectionError::TrailingBytes);
        }
        if src[0..2] != COORDINATOR_LEASE_MAGIC {
            return Err(ElectionError::BadMagic);
        }
        if src[2] != COORDINATOR_ELECTION_VERSION {
            return Err(ElectionError::UnsupportedVersion);
        }
        let want_crc = u32::from_le_bytes([src[28], src[29], src[30], src[31]]);
        if crc32c(&src[..28]) != want_crc {
            return Err(ElectionError::BadCrc);
        }
        let frame = Self {
            state: CoordinatorLeaseState::from_u8(src[3])?,
            candidate_peer_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            term: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            priority: u16::from_le_bytes([src[12], src[13]]),
            health_flags: u16::from_le_bytes([src[14], src[15]]),
            lease_ttl_ms: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
            timestamp_us: u64::from_le_bytes([
                src[20], src[21], src[22], src[23], src[24], src[25], src[26], src[27],
            ]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Vote / acknowledgement status carried by `"EA"` v1 [`CoordinatorVoteAckFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum CoordinatorVoteStatus {
    /// Vote granted; voter recognizes `elected_peer_id` for `term`.
    Granted = 1,
    /// Denied because voter already recognizes a strictly higher-ranked healthy peer in `term`.
    DeniedLowerPriority = 2,
    /// Denied because candidate's `term` is strictly older than voter's `current_term`.
    DeniedStaleTerm = 3,
    /// Denied because candidate is currently faulted.
    DeniedFaulted = 4,
}

impl CoordinatorVoteStatus {
    /// Decodes a wire discriminant into [`CoordinatorVoteStatus`].
    ///
    /// # Errors
    ///
    /// [`ElectionError::InvalidState`].
    pub const fn from_u8(raw: u8) -> Result<Self, ElectionError> {
        match raw {
            1 => Ok(Self::Granted),
            2 => Ok(Self::DeniedLowerPriority),
            3 => Ok(Self::DeniedStaleTerm),
            4 => Ok(Self::DeniedFaulted),
            _ => Err(ElectionError::InvalidState),
        }
    }
}

/// Fixed 32-byte `"EA"` v1 coordinator vote / acknowledgement frame with Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoordinatorVoteAckFrame {
    /// Voting MCU `peer_id` (`!= 0`).
    pub voter_peer_id: u32,
    /// Peer ID that this voter recognizes as coordinator (`0` if none).
    pub elected_peer_id: u32,
    /// Voter's current monotonic term (`!= 0`).
    pub term: u32,
    /// Candidate `peer_id` whose lease frame triggered this response (`!= 0`).
    pub candidate_id: u32,
    /// Vote outcome.
    pub status: CoordinatorVoteStatus,
    /// Echoed timestamp in microseconds from the triggering lease frame.
    pub echo_ts_us: u64,
}

impl CoordinatorVoteAckFrame {
    /// Validates header invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`ElectionError::InvalidHeader`].
    pub const fn validate(&self) -> Result<(), ElectionError> {
        if self.voter_peer_id == 0 || self.term == 0 || self.candidate_id == 0 {
            return Err(ElectionError::InvalidHeader);
        }
        Ok(())
    }

    /// Encodes this 32-byte `"EA"` v1 vote ACK into `dst` with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`ElectionError`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, ElectionError> {
        self.validate()?;
        if dst.len() < COORDINATOR_VOTE_ACK_LEN {
            return Err(ElectionError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&COORDINATOR_VOTE_ACK_MAGIC);
        dst[2] = COORDINATOR_ELECTION_VERSION;
        dst[3] = self.status as u8;
        dst[4..8].copy_from_slice(&self.voter_peer_id.to_le_bytes());
        dst[8..12].copy_from_slice(&self.elected_peer_id.to_le_bytes());
        dst[12..16].copy_from_slice(&self.term.to_le_bytes());
        dst[16..20].copy_from_slice(&self.candidate_id.to_le_bytes());
        dst[20..28].copy_from_slice(&self.echo_ts_us.to_le_bytes());
        let crc = crc32c(&dst[..28]);
        dst[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(COORDINATOR_VOTE_ACK_LEN)
    }

    /// Decodes and validates an exact 32-byte `"EA"` v1 vote ACK fail-closed.
    ///
    /// # Errors
    ///
    /// [`ElectionError`].
    pub fn decode(src: &[u8]) -> Result<Self, ElectionError> {
        if src.len() < COORDINATOR_VOTE_ACK_LEN {
            return Err(ElectionError::Truncated);
        }
        if src.len() > COORDINATOR_VOTE_ACK_LEN {
            return Err(ElectionError::TrailingBytes);
        }
        if src[0..2] != COORDINATOR_VOTE_ACK_MAGIC {
            return Err(ElectionError::BadMagic);
        }
        if src[2] != COORDINATOR_ELECTION_VERSION {
            return Err(ElectionError::UnsupportedVersion);
        }
        let want_crc = u32::from_le_bytes([src[28], src[29], src[30], src[31]]);
        if crc32c(&src[..28]) != want_crc {
            return Err(ElectionError::BadCrc);
        }
        let frame = Self {
            status: CoordinatorVoteStatus::from_u8(src[3])?,
            voter_peer_id: u32::from_le_bytes([src[4], src[5], src[6], src[7]]),
            elected_peer_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            term: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            candidate_id: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
            echo_ts_us: u64::from_le_bytes([
                src[20], src[21], src[22], src[23], src[24], src[25], src[26], src[27],
            ]),
        };
        frame.validate()?;
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn election_lease_and_vote_ack_round_trip_and_reject_tamper_or_bad_bounds() {
        assert!(candidate_outranks(400, 101, 300, 105));
        assert!(candidate_outranks(200, 104, 200, 103));
        assert!(!candidate_outranks(200, 103, 200, 104));

        let lease = CoordinatorLeaseFrame {
            candidate_peer_id: 101,
            term: 3,
            priority: 400,
            lease_ttl_ms: 2_000,
            health_flags: ELECT_HEALTH_OK | ELECT_HEALTH_CLOCK_LOCKED,
            state: CoordinatorLeaseState::Claim,
            timestamp_us: 123_456,
        };
        let mut buf = [0_u8; COORDINATOR_LEASE_LEN];
        assert_eq!(lease.encode(&mut buf).unwrap(), COORDINATOR_LEASE_LEN);
        assert_eq!(CoordinatorLeaseFrame::decode(&buf).unwrap(), lease);

        // Tampered CRC rejected.
        let mut bad = buf;
        bad[10] ^= 0x04;
        assert_eq!(
            CoordinatorLeaseFrame::decode(&bad),
            Err(ElectionError::BadCrc)
        );

        // Zero TTL rejected on Claim, allowed on StepDown.
        let mut zero_ttl = lease;
        zero_ttl.lease_ttl_ms = 0;
        assert_eq!(zero_ttl.validate(), Err(ElectionError::InvalidHeader));
        zero_ttl.state = CoordinatorLeaseState::StepDown;
        assert!(zero_ttl.validate().is_ok());

        // Undefined health flag rejected.
        let mut bad_flags = lease;
        bad_flags.health_flags |= 1 << 9;
        assert_eq!(bad_flags.validate(), Err(ElectionError::InvalidHeader));

        // Vote ACK round-trip & tamper rejection.
        let ack = CoordinatorVoteAckFrame {
            voter_peer_id: 102,
            elected_peer_id: 101,
            term: 3,
            candidate_id: 101,
            status: CoordinatorVoteStatus::Granted,
            echo_ts_us: 123_456,
        };
        let mut abuf = [0_u8; COORDINATOR_VOTE_ACK_LEN];
        assert_eq!(ack.encode(&mut abuf).unwrap(), COORDINATOR_VOTE_ACK_LEN);
        assert_eq!(CoordinatorVoteAckFrame::decode(&abuf).unwrap(), ack);
        abuf[15] ^= 0x80;
        assert_eq!(
            CoordinatorVoteAckFrame::decode(&abuf),
            Err(ElectionError::BadCrc)
        );
    }
}
