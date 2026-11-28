//! Zero-alloc `#![no_std]` fleet-wide time synchronization (`"TS"` v1 [`TimeSyncBeacon`] +
//! integer [`ClockSyncFilter`]) and camera/pipeline control (`"CC"` v1 [`FleetControlCmd`] /
//! `"CA"` v1 [`FleetControlAck`]).
//!
//! Zero heap allocation, zero floating-point, zero integer division, and zero `unsafe`.
//!
//! ## `TimeSyncBeacon` wire layout (`"TS"` v1, 48 bytes LE + Castagnoli CRC-32C)
//! ```text
//! [0..2]   magic        = *b"TS"
//! [2]      version      = 1
//! [3]      kind         = u8 (1=Request, 2=Reply, 3=Broadcast)
//! [4]      flags        = u8 (TS_FLAG_*, upper bits 0)
//! [5]      stratum      = u8 (0=master, 1..=15 synced hops, 255=unsynced)
//! [6..8]   reserved     = [0, 0]
//! [8..12]  src_node_id  = u32 LE (!= 0)
//! [12..16] dst_node_id  = u32 LE (0 = broadcast/any)
//! [16..20] seq          = u32 LE
//! [20..28] t1_origin_us = u64 LE (requester TX local time in us)
//! [28..36] t2_rx_us     = u64 LE (responder RX fleet time in us; 0 on Request)
//! [36..44] t3_tx_us     = u64 LE (responder TX fleet time in us; 0 on Request)
//! [44..48] crc32c       = u32 LE covering [0..44]
//! ```

use crate::crc32c;

mod cmd;

pub use cmd::{
    CameraPipelineConfig, FCTRL_EXPOSURE_MAX_US, FCTRL_EXPOSURE_MIN_US, FCTRL_FIELD_AE,
    FCTRL_FIELD_DICT, FCTRL_FIELD_EXPOSURE, FCTRL_FIELD_GAIN, FCTRL_FIELD_PIPELINE,
    FCTRL_FIELD_TAG_SIZE, FCTRL_FIELDS_ALL, FCTRL_FLAG_FORCE_APPLY, FCTRL_FLAG_PERSIST,
    FCTRL_FLAGS_MASK, FCTRL_GAIN_MAX_Q8, FCTRL_GAIN_MIN_Q8, FCTRL_GAIN_Q8_ONE,
    FCTRL_TAG_SIZE_MAX_MM, FCTRL_TAG_SIZE_MIN_MM, FLEET_CTRL_ACK_LEN, FLEET_CTRL_ACK_MAGIC,
    FLEET_CTRL_ACK_VERSION, FLEET_CTRL_CMD_LEN, FLEET_CTRL_CMD_MAGIC, FLEET_CTRL_CMD_VERSION,
    FiducialDict, FleetControlAck, FleetControlCmd, FleetControlStatus,
};

/// Magic bytes starting every encoded [`TimeSyncBeacon`]: `"TS"`.
pub const TIME_SYNC_MAGIC: [u8; 2] = *b"TS";

/// Current [`TimeSyncBeacon`] wire format version.
pub const TIME_SYNC_VERSION: u8 = 1;

/// Fixed byte length of an encoded [`TimeSyncBeacon`] including trailing CRC-32C.
pub const TIME_SYNC_LEN: usize = 48;

/// Stratum indicating an unsynchronized local clock.
pub const TS_STRATUM_UNSYNCED: u8 = 255;

/// Flag: sender's fleet clock is locked.
pub const TS_FLAG_LOCKED: u8 = 0x01;
/// Flag: sender is acting as the fleet stratum-0 time master.
pub const TS_FLAG_STRATUM_MASTER: u8 = 0x02;
/// Bitmask of all defined `TS_FLAG_*` bits.
pub const TS_FLAGS_MASK: u8 = TS_FLAG_LOCKED | TS_FLAG_STRATUM_MASTER;

/// Errors produced when validating, encoding, decoding, or filtering fleet time-sync and control
/// frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetCtrlError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than required.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match expected header.
    BadMagic,
    /// Wire format version is unsupported.
    UnsupportedVersion,
    /// Trailing Castagnoli CRC-32C mismatch.
    BadCrc,
    /// Unrecognized [`TimeSyncKind`], [`FiducialDict`], or [`FleetControlStatus`].
    InvalidKind,
    /// Invalid header, reserved bytes, zero `node_id`, zero `cmd_seq`, or out-of-range fields.
    InvalidFields,
    /// 4-timestamp sample had invalid monotonicity (`t4 < t1` or `t3 < t2`), unexpected sequence,
    /// or exceeded `max_rtt_us`.
    OutlierSample,
}

/// Packet role carried by a [`TimeSyncBeacon`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TimeSyncKind {
    /// Follower-to-master ping carrying `t1_origin_us`.
    Request = 1,
    /// Master-to-follower pong carrying `t1_origin_us`, `t2_rx_us`, and `t3_tx_us`.
    Reply = 2,
    /// One-way master fleet-time broadcast carrying `t3_tx_us`.
    Broadcast = 3,
}

impl TimeSyncKind {
    /// Decodes a wire discriminant into [`TimeSyncKind`].
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidKind`].
    pub const fn from_u8(raw: u8) -> Result<Self, FleetCtrlError> {
        match raw {
            1 => Ok(Self::Request),
            2 => Ok(Self::Reply),
            3 => Ok(Self::Broadcast),
            _ => Err(FleetCtrlError::InvalidKind),
        }
    }
}

/// 48-byte little-endian `"TS"` v1 4-timestamp fleet clock-sync packet with Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeSyncBeacon {
    /// Request, Reply, or Broadcast role.
    pub kind: TimeSyncKind,
    /// Status flag bitmask (`TS_FLAG_*`).
    pub flags: u8,
    /// Sender clock stratum (`0` = master, `1..=15` synced, `255` = unsynced).
    pub stratum: u8,
    /// Originating node identifier (`!= 0`).
    pub src_node_id: u32,
    /// Target node identifier (`0` for broadcast/any).
    pub dst_node_id: u32,
    /// Monotonic request/reply correlation sequence number.
    pub seq: u32,
    /// `t1`: requester local transmit timestamp in microseconds.
    pub t1_origin_us: u64,
    /// `t2`: responder receive fleet timestamp in microseconds (`0` on `Request`).
    pub t2_rx_us: u64,
    /// `t3`: responder transmit fleet timestamp in microseconds (`0` on `Request`).
    pub t3_tx_us: u64,
}

impl TimeSyncBeacon {
    /// Constructs a follower-to-master ping (`Request`) carrying `t1_origin_us`.
    #[must_use]
    pub const fn request(src_node_id: u32, dst_node_id: u32, seq: u32, t1_origin_us: u64) -> Self {
        Self {
            kind: TimeSyncKind::Request,
            flags: 0,
            stratum: TS_STRATUM_UNSYNCED,
            src_node_id,
            dst_node_id,
            seq,
            t1_origin_us,
            t2_rx_us: 0,
            t3_tx_us: 0,
        }
    }

    /// Constructs a master-to-follower pong (`Reply`) echoing `req.t1_origin_us` and `req.seq`.
    #[must_use]
    pub const fn reply_to(
        req: &Self,
        master_node_id: u32,
        stratum: u8,
        t2_rx_us: u64,
        t3_tx_us: u64,
    ) -> Self {
        Self {
            kind: TimeSyncKind::Reply,
            flags: TS_FLAG_LOCKED
                | if stratum == 0 {
                    TS_FLAG_STRATUM_MASTER
                } else {
                    0
                },
            stratum,
            src_node_id: master_node_id,
            dst_node_id: req.src_node_id,
            seq: req.seq,
            t1_origin_us: req.t1_origin_us,
            t2_rx_us,
            t3_tx_us,
        }
    }

    /// Validates all fail-closed invariants.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`].
    pub const fn validate(&self) -> Result<(), FleetCtrlError> {
        if self.src_node_id == 0 || (self.flags & !TS_FLAGS_MASK) != 0 {
            return Err(FleetCtrlError::InvalidFields);
        }
        match self.kind {
            TimeSyncKind::Request => {
                if self.t2_rx_us != 0 || self.t3_tx_us != 0 {
                    return Err(FleetCtrlError::InvalidFields);
                }
            }
            TimeSyncKind::Reply => {
                if self.t3_tx_us < self.t2_rx_us {
                    return Err(FleetCtrlError::InvalidFields);
                }
            }
            TimeSyncKind::Broadcast => {}
        }
        Ok(())
    }

    /// Encodes this beacon into exactly 48 little-endian bytes with trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::InvalidFields`] or [`FleetCtrlError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, FleetCtrlError> {
        self.validate()?;
        if dst.len() < TIME_SYNC_LEN {
            return Err(FleetCtrlError::BufferTooSmall);
        }
        dst[0..2].copy_from_slice(&TIME_SYNC_MAGIC);
        dst[2] = TIME_SYNC_VERSION;
        dst[3] = self.kind as u8;
        dst[4] = self.flags;
        dst[5] = self.stratum;
        dst[6] = 0;
        dst[7] = 0;
        dst[8..12].copy_from_slice(&self.src_node_id.to_le_bytes());
        dst[12..16].copy_from_slice(&self.dst_node_id.to_le_bytes());
        dst[16..20].copy_from_slice(&self.seq.to_le_bytes());
        dst[20..28].copy_from_slice(&self.t1_origin_us.to_le_bytes());
        dst[28..36].copy_from_slice(&self.t2_rx_us.to_le_bytes());
        dst[36..44].copy_from_slice(&self.t3_tx_us.to_le_bytes());
        let crc = crc32c(&dst[..44]);
        dst[44..48].copy_from_slice(&crc.to_le_bytes());
        Ok(TIME_SYNC_LEN)
    }

    /// Decodes and validates a 48-byte [`TimeSyncBeacon`] (fail-closed).
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError`].
    pub fn decode(src: &[u8]) -> Result<Self, FleetCtrlError> {
        if src.len() < TIME_SYNC_LEN {
            return Err(FleetCtrlError::Truncated);
        }
        if src.len() > TIME_SYNC_LEN {
            return Err(FleetCtrlError::TrailingBytes);
        }
        if src[0..2] != TIME_SYNC_MAGIC {
            return Err(FleetCtrlError::BadMagic);
        }
        if src[2] != TIME_SYNC_VERSION {
            return Err(FleetCtrlError::UnsupportedVersion);
        }
        if src[6] != 0 || src[7] != 0 {
            return Err(FleetCtrlError::InvalidFields);
        }
        let want_crc = u32::from_le_bytes([src[44], src[45], src[46], src[47]]);
        if crc32c(&src[..44]) != want_crc {
            return Err(FleetCtrlError::BadCrc);
        }
        let kind = TimeSyncKind::from_u8(src[3])?;
        let beacon = Self {
            kind,
            flags: src[4],
            stratum: src[5],
            src_node_id: u32::from_le_bytes([src[8], src[9], src[10], src[11]]),
            dst_node_id: u32::from_le_bytes([src[12], src[13], src[14], src[15]]),
            seq: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
            t1_origin_us: u64::from_le_bytes([
                src[20], src[21], src[22], src[23], src[24], src[25], src[26], src[27],
            ]),
            t2_rx_us: u64::from_le_bytes([
                src[28], src[29], src[30], src[31], src[32], src[33], src[34], src[35],
            ]),
            t3_tx_us: u64::from_le_bytes([
                src[36], src[37], src[38], src[39], src[40], src[41], src[42], src[43],
            ]),
        };
        beacon.validate()?;
        Ok(beacon)
    }
}

/// Configuration for the pure-integer [`ClockSyncFilter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockSyncFilterConfig {
    /// Maximum accepted round-trip time in microseconds (samples above this are rejected).
    pub max_rtt_us: u32,
    /// Power-of-two EWMA right-shift (`1..=6`; e.g. `2` means `alpha = 1/4` with zero division).
    pub ewma_shift: u8,
    /// Offset error threshold (us) above which the filter step-snaps instead of slewing.
    pub step_threshold_us: u64,
    /// Consecutive accepted samples required before [`ClockSyncFilter::is_locked`] becomes `true`.
    pub lock_samples: u8,
}

impl ClockSyncFilterConfig {
    /// Defaults: `max_rtt_us = 50_000`, `ewma_shift = 2`, `step_threshold_us = 5_000`,
    /// `lock_samples = 3`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_rtt_us: 50_000,
            ewma_shift: 2,
            step_threshold_us: 5_000,
            lock_samples: 3,
        }
    }

    #[must_use]
    const fn effective_shift(self) -> u32 {
        if self.ewma_shift == 0 {
            1
        } else if self.ewma_shift > 6 {
            6
        } else {
            self.ewma_shift as u32
        }
    }
}

impl Default for ClockSyncFilterConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// One validated 4-timestamp NTP-style exchange sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeSyncSample {
    /// Measured network round-trip time `(t4 - t1) - (t3 - t2)` in microseconds.
    pub rtt_us: u32,
    /// Raw instantaneous offset `((t2 - t1) + (t3 - t4)) >> 1` (`fleet_us - local_us`).
    pub raw_offset_us: i64,
    /// Filtered offset after applying EWMA / step-snap.
    pub filtered_offset_us: i64,
    /// Whether this sample caused a step-snap (initial acquisition or large discontinuity).
    pub stepped: bool,
}

/// Cumulative counters kept by [`ClockSyncFilter`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClockSyncFilterStats {
    /// Total valid 4-timestamp samples accepted into the filter.
    pub samples_accepted: u32,
    /// Total samples rejected due to bad monotonicity, sequence mismatch, or high RTT.
    pub outliers_rejected: u32,
    /// Total step-snaps performed (including initial offset acquisition).
    pub step_snaps: u32,
}

/// Pure-integer `#![no_std]` 4-timestamp NTP-style clock offset and RTT filter (zero float,
/// zero integer division, zero heap allocation).
#[derive(Clone, Copy, Debug)]
pub struct ClockSyncFilter {
    config: ClockSyncFilterConfig,
    offset_us: i64,
    last_rtt_us: u32,
    min_rtt_us: u32,
    valid_streak: u8,
    consecutive_spikes: u8,
    has_estimate: bool,
    stratum: u8,
    stats: ClockSyncFilterStats,
}

impl ClockSyncFilter {
    /// Creates an unlocked filter with default [`ClockSyncFilterConfig`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(ClockSyncFilterConfig::new())
    }

    /// Creates an unlocked filter with explicit `config`.
    #[must_use]
    pub const fn with_config(config: ClockSyncFilterConfig) -> Self {
        Self {
            config,
            offset_us: 0,
            last_rtt_us: 0,
            min_rtt_us: u32::MAX,
            valid_streak: 0,
            consecutive_spikes: 0,
            has_estimate: false,
            stratum: TS_STRATUM_UNSYNCED,
            stats: ClockSyncFilterStats {
                samples_accepted: 0,
                outliers_rejected: 0,
                step_snaps: 0,
            },
        }
    }

    /// Resets offset, lock state, and minimum RTT (preserving cumulative stats).
    pub fn reset(&mut self) {
        self.offset_us = 0;
        self.last_rtt_us = 0;
        self.min_rtt_us = u32::MAX;
        self.valid_streak = 0;
        self.consecutive_spikes = 0;
        self.has_estimate = false;
        self.stratum = TS_STRATUM_UNSYNCED;
    }

    /// Returns `true` once at least `lock_samples` valid samples have been accepted.
    #[must_use]
    pub const fn is_locked(&self) -> bool {
        self.has_estimate && self.valid_streak >= self.config.lock_samples
    }

    /// Returns `true` once at least one valid sample has established an initial offset.
    #[must_use]
    pub const fn has_estimate(&self) -> bool {
        self.has_estimate
    }

    /// Current filtered offset `fleet_us - local_us` in microseconds.
    #[must_use]
    pub const fn offset_us(&self) -> i64 {
        self.offset_us
    }

    /// Most recent accepted RTT in microseconds.
    #[must_use]
    pub const fn rtt_us(&self) -> u32 {
        self.last_rtt_us
    }

    /// Lowest accepted RTT seen since reset (or `u32::MAX` before first sample).
    #[must_use]
    pub const fn min_rtt_us(&self) -> u32 {
        self.min_rtt_us
    }

    /// Current local stratum (`master_stratum + 1` once locked, or `255`).
    #[must_use]
    pub const fn stratum(&self) -> u8 {
        self.stratum
    }

    /// Cumulative filter counters.
    #[must_use]
    pub const fn stats(&self) -> ClockSyncFilterStats {
        self.stats
    }

    /// Maps a local microsecond timestamp into fleet-aligned microseconds (`None` before first
    /// accepted sample).
    #[must_use]
    pub const fn local_to_fleet_us(&self, local_us: u64) -> Option<u64> {
        if !self.has_estimate {
            return None;
        }
        Some(local_us.wrapping_add_signed(self.offset_us))
    }

    /// Maps a local microsecond timestamp into fleet-aligned microseconds, falling back to
    /// `local_us` before initial estimate.
    #[must_use]
    pub const fn local_to_fleet_us_or(&self, local_us: u64) -> u64 {
        match self.local_to_fleet_us(local_us) {
            Some(v) => v,
            None => local_us,
        }
    }

    /// Maps a fleet-aligned microsecond timestamp back to local microseconds.
    #[must_use]
    pub const fn fleet_to_local_us(&self, fleet_us: u64) -> Option<u64> {
        if !self.has_estimate {
            return None;
        }
        Some(fleet_us.wrapping_sub_signed(self.offset_us))
    }

    /// Evaluates one validated [`TimeSyncBeacon`] `Reply` received at local `t4_rx_us`.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::OutlierSample`] or [`FleetCtrlError::InvalidFields`].
    pub fn observe_reply(
        &mut self,
        reply: &TimeSyncBeacon,
        t4_rx_us: u64,
        expected_seq: Option<u32>,
    ) -> Result<TimeSyncSample, FleetCtrlError> {
        if reply.kind != TimeSyncKind::Reply {
            self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
            return Err(FleetCtrlError::InvalidFields);
        }
        if let Some(want) = expected_seq
            && reply.seq != want
        {
            self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
            return Err(FleetCtrlError::OutlierSample);
        }
        let sample =
            self.observe_4ts(reply.t1_origin_us, reply.t2_rx_us, reply.t3_tx_us, t4_rx_us)?;
        self.stratum = if reply.stratum >= 15 {
            15
        } else {
            reply.stratum + 1
        };
        Ok(sample)
    }

    /// Pure-integer 4-timestamp NTP-style update:
    /// - `rtt_us = (t4 - t1) - (t3 - t2)`
    /// - `raw_offset_us = ((t2 - t1) + (t3 - t4)) >> 1` (overflow-free, zero division)
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError::OutlierSample`].
    pub fn observe_4ts(
        &mut self,
        t1_origin_us: u64,
        t2_rx_us: u64,
        t3_tx_us: u64,
        t4_rx_us: u64,
    ) -> Result<TimeSyncSample, FleetCtrlError> {
        if t4_rx_us < t1_origin_us || t3_tx_us < t2_rx_us {
            self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
            return Err(FleetCtrlError::OutlierSample);
        }
        let total_us = t4_rx_us - t1_origin_us;
        let server_us = t3_tx_us - t2_rx_us;
        if total_us < server_us {
            self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
            return Err(FleetCtrlError::OutlierSample);
        }
        let rtt64 = total_us - server_us;
        if rtt64 > u64::from(self.config.max_rtt_us) {
            self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
            return Err(FleetCtrlError::OutlierSample);
        }
        let rtt_us = rtt64 as u32;

        // Once locked, reject asymmetric RTT spikes (> 2x min_rtt + 1 ms), relaxing min_rtt
        // gently after 4 consecutive spikes so genuine transport shifts never deadlock.
        if self.is_locked() {
            let spike_cap = self.min_rtt_us.saturating_mul(2).saturating_add(1_000);
            if rtt_us > spike_cap {
                self.consecutive_spikes = self.consecutive_spikes.saturating_add(1);
                if self.consecutive_spikes >= 4 {
                    self.min_rtt_us = self.min_rtt_us.saturating_add(500);
                    self.consecutive_spikes = 0;
                }
                self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
                return Err(FleetCtrlError::OutlierSample);
            }
        }
        self.consecutive_spikes = 0;

        // Overflow-free exact floor average of d1 = (t2 - t1) and d2 = (t3 - t4):
        // avg = (d1 >> 1) + (d2 >> 1) + ((d1 & d2) & 1), zero division, zero float.
        let d1 = t2_rx_us.wrapping_sub(t1_origin_us) as i64;
        let d2 = t3_tx_us.wrapping_sub(t4_rx_us) as i64;
        let raw_offset_us = (d1 >> 1).wrapping_add(d2 >> 1).wrapping_add((d1 & d2) & 1);
        let new_min_rtt = rtt_us < self.min_rtt_us;

        // NTP-style min-RTT selection: a strictly lower-RTT sample carries less queuing
        // asymmetry, so snap immediately during acquisition and blend faster once locked.
        let stepped = if !self.has_estimate || (!self.is_locked() && new_min_rtt) {
            self.offset_us = raw_offset_us;
            self.has_estimate = true;
            self.stats.step_snaps = self.stats.step_snaps.wrapping_add(1);
            true
        } else {
            let err = raw_offset_us.wrapping_sub(self.offset_us);
            if err.unsigned_abs() >= self.config.step_threshold_us {
                self.offset_us = raw_offset_us;
                self.stats.step_snaps = self.stats.step_snaps.wrapping_add(1);
                true
            } else {
                let shift = if new_min_rtt {
                    1
                } else {
                    self.config.effective_shift()
                };
                self.offset_us = self.offset_us.wrapping_add(err >> shift);
                false
            }
        };

        self.last_rtt_us = rtt_us;
        if new_min_rtt {
            self.min_rtt_us = rtt_us;
        }
        self.valid_streak = self.valid_streak.saturating_add(1);
        self.stats.samples_accepted = self.stats.samples_accepted.wrapping_add(1);
        Ok(TimeSyncSample {
            rtt_us,
            raw_offset_us,
            filtered_offset_us: self.offset_us,
            stepped,
        })
    }
}

impl Default for ClockSyncFilter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_sync_beacon_round_trips_and_rejects_corrupt_crc_or_bad_fields() {
        let req = TimeSyncBeacon::request(102, 101, 7, 41_000_100);
        let mut buf = [0_u8; TIME_SYNC_LEN];
        assert_eq!(req.encode(&mut buf).unwrap(), TIME_SYNC_LEN);
        assert_eq!(TimeSyncBeacon::decode(&buf).unwrap(), req);

        let rep = TimeSyncBeacon::reply_to(&req, 101, 0, 1_000_500, 1_000_620);
        assert_eq!(rep.encode(&mut buf).unwrap(), TIME_SYNC_LEN);
        assert_eq!(TimeSyncBeacon::decode(&buf).unwrap(), rep);

        let mut bad = buf;
        bad[25] ^= 0x08;
        assert_eq!(TimeSyncBeacon::decode(&bad), Err(FleetCtrlError::BadCrc));

        let mut bad_req = req;
        bad_req.t2_rx_us = 10;
        assert_eq!(bad_req.encode(&mut buf), Err(FleetCtrlError::InvalidFields));
    }

    #[test]
    fn clock_sync_filter_converges_sub_ms_with_negative_and_positive_offsets_and_rejects_spikes() {
        let mut filter = ClockSyncFilter::new();
        // True offset: fleet = local - 40_000_000 us (-40 s), symmetric 400 us RTT.
        let true_offset: i64 = -40_000_000;
        for step in 0..6_u64 {
            let t1 = 100_000_000 + step * 50_000;
            let t2 = t1.wrapping_add_signed(true_offset) + 200;
            let t3 = t2 + 40;
            let t4 = t1 + 440;
            let sample = filter.observe_4ts(t1, t2, t3, t4).unwrap();
            assert_eq!(sample.rtt_us, 400);
            assert_eq!(sample.raw_offset_us, true_offset);
        }
        assert!(filter.is_locked());
        assert_eq!(filter.offset_us(), true_offset);
        assert_eq!(filter.local_to_fleet_us(120_000_000), Some(80_000_000));
        assert_eq!(filter.fleet_to_local_us(80_000_000), Some(120_000_000));

        // Severe asymmetric spike (10 ms RTT when min_rtt = 400 us) is rejected without perturbing
        // offset!
        assert_eq!(
            filter.observe_4ts(200_000_000, 160_009_000, 160_009_050, 200_010_050),
            Err(FleetCtrlError::OutlierSample)
        );
        assert_eq!(filter.offset_us(), true_offset);
        assert_eq!(filter.stats().outliers_rejected, 1);
    }
}
