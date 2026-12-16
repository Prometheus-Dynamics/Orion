//! Zero-alloc `#![no_std]` fixed-point power telemetry & load-shedding codecs (`"PW"` v1, `"PB"` v1).
//!
//! Two compact little-endian wire formats protected by trailing Castagnoli CRC-32C:
//! - [`PowerStatusFrame`] (`"PW"` v1, 40 bytes): `ClockSync`-aligned pack voltage, signed pack
//!   current, state-of-charge permille, die temperature, and three auxiliary rail voltages.
//! - [`PowerBudgetPolicy`] (`"PB"` v1, 24 bytes): governor-issued load-shedding policy carrying
//!   [`PowerTier`] (`Nominal`, `Conserve`, `Survival`, `CriticalShutdown`), preview frame-rate
//!   cap, and Q8 drive-speed scale cap.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{
    WireWriter, has_magic, rd_i16, rd_i32, rd_u8, rd_u16, rd_u32, rd_u64, verify_crc32c,
};

/// Wire magic bytes for [`PowerStatusFrame`].
pub const POWER_STATUS_MAGIC: [u8; 2] = *b"PW";
/// Wire format version for [`PowerStatusFrame`].
pub const POWER_STATUS_VERSION: u8 = 1;
/// Exact encoded byte length of [`PowerStatusFrame`] (36 B body + 4 B CRC-32C).
pub const POWER_STATUS_LEN: usize = 40;

/// Wire magic bytes for [`PowerBudgetPolicy`].
pub const POWER_BUDGET_MAGIC: [u8; 2] = *b"PB";
/// Wire format version for [`PowerBudgetPolicy`].
pub const POWER_BUDGET_VERSION: u8 = 1;
/// Exact encoded byte length of [`PowerBudgetPolicy`] (20 B body + 4 B CRC-32C).
pub const POWER_BUDGET_LEN: usize = 24;

/// Sentinel value for `soc_permille` when a fuel gauge is not fitted or unavailable.
pub const POWER_SOC_UNKNOWN: u16 = 0xFFFF;
/// Maximum valid `soc_permille` (`100.0%`).
pub const POWER_SOC_MAX_PERMILLE: u16 = 1_000;

/// Status flag: power measurement is valid.
pub const POWER_FLAG_VALID: u16 = 1 << 0;
/// Status flag: `capture_ts_us` is `ClockSync`-locked.
pub const POWER_FLAG_CLOCK_LOCKED: u16 = 1 << 1;
/// Status flag: external charger / shore power is charging the pack.
pub const POWER_FLAG_CHARGING: u16 = 1 << 2;
/// Status flag: hardware brownout comparator warning asserted.
pub const POWER_FLAG_BROWNOUT_WARN: u16 = 1 << 3;
/// Status flag: overcurrent alert asserted.
pub const POWER_FLAG_OVERCURRENT: u16 = 1 << 4;
/// Status flag: thermal warning asserted by monitor IC.
pub const POWER_FLAG_THERMAL_WARN: u16 = 1 << 5;
/// Status flag: `soc_permille` contains a valid fuel-gauge reading.
pub const POWER_FLAG_SOC_VALID: u16 = 1 << 6;
/// Mask of all defined `POWER_FLAG_*` bits.
pub const POWER_FLAGS_MASK: u16 = POWER_FLAG_VALID
    | POWER_FLAG_CLOCK_LOCKED
    | POWER_FLAG_CHARGING
    | POWER_FLAG_BROWNOUT_WARN
    | POWER_FLAG_OVERCURRENT
    | POWER_FLAG_THERMAL_WARN
    | POWER_FLAG_SOC_VALID;

/// Policy flag: non-essential media/preview streams should be throttled or shed.
pub const BUDGET_FLAG_SHED_PREVIEW: u16 = 1 << 0;
/// Policy flag: drive linear velocity should be capped by `max_drive_scale_q8`.
pub const BUDGET_FLAG_DERATE_DRIVE: u16 = 1 << 1;
/// Policy flag: policy escalation was driven (at least in part) by die temperature.
pub const BUDGET_FLAG_THERMAL_LIMIT: u16 = 1 << 2;
/// Policy flag: critical battery or thermal shutdown is imminent; halt actuators immediately.
pub const BUDGET_FLAG_SHUTDOWN_IMMINENT: u16 = 1 << 3;
/// Policy flag: `ts_us` is `ClockSync`-locked.
pub const BUDGET_FLAG_CLOCK_LOCKED: u16 = 1 << 4;
/// Mask of all defined `BUDGET_FLAG_*` bits.
pub const BUDGET_FLAGS_MASK: u16 = BUDGET_FLAG_SHED_PREVIEW
    | BUDGET_FLAG_DERATE_DRIVE
    | BUDGET_FLAG_THERMAL_LIMIT
    | BUDGET_FLAG_SHUTDOWN_IMMINENT
    | BUDGET_FLAG_CLOCK_LOCKED;

/// Load-shedding severity tier issued by a brownout / thermal governor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum PowerTier {
    /// Full power available: full preview rate and full drive speed.
    Nominal = 0,
    /// Mild sag / thermal rise: throttle preview rate and lightly derate drive speed.
    Conserve = 1,
    /// Deep sag / low SoC / high temp: shed preview completely (`0 Hz`), strongly derate drive,
    /// keep 100% of vision, safety, `ClockSync`, and health alive.
    Survival = 2,
    /// Critical brownout or thermal fault: shed all non-essential loads and zero drive output.
    CriticalShutdown = 3,
}

impl PowerTier {
    /// Converts a raw wire tier byte into [`PowerTier`], returning `None` for unknown tiers.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::Nominal),
            1 => Some(Self::Conserve),
            2 => Some(Self::Survival),
            3 => Some(Self::CriticalShutdown),
            _ => None,
        }
    }

    /// Returns the stable wire numeric value (`0..=3`).
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Errors produced when validating, encoding, or decoding power frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PowerError {
    /// Destination buffer is too small.
    BufferTooSmall,
    /// Input slice is shorter than the fixed frame length.
    Truncated,
    /// Input slice has unexpected trailing bytes.
    TrailingBytes,
    /// Magic bytes did not match `"PW"` or `"PB"`.
    BadMagic,
    /// Wire version is unsupported.
    UnsupportedVersion,
    /// Semantic constraint failed (`seq == 0`, invalid tier, invalid SoC, unknown flags).
    InvalidField,
    /// Trailing Castagnoli CRC-32C check failed.
    BadCrc,
}

/// Fixed-point battery, rail, and thermal telemetry sample (`"PW"` v1, 40 B LE + CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerStatusFrame {
    /// Monotonic sample sequence number (`>= 1`).
    pub seq: u32,
    /// `ClockSync`-aligned capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Logical monitor node identifier.
    pub node_id: u16,
    /// Battery pack voltage in millivolts.
    pub pack_mv: u16,
    /// Signed pack current in milliamps (positive = discharge, negative = charge/regen).
    pub pack_ma: i32,
    /// State of charge in permille (`0..=1_000`, or [`POWER_SOC_UNKNOWN`]).
    pub soc_permille: u16,
    /// Die / regulator temperature in centidegrees Celsius.
    pub die_temp_cdeg: i16,
    /// Three monitored sub-rail voltages in millivolts.
    pub rail_mv: [u16; 3],
    /// Status flag bitmask (`POWER_FLAG_*`).
    pub flags: u16,
}

impl PowerStatusFrame {
    /// Returns `true` when `POWER_FLAG_VALID` is set.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        (self.flags & POWER_FLAG_VALID) != 0
    }

    /// Returns `Some(soc_permille)` when `POWER_FLAG_SOC_VALID` is set and value `<= 1_000`.
    #[must_use]
    pub const fn valid_soc_permille(&self) -> Option<u16> {
        if (self.flags & POWER_FLAG_SOC_VALID) != 0 && self.soc_permille <= POWER_SOC_MAX_PERMILLE {
            Some(self.soc_permille)
        } else {
            None
        }
    }

    /// Validates all semantic invariants of this power status frame.
    ///
    /// # Errors
    ///
    /// [`PowerError::InvalidField`] on `seq == 0`, unknown flags, or out-of-range `soc_permille`.
    pub const fn validate(&self) -> Result<(), PowerError> {
        let soc_ok =
            self.soc_permille <= POWER_SOC_MAX_PERMILLE || self.soc_permille == POWER_SOC_UNKNOWN;
        if self.seq == 0 || (self.flags & !POWER_FLAGS_MASK) != 0 || !soc_ok {
            return Err(PowerError::InvalidField);
        }
        Ok(())
    }

    /// Encodes into `dst` (requires `dst.len() >= POWER_STATUS_LEN`) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PowerError::BufferTooSmall`] or [`PowerError::InvalidField`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, PowerError> {
        self.validate()?;
        if dst.len() < POWER_STATUS_LEN {
            return Err(PowerError::BufferTooSmall);
        }
        let [r0, r1, r2] = self.rail_mv;
        let mut w = WireWriter::new(dst);
        w.bytes(&POWER_STATUS_MAGIC)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u8(POWER_STATUS_VERSION)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u8(0).ok_or(PowerError::BufferTooSmall)?;
        w.u16(self.node_id).ok_or(PowerError::BufferTooSmall)?;
        w.u16(self.flags).ok_or(PowerError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(PowerError::BufferTooSmall)?;
        w.u64(self.capture_ts_us)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u16(self.pack_mv).ok_or(PowerError::BufferTooSmall)?;
        w.u16(self.soc_permille).ok_or(PowerError::BufferTooSmall)?;
        w.i32(self.pack_ma).ok_or(PowerError::BufferTooSmall)?;
        w.i16(self.die_temp_cdeg)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u16(r0).ok_or(PowerError::BufferTooSmall)?;
        w.u16(r1).ok_or(PowerError::BufferTooSmall)?;
        w.u16(r2).ok_or(PowerError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(PowerError::BufferTooSmall)
    }

    /// Decodes and validates a [`PowerStatusFrame`] from `src`, verifying trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PowerError`].
    pub fn decode(src: &[u8]) -> Result<Self, PowerError> {
        if src.len() < POWER_STATUS_LEN {
            return Err(PowerError::Truncated);
        }
        if src.len() > POWER_STATUS_LEN {
            return Err(PowerError::TrailingBytes);
        }
        if !has_magic(src, POWER_STATUS_MAGIC) {
            return Err(PowerError::BadMagic);
        }
        if rd_u8(src, 2) != Some(POWER_STATUS_VERSION) {
            return Err(PowerError::UnsupportedVersion);
        }
        if rd_u8(src, 3) != Some(0) {
            return Err(PowerError::InvalidField);
        }
        if !verify_crc32c(src, 36) {
            return Err(PowerError::BadCrc);
        }
        let frame = Self {
            seq: rd_u32(src, 8).ok_or(PowerError::Truncated)?,
            capture_ts_us: rd_u64(src, 12).ok_or(PowerError::Truncated)?,
            node_id: rd_u16(src, 4).ok_or(PowerError::Truncated)?,
            pack_mv: rd_u16(src, 20).ok_or(PowerError::Truncated)?,
            pack_ma: rd_i32(src, 24).ok_or(PowerError::Truncated)?,
            soc_permille: rd_u16(src, 22).ok_or(PowerError::Truncated)?,
            die_temp_cdeg: rd_i16(src, 28).ok_or(PowerError::Truncated)?,
            rail_mv: [
                rd_u16(src, 30).ok_or(PowerError::Truncated)?,
                rd_u16(src, 32).ok_or(PowerError::Truncated)?,
                rd_u16(src, 34).ok_or(PowerError::Truncated)?,
            ],
            flags: rd_u16(src, 6).ok_or(PowerError::Truncated)?,
        };
        frame.validate()?;
        Ok(frame)
    }
}

/// Governor-issued power budget & load-shedding policy (`"PB"` v1, 24 B LE + CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerBudgetPolicy {
    /// Monotonic policy sequence number (`>= 1`).
    pub seq: u32,
    /// `ClockSync`-aligned policy issue timestamp in microseconds.
    pub ts_us: u64,
    /// Active power tier (`0 = Nominal .. 3 = CriticalShutdown`).
    pub tier: u8,
    /// Maximum allowed preview stream rate in Hz (`0` = preview completely shed).
    pub max_preview_hz: u8,
    /// Maximum allowed drive speed Q8 cap (`0..=255`; `255` = unrestricted, `0` = halt).
    pub max_drive_scale_q8: u8,
    /// Policy flag bitmask (`BUDGET_FLAG_*`).
    pub flags: u16,
}

impl PowerBudgetPolicy {
    /// Returns the parsed [`PowerTier`], if valid.
    #[must_use]
    pub const fn power_tier(&self) -> Option<PowerTier> {
        PowerTier::from_u8(self.tier)
    }

    /// Validates all semantic invariants of this policy frame.
    ///
    /// # Errors
    ///
    /// [`PowerError::InvalidField`] on `seq == 0`, unknown tier, or unknown flags.
    pub const fn validate(&self) -> Result<(), PowerError> {
        if self.seq == 0
            || PowerTier::from_u8(self.tier).is_none()
            || (self.flags & !BUDGET_FLAGS_MASK) != 0
        {
            return Err(PowerError::InvalidField);
        }
        Ok(())
    }

    /// Encodes into `dst` (requires `dst.len() >= POWER_BUDGET_LEN`) with trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PowerError::BufferTooSmall`] or [`PowerError::InvalidField`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, PowerError> {
        self.validate()?;
        if dst.len() < POWER_BUDGET_LEN {
            return Err(PowerError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.bytes(&POWER_BUDGET_MAGIC)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u8(POWER_BUDGET_VERSION)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u8(self.tier).ok_or(PowerError::BufferTooSmall)?;
        w.u8(self.max_preview_hz)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u8(self.max_drive_scale_q8)
            .ok_or(PowerError::BufferTooSmall)?;
        w.u16(self.flags).ok_or(PowerError::BufferTooSmall)?;
        w.u32(self.seq).ok_or(PowerError::BufferTooSmall)?;
        w.u64(self.ts_us).ok_or(PowerError::BufferTooSmall)?;
        w.finish_crc32c().ok_or(PowerError::BufferTooSmall)
    }

    /// Decodes and validates a [`PowerBudgetPolicy`] from `src`, verifying trailing CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PowerError`].
    pub fn decode(src: &[u8]) -> Result<Self, PowerError> {
        if src.len() < POWER_BUDGET_LEN {
            return Err(PowerError::Truncated);
        }
        if src.len() > POWER_BUDGET_LEN {
            return Err(PowerError::TrailingBytes);
        }
        if !has_magic(src, POWER_BUDGET_MAGIC) {
            return Err(PowerError::BadMagic);
        }
        if rd_u8(src, 2) != Some(POWER_BUDGET_VERSION) {
            return Err(PowerError::UnsupportedVersion);
        }
        if !verify_crc32c(src, 20) {
            return Err(PowerError::BadCrc);
        }
        let policy = Self {
            seq: rd_u32(src, 8).ok_or(PowerError::Truncated)?,
            ts_us: rd_u64(src, 12).ok_or(PowerError::Truncated)?,
            tier: rd_u8(src, 3).ok_or(PowerError::Truncated)?,
            max_preview_hz: rd_u8(src, 4).ok_or(PowerError::Truncated)?,
            max_drive_scale_q8: rd_u8(src, 5).ok_or(PowerError::Truncated)?,
            flags: rd_u16(src, 6).ok_or(PowerError::Truncated)?,
        };
        policy.validate()?;
        Ok(policy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_status() -> PowerStatusFrame {
        PowerStatusFrame {
            seq: 11,
            capture_ts_us: 1_700_000_555_000,
            node_id: 1,
            pack_mv: 12_450,
            pack_ma: 4_850,
            soc_permille: 780,
            die_temp_cdeg: 4_120,
            rail_mv: [5_010, 3_305, 11_980],
            flags: POWER_FLAG_VALID | POWER_FLAG_CLOCK_LOCKED | POWER_FLAG_SOC_VALID,
        }
    }

    fn sample_policy() -> PowerBudgetPolicy {
        PowerBudgetPolicy {
            seq: 3,
            ts_us: 1_700_000_600_000,
            tier: PowerTier::Conserve.as_u8(),
            max_preview_hz: 15,
            max_drive_scale_q8: 160,
            flags: BUDGET_FLAG_SHED_PREVIEW | BUDGET_FLAG_DERATE_DRIVE | BUDGET_FLAG_CLOCK_LOCKED,
        }
    }

    #[test]
    fn power_status_roundtrip_and_fail_closed() {
        let st = sample_status();
        let mut buf = [0_u8; POWER_STATUS_LEN + 4];
        assert_eq!(
            st.encode(&mut buf[..POWER_STATUS_LEN - 1]),
            Err(PowerError::BufferTooSmall)
        );
        let n = st.encode(&mut buf).unwrap();
        assert_eq!(n, POWER_STATUS_LEN);
        assert_eq!(PowerStatusFrame::decode(&buf[..n]), Ok(st));
        assert_eq!(st.valid_soc_permille(), Some(780));

        assert_eq!(
            PowerStatusFrame::decode(&buf[..n - 1]),
            Err(PowerError::Truncated)
        );
        assert_eq!(
            PowerStatusFrame::decode(&buf[..n + 1]),
            Err(PowerError::TrailingBytes)
        );

        let mut bad = buf;
        bad[0] = b'X';
        assert_eq!(
            PowerStatusFrame::decode(&bad[..n]),
            Err(PowerError::BadMagic)
        );
        let mut bad = buf;
        bad[2] = 2;
        assert_eq!(
            PowerStatusFrame::decode(&bad[..n]),
            Err(PowerError::UnsupportedVersion)
        );
        let mut bad = buf;
        bad[21] ^= 0x04;
        assert_eq!(PowerStatusFrame::decode(&bad[..n]), Err(PowerError::BadCrc));

        let mut inv = st;
        inv.soc_permille = 1_001;
        assert_eq!(inv.encode(&mut buf), Err(PowerError::InvalidField));
        let mut inv = st;
        inv.soc_permille = POWER_SOC_UNKNOWN;
        assert!(inv.encode(&mut buf).is_ok());
        assert_eq!(inv.valid_soc_permille(), None);
        let mut inv = st;
        inv.flags = 1 << 14;
        assert_eq!(inv.encode(&mut buf), Err(PowerError::InvalidField));
    }

    #[test]
    fn power_budget_policy_roundtrip_and_fail_closed() {
        let p = sample_policy();
        let mut buf = [0_u8; POWER_BUDGET_LEN + 4];
        assert_eq!(
            p.encode(&mut buf[..POWER_BUDGET_LEN - 1]),
            Err(PowerError::BufferTooSmall)
        );
        let n = p.encode(&mut buf).unwrap();
        assert_eq!(n, POWER_BUDGET_LEN);
        assert_eq!(PowerBudgetPolicy::decode(&buf[..n]), Ok(p));
        assert_eq!(p.power_tier(), Some(PowerTier::Conserve));

        assert_eq!(
            PowerBudgetPolicy::decode(&buf[..n - 1]),
            Err(PowerError::Truncated)
        );
        assert_eq!(
            PowerBudgetPolicy::decode(&buf[..n + 1]),
            Err(PowerError::TrailingBytes)
        );

        let mut bad = buf;
        bad[1] = b'X';
        assert_eq!(
            PowerBudgetPolicy::decode(&bad[..n]),
            Err(PowerError::BadMagic)
        );
        let mut bad = buf;
        bad[10] ^= 0x40;
        assert_eq!(
            PowerBudgetPolicy::decode(&bad[..n]),
            Err(PowerError::BadCrc)
        );

        let mut inv = p;
        inv.tier = 4;
        assert_eq!(inv.encode(&mut buf), Err(PowerError::InvalidField));
        let mut inv = p;
        inv.seq = 0;
        assert_eq!(inv.encode(&mut buf), Err(PowerError::InvalidField));
        let mut inv = p;
        inv.flags = 1 << 12;
        assert_eq!(inv.encode(&mut buf), Err(PowerError::InvalidField));
    }
}
