//! Zero-alloc `#![no_std]` power telemetry pub-sub and [`BrownoutGovernor`].
//!
//! - [`PowerPublisher`] / [`PowerSubscriber`]: zero-copy direct-to-[`Link`] fixed-point battery,
//!   rail, and thermal telemetry (`"PW"` v1) with zero `busy_drops` and fail-closed CRC-32C decoding.
//! - [`PowerBudgetPublisher`] / [`PowerBudgetSubscriber`]: zero-copy direct-to-[`Link`] load-
//!   shedding policy distribution (`"PB"` v1).
//! - [`BrownoutGovernor`]: hysteresis + sustained-sample debounce state machine reacting to pack
//!   voltage sag, low SoC, or elevated die temperature. Brief motor-inrush spikes are rejected
//!   without tripping; sustained sags step through `Nominal -> Conserve -> Survival ->
//!   CriticalShutdown` to throttle/shed preview bandwidth and cap drive speed while keeping
//!   vision, safety, `ClockSync`, and health streams 100% uninterrupted.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::power::{
    BUDGET_FLAG_CLOCK_LOCKED, BUDGET_FLAG_DERATE_DRIVE, BUDGET_FLAG_SHED_PREVIEW,
    BUDGET_FLAG_SHUTDOWN_IMMINENT, BUDGET_FLAG_THERMAL_LIMIT, POWER_BUDGET_LEN,
    POWER_FLAG_BROWNOUT_WARN, POWER_FLAG_CLOCK_LOCKED, POWER_FLAG_THERMAL_WARN, POWER_STATUS_LEN,
    PowerBudgetPolicy, PowerError, PowerStatusFrame, PowerTier,
};

use crate::{PublishError, TopicState, Topics};

/// Cumulative counters kept by [`PowerPublisher`] and [`PowerBudgetPublisher`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PowerPubStats {
    /// Total frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Frames skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Frames skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl PowerPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }

    fn check_ready<const N: usize, const TX: usize>(
        &mut self,
        topics: &Topics<N>,
        link: &Link<TX>,
        topic: usize,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.no_sub_skips = self.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.busy_skips = self.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        Ok(true)
    }
}

/// Cumulative counters kept by [`PowerSubscriber`] and [`PowerBudgetSubscriber`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PowerSubStats {
    /// Total valid frames decoded.
    pub frames_ok: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
}

impl PowerSubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_ok: 0,
            malformed: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of [`PowerStatusFrame`] (`"PW"` v1) telemetry.
#[derive(Debug)]
pub struct PowerPublisher {
    node_id: u16,
    next_seq: u32,
    stats: PowerPubStats,
}

impl PowerPublisher {
    /// Creates a new power status publisher for `node_id` starting at sequence `1`.
    #[must_use]
    pub const fn new(node_id: u16) -> Self {
        Self {
            node_id,
            next_seq: 1,
            stats: PowerPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> PowerPubStats {
        self.stats
    }

    /// Publishes `frame` only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        frame: PowerStatusFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, frame, true)
    }

    /// Encodes and stages `frame` directly into `link`'s send buffer, stamping monotonic `seq`
    /// and `node_id`. Returns `Ok(false)` cleanly when `link` is busy (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        frame: PowerStatusFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, frame, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
        mut frame: PowerStatusFrame,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if !self
            .stats
            .check_ready(topics, link, topic, require_subscriber)?
        {
            return Ok(false);
        }
        let seq = self.next_seq;
        frame.seq = seq;
        frame.node_id = self.node_id;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            POWER_STATUS_LEN,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Fail-closed `#![no_std]` decoder for [`PowerStatusFrame`] (`"PW"` v1) payloads.
#[derive(Debug, Default)]
pub struct PowerSubscriber {
    stats: PowerSubStats,
}

impl PowerSubscriber {
    /// Creates a new power status subscriber with zeroed stats.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: PowerSubStats::new(),
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> PowerSubStats {
        self.stats
    }

    /// Decodes and validates one `"PW"` v1 payload, verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PowerError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<PowerStatusFrame, PowerError> {
        match PowerStatusFrame::decode(payload) {
            Ok(frame) => {
                self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
                Ok(frame)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of [`PowerBudgetPolicy`] (`"PB"` v1) directives.
#[derive(Debug, Default)]
pub struct PowerBudgetPublisher {
    next_seq: u32,
    stats: PowerPubStats,
}

impl PowerBudgetPublisher {
    /// Creates a new budget policy publisher starting at sequence `1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next_seq: 1,
            stats: PowerPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> PowerPubStats {
        self.stats
    }

    /// Publishes `policy` only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        policy: PowerBudgetPolicy,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, policy, true)
    }

    /// Encodes and stages `policy` directly into `link`'s send buffer, stamping monotonic `seq`.
    /// Returns `Ok(false)` cleanly when `link` is busy (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        policy: PowerBudgetPolicy,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, policy, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
        mut policy: PowerBudgetPolicy,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if !self
            .stats
            .check_ready(topics, link, topic, require_subscriber)?
        {
            return Ok(false);
        }
        let seq = self.next_seq;
        policy.seq = seq;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            POWER_BUDGET_LEN,
            |dst| policy.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Fail-closed `#![no_std]` decoder for [`PowerBudgetPolicy`] (`"PB"` v1) payloads.
#[derive(Debug, Default)]
pub struct PowerBudgetSubscriber {
    stats: PowerSubStats,
}

impl PowerBudgetSubscriber {
    /// Creates a new power budget subscriber with zeroed stats.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: PowerSubStats::new(),
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> PowerSubStats {
        self.stats
    }

    /// Decodes and validates one `"PB"` v1 payload, verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`PowerError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<PowerBudgetPolicy, PowerError> {
        match PowerBudgetPolicy::decode(payload) {
            Ok(policy) => {
                self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
                Ok(policy)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Thresholds, hysteresis bands, debounce counts, and load-shedding caps for [`BrownoutGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BrownoutConfig {
    /// Pack voltage at or below which `Conserve` is requested, in mV.
    pub conserve_mv: u16,
    /// Pack voltage at or below which `Survival` is requested, in mV.
    pub survival_mv: u16,
    /// Pack voltage at or below which `CriticalShutdown` is requested, in mV.
    pub critical_mv: u16,
    /// Voltage hysteresis margin required above a threshold before stepping down, in mV.
    pub recover_hyst_mv: u16,
    /// SoC permille at or below which `Conserve` is requested (when `POWER_FLAG_SOC_VALID`).
    pub conserve_soc_permille: u16,
    /// SoC permille at or below which `Survival` is requested.
    pub survival_soc_permille: u16,
    /// SoC permille at or below which `CriticalShutdown` is requested.
    pub critical_soc_permille: u16,
    /// SoC hysteresis margin required above a threshold before stepping down, in permille.
    pub recover_hyst_soc: u16,
    /// Die temperature at or above which `Conserve` is requested, in centidegrees C.
    pub conserve_temp_cdeg: i16,
    /// Die temperature at or above which `Survival` is requested, in centidegrees C.
    pub survival_temp_cdeg: i16,
    /// Die temperature at or above which `CriticalShutdown` is requested, in centidegrees C.
    pub critical_temp_cdeg: i16,
    /// Temperature hysteresis margin required below a threshold before stepping down, in cdeg C.
    pub recover_hyst_temp_cdeg: i16,
    /// Consecutive samples exceeding current tier required to escalate (rejects brief inrush).
    pub escalate_samples: u8,
    /// Consecutive samples clear beyond hysteresis required to de-escalate.
    pub recover_samples: u8,
    /// Preview frame-rate cap in `Nominal` tier, in Hz.
    pub nominal_preview_hz: u8,
    /// Preview frame-rate cap in `Conserve` tier, in Hz.
    pub conserve_preview_hz: u8,
    /// Drive Q8 speed scale cap in `Conserve` tier (`0..=255`).
    pub conserve_drive_scale_q8: u8,
    /// Drive Q8 speed scale cap in `Survival` tier (`0..=255`).
    pub survival_drive_scale_q8: u8,
}

impl BrownoutConfig {
    /// Defaults tuned for a 3S / 12 V power bus (`11.1 / 10.5 / 9.8 V` with `350 mV` hysteresis,
    /// `25 / 12 / 5%` SoC, `70 / 82 / 92 °C` thermal, `4`-sample escalate debounce, `5`-sample
    /// recovery debounce).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            conserve_mv: 11_100,
            survival_mv: 10_500,
            critical_mv: 9_800,
            recover_hyst_mv: 350,
            conserve_soc_permille: 250,
            survival_soc_permille: 120,
            critical_soc_permille: 50,
            recover_hyst_soc: 40,
            conserve_temp_cdeg: 7_000,
            survival_temp_cdeg: 8_200,
            critical_temp_cdeg: 9_200,
            recover_hyst_temp_cdeg: 500,
            escalate_samples: 4,
            recover_samples: 5,
            nominal_preview_hz: 60,
            conserve_preview_hz: 15,
            conserve_drive_scale_q8: 160,
            survival_drive_scale_q8: 96,
        }
    }
}

impl Default for BrownoutConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative statistics maintained by [`BrownoutGovernor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BrownoutStats {
    /// Total valid [`PowerStatusFrame`] samples processed.
    pub samples_observed: u32,
    /// Invalid frames (`!is_valid()`) ignored.
    pub invalid_ignored: u32,
    /// Brief sag/spike excursions that cleared before `escalate_samples` completed.
    pub transient_dips_rejected: u32,
    /// Escalations to a higher severity [`PowerTier`].
    pub escalations: u32,
    /// Recoveries to a lower severity [`PowerTier`].
    pub recoveries: u32,
    /// Total policy changes emitted.
    pub policy_changes: u32,
}

impl BrownoutStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            samples_observed: 0,
            invalid_ignored: 0,
            transient_dips_rejected: 0,
            escalations: 0,
            recoveries: 0,
            policy_changes: 0,
        }
    }
}

/// Hysteresis + sustained-sample debounce brownout & thermal load-shedding governor.
#[derive(Debug)]
pub struct BrownoutGovernor {
    cfg: BrownoutConfig,
    tier: PowerTier,
    thermal_limited: bool,
    escalate_streak: u8,
    recover_streak: u8,
    policy_seq: u32,
    stats: BrownoutStats,
}

impl BrownoutGovernor {
    /// Creates a governor starting in [`PowerTier::Nominal`] with [`BrownoutConfig::new`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(BrownoutConfig::new())
    }

    /// Creates a governor starting in [`PowerTier::Nominal`] with explicit config.
    #[must_use]
    pub const fn with_config(cfg: BrownoutConfig) -> Self {
        Self {
            cfg,
            tier: PowerTier::Nominal,
            thermal_limited: false,
            escalate_streak: 0,
            recover_streak: 0,
            policy_seq: 1,
            stats: BrownoutStats::new(),
        }
    }

    /// Current active [`PowerTier`].
    #[must_use]
    pub const fn tier(&self) -> PowerTier {
        self.tier
    }

    /// Cumulative governor statistics.
    #[must_use]
    pub const fn stats(&self) -> BrownoutStats {
        self.stats
    }

    /// Builds a [`PowerBudgetPolicy`] reflecting the governor's current active tier at `ts_us`.
    #[must_use]
    pub const fn current_policy(&self, ts_us: u64, clock_locked: bool) -> PowerBudgetPolicy {
        let (max_preview_hz, max_drive_scale_q8, mut flags) = match self.tier {
            PowerTier::Nominal => (self.cfg.nominal_preview_hz, 255, 0_u16),
            PowerTier::Conserve => (
                self.cfg.conserve_preview_hz,
                self.cfg.conserve_drive_scale_q8,
                BUDGET_FLAG_SHED_PREVIEW | BUDGET_FLAG_DERATE_DRIVE,
            ),
            PowerTier::Survival => (
                0,
                self.cfg.survival_drive_scale_q8,
                BUDGET_FLAG_SHED_PREVIEW | BUDGET_FLAG_DERATE_DRIVE,
            ),
            PowerTier::CriticalShutdown => (
                0,
                0,
                BUDGET_FLAG_SHED_PREVIEW | BUDGET_FLAG_DERATE_DRIVE | BUDGET_FLAG_SHUTDOWN_IMMINENT,
            ),
        };
        if self.thermal_limited && !matches!(self.tier, PowerTier::Nominal) {
            flags |= BUDGET_FLAG_THERMAL_LIMIT;
        }
        if clock_locked {
            flags |= BUDGET_FLAG_CLOCK_LOCKED;
        }
        PowerBudgetPolicy {
            seq: self.policy_seq,
            ts_us,
            tier: self.tier.as_u8(),
            max_preview_hz,
            max_drive_scale_q8,
            flags,
        }
    }

    /// Evaluates one [`PowerStatusFrame`], returning `Some(PowerBudgetPolicy)` whenever the active
    /// tier transitions after debounce and hysteresis checks.
    pub fn observe(&mut self, frame: &PowerStatusFrame) -> Option<PowerBudgetPolicy> {
        if !frame.is_valid() {
            self.stats.invalid_ignored = self.stats.invalid_ignored.wrapping_add(1);
            return None;
        }
        self.stats.samples_observed = self.stats.samples_observed.wrapping_add(1);

        let (raw_tier, thermal_hot) = self.classify_instant(frame);
        let recover_tier = self.classify_recovery(frame);
        let clock_locked = (frame.flags & POWER_FLAG_CLOCK_LOCKED) != 0;

        if raw_tier > self.tier {
            self.recover_streak = 0;
            self.escalate_streak = self.escalate_streak.saturating_add(1);
            if self.escalate_streak >= self.cfg.escalate_samples.max(1) {
                self.tier = raw_tier;
                self.thermal_limited = thermal_hot;
                self.escalate_streak = 0;
                self.stats.escalations = self.stats.escalations.wrapping_add(1);
                return Some(self.emit_policy(frame.capture_ts_us, clock_locked));
            }
            return None;
        }

        if self.escalate_streak > 0 {
            self.escalate_streak = 0;
            self.stats.transient_dips_rejected = self.stats.transient_dips_rejected.wrapping_add(1);
        }

        if recover_tier < self.tier {
            self.recover_streak = self.recover_streak.saturating_add(1);
            if self.recover_streak >= self.cfg.recover_samples.max(1) {
                self.tier = recover_tier;
                self.thermal_limited = thermal_hot && !matches!(recover_tier, PowerTier::Nominal);
                self.recover_streak = 0;
                self.stats.recoveries = self.stats.recoveries.wrapping_add(1);
                return Some(self.emit_policy(frame.capture_ts_us, clock_locked));
            }
        } else {
            self.recover_streak = 0;
        }
        None
    }

    fn emit_policy(&mut self, ts_us: u64, clock_locked: bool) -> PowerBudgetPolicy {
        let policy = self.current_policy(ts_us, clock_locked);
        let next = self.policy_seq.wrapping_add(1);
        self.policy_seq = if next == 0 { 1 } else { next };
        self.stats.policy_changes = self.stats.policy_changes.wrapping_add(1);
        policy
    }

    fn classify_instant(&self, f: &PowerStatusFrame) -> (PowerTier, bool) {
        let v_tier = if f.pack_mv <= self.cfg.critical_mv {
            PowerTier::CriticalShutdown
        } else if f.pack_mv <= self.cfg.survival_mv {
            PowerTier::Survival
        } else if f.pack_mv <= self.cfg.conserve_mv || (f.flags & POWER_FLAG_BROWNOUT_WARN) != 0 {
            PowerTier::Conserve
        } else {
            PowerTier::Nominal
        };

        let s_tier = match f.valid_soc_permille() {
            Some(s) if s <= self.cfg.critical_soc_permille => PowerTier::CriticalShutdown,
            Some(s) if s <= self.cfg.survival_soc_permille => PowerTier::Survival,
            Some(s) if s <= self.cfg.conserve_soc_permille => PowerTier::Conserve,
            _ => PowerTier::Nominal,
        };

        let t_tier = if f.die_temp_cdeg >= self.cfg.critical_temp_cdeg {
            PowerTier::CriticalShutdown
        } else if f.die_temp_cdeg >= self.cfg.survival_temp_cdeg {
            PowerTier::Survival
        } else if f.die_temp_cdeg >= self.cfg.conserve_temp_cdeg
            || (f.flags & POWER_FLAG_THERMAL_WARN) != 0
        {
            PowerTier::Conserve
        } else {
            PowerTier::Nominal
        };

        let tier = max_tier(max_tier(v_tier, s_tier), t_tier);
        (tier, t_tier > PowerTier::Nominal)
    }

    fn classify_recovery(&self, f: &PowerStatusFrame) -> PowerTier {
        let hv = self.cfg.recover_hyst_mv;
        let v_tier = if f.pack_mv <= self.cfg.critical_mv.saturating_add(hv) {
            PowerTier::CriticalShutdown
        } else if f.pack_mv <= self.cfg.survival_mv.saturating_add(hv) {
            PowerTier::Survival
        } else if f.pack_mv <= self.cfg.conserve_mv.saturating_add(hv)
            || (f.flags & POWER_FLAG_BROWNOUT_WARN) != 0
        {
            PowerTier::Conserve
        } else {
            PowerTier::Nominal
        };

        let hs = self.cfg.recover_hyst_soc;
        let s_tier = match f.valid_soc_permille() {
            Some(s) if s <= self.cfg.critical_soc_permille.saturating_add(hs) => {
                PowerTier::CriticalShutdown
            }
            Some(s) if s <= self.cfg.survival_soc_permille.saturating_add(hs) => {
                PowerTier::Survival
            }
            Some(s) if s <= self.cfg.conserve_soc_permille.saturating_add(hs) => {
                PowerTier::Conserve
            }
            _ => PowerTier::Nominal,
        };

        let ht = self.cfg.recover_hyst_temp_cdeg;
        let t_tier = if f.die_temp_cdeg >= self.cfg.critical_temp_cdeg.saturating_sub(ht) {
            PowerTier::CriticalShutdown
        } else if f.die_temp_cdeg >= self.cfg.survival_temp_cdeg.saturating_sub(ht) {
            PowerTier::Survival
        } else if f.die_temp_cdeg >= self.cfg.conserve_temp_cdeg.saturating_sub(ht)
            || (f.flags & POWER_FLAG_THERMAL_WARN) != 0
        {
            PowerTier::Conserve
        } else {
            PowerTier::Nominal
        };

        max_tier(max_tier(v_tier, s_tier), t_tier)
    }
}

impl Default for BrownoutGovernor {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
const fn max_tier(a: PowerTier, b: PowerTier) -> PowerTier {
    if a.as_u8() >= b.as_u8() { a } else { b }
}
