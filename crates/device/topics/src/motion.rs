//! Zero-alloc `#![no_std]` IMU & drive-twist pub-sub plus [`SafetyGatedTwistMux`].
//!
//! - [`ImuPublisher`] / [`ImuSubscriber`]: direct-to-[`Link`] fixed-point 6-DOF IMU & attitude
//!   odometry transport (`"IM"` v1) with zero `busy_drops` and fail-closed CRC-32C decoding.
//! - [`TwistPublisher`] / [`TwistSubscriber`]: direct-to-[`Link`] prioritized, TTL-bounded drive
//!   twist command transport (`"TW"` v1) with zero `busy_drops` and fail-closed CRC-32C decoding.
//! - [`SafetyGatedTwistMux`]: priority command arbiter across `N_SOURCES` independent command
//!   streams, enforcing symmetric velocity clamps, zero-division shift/multiply caution-zone linear
//!   speed derating from [`SafetyStopWatchdog::last_nearest_mm`], and immediate hard `(0, 0, 0)`
//!   clamping whenever [`SafetyStopWatchdog::is_stopped`] is `true` or all command sources expire.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::motion::{
    DRIVE_TWIST_LEN, DriveTwistCommand, IMU_ODOM_LEN, ImuOdometryFrame, MotionError,
};

use crate::robotics::{SafetyReason, SafetyState, SafetyStopWatchdog};
use crate::{PublishError, TopicState, Topics};

/// Unity scale factor (`1.0`) in Q8 fixed-point (`256 / 256`).
pub const SCALE_Q8_FULL: u16 = 256;

/// Cumulative counters kept by [`ImuPublisher`] and [`TwistPublisher`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MotionPubStats {
    /// Total frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Frames skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Frames skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl MotionPubStats {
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

/// Cumulative counters kept by [`ImuSubscriber`] and [`TwistSubscriber`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MotionSubStats {
    /// Total valid frames decoded.
    pub frames_ok: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
}

impl MotionSubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_ok: 0,
            malformed: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of [`ImuOdometryFrame`] (`"IM"` v1) samples.
#[derive(Debug)]
pub struct ImuPublisher {
    sensor_id: u16,
    next_seq: u32,
    stats: MotionPubStats,
}

impl ImuPublisher {
    /// Creates a new IMU publisher for `sensor_id` starting at sequence `1`.
    #[must_use]
    pub const fn new(sensor_id: u16) -> Self {
        Self {
            sensor_id,
            next_seq: 1,
            stats: MotionPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> MotionPubStats {
        self.stats
    }

    /// Publishes `frame` only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`] on topic mismatch, invalid frame fields, or link errors.
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        frame: ImuOdometryFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, frame, true)
    }

    /// Encodes and stages `frame` directly into `link`'s send buffer, stamping monotonic `seq`
    /// and `sensor_id`. Returns `Ok(false)` cleanly when `link` is busy (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`] on topic mismatch, invalid frame fields, or link errors.
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        frame: ImuOdometryFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, sample_time_ns, frame, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
        mut frame: ImuOdometryFrame,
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
        frame.sensor_id = self.sensor_id;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            IMU_ODOM_LEN,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Fail-closed `#![no_std]` decoder for [`ImuOdometryFrame`] (`"IM"` v1) payloads.
#[derive(Debug, Default)]
pub struct ImuSubscriber {
    stats: MotionSubStats,
}

impl ImuSubscriber {
    /// Creates a new IMU subscriber with zeroed stats.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: MotionSubStats::new(),
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> MotionSubStats {
        self.stats
    }

    /// Decodes and validates one `"IM"` v1 payload, verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MotionError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<ImuOdometryFrame, MotionError> {
        match ImuOdometryFrame::decode(payload) {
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

/// Zero-alloc `#![no_std]` publisher of [`DriveTwistCommand`] (`"TW"` v1) samples.
#[derive(Debug)]
pub struct TwistPublisher {
    source_id: u8,
    priority: u8,
    default_ttl_ms: u16,
    next_seq: u32,
    stats: MotionPubStats,
}

impl TwistPublisher {
    /// Creates a new drive twist publisher with fixed source identity, priority, and default TTL.
    #[must_use]
    pub const fn new(source_id: u8, priority: u8, default_ttl_ms: u16) -> Self {
        Self {
            source_id,
            priority,
            default_ttl_ms,
            next_seq: 1,
            stats: MotionPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> MotionPubStats {
        self.stats
    }

    /// Publishes `(vx_mm_s, vy_mm_s, omega_cdeg_s)` only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`] on topic mismatch, invalid fields, or link errors.
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        timing: (u64, u64),
        twist: (i16, i16, i16),
        flags: u16,
    ) -> Result<bool, PublishError> {
        let cmd = DriveTwistCommand {
            seq: self.next_seq,
            ts_us: timing.0,
            source_id: self.source_id,
            priority: self.priority,
            ttl_ms: self.default_ttl_ms,
            vx_mm_s: twist.0,
            vy_mm_s: twist.1,
            omega_cdeg_s: twist.2,
            flags,
        };
        self.publish_cmd_wanted(topics, link, target, timing.1, cmd)
    }

    /// Publishes a full [`DriveTwistCommand`] only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`] on topic mismatch, invalid fields, or link errors.
    pub fn publish_cmd_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        cmd: DriveTwistCommand,
    ) -> Result<bool, PublishError> {
        self.publish_cmd_inner(topics, link, target, sample_time_ns, cmd, true)
    }

    /// Encodes and stages `cmd` directly into `link`'s send buffer, stamping monotonic `seq`.
    /// Returns `Ok(false)` cleanly when `link` is busy (zero `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`] on topic mismatch, invalid fields, or link errors.
    pub fn publish_cmd<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        sample_time_ns: u64,
        cmd: DriveTwistCommand,
    ) -> Result<bool, PublishError> {
        self.publish_cmd_inner(topics, link, target, sample_time_ns, cmd, false)
    }

    fn publish_cmd_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        sample_time_ns: u64,
        mut cmd: DriveTwistCommand,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if !self
            .stats
            .check_ready(topics, link, topic, require_subscriber)?
        {
            return Ok(false);
        }
        let seq = self.next_seq;
        cmd.seq = seq;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (sample_time_ns, SampleFlags::NONE),
            DRIVE_TWIST_LEN,
            |dst| cmd.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Fail-closed `#![no_std]` decoder for [`DriveTwistCommand`] (`"TW"` v1) payloads.
#[derive(Debug, Default)]
pub struct TwistSubscriber {
    stats: MotionSubStats,
}

impl TwistSubscriber {
    /// Creates a new drive twist subscriber with zeroed stats.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: MotionSubStats::new(),
        }
    }

    /// Cumulative subscriber statistics.
    #[must_use]
    pub const fn stats(&self) -> MotionSubStats {
        self.stats
    }

    /// Decodes and validates one `"TW"` v1 payload, verifying trailing Castagnoli CRC-32C.
    ///
    /// # Errors
    ///
    /// [`MotionError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<DriveTwistCommand, MotionError> {
        match DriveTwistCommand::decode(payload) {
            Ok(cmd) => {
                self.stats.frames_ok = self.stats.frames_ok.wrapping_add(1);
                Ok(cmd)
            }
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Velocity limits and zero-division caution-zone derating config for [`SafetyGatedTwistMux`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TwistMuxConfig {
    /// Symmetric linear X clamp (`[-max_vx_mm_s, +max_vx_mm_s]`), in mm/s.
    pub max_vx_mm_s: u16,
    /// Symmetric linear Y clamp (`[-max_vy_mm_s, +max_vy_mm_s]`), in mm/s.
    pub max_vy_mm_s: u16,
    /// Symmetric angular yaw clamp (`[-max_omega_cdeg_s, +max_omega_cdeg_s]`), in centideg/s.
    pub max_omega_cdeg_s: u16,
    /// Hard-stop distance matching [`SafetyConfig::stop_dist_mm`](crate::SafetyConfig::stop_dist_mm).
    pub stop_dist_mm: u16,
    /// Power-of-two caution span shift (`1..=14`): caution zone is
    /// `(stop_dist_mm, stop_dist_mm + (1 << caution_span_shift))`, allowing pure shift/multiply
    /// proportional linear derating with zero integer division.
    pub caution_span_shift: u8,
    /// Minimum Q8 linear speed scale (`0..=255`) inside the caution zone above `stop_dist_mm`.
    pub min_caution_scale_q8: u8,
}

impl TwistMuxConfig {
    /// Defaults: `max_vx = 2_000 mm/s`, `max_vy = 1_500 mm/s`, `max_omega = 18_000 cdeg/s`,
    /// `stop_dist_mm = 450`, `caution_span_shift = 10` (`1_024 mm` span -> `1_474 mm` end),
    /// `min_caution_scale_q8 = 32` (`12.5%`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_vx_mm_s: 2_000,
            max_vy_mm_s: 1_500,
            max_omega_cdeg_s: 18_000,
            stop_dist_mm: 450,
            caution_span_shift: 10,
            min_caution_scale_q8: 32,
        }
    }

    /// Upper distance bound of the caution derating zone in millimeters.
    #[must_use]
    pub const fn caution_end_mm(&self) -> u16 {
        let shift = clamp_shift(self.caution_span_shift);
        self.stop_dist_mm.saturating_add(1_u16 << shift)
    }
}

impl Default for TwistMuxConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Reason describing how [`SafetyGatedTwistMux::evaluate`] produced the output velocity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TwistGateReason {
    /// Full-speed output from the highest-priority unexpired source (clamped to limits).
    Active,
    /// Linear speed proportionally derated by obstacle distance in the caution zone.
    CautionDerated,
    /// Highest-priority source explicitly requested active braking (`TWIST_FLAG_BRAKE`).
    BrakeRequested,
    /// All command sources expired or no command received -> fail-safe `(0, 0, 0)`.
    NoActiveSource,
    /// [`SafetyStopWatchdog`] is armed or latched stopped -> fail-safe hard `(0, 0, 0)`.
    SafetyStopped(SafetyState),
}

/// Safety-gated velocity command output from [`SafetyGatedTwistMux::evaluate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectiveTwist {
    /// Clamped and safety-gated linear X velocity in mm/s.
    pub vx_mm_s: i16,
    /// Clamped and safety-gated linear Y velocity in mm/s.
    pub vy_mm_s: i16,
    /// Clamped and safety-gated angular yaw velocity in centideg/s.
    pub omega_cdeg_s: i16,
    /// Winning command source ID, or `None` when stopped/expired.
    pub active_source_id: Option<u8>,
    /// Winning command priority, or `0` when stopped/expired.
    pub active_priority: u8,
    /// Applied Q8 linear scale (`0` when stopped, `1..=255` in caution zone, `256` full speed).
    pub scale_q8: u16,
    /// Gating reason.
    pub gate: TwistGateReason,
}

impl EffectiveTwist {
    /// Returns `true` when all three velocity axes are strictly zero.
    #[must_use]
    pub const fn is_zero(&self) -> bool {
        self.vx_mm_s == 0 && self.vy_mm_s == 0 && self.omega_cdeg_s == 0
    }

    const fn zero(
        active_source_id: Option<u8>,
        active_priority: u8,
        gate: TwistGateReason,
    ) -> Self {
        Self {
            vx_mm_s: 0,
            vy_mm_s: 0,
            omega_cdeg_s: 0,
            active_source_id,
            active_priority,
            scale_q8: 0,
            gate,
        }
    }
}

/// Cumulative arbitration and safety-gating counters for [`SafetyGatedTwistMux`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TwistMuxStats {
    /// Total valid commands ingested into source slots.
    pub cmds_ingested: u32,
    /// Commands rejected because `seq` was not newer than the source's last accepted `seq`.
    pub cmds_stale_rejected: u32,
    /// Commands dropped because all `N_SOURCES` slots held unexpired higher/equal priority sources.
    pub source_table_full: u32,
    /// Transitions where a strictly higher priority source preempted an active lower-priority one.
    pub preemptions: u32,
    /// Transitions where control handed back to a lower-priority source after higher-priority expiry.
    pub handbacks: u32,
    /// Evaluations where linear velocity was proportionally derated in the caution zone.
    pub caution_evals: u32,
    /// Evaluations where a non-zero command was hard-zeroed by [`SafetyStopWatchdog`].
    pub safety_clamps: u32,
    /// Transitions from an active source to `NoActiveSource` because all sources expired.
    pub expiry_zeroes: u32,
}

impl TwistMuxStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            cmds_ingested: 0,
            cmds_stale_rejected: 0,
            source_table_full: 0,
            preemptions: 0,
            handbacks: 0,
            caution_evals: 0,
            safety_clamps: 0,
            expiry_zeroes: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct TwistSlot {
    occupied: bool,
    rx_us: u64,
    cmd: DriveTwistCommand,
}

impl TwistSlot {
    const EMPTY: Self = Self {
        occupied: false,
        rx_us: 0,
        cmd: DriveTwistCommand::stop(1, 0, 0, 0, 1),
    };

    #[inline]
    const fn is_fresh(&self, now_us: u64) -> bool {
        self.occupied && now_us.saturating_sub(self.rx_us) <= self.cmd.ttl_us()
    }
}

#[inline]
const fn clamp_shift(shift: u8) -> u8 {
    match shift {
        0 => 1,
        1..=14 => shift,
        _ => 14,
    }
}

#[inline]
fn clamp_sym(v: i16, limit: u16) -> i16 {
    let lim = limit.min(i16::MAX as u16) as i16;
    v.clamp(-lim, lim)
}

/// Strictly symmetric Q8 scaling (`v * scale_q8 / 256` via shift+mul, zero division, truncates
/// toward zero so `-v` and `+v` have identical magnitude).
#[inline]
const fn scale_q8_sym(v: i16, scale_q8: u16) -> i16 {
    if scale_q8 >= SCALE_Q8_FULL {
        return v;
    }
    let mag = v.unsigned_abs() as u32;
    let scaled = ((mag * (scale_q8 as u32)) >> 8) as i16;
    if v < 0 { -scaled } else { scaled }
}

#[inline]
const fn seq_is_newer(new: u32, old: u32) -> bool {
    let d = new.wrapping_sub(old);
    d != 0 && d < 0x8000_0000
}

/// Fixed-capacity `#![no_std]` priority command arbiter gated by [`SafetyStopWatchdog`].
#[derive(Debug)]
pub struct SafetyGatedTwistMux<const N_SOURCES: usize> {
    cfg: TwistMuxConfig,
    slots: [TwistSlot; N_SOURCES],
    last_active: Option<(u8, u8)>,
    stats: TwistMuxStats,
}

impl<const N_SOURCES: usize> SafetyGatedTwistMux<N_SOURCES> {
    /// Creates a new mux with [`TwistMuxConfig::new`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(TwistMuxConfig::new())
    }

    /// Creates a new mux with explicit velocity limits and caution-zone config.
    #[must_use]
    pub const fn with_config(cfg: TwistMuxConfig) -> Self {
        Self {
            cfg,
            slots: [TwistSlot::EMPTY; N_SOURCES],
            last_active: None,
            stats: TwistMuxStats::new(),
        }
    }

    /// Returns cumulative arbitration and safety-clamp statistics.
    #[must_use]
    pub const fn stats(&self) -> TwistMuxStats {
        self.stats
    }

    /// Clears all command slots (e.g. on mode reset).
    pub fn reset(&mut self) {
        self.slots = [TwistSlot::EMPTY; N_SOURCES];
        self.last_active = None;
    }

    /// Ingests one validated [`DriveTwistCommand`] stamped with local monotonic arrival `now_us`.
    /// Returns `true` if accepted into a source slot, `false` if stale or table full.
    pub fn ingest(&mut self, now_us: u64, cmd: DriveTwistCommand) -> bool {
        if N_SOURCES == 0 {
            self.stats.source_table_full = self.stats.source_table_full.wrapping_add(1);
            return false;
        }
        // 1. Existing slot for this `source_id`.
        for slot in &mut self.slots {
            if slot.occupied && slot.cmd.source_id == cmd.source_id {
                if slot.is_fresh(now_us) && !seq_is_newer(cmd.seq, slot.cmd.seq) {
                    self.stats.cmds_stale_rejected = self.stats.cmds_stale_rejected.wrapping_add(1);
                    return false;
                }
                slot.rx_us = now_us;
                slot.cmd = cmd;
                self.stats.cmds_ingested = self.stats.cmds_ingested.wrapping_add(1);
                return true;
            }
        }
        // 2. Free or expired slot.
        for slot in &mut self.slots {
            if !slot.is_fresh(now_us) {
                *slot = TwistSlot {
                    occupied: true,
                    rx_us: now_us,
                    cmd,
                };
                self.stats.cmds_ingested = self.stats.cmds_ingested.wrapping_add(1);
                return true;
            }
        }
        // 3. All slots hold fresh sources: evict lowest priority only if incoming is strictly higher.
        let mut victim: Option<usize> = None;
        for (i, slot) in self.slots.iter().enumerate() {
            if slot.cmd.priority < cmd.priority
                && victim.is_none_or(|v| slot.cmd.priority < self.slots[v].cmd.priority)
            {
                victim = Some(i);
            }
        }
        if let Some(idx) = victim {
            self.slots[idx] = TwistSlot {
                occupied: true,
                rx_us: now_us,
                cmd,
            };
            self.stats.cmds_ingested = self.stats.cmds_ingested.wrapping_add(1);
            true
        } else {
            self.stats.source_table_full = self.stats.source_table_full.wrapping_add(1);
            false
        }
    }

    /// Evaluates the highest-priority unexpired command at monotonic `now_us`, applying symmetric
    /// velocity clamps, pure-integer caution-zone linear speed derating, and fail-safe hard
    /// `(0, 0, 0)` clamping whenever `watchdog.is_stopped()` or all sources are expired.
    pub fn evaluate(&mut self, now_us: u64, watchdog: &SafetyStopWatchdog) -> EffectiveTwist {
        let mut best: Option<&TwistSlot> = None;
        for slot in &self.slots {
            if slot.is_fresh(now_us)
                && best.is_none_or(|cur| {
                    slot.cmd.priority > cur.cmd.priority
                        || (slot.cmd.priority == cur.cmd.priority && slot.rx_us > cur.rx_us)
                })
            {
                best = Some(slot);
            }
        }

        let next_active = best.map(|s| (s.cmd.source_id, s.cmd.priority));
        match (self.last_active, next_active) {
            (Some((_, p)), Some((_, n))) if n > p => {
                self.stats.preemptions = self.stats.preemptions.wrapping_add(1);
            }
            (Some((_, p)), Some((_, n))) if n < p => {
                self.stats.handbacks = self.stats.handbacks.wrapping_add(1);
            }
            (Some(_), None) => {
                self.stats.expiry_zeroes = self.stats.expiry_zeroes.wrapping_add(1);
            }
            _ => {}
        }
        self.last_active = next_active;

        let Some(slot) = best else {
            let reason = if watchdog.is_stopped() {
                TwistGateReason::SafetyStopped(watchdog.state())
            } else {
                TwistGateReason::NoActiveSource
            };
            return EffectiveTwist::zero(None, 0, reason);
        };
        let cmd = slot.cmd;

        let non_zero_request =
            !cmd.is_brake() && (cmd.vx_mm_s != 0 || cmd.vy_mm_s != 0 || cmd.omega_cdeg_s != 0);

        if watchdog.is_stopped() {
            if non_zero_request {
                self.stats.safety_clamps = self.stats.safety_clamps.wrapping_add(1);
            }
            return EffectiveTwist::zero(None, 0, TwistGateReason::SafetyStopped(watchdog.state()));
        }

        if cmd.is_brake() {
            return EffectiveTwist::zero(
                Some(cmd.source_id),
                cmd.priority,
                TwistGateReason::BrakeRequested,
            );
        }

        let (mut vx, mut vy, omega) = (
            clamp_sym(cmd.vx_mm_s, self.cfg.max_vx_mm_s),
            clamp_sym(cmd.vy_mm_s, self.cfg.max_vy_mm_s),
            clamp_sym(cmd.omega_cdeg_s, self.cfg.max_omega_cdeg_s),
        );
        let (mut scale_q8, mut gate) = (SCALE_Q8_FULL, TwistGateReason::Active);

        let shift = clamp_shift(self.cfg.caution_span_shift);
        if let Some(d) = watchdog.last_nearest_mm() {
            if d <= self.cfg.stop_dist_mm {
                if vx != 0 || vy != 0 || omega != 0 {
                    self.stats.safety_clamps = self.stats.safety_clamps.wrapping_add(1);
                }
                let reason = SafetyState::Stopped(SafetyReason::ObstacleBreach);
                return EffectiveTwist::zero(None, 0, TwistGateReason::SafetyStopped(reason));
            }
            let delta = u32::from(d - self.cfg.stop_dist_mm);
            if delta < (1_u32 << shift) {
                let raw_q8 = ((delta << 8) >> shift) as u16;
                scale_q8 = raw_q8
                    .max(u16::from(self.cfg.min_caution_scale_q8))
                    .min(255);
                vx = scale_q8_sym(vx, scale_q8);
                vy = scale_q8_sym(vy, scale_q8);
                gate = TwistGateReason::CautionDerated;
                self.stats.caution_evals = self.stats.caution_evals.wrapping_add(1);
            }
        }

        EffectiveTwist {
            vx_mm_s: vx,
            vy_mm_s: vy,
            omega_cdeg_s: omega,
            active_source_id: Some(cmd.source_id),
            active_priority: cmd.priority,
            scale_q8,
            gate,
        }
    }
}

impl<const N_SOURCES: usize> Default for SafetyGatedTwistMux<N_SOURCES> {
    fn default() -> Self {
        Self::new()
    }
}
