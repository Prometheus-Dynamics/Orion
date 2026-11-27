//! Zero-alloc `#![no_std]` publishers, subscribers, and fail-safe [`SafetyStopWatchdog`] for
//! [`FieldPoseFrame`] (`"FP"` v1) and [`ObstacleRadarFrame`] (`"OR"` v1).
//!
//! - [`FieldPosePublisher`] / [`FieldPoseSubscriber`]: direct-to-[`Link`] fixed-point pose
//!   transport with zero `busy_drops` and fail-closed CRC-32C decoding.
//! - [`ObstacleRadarPublisher`] / [`ObstacleRadarSubscriber`]: direct-to-[`Link`] multi-sector
//!   obstacle range transport with zero `busy_drops` and fail-closed CRC-32C decoding.
//! - [`SafetyStopWatchdog`]: fail-safe E-stop state machine that starts stopped (`Armed`),
//!   latches `Stopped` immediately if either stream times out, pose becomes invalid, or any valid
//!   obstacle sector `<= stop_dist_mm`, and requires `release_clear_frames` consecutive fresh clear
//!   radar frames (`> release_dist_mm`) alongside fresh valid pose before unlatching to `Clear`.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero 64-bit division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::robotics::{
    FIELD_POSE_LEN, FieldPoseFrame, ObstacleRadarFrame, RADAR_MAX_SECTORS, RoboticsError,
    radar_frame_len,
};

use crate::{PublishError, TopicState, Topics};

/// Cumulative counters kept by [`FieldPosePublisher`] and [`ObstacleRadarPublisher`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoboticsPubStats {
    /// Total frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Frames skipped cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Frames skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

impl RoboticsPubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_sent: 0,
            busy_skips: 0,
            no_sub_skips: 0,
        }
    }
}

/// Cumulative counters kept by [`FieldPoseSubscriber`] and [`ObstacleRadarSubscriber`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoboticsSubStats {
    /// Total valid frames decoded.
    pub frames_ok: u32,
    /// Total malformed or CRC-failed frames rejected fail-closed.
    pub malformed: u32,
}

impl RoboticsSubStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            frames_ok: 0,
            malformed: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` publisher of 52-byte [`FieldPoseFrame`] (`"FP"` v1) samples.
#[derive(Debug)]
pub struct FieldPosePublisher {
    next_seq: u32,
    stats: RoboticsPubStats,
}

impl FieldPosePublisher {
    /// Creates a new pose publisher starting at `seq = 1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next_seq: 1,
            stats: RoboticsPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> RoboticsPubStats {
        self.stats
    }

    /// Publishes `frame` (assigning the next monotonic `seq`) only when at least one subscriber is
    /// attached (`subscribers > 0`).
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
        frame: FieldPoseFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, host_time_ns, frame, true)
    }

    /// Publishes `frame` directly into `link`'s send buffer when `topic` is open and
    /// `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
        frame: FieldPoseFrame,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, host_time_ns, frame, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        mut frame: FieldPoseFrame,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.stats.no_sub_skips = self.stats.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let seq = self.next_seq;
        frame.seq = seq;
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            FIELD_POSE_LEN,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

impl Default for FieldPosePublisher {
    fn default() -> Self {
        Self::new()
    }
}

/// Fail-closed `"FP"` v1 [`FieldPoseFrame`] subscriber decoder.
#[derive(Clone, Copy, Debug, Default)]
pub struct FieldPoseSubscriber {
    stats: RoboticsSubStats,
}

impl FieldPoseSubscriber {
    /// Creates a zeroed subscriber.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: RoboticsSubStats::new(),
        }
    }

    /// Cumulative statistics.
    #[must_use]
    pub const fn stats(&self) -> RoboticsSubStats {
        self.stats
    }

    /// Decodes and validates one [`FieldPoseFrame`] fail-closed.
    ///
    /// # Errors
    ///
    /// [`RoboticsError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<FieldPoseFrame, RoboticsError> {
        match FieldPoseFrame::decode(payload) {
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

/// Zero-alloc `#![no_std]` publisher of [`ObstacleRadarFrame`] (`"OR"` v1) samples.
#[derive(Debug)]
pub struct ObstacleRadarPublisher {
    sensor_id: u16,
    fov_cdeg: u16,
    min_range_mm: u16,
    max_range_mm: u16,
    next_seq: u32,
    stats: RoboticsPubStats,
}

impl ObstacleRadarPublisher {
    /// Creates a new obstacle radar publisher with fixed sensor geometry and range bounds.
    #[must_use]
    pub const fn new(sensor_id: u16, fov_cdeg: u16, min_range_mm: u16, max_range_mm: u16) -> Self {
        Self {
            sensor_id,
            fov_cdeg,
            min_range_mm,
            max_range_mm,
            next_seq: 1,
            stats: RoboticsPubStats::new(),
        }
    }

    /// Next sequence number to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher statistics.
    #[must_use]
    pub const fn stats(&self) -> RoboticsPubStats {
        self.stats
    }

    /// Publishes `sectors_mm` (`1..=32`) only when at least one subscriber is attached.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        capture_ts_us: u64,
        host_time_ns: u64,
        sectors_mm: &[u16],
    ) -> Result<bool, PublishError> {
        self.publish_inner(
            topics,
            link,
            target,
            capture_ts_us,
            host_time_ns,
            sectors_mm,
            true,
        )
    }

    /// Publishes `sectors_mm` directly into `link`'s send buffer when `topic` is open and
    /// `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        capture_ts_us: u64,
        host_time_ns: u64,
        sectors_mm: &[u16],
    ) -> Result<bool, PublishError> {
        self.publish_inner(
            topics,
            link,
            target,
            capture_ts_us,
            host_time_ns,
            sectors_mm,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        capture_ts_us: u64,
        host_time_ns: u64,
        sectors_mm: &[u16],
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.stats.no_sub_skips = self.stats.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if sectors_mm.is_empty() || sectors_mm.len() > RADAR_MAX_SECTORS {
            return Err(PublishError::Link(orion_device_core::SendError::TooLarge));
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }
        let seq = self.next_seq;
        let Ok(frame) = ObstacleRadarFrame::from_sectors(
            seq,
            capture_ts_us,
            self.sensor_id,
            self.fov_cdeg,
            self.min_range_mm,
            self.max_range_mm,
            sectors_mm,
        ) else {
            return Err(PublishError::Link(orion_device_core::SendError::TooLarge));
        };
        let total = radar_frame_len(sectors_mm.len());
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            total,
            |dst| frame.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Fail-closed `"OR"` v1 [`ObstacleRadarFrame`] subscriber decoder.
#[derive(Clone, Copy, Debug, Default)]
pub struct ObstacleRadarSubscriber {
    stats: RoboticsSubStats,
}

impl ObstacleRadarSubscriber {
    /// Creates a zeroed subscriber.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stats: RoboticsSubStats::new(),
        }
    }

    /// Cumulative statistics.
    #[must_use]
    pub const fn stats(&self) -> RoboticsSubStats {
        self.stats
    }

    /// Decodes and validates one [`ObstacleRadarFrame`] fail-closed.
    ///
    /// # Errors
    ///
    /// [`RoboticsError`].
    pub fn decode(&mut self, payload: &[u8]) -> Result<ObstacleRadarFrame, RoboticsError> {
        match ObstacleRadarFrame::decode(payload) {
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

/// Fault bitmask constants for [`SafetyStopWatchdog::fault_mask`].
pub mod safety_fault {
    /// Field pose stream exceeded `pose_timeout_us`.
    pub const POSE_TIMEOUT: u8 = 0x01;
    /// Obstacle radar stream exceeded `radar_timeout_us`.
    pub const RADAR_TIMEOUT: u8 = 0x02;
    /// Latest field pose lacked `POSE_FLAG_VALID`.
    pub const POSE_INVALID: u8 = 0x04;
    /// Nearest valid obstacle sector breached `<= stop_dist_mm` (or remains `<= release_dist_mm`).
    pub const OBSTACLE_BREACH: u8 = 0x08;
}

/// Primary cause of a latched E-stop in [`SafetyStopWatchdog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SafetyReason {
    /// Startup state before both streams have proven alive and clear.
    WaitingForSensors,
    /// Field pose stream exceeded `pose_timeout_us`.
    PoseTimeout,
    /// Obstacle radar stream exceeded `radar_timeout_us`.
    RadarTimeout,
    /// Received field pose lacked `POSE_FLAG_VALID`.
    PoseInvalid,
    /// Obstacle radar reported a valid sector `<= stop_dist_mm`.
    ObstacleBreach,
}

/// Fail-safe output state of [`SafetyStopWatchdog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SafetyState {
    /// Startup fail-safe stop before initial clear streak completes.
    Armed,
    /// Both pose and obstacle streams are fresh, valid, and clear.
    Clear,
    /// E-stop latched until both streams are fresh/valid and hysteresis clear streak completes.
    Stopped(SafetyReason),
}

/// Thresholds and hysteresis configuration for [`SafetyStopWatchdog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SafetyConfig {
    /// Maximum allowed silence from `FieldPoseFrame` before latching E-stop, in microseconds.
    pub pose_timeout_us: u32,
    /// Maximum allowed silence from `ObstacleRadarFrame` before latching E-stop, in microseconds.
    pub radar_timeout_us: u32,
    /// Latch E-stop immediately if any valid obstacle sector `<= stop_dist_mm`.
    pub stop_dist_mm: u16,
    /// Hysteresis release distance (`> stop_dist_mm`): every valid sector must exceed this
    /// distance for `release_clear_frames` consecutive frames to unlatch E-stop.
    pub release_dist_mm: u16,
    /// Consecutive clear radar frames required to transition `Armed`/`Stopped` -> `Clear`.
    pub release_clear_frames: u8,
    /// Require `POSE_FLAG_VALID` on incoming pose frames.
    pub require_pose_valid: bool,
}

impl SafetyConfig {
    /// Defaults: `pose_timeout_us = 50_000`, `radar_timeout_us = 60_000`, `stop_dist_mm = 450`,
    /// `release_dist_mm = 650`, `release_clear_frames = 5`, `require_pose_valid = true`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            pose_timeout_us: 50_000,
            radar_timeout_us: 60_000,
            stop_dist_mm: 450,
            release_dist_mm: 650,
            release_clear_frames: 5,
            require_pose_valid: true,
        }
    }
}

impl Default for SafetyConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters maintained by [`SafetyStopWatchdog`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SafetyWatchdogStats {
    /// Total pose frames observed.
    pub pose_frames: u32,
    /// Total radar frames observed.
    pub radar_frames: u32,
    /// Total transitions into `SafetyState::Stopped`.
    pub estop_latches: u32,
    /// Total obstacle breach triggers.
    pub obstacle_trips: u32,
    /// Total pose timeout triggers.
    pub pose_timeouts: u32,
    /// Total radar timeout triggers.
    pub radar_timeouts: u32,
    /// Total hysteresis recoveries from `Stopped` back to `Clear`.
    pub recoveries: u32,
}

impl SafetyWatchdogStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            pose_frames: 0,
            radar_frames: 0,
            estop_latches: 0,
            obstacle_trips: 0,
            pose_timeouts: 0,
            radar_timeouts: 0,
            recoveries: 0,
        }
    }
}

/// Fail-safe `#![no_std]` E-stop watchdog supervising [`FieldPoseFrame`] and [`ObstacleRadarFrame`].
#[derive(Debug)]
pub struct SafetyStopWatchdog {
    cfg: SafetyConfig,
    state: SafetyState,
    fault_mask: u8,
    has_pose: bool,
    pose_valid: bool,
    last_pose_rx_us: u64,
    has_radar: bool,
    last_radar_rx_us: u64,
    last_nearest_mm: Option<u16>,
    clear_streak: u8,
    stats: SafetyWatchdogStats,
}

impl SafetyStopWatchdog {
    /// Creates a fail-safe watchdog starting in [`SafetyState::Armed`] with [`SafetyConfig::new`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(SafetyConfig::new())
    }

    /// Creates a fail-safe watchdog starting in [`SafetyState::Armed`] with explicit config.
    #[must_use]
    pub const fn with_config(cfg: SafetyConfig) -> Self {
        Self {
            cfg,
            state: SafetyState::Armed,
            fault_mask: 0,
            has_pose: false,
            pose_valid: false,
            last_pose_rx_us: 0,
            has_radar: false,
            last_radar_rx_us: 0,
            last_nearest_mm: None,
            clear_streak: 0,
            stats: SafetyWatchdogStats::new(),
        }
    }

    /// Fail-safe stop output: `true` in both [`SafetyState::Armed`] and [`SafetyState::Stopped`];
    /// `false` only in [`SafetyState::Clear`].
    #[must_use]
    pub const fn is_stopped(&self) -> bool {
        !matches!(self.state, SafetyState::Clear)
    }

    /// Current watchdog state.
    #[must_use]
    pub const fn state(&self) -> SafetyState {
        self.state
    }

    /// Active fault bitmask ([`safety_fault`]).
    #[must_use]
    pub const fn fault_mask(&self) -> u8 {
        self.fault_mask
    }

    /// Current consecutive clear radar frame count toward hysteresis release.
    #[must_use]
    pub const fn clear_streak(&self) -> u8 {
        self.clear_streak
    }

    /// Closest valid obstacle distance from the most recent radar frame, if any.
    #[must_use]
    pub const fn last_nearest_mm(&self) -> Option<u16> {
        self.last_nearest_mm
    }

    /// Cumulative watchdog statistics.
    #[must_use]
    pub const fn stats(&self) -> SafetyWatchdogStats {
        self.stats
    }

    /// Records arrival of a validated [`FieldPoseFrame`] at local monotonic time `now_us`.
    pub fn observe_pose(&mut self, now_us: u64, frame: &FieldPoseFrame) -> SafetyState {
        self.stats.pose_frames = self.stats.pose_frames.wrapping_add(1);
        self.has_pose = true;
        self.last_pose_rx_us = now_us;
        self.pose_valid = !self.cfg.require_pose_valid || frame.is_valid();
        self.fault_mask &= !safety_fault::POSE_TIMEOUT;
        if !self.pose_valid {
            self.fault_mask |= safety_fault::POSE_INVALID;
            self.clear_streak = 0;
            self.latch(SafetyReason::PoseInvalid);
        } else {
            self.fault_mask &= !safety_fault::POSE_INVALID;
        }
        self.state
    }

    /// Records arrival of a validated [`ObstacleRadarFrame`] at local monotonic time `now_us`.
    pub fn observe_radar(&mut self, now_us: u64, frame: &ObstacleRadarFrame) -> SafetyState {
        self.stats.radar_frames = self.stats.radar_frames.wrapping_add(1);
        self.has_radar = true;
        self.last_radar_rx_us = now_us;
        self.fault_mask &= !safety_fault::RADAR_TIMEOUT;

        let nearest = frame.nearest_valid_mm().map(|(_, d)| d);
        self.last_nearest_mm = nearest;

        if let Some(d) = nearest
            && d <= self.cfg.stop_dist_mm
        {
            self.fault_mask |= safety_fault::OBSTACLE_BREACH;
            self.clear_streak = 0;
            self.stats.obstacle_trips = self.stats.obstacle_trips.wrapping_add(1);
            self.latch(SafetyReason::ObstacleBreach);
            return self.state;
        }

        // Check pose freshness at `now_us` before advancing hysteresis clear streak.
        let pose_fresh = self.pose_fresh_at(now_us);
        if !pose_fresh {
            self.clear_streak = 0;
            if self.has_pose {
                self.fault_mask |= safety_fault::POSE_TIMEOUT;
                if matches!(self.state, SafetyState::Clear) {
                    self.stats.pose_timeouts = self.stats.pose_timeouts.wrapping_add(1);
                }
                self.latch(SafetyReason::PoseTimeout);
            }
            return self.state;
        }

        let release_threshold = if self.cfg.release_dist_mm > self.cfg.stop_dist_mm {
            self.cfg.release_dist_mm
        } else {
            self.cfg.stop_dist_mm
        };
        let is_clear_beyond_hysteresis = nearest.is_none_or(|d| d > release_threshold);

        if is_clear_beyond_hysteresis {
            self.fault_mask &= !safety_fault::OBSTACLE_BREACH;
            if !matches!(self.state, SafetyState::Clear) {
                let req = self.cfg.release_clear_frames.max(1);
                self.clear_streak = self.clear_streak.saturating_add(1);
                if self.clear_streak >= req && self.fault_mask == 0 {
                    let was_stopped = matches!(self.state, SafetyState::Stopped(_));
                    self.state = SafetyState::Clear;
                    if was_stopped {
                        self.stats.recoveries = self.stats.recoveries.wrapping_add(1);
                    }
                }
            }
        } else {
            // Inside hysteresis deadband (`stop_dist_mm < d <= release_dist_mm`): never unlatch.
            if !matches!(self.state, SafetyState::Clear) {
                self.clear_streak = 0;
            }
        }
        self.state
    }

    /// Evaluates pose and radar stream timeouts at monotonic `now_us`, latching E-stop immediately
    /// if either stream goes silent beyond its configured timeout.
    pub fn poll(&mut self, now_us: u64) -> SafetyState {
        let mut tripped: Option<SafetyReason> = None;
        if self.has_pose && !self.pose_fresh_at(now_us) {
            if (self.fault_mask & safety_fault::POSE_TIMEOUT) == 0 {
                self.stats.pose_timeouts = self.stats.pose_timeouts.wrapping_add(1);
            }
            self.fault_mask |= safety_fault::POSE_TIMEOUT;
            self.clear_streak = 0;
            tripped = Some(SafetyReason::PoseTimeout);
        }
        if self.has_radar && !self.radar_fresh_at(now_us) {
            if (self.fault_mask & safety_fault::RADAR_TIMEOUT) == 0 {
                self.stats.radar_timeouts = self.stats.radar_timeouts.wrapping_add(1);
            }
            self.fault_mask |= safety_fault::RADAR_TIMEOUT;
            self.clear_streak = 0;
            tripped = Some(SafetyReason::RadarTimeout);
        }
        if let Some(reason) = tripped {
            self.latch(reason);
        }
        self.state
    }

    fn pose_fresh_at(&self, now_us: u64) -> bool {
        self.has_pose
            && self.pose_valid
            && now_us.saturating_sub(self.last_pose_rx_us) <= u64::from(self.cfg.pose_timeout_us)
    }

    fn radar_fresh_at(&self, now_us: u64) -> bool {
        self.has_radar
            && now_us.saturating_sub(self.last_radar_rx_us) <= u64::from(self.cfg.radar_timeout_us)
    }

    fn latch(&mut self, reason: SafetyReason) {
        if !matches!(self.state, SafetyState::Stopped(_)) {
            self.stats.estop_latches = self.stats.estop_latches.wrapping_add(1);
        }
        self.state = SafetyState::Stopped(reason);
    }
}

impl Default for SafetyStopWatchdog {
    fn default() -> Self {
        Self::new()
    }
}
