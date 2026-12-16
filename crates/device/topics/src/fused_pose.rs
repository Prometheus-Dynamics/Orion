//! Zero-alloc `#![no_std]` multi-MCU fused 3D pose publisher ([`FusedPosePublisher`]) and
//! outlier-rejecting consensus aggregator ([`FleetPoseAggregator`]) over `"FP"` v1
//! [`FusedPoseObservationFrame`].
//!
//! - [`FusedPosePublisher`]: streams 56-byte `"FP"` v1 pose observations directly into a [`Link`]
//!   send buffer with zero scratch buffer and zero `busy_drops`.
//! - [`FleetPoseAggregator`]: tracks latest observations keyed by `(peer_id, camera_id)`, excludes
//!   faulted peers (integrating directly with [`McuFaultFrame`] / [`FleetHealthAggregator`]),
//!   stale timestamps, high-ambiguity single-tag flips, and translational outliers via
//!   coordinate-wise median gating, then computes a deterministic pure-integer quality-weighted
//!   consensus pose with antipodal-aligned Q15 quaternion averaging and integer renormalization.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
use orion_wire::fault::{
    FaultError, FaultSeverity, FleetHealthAggregator, McuFaultFrame, fault_triggers_failover,
};
pub use orion_wire::fused_pose::{
    FLAG_CLOCK_LOCKED, FLAG_COPLANAR_CONSENSUS, FLAG_EXTRINSICS_APPLIED, FLAG_LOW_AMBIGUITY,
    FLAG_MULTI_TAG, FUSED_POSE_LEN, FUSED_POSE_Q15_ONE, FusedPoseError, FusedPoseObservationFrame,
    div_round_i64_u32, isqrt_u64, validate_pose_observation,
};

use crate::{PublishError, TopicState, Topics};

/// Cumulative counters kept by [`FusedPosePublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FusedPosePubStats {
    /// Valid `"FP"` v1 frames staged onto a [`Link`].
    pub frames_sent: u32,
    /// Transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Transmits skipped because `publish_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
}

/// Zero-alloc `#![no_std]` `"FP"` v1 3D pose observation publisher.
#[derive(Clone, Copy, Debug)]
pub struct FusedPosePublisher {
    peer_id: u32,
    camera_id: u8,
    next_seq: u32,
    stats: FusedPosePubStats,
}

impl FusedPosePublisher {
    /// Creates a publisher for `(peer_id, camera_id)`.
    #[must_use]
    pub const fn new(peer_id: u32, camera_id: u8) -> Self {
        Self {
            peer_id,
            camera_id,
            next_seq: 1,
            stats: FusedPosePubStats {
                frames_sent: 0,
                busy_skips: 0,
                no_sub_skips: 0,
            },
        }
    }

    /// Originating MCU `peer_id`.
    #[must_use]
    pub const fn peer_id(&self) -> u32 {
        self.peer_id
    }

    /// Next monotonic `frame_seq` to assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Cumulative publisher counters.
    #[must_use]
    pub const fn stats(&self) -> FusedPosePubStats {
        self.stats
    }

    /// Allocates and returns the next non-zero monotonic `frame_seq`.
    pub fn alloc_seq(&mut self) -> u32 {
        let seq = self.next_seq;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        seq
    }

    /// Encodes and stages one validated `"FP"` v1 frame directly into `link` when open,
    /// subscribed, and free. Returns `Ok(true)` if staged, `Ok(false)` if skipped cleanly.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        obs: FusedPoseObservationFrame,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, obs, host_time_ns, true)
    }

    /// Encodes and stages one validated `"FP"` v1 frame directly into `link` when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        obs: FusedPoseObservationFrame,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.publish_inner(topics, link, target, obs, host_time_ns, false)
    }

    fn publish_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        mut obs: FusedPoseObservationFrame,
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if obs.peer_id == 0 {
            obs.peer_id = self.peer_id;
        }
        if obs.camera_id == 0 && self.camera_id != 0 {
            obs.camera_id = self.camera_id;
        }
        if obs.frame_seq == 0 {
            obs.frame_seq = self.alloc_seq();
        }
        if validate_pose_observation(&obs).is_err() {
            return Ok(false);
        }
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
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            FUSED_POSE_LEN,
            |dst| {
                obs.encode(dst)
                    .ok()
                    .filter(|&n| n == FUSED_POSE_LEN)
                    .map(|_| ())
            },
        )?;
        self.stats.frames_sent = self.stats.frames_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Configuration thresholds for [`FleetPoseAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetPoseConfig {
    /// Maximum timestamp skew (`|capture_ts_us - ref_ts_us|`) for an observation to be fresh.
    pub sync_window_us: u64,
    /// Maximum permitted pose ambiguity ratio in milli-units (`0..=1000`).
    pub max_ambiguity_milli: u16,
    /// Maximum Euclidean distance from the consensus anchor in micrometers (`250_000` = `250 mm`).
    pub max_outlier_um: u32,
    /// Minimum number of accepted inlier observations required to emit a [`ConsensusPose`].
    pub min_inliers: usize,
}

impl FleetPoseConfig {
    /// Conservative multi-camera defaults: `50 ms` sync window, `0.20` max ambiguity, `250 mm`
    /// translational outlier gate, minimum `1` inlier.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            sync_window_us: 50_000,
            max_ambiguity_milli: 200,
            max_outlier_um: 250_000,
            min_inliers: 1,
        }
    }
}

impl Default for FleetPoseConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Deterministic pure-integer quality-weighted consensus pose produced by [`FleetPoseAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsensusPose {
    /// Newest accepted inlier capture timestamp in microseconds.
    pub capture_ts_us: u64,
    /// Quality-weighted chassis/world-frame X position in micrometers.
    pub x_um: i32,
    /// Quality-weighted chassis/world-frame Y position in micrometers.
    pub y_um: i32,
    /// Quality-weighted chassis/world-frame Z position in micrometers.
    pub z_um: i32,
    /// Antipodal-aligned, integer-normalized Q15 unit quaternion X.
    pub qx_q15: i16,
    /// Antipodal-aligned, integer-normalized Q15 unit quaternion Y.
    pub qy_q15: i16,
    /// Antipodal-aligned, integer-normalized Q15 unit quaternion Z.
    pub qz_q15: i16,
    /// Antipodal-aligned, integer-normalized Q15 unit quaternion W.
    pub qw_q15: i16,
    /// Sum of `quality_weight` across all accepted inliers.
    pub total_weight: u32,
    /// Number of peer/camera observations fused into this consensus pose.
    pub inlier_peers: u8,
    /// Candidates rejected as translational outliers during this fusion pass.
    pub rejected_outliers: u8,
    /// Candidates rejected as stale / outside `sync_window_us` during this fusion pass.
    pub rejected_stale: u8,
    /// Candidates excluded because their peer is currently faulted during this fusion pass.
    pub rejected_faulted: u8,
    /// Candidates rejected due to `ambiguity_ratio_milli > max_ambiguity_milli`.
    pub rejected_ambiguous: u8,
}

/// Cumulative counters maintained by [`FleetPoseAggregator`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetPoseStats {
    /// Valid `"FP"` v1 observations ingested into the slot table.
    pub obs_ingested: u32,
    /// Malformed or physically invalid `"FP"` frames rejected fail-closed.
    pub obs_malformed: u32,
    /// Total consensus poses emitted.
    pub fusions_ok: u32,
    /// Cumulative observations excluded as faulted peers across all fusion passes.
    pub rejected_faulted: u32,
    /// Cumulative observations excluded as stale across all fusion passes.
    pub rejected_stale: u32,
    /// Cumulative observations excluded for high ambiguity across all fusion passes.
    pub rejected_ambiguous: u32,
    /// Cumulative observations excluded as translational outliers across all fusion passes.
    pub rejected_outliers: u32,
}

impl FleetPoseStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            obs_ingested: 0,
            obs_malformed: 0,
            fusions_ok: 0,
            rejected_faulted: 0,
            rejected_stale: 0,
            rejected_ambiguous: 0,
            rejected_outliers: 0,
        }
    }
}

/// Zero-alloc `#![no_std]` multi-MCU 3D pose consensus aggregator with fault, staleness,
/// ambiguity, and median translational outlier rejection.
#[derive(Clone, Debug)]
pub struct FleetPoseAggregator<const MAX_PEERS: usize> {
    cfg: FleetPoseConfig,
    slots: [Option<FusedPoseObservationFrame>; MAX_PEERS],
    faulted_peers: [u32; MAX_PEERS],
    latest_ts_us: u64,
    stats: FleetPoseStats,
}

impl<const MAX_PEERS: usize> FleetPoseAggregator<MAX_PEERS> {
    /// Creates an aggregator with default [`FleetPoseConfig`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(FleetPoseConfig::new())
    }

    /// Creates an aggregator with custom [`FleetPoseConfig`].
    #[must_use]
    pub const fn with_config(cfg: FleetPoseConfig) -> Self {
        Self {
            cfg,
            slots: [None; MAX_PEERS],
            faulted_peers: [0_u32; MAX_PEERS],
            latest_ts_us: 0,
            stats: FleetPoseStats::new(),
        }
    }

    /// Active configuration.
    #[must_use]
    pub const fn config(&self) -> FleetPoseConfig {
        self.cfg
    }

    /// Cumulative aggregator statistics.
    #[must_use]
    pub const fn stats(&self) -> FleetPoseStats {
        self.stats
    }

    /// Most recent fresh observation timestamp observed.
    #[must_use]
    pub const fn latest_ts_us(&self) -> u64 {
        self.latest_ts_us
    }

    /// Marks or clears `peer_id` as faulted (immediately excluded from consensus fusion).
    pub fn set_peer_faulted(&mut self, peer_id: u32, faulted: bool) {
        if peer_id == 0 {
            return;
        }
        if faulted {
            let mut free = None;
            for (i, &nid) in self.faulted_peers.iter().enumerate() {
                if nid == peer_id {
                    return;
                }
                if nid == 0 && free.is_none() {
                    free = Some(i);
                }
            }
            if let Some(i) = free {
                self.faulted_peers[i] = peer_id;
            }
        } else {
            for slot in &mut self.faulted_peers {
                if *slot == peer_id {
                    *slot = 0;
                }
            }
        }
    }

    /// Returns `true` if `peer_id` is currently flagged as faulted.
    #[must_use]
    pub fn is_peer_faulted(&self, peer_id: u32) -> bool {
        peer_id != 0 && self.faulted_peers.contains(&peer_id)
    }

    /// Applies an [`McuFaultFrame`] directly: excludes `fault.node_id` on failover-triggering
    /// `Critical` faults and restores it on [`FaultSeverity::Cleared`].
    pub fn observe_fault(&mut self, fault: &McuFaultFrame) {
        if fault.severity == FaultSeverity::Cleared {
            self.set_peer_faulted(fault.node_id, false);
        } else if fault_triggers_failover(fault.fault_code, fault.severity) {
            self.set_peer_faulted(fault.node_id, true);
        }
    }

    /// Decodes a raw `"FE"` v1 [`McuFaultFrame`] fail-closed and updates peer fault flags.
    ///
    /// # Errors
    ///
    /// [`FaultError`].
    pub fn observe_fault_bytes(&mut self, payload: &[u8]) -> Result<McuFaultFrame, FaultError> {
        let f = McuFaultFrame::decode(payload)?;
        self.observe_fault(&f);
        Ok(f)
    }

    /// Synchronizes peer fault flags from an active [`FleetHealthAggregator`].
    pub fn sync_health<const N: usize>(&mut self, health: &FleetHealthAggregator<N>) {
        self.faulted_peers.fill(0);
        for i in 0..MAX_PEERS {
            if let Some(obs) = self.slots[i]
                && health.is_peer_faulted(obs.peer_id)
            {
                self.set_peer_faulted(obs.peer_id, true);
            }
        }
    }

    /// Decodes and validates a raw 56-byte `"FP"` v1 payload fail-closed, storing the latest
    /// observation keyed by `(peer_id, camera_id)`.
    ///
    /// # Errors
    ///
    /// [`FusedPoseError`].
    pub fn ingest(&mut self, payload: &[u8]) -> Result<FusedPoseObservationFrame, FusedPoseError> {
        let obs = match FusedPoseObservationFrame::decode(payload) {
            Ok(o) => o,
            Err(err) => {
                self.stats.obs_malformed = self.stats.obs_malformed.wrapping_add(1);
                return Err(err);
            }
        };
        self.observe(obs);
        Ok(obs)
    }

    /// Inserts or updates a validated [`FusedPoseObservationFrame`] keyed by `(peer_id, camera_id)`.
    pub fn observe(&mut self, obs: FusedPoseObservationFrame) {
        let mut free_idx = None;
        let mut oldest_idx = 0_usize;
        let mut oldest_ts = u64::MAX;

        for (i, slot) in self.slots.iter_mut().enumerate() {
            match slot {
                Some(existing)
                    if existing.peer_id == obs.peer_id && existing.camera_id == obs.camera_id =>
                {
                    if obs.frame_seq >= existing.frame_seq {
                        *existing = obs;
                    }
                    self.record_fresh_ts(&obs);
                    self.stats.obs_ingested = self.stats.obs_ingested.wrapping_add(1);
                    return;
                }
                Some(existing) => {
                    if existing.capture_ts_us < oldest_ts {
                        oldest_ts = existing.capture_ts_us;
                        oldest_idx = i;
                    }
                }
                None if free_idx.is_none() => free_idx = Some(i),
                None => {}
            }
        }

        let target = free_idx.unwrap_or(oldest_idx);
        self.slots[target] = Some(obs);
        self.record_fresh_ts(&obs);
        self.stats.obs_ingested = self.stats.obs_ingested.wrapping_add(1);
    }

    /// Computes a deterministic pure-integer quality-weighted [`ConsensusPose`] over all currently
    /// held observations after fault, staleness, ambiguity, and translational outlier filtering.
    ///
    /// Pass `ref_ts_us = None` to anchor the staleness window to `self.latest_ts_us()`, or
    /// `Some(now_us)` to anchor to an explicit fleet clock timestamp.
    pub fn fuse(&mut self, ref_ts_us: Option<u64>) -> Option<ConsensusPose> {
        let ref_ts = ref_ts_us.unwrap_or(self.latest_ts_us);
        let mut cands = [None; MAX_PEERS];
        let mut cand_count = 0_usize;
        let mut rej_faulted = 0_u8;
        let mut rej_stale = 0_u8;
        let mut rej_ambiguous = 0_u8;

        for obs in self.slots.iter().flatten().copied() {
            if self.is_peer_faulted(obs.peer_id) {
                rej_faulted = rej_faulted.saturating_add(1);
                continue;
            }
            if obs.capture_ts_us.abs_diff(ref_ts) > self.cfg.sync_window_us {
                rej_stale = rej_stale.saturating_add(1);
                continue;
            }
            if obs.ambiguity_ratio_milli > self.cfg.max_ambiguity_milli {
                rej_ambiguous = rej_ambiguous.saturating_add(1);
                continue;
            }
            cands[cand_count] = Some(obs);
            cand_count += 1;
        }

        self.stats.rejected_faulted = self
            .stats
            .rejected_faulted
            .wrapping_add(u32::from(rej_faulted));
        self.stats.rejected_stale = self.stats.rejected_stale.wrapping_add(u32::from(rej_stale));
        self.stats.rejected_ambiguous = self
            .stats
            .rejected_ambiguous
            .wrapping_add(u32::from(rej_ambiguous));

        if cand_count < self.cfg.min_inliers {
            return None;
        }

        // Compute consensus anchor: coordinate-wise median for >= 3 candidates (immune to a single
        // high-weight outlier!), or highest-weight candidate for 1..=2 candidates.
        let (anchor_x, anchor_y, anchor_z) = compute_anchor(&cands, cand_count);
        let max_sq = u64::from(self.cfg.max_outlier_um) * u64::from(self.cfg.max_outlier_um);

        let mut inliers = [None; MAX_PEERS];
        let mut inlier_count = 0_usize;
        let mut rej_outliers = 0_u8;
        let mut best_inlier_idx = 0_usize;
        let mut best_weight = 0_u16;

        for obs in cands[..cand_count].iter().flatten().copied() {
            let dx = (i64::from(obs.x_um) - i64::from(anchor_x)).unsigned_abs();
            let dy = (i64::from(obs.y_um) - i64::from(anchor_y)).unsigned_abs();
            let dz = (i64::from(obs.z_um) - i64::from(anchor_z)).unsigned_abs();
            let dist_sq = dx
                .saturating_mul(dx)
                .saturating_add(dy.saturating_mul(dy))
                .saturating_add(dz.saturating_mul(dz));
            if dist_sq > max_sq {
                rej_outliers = rej_outliers.saturating_add(1);
                continue;
            }
            if obs.quality_weight > best_weight {
                best_weight = obs.quality_weight;
                best_inlier_idx = inlier_count;
            }
            inliers[inlier_count] = Some(obs);
            inlier_count += 1;
        }

        self.stats.rejected_outliers = self
            .stats
            .rejected_outliers
            .wrapping_add(u32::from(rej_outliers));

        if inlier_count < self.cfg.min_inliers {
            return None;
        }

        let ref_q = inliers[best_inlier_idx].expect("best inlier present");
        let (rx, ry, rz, rw) = (
            i64::from(ref_q.qx_q15),
            i64::from(ref_q.qy_q15),
            i64::from(ref_q.qz_q15),
            i64::from(ref_q.qw_q15),
        );

        let mut w_sum = 0_u32;
        let mut sx = 0_i64;
        let mut sy = 0_i64;
        let mut sz = 0_i64;
        let mut sqx = 0_i64;
        let mut sqy = 0_i64;
        let mut sqz = 0_i64;
        let mut sqw = 0_i64;
        let mut max_ts = 0_u64;

        for obs in inliers[..inlier_count].iter().flatten().copied() {
            let w = u32::from(obs.quality_weight);
            let w64 = i64::from(w);
            w_sum = w_sum.saturating_add(w);
            sx += i64::from(obs.x_um) * w64;
            sy += i64::from(obs.y_um) * w64;
            sz += i64::from(obs.z_um) * w64;
            if obs.capture_ts_us > max_ts {
                max_ts = obs.capture_ts_us;
            }

            // Antipodal sign alignment so q and -q add constructively.
            let (mut qx, mut qy, mut qz, mut qw) = (
                i64::from(obs.qx_q15),
                i64::from(obs.qy_q15),
                i64::from(obs.qz_q15),
                i64::from(obs.qw_q15),
            );
            if qx * rx + qy * ry + qz * rz + qw * rw < 0 {
                qx = -qx;
                qy = -qy;
                qz = -qz;
                qw = -qw;
            }
            sqx += qx * w64;
            sqy += qy * w64;
            sqz += qz * w64;
            sqw += qw * w64;
        }

        if w_sum == 0 {
            return None;
        }

        let x_um = div_round_i64_u32(sx, w_sum);
        let y_um = div_round_i64_u32(sy, w_sum);
        let z_um = div_round_i64_u32(sz, w_sum);

        let ax = div_round_i64_u32(sqx, w_sum);
        let ay = div_round_i64_u32(sqy, w_sum);
        let az = div_round_i64_u32(sqz, w_sum);
        let aw = div_round_i64_u32(sqw, w_sum);
        let norm_sq = i64::from(ax) * i64::from(ax)
            + i64::from(ay) * i64::from(ay)
            + i64::from(az) * i64::from(az)
            + i64::from(aw) * i64::from(aw);
        let norm = isqrt_u64(norm_sq as u64);
        let (qx_q15, qy_q15, qz_q15, qw_q15) = if norm == 0 {
            (ref_q.qx_q15, ref_q.qy_q15, ref_q.qz_q15, ref_q.qw_q15)
        } else {
            let one = i64::from(FUSED_POSE_Q15_ONE);
            (
                div_round_i64_u32(i64::from(ax) * one, norm).clamp(-32_767, 32_767) as i16,
                div_round_i64_u32(i64::from(ay) * one, norm).clamp(-32_767, 32_767) as i16,
                div_round_i64_u32(i64::from(az) * one, norm).clamp(-32_767, 32_767) as i16,
                div_round_i64_u32(i64::from(aw) * one, norm).clamp(-32_767, 32_767) as i16,
            )
        };

        self.stats.fusions_ok = self.stats.fusions_ok.wrapping_add(1);
        Some(ConsensusPose {
            capture_ts_us: max_ts,
            x_um,
            y_um,
            z_um,
            qx_q15,
            qy_q15,
            qz_q15,
            qw_q15,
            total_weight: w_sum,
            inlier_peers: inlier_count as u8,
            rejected_outliers: rej_outliers,
            rejected_stale: rej_stale,
            rejected_faulted: rej_faulted,
            rejected_ambiguous: rej_ambiguous,
        })
    }

    fn record_fresh_ts(&mut self, obs: &FusedPoseObservationFrame) {
        if !self.is_peer_faulted(obs.peer_id)
            && obs.ambiguity_ratio_milli <= self.cfg.max_ambiguity_milli
            && obs.capture_ts_us > self.latest_ts_us
        {
            self.latest_ts_us = obs.capture_ts_us;
        }
    }
}

impl<const MAX_PEERS: usize> Default for FleetPoseAggregator<MAX_PEERS> {
    fn default() -> Self {
        Self::new()
    }
}

fn compute_anchor<const MAX_PEERS: usize>(
    cands: &[Option<FusedPoseObservationFrame>; MAX_PEERS],
    count: usize,
) -> (i32, i32, i32) {
    if count >= 3 {
        let mut xs = [0_i32; MAX_PEERS];
        let mut ys = [0_i32; MAX_PEERS];
        let mut zs = [0_i32; MAX_PEERS];
        for (i, obs) in cands[..count].iter().flatten().enumerate() {
            xs[i] = obs.x_um;
            ys[i] = obs.y_um;
            zs[i] = obs.z_um;
        }
        insertion_sort_i32(&mut xs[..count]);
        insertion_sort_i32(&mut ys[..count]);
        insertion_sort_i32(&mut zs[..count]);
        let mid = count >> 1;
        (xs[mid], ys[mid], zs[mid])
    } else {
        let mut best: Option<FusedPoseObservationFrame> = None;
        for obs in cands[..count].iter().flatten().copied() {
            let better = match best {
                None => true,
                Some(b) => {
                    obs.quality_weight > b.quality_weight
                        || (obs.quality_weight == b.quality_weight
                            && obs.ambiguity_ratio_milli < b.ambiguity_ratio_milli)
                }
            };
            if better {
                best = Some(obs);
            }
        }
        best.map_or((0, 0, 0), |b| (b.x_um, b.y_um, b.z_um))
    }
}

fn insertion_sort_i32(slice: &mut [i32]) {
    let mut i = 1_usize;
    while i < slice.len() {
        let key = slice[i];
        let mut j = i;
        while j > 0 && slice[j - 1] > key {
            slice[j] = slice[j - 1];
            j -= 1;
        }
        slice[j] = key;
        i += 1;
    }
}
