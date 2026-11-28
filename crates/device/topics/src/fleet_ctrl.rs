//! Zero-alloc `#![no_std]` fleet clock sync (`TimeSyncMaster` / `TimeSyncClient`) and fleet
//! camera/pipeline control (`FleetControlMaster` / `FleetControlAgent`).
//!
//! - [`TimeSyncMaster`] / [`TimeSyncClient`]: 4-timestamp `"TS"` v1 NTP-style ping/pong exchange
//!   driving the pure-integer [`ClockSyncFilter`] across Ethernet, USB-NCM, Wi-Fi, and USB-UART
//!   with zero floats and zero integer division.
//! - [`FleetControlMaster`] / [`FleetControlAgent`]: CRC-32C protected, idempotent `"CC"` v1
//!   command fanout and `"CA"` v1 ACK readback for fleet-wide or per-MCU camera/pipeline updates.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::fleet_ctrl::{
    CameraPipelineConfig, ClockSyncFilter, ClockSyncFilterConfig, FCTRL_FLAG_FORCE_APPLY,
    FLEET_CTRL_ACK_LEN, FLEET_CTRL_CMD_LEN, FleetControlAck, FleetControlCmd, FleetControlStatus,
    FleetCtrlError, TIME_SYNC_LEN, TimeSyncBeacon, TimeSyncKind, TimeSyncSample,
};

use crate::{PublishError, TopicState, Topics};

const REPLY_QUEUE_CAP: usize = 8; // Power of two for shift/mask ring indexing.
const ACK_QUEUE_CAP: usize = 4; // Power of two for shift/mask ring indexing.

fn check_topic_ready<const N: usize, const TX: usize>(
    topics: &Topics<N>,
    link: &Link<TX>,
    topic: usize,
    require_subscriber: bool,
    busy_skips: &mut u32,
) -> Result<bool, PublishError> {
    match topics.state(topic) {
        None => return Err(PublishError::NoSuchTopic),
        Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
        Some(TopicState::Declaring(_)) => return Ok(false),
        Some(TopicState::Open { subscribers, .. }) => {
            if require_subscriber && subscribers == 0 {
                return Ok(false);
            }
        }
    }
    if !link.is_free() {
        *busy_skips = busy_skips.wrapping_add(1);
        return Ok(false);
    }
    Ok(true)
}

/// Cumulative counters kept by [`TimeSyncMaster`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeSyncMasterStats {
    /// Total valid `"TS"` v1 `Request` packets queued for reply.
    pub requests_ok: u32,
    /// Total `"TS"` v1 `Reply` packets staged onto a [`Link`].
    pub replies_sent: u32,
    /// Total malformed or CRC-failed packets rejected fail-closed.
    pub malformed: u32,
    /// Replies dropped because the 8-slot pending ring was full.
    pub queue_overflow: u32,
    /// Reply transmits deferred because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` fleet stratum-0 time responder answering `"TS"` v1 `Request` pings
/// with 4-timestamp `Reply` pongs from an 8-slot fixed ring.
#[derive(Clone, Debug)]
pub struct TimeSyncMaster {
    node_id: u32,
    stratum: u8,
    queue: [Option<TimeSyncBeacon>; REPLY_QUEUE_CAP],
    head: usize,
    len: usize,
    stats: TimeSyncMasterStats,
}

impl TimeSyncMaster {
    /// Creates a stratum-0 time master for `node_id`.
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self::with_stratum(node_id, 0)
    }

    /// Creates a time responder with explicit `stratum` (`0` = primary fleet master).
    #[must_use]
    pub const fn with_stratum(node_id: u32, stratum: u8) -> Self {
        Self {
            node_id,
            stratum,
            queue: [None; REPLY_QUEUE_CAP],
            head: 0,
            len: 0,
            stats: TimeSyncMasterStats {
                requests_ok: 0,
                replies_sent: 0,
                malformed: 0,
                queue_overflow: 0,
                busy_skips: 0,
            },
        }
    }

    /// Number of queued replies waiting to be transmitted.
    #[must_use]
    pub const fn pending_replies(&self) -> usize {
        self.len
    }

    /// Cumulative master statistics.
    #[must_use]
    pub const fn stats(&self) -> TimeSyncMasterStats {
        self.stats
    }

    /// Decodes a raw `"TS"` v1 packet received at fleet time `rx_fleet_us` and queues a `Reply`
    /// if it is a `Request` addressed to this master (or broadcast `dst_node_id == 0`).
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError`] if the packet is malformed or fails CRC-32C.
    pub fn handle_request_bytes(
        &mut self,
        payload: &[u8],
        rx_fleet_us: u64,
    ) -> Result<bool, FleetCtrlError> {
        let req = match TimeSyncBeacon::decode(payload) {
            Ok(b) => b,
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                return Err(err);
            }
        };
        if req.kind != TimeSyncKind::Request {
            return Ok(false);
        }
        if req.dst_node_id != 0 && req.dst_node_id != self.node_id {
            return Ok(false);
        }
        let reply =
            TimeSyncBeacon::reply_to(&req, self.node_id, self.stratum, rx_fleet_us, rx_fleet_us);
        if self.len >= REPLY_QUEUE_CAP {
            self.stats.queue_overflow = self.stats.queue_overflow.wrapping_add(1);
            return Ok(false);
        }
        let tail = (self.head + self.len) & (REPLY_QUEUE_CAP - 1);
        self.queue[tail] = Some(reply);
        self.len += 1;
        self.stats.requests_ok = self.stats.requests_ok.wrapping_add(1);
        Ok(true)
    }

    /// Transmits the oldest queued `"TS"` v1 `Reply`, stamping `t3_tx_us = tx_fleet_us` right
    /// before writing straight into `link`'s send buffer.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_reply<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        tx_fleet_us: u64,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        if self.len == 0 {
            return Ok(false);
        }
        if !check_topic_ready(topics, link, topic, false, &mut self.stats.busy_skips)? {
            return Ok(false);
        }
        let Some(mut reply) = self.queue[self.head] else {
            return Ok(false);
        };
        reply.t3_tx_us = if tx_fleet_us < reply.t2_rx_us {
            reply.t2_rx_us
        } else {
            tx_fleet_us
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            TIME_SYNC_LEN,
            |dst| reply.encode(dst).ok().map(|_| ()),
        )?;
        self.queue[self.head] = None;
        self.head = (self.head + 1) & (REPLY_QUEUE_CAP - 1);
        self.len -= 1;
        self.stats.replies_sent = self.stats.replies_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Pacing configuration for [`TimeSyncClient`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeSyncClientConfig {
    /// Ping interval (ms) before [`ClockSyncFilter::is_locked`] becomes `true`.
    pub fast_period_ms: u32,
    /// Ping interval (ms) once locked.
    pub steady_period_ms: u32,
    /// Retry timeout (ms) for an unanswered ping.
    pub retry_ms: u32,
    /// Underlying integer filter settings.
    pub filter: ClockSyncFilterConfig,
}

impl TimeSyncClientConfig {
    /// Defaults: `fast_period_ms = 25`, `steady_period_ms = 250`, `retry_ms = 60`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            fast_period_ms: 25,
            steady_period_ms: 250,
            retry_ms: 60,
            filter: ClockSyncFilterConfig::new(),
        }
    }
}

impl Default for TimeSyncClientConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Cumulative counters kept by [`TimeSyncClient`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeSyncClientStats {
    /// Total `"TS"` v1 `Request` pings staged onto a [`Link`].
    pub requests_sent: u32,
    /// Total valid matching `Reply` pongs accepted into [`ClockSyncFilter`].
    pub replies_ok: u32,
    /// Total malformed or CRC-failed packets rejected fail-closed.
    pub malformed: u32,
    /// Total valid replies rejected as outliers or stale sequences.
    pub outliers_rejected: u32,
    /// Pings deferred because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` fleet clock-sync follower driving 4-timestamp `"TS"` v1 ping/pong
/// rounds into [`ClockSyncFilter`].
#[derive(Clone, Copy, Debug)]
pub struct TimeSyncClient {
    node_id: u32,
    master_node_id: u32,
    config: TimeSyncClientConfig,
    filter: ClockSyncFilter,
    next_seq: u32,
    pending: Option<(u32, u32)>,
    last_tx_ms: Option<u32>,
    stats: TimeSyncClientStats,
}

impl TimeSyncClient {
    /// Creates a client for `node_id` targeting `master_node_id` (`0` = any stratum-0 master).
    #[must_use]
    pub const fn new(node_id: u32, master_node_id: u32) -> Self {
        Self::with_config(node_id, master_node_id, TimeSyncClientConfig::new())
    }

    /// Creates a client with explicit [`TimeSyncClientConfig`].
    #[must_use]
    pub const fn with_config(
        node_id: u32,
        master_node_id: u32,
        config: TimeSyncClientConfig,
    ) -> Self {
        Self {
            node_id,
            master_node_id,
            config,
            filter: ClockSyncFilter::with_config(config.filter),
            next_seq: 1,
            pending: None,
            last_tx_ms: None,
            stats: TimeSyncClientStats {
                requests_sent: 0,
                replies_ok: 0,
                malformed: 0,
                outliers_rejected: 0,
                busy_skips: 0,
            },
        }
    }

    /// Underlying pure-integer [`ClockSyncFilter`].
    #[must_use]
    pub const fn filter(&self) -> &ClockSyncFilter {
        &self.filter
    }

    /// Whether the client has achieved fleet clock lock.
    #[must_use]
    pub const fn is_locked(&self) -> bool {
        self.filter.is_locked()
    }

    /// Current filtered offset `fleet_us - local_us` in microseconds.
    #[must_use]
    pub const fn offset_us(&self) -> i64 {
        self.filter.offset_us()
    }

    /// Most recent accepted RTT in microseconds.
    #[must_use]
    pub const fn rtt_us(&self) -> u32 {
        self.filter.rtt_us()
    }

    /// Maps a local microsecond timestamp into fleet-aligned microseconds.
    #[must_use]
    pub const fn local_to_fleet_us(&self, local_us: u64) -> Option<u64> {
        self.filter.local_to_fleet_us(local_us)
    }

    /// Cumulative client statistics.
    #[must_use]
    pub const fn stats(&self) -> TimeSyncClientStats {
        self.stats
    }

    /// Emits a `"TS"` v1 `Request` ping when due onto `(topic, field)`.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    #[allow(clippy::too_many_arguments)]
    pub fn poll_request<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        now_ms: u32,
        local_us: u64,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        let due = if let Some((_, sent_ms)) = self.pending {
            now_ms.wrapping_sub(sent_ms) >= self.config.retry_ms
        } else {
            let period = if self.filter.is_locked() {
                self.config.steady_period_ms
            } else {
                self.config.fast_period_ms
            };
            self.last_tx_ms
                .is_none_or(|prev| now_ms.wrapping_sub(prev) >= period)
        };
        if !due {
            return Ok(false);
        }
        if !check_topic_ready(topics, link, topic, true, &mut self.stats.busy_skips)? {
            return Ok(false);
        }
        let seq = self.next_seq;
        let req = TimeSyncBeacon::request(self.node_id, self.master_node_id, seq, local_us);
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            TIME_SYNC_LEN,
            |dst| req.encode(dst).ok().map(|_| ()),
        )?;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.pending = Some((seq, now_ms));
        self.last_tx_ms = Some(now_ms);
        self.stats.requests_sent = self.stats.requests_sent.wrapping_add(1);
        Ok(true)
    }

    /// Decodes a raw `"TS"` v1 packet received at local `local_rx_us` (`t4`), ignoring packets not
    /// addressed to this node, and feeds matching `Reply` pongs into [`ClockSyncFilter`].
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError`] on malformed/CRC failure or outlier rejection.
    pub fn observe_reply_bytes(
        &mut self,
        payload: &[u8],
        local_rx_us: u64,
    ) -> Result<Option<TimeSyncSample>, FleetCtrlError> {
        let msg = match TimeSyncBeacon::decode(payload) {
            Ok(b) => b,
            Err(err) => {
                self.stats.malformed = self.stats.malformed.wrapping_add(1);
                return Err(err);
            }
        };
        if msg.kind != TimeSyncKind::Reply {
            return Ok(None);
        }
        if msg.dst_node_id != 0 && msg.dst_node_id != self.node_id {
            return Ok(None);
        }
        if self.master_node_id != 0 && msg.src_node_id != self.master_node_id {
            return Ok(None);
        }
        let expected_seq = self.pending.map(|(s, _)| s);
        match self.filter.observe_reply(&msg, local_rx_us, expected_seq) {
            Ok(sample) => {
                self.pending = None;
                self.stats.replies_ok = self.stats.replies_ok.wrapping_add(1);
                Ok(Some(sample))
            }
            Err(err) => {
                self.stats.outliers_rejected = self.stats.outliers_rejected.wrapping_add(1);
                Err(err)
            }
        }
    }
}

/// Cumulative counters kept by [`FleetControlAgent`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetControlAgentStats {
    /// Total distinct commands applied to the live [`CameraPipelineConfig`].
    pub cmds_applied: u32,
    /// Total idempotent duplicate `cmd_seq` commands acknowledged without side effects.
    pub duplicates_acked: u32,
    /// Total stale commands (`cmd_seq < applied_seq`) rejected without side effects.
    pub stale_rejected: u32,
    /// Total unicast commands addressed to another peer ignored cleanly.
    pub wrong_target: u32,
    /// Total tampered CRC or malformed commands rejected fail-closed.
    pub tampered_rejected: u32,
    /// Total `"CA"` v1 ACKs staged onto a [`Link`].
    pub acks_sent: u32,
    /// ACK transmits deferred because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` MCU-side handler for `"CC"` v1 [`FleetControlCmd`] commands with
/// idempotent `cmd_seq` enforcement, CRC-32C tamper rejection, and a 4-slot `"CA"` v1 ACK ring.
#[derive(Clone, Debug)]
pub struct FleetControlAgent {
    node_id: u32,
    config: CameraPipelineConfig,
    applied_seq: u32,
    ack_queue: [Option<FleetControlAck>; ACK_QUEUE_CAP],
    head: usize,
    len: usize,
    stats: FleetControlAgentStats,
}

impl FleetControlAgent {
    /// Creates an agent for `node_id` starting with `initial` [`CameraPipelineConfig`].
    #[must_use]
    pub const fn new(node_id: u32, initial: CameraPipelineConfig) -> Self {
        Self {
            node_id,
            config: initial,
            applied_seq: 0,
            ack_queue: [None; ACK_QUEUE_CAP],
            head: 0,
            len: 0,
            stats: FleetControlAgentStats {
                cmds_applied: 0,
                duplicates_acked: 0,
                stale_rejected: 0,
                wrong_target: 0,
                tampered_rejected: 0,
                acks_sent: 0,
                busy_skips: 0,
            },
        }
    }

    /// Live active [`CameraPipelineConfig`] on this MCU.
    #[must_use]
    pub const fn config(&self) -> CameraPipelineConfig {
        self.config
    }

    /// Highest `cmd_seq` applied on this MCU (`0` before first command).
    #[must_use]
    pub const fn applied_seq(&self) -> u32 {
        self.applied_seq
    }

    /// Number of queued `"CA"` v1 ACKs waiting to be transmitted.
    #[must_use]
    pub const fn pending_acks(&self) -> usize {
        self.len
    }

    /// Cumulative agent statistics.
    #[must_use]
    pub const fn stats(&self) -> FleetControlAgentStats {
        self.stats
    }

    /// Fail-closed decode & idempotent application of a raw `"CC"` v1 command payload.
    ///
    /// Queues a `"CA"` v1 ACK for every command addressed to this node (including `AlreadyApplied`,
    /// `StaleSeq`, `InvalidParam`, and `BadCrc`), and ignores commands addressed to another peer
    /// without queuing ACK noise.
    pub fn apply_bytes(&mut self, payload: &[u8]) -> FleetControlAck {
        let cmd = match FleetControlCmd::decode(payload) {
            Ok(c) => c,
            Err(err) => {
                self.stats.tampered_rejected = self.stats.tampered_rejected.wrapping_add(1);
                let status = match err {
                    FleetCtrlError::InvalidFields | FleetCtrlError::InvalidKind => {
                        FleetControlStatus::InvalidParam
                    }
                    _ => FleetControlStatus::BadCrc,
                };
                let ack = FleetControlAck {
                    node_id: self.node_id,
                    cmd_seq: 0,
                    applied_seq: self.applied_seq,
                    status,
                    active: self.config,
                };
                self.enqueue_ack(ack);
                return ack;
            }
        };

        if cmd.target_node_id != 0 && cmd.target_node_id != self.node_id {
            self.stats.wrong_target = self.stats.wrong_target.wrapping_add(1);
            return FleetControlAck {
                node_id: self.node_id,
                cmd_seq: cmd.cmd_seq,
                applied_seq: self.applied_seq,
                status: FleetControlStatus::WrongTarget,
                active: self.config,
            };
        }

        let status = if cmd.cmd_seq == self.applied_seq {
            self.stats.duplicates_acked = self.stats.duplicates_acked.wrapping_add(1);
            FleetControlStatus::AlreadyApplied
        } else if cmd.cmd_seq < self.applied_seq && (cmd.flags & FCTRL_FLAG_FORCE_APPLY) == 0 {
            self.stats.stale_rejected = self.stats.stale_rejected.wrapping_add(1);
            FleetControlStatus::StaleSeq
        } else {
            self.config.apply_cmd(&cmd);
            self.applied_seq = cmd.cmd_seq;
            self.stats.cmds_applied = self.stats.cmds_applied.wrapping_add(1);
            FleetControlStatus::Applied
        };

        let ack = FleetControlAck {
            node_id: self.node_id,
            cmd_seq: cmd.cmd_seq,
            applied_seq: self.applied_seq,
            status,
            active: self.config,
        };
        self.enqueue_ack(ack);
        ack
    }

    fn enqueue_ack(&mut self, ack: FleetControlAck) {
        if self.len >= ACK_QUEUE_CAP {
            self.head = (self.head + 1) & (ACK_QUEUE_CAP - 1);
            self.len -= 1;
        }
        let tail = (self.head + self.len) & (ACK_QUEUE_CAP - 1);
        self.ack_queue[tail] = Some(ack);
        self.len += 1;
    }

    /// Drains the oldest queued `"CA"` v1 ACK directly into `link`'s send buffer.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        if self.len == 0 {
            return Ok(false);
        }
        if !check_topic_ready(topics, link, topic, false, &mut self.stats.busy_skips)? {
            return Ok(false);
        }
        let Some(ack) = self.ack_queue[self.head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            FLEET_CTRL_ACK_LEN,
            |dst| ack.encode(dst).ok().map(|_| ()),
        )?;
        self.ack_queue[self.head] = None;
        self.head = (self.head + 1) & (ACK_QUEUE_CAP - 1);
        self.len -= 1;
        self.stats.acks_sent = self.stats.acks_sent.wrapping_add(1);
        Ok(true)
    }
}

/// Cumulative counters kept by [`FleetControlMaster`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetControlMasterStats {
    /// Total `"CC"` v1 commands staged onto a [`Link`].
    pub cmds_sent: u32,
    /// Total valid `"CA"` v1 ACKs received with `Applied` or `AlreadyApplied`.
    pub acks_ok: u32,
    /// Total valid `"CA"` v1 ACKs reporting rejection (`StaleSeq`, `InvalidParam`, `BadCrc`).
    pub acks_rejected: u32,
    /// Total malformed or CRC-failed ACK payloads dropped fail-closed.
    pub malformed_acks: u32,
    /// Command publishes deferred because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` fleet control master publishing `"CC"` v1 commands and tracking live
/// `"CA"` v1 ACK readbacks across up to `N` networked MCUs.
#[derive(Clone, Debug)]
pub struct FleetControlMaster<const N: usize = 16> {
    next_seq: u32,
    peer_acks: [Option<FleetControlAck>; N],
    stats: FleetControlMasterStats,
}

impl<const N: usize> FleetControlMaster<N> {
    /// Creates an empty control master starting at `cmd_seq = 1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next_seq: 1,
            peer_acks: [None; N],
            stats: FleetControlMasterStats {
                cmds_sent: 0,
                acks_ok: 0,
                acks_rejected: 0,
                malformed_acks: 0,
                busy_skips: 0,
            },
        }
    }

    /// Next monotonic `cmd_seq` to allocate.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Allocates and returns the next non-zero monotonic `cmd_seq`.
    pub fn alloc_seq(&mut self) -> u32 {
        let seq = self.next_seq;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        seq
    }

    /// Cumulative master statistics.
    #[must_use]
    pub const fn stats(&self) -> FleetControlMasterStats {
        self.stats
    }

    /// Stages one validated `"CC"` v1 [`FleetControlCmd`] directly into `link`'s send buffer.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn publish_cmd<const M: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<M>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        cmd: FleetControlCmd,
    ) -> Result<bool, PublishError> {
        if cmd.validate().is_err() {
            return Err(PublishError::Link(SendError::TooLarge));
        }
        if !check_topic_ready(topics, link, topic, true, &mut self.stats.busy_skips)? {
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            FLEET_CTRL_CMD_LEN,
            |dst| cmd.encode(dst).ok().map(|_| ()),
        )?;
        self.stats.cmds_sent = self.stats.cmds_sent.wrapping_add(1);
        Ok(true)
    }

    /// Decodes a raw `"CA"` v1 ACK payload fail-closed and updates the peer ACK table.
    ///
    /// # Errors
    ///
    /// [`FleetCtrlError`].
    pub fn observe_ack_bytes(&mut self, payload: &[u8]) -> Result<FleetControlAck, FleetCtrlError> {
        let ack = match FleetControlAck::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.malformed_acks = self.stats.malformed_acks.wrapping_add(1);
                return Err(err);
            }
        };
        if ack.status.is_ok() {
            self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);
        } else {
            self.stats.acks_rejected = self.stats.acks_rejected.wrapping_add(1);
        }
        let mut free = None;
        for (i, slot) in self.peer_acks.iter().enumerate() {
            match slot {
                Some(prev) if prev.node_id == ack.node_id => {
                    self.peer_acks[i] = Some(ack);
                    return Ok(ack);
                }
                None if free.is_none() => free = Some(i),
                _ => {}
            }
        }
        if let Some(idx) = free {
            self.peer_acks[idx] = Some(ack);
        }
        Ok(ack)
    }

    /// Latest recorded [`FleetControlAck`] from `node_id`, if any.
    #[must_use]
    pub fn peer_ack(&self, node_id: u32) -> Option<&FleetControlAck> {
        self.peer_acks
            .iter()
            .flatten()
            .find(|a| a.node_id == node_id)
    }

    /// Number of distinct peers whose latest ACK confirmed `seq` with `status == status_filter`.
    #[must_use]
    pub fn count_acked_with(&self, seq: u32, status: FleetControlStatus) -> usize {
        let mut n = 0_usize;
        for ack in self.peer_acks.iter().flatten() {
            if ack.cmd_seq == seq && ack.status == status {
                n += 1;
            }
        }
        n
    }

    /// Number of distinct peers whose latest ACK confirmed `seq` (`Applied` or `AlreadyApplied`).
    #[must_use]
    pub fn count_acked_ok(&self, seq: u32) -> usize {
        let mut n = 0_usize;
        for ack in self.peer_acks.iter().flatten() {
            if ack.cmd_seq == seq && ack.status.is_ok() {
                n += 1;
            }
        }
        n
    }
}

impl<const N: usize> Default for FleetControlMaster<N> {
    fn default() -> Self {
        Self::new()
    }
}
