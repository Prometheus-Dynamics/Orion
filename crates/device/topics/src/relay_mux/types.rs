//! Configuration, telemetry snapshot, and zero-division ACK latency window types for
//! [`super::FleetRelayMux`].

use orion_wire::relay_mux::{RELAY_MAX_LAT_US, RelayAckStatus};

/// Power-of-two sample window for exact zero-division per-sink `ack_p99_us` calculation.
const ACK_WINDOW: usize = 32;
const ACK_WINDOW_MASK: usize = ACK_WINDOW - 1;

/// Configuration for [`super::FleetRelayMux`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayMuxConfig {
    /// Silence window (ms) without an ACK while traffic is active before marking a sink `Stale`.
    pub stale_timeout_ms: u32,
    /// Maximum time (ms) a sink remains blocked waiting for an in-flight ACK before coalescing to
    /// the latest frame (must be `<= stale_timeout_ms`).
    pub in_flight_timeout_ms: u32,
    /// Periodic probe interval (ms) while a sink is `Stale` (`0` = wait for `Reconnected` ACK).
    pub stale_probe_ms: u32,
    /// Defer `"RM"` transmits until at least one subscriber is attached to the relay topic.
    pub require_subscriber: bool,
}

impl RelayMuxConfig {
    /// Balanced defaults for 30–60 Hz camera preview fan-out over mixed transports.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            stale_timeout_ms: 600,
            in_flight_timeout_ms: 120,
            stale_probe_ms: 200,
            require_subscriber: true,
        }
    }

    pub(super) const fn normalized(self) -> Self {
        let stale_timeout_ms = if self.stale_timeout_ms < 50 {
            50
        } else {
            self.stale_timeout_ms
        };
        let raw_if = if self.in_flight_timeout_ms < 10 {
            10
        } else {
            self.in_flight_timeout_ms
        };
        let in_flight_timeout_ms = if raw_if > stale_timeout_ms {
            stale_timeout_ms
        } else {
            raw_if
        };
        let stale_probe_ms = if self.stale_probe_ms > 0 && self.stale_probe_ms < 25 {
            25
        } else {
            self.stale_probe_ms
        };
        Self {
            stale_timeout_ms,
            in_flight_timeout_ms,
            stale_probe_ms,
            require_subscriber: self.require_subscriber,
        }
    }
}

impl Default for RelayMuxConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Liveness state of a sink tracked by [`super::FleetRelayMux`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelaySinkState {
    /// Sink is actively receiving frames and acknowledging within `stale_timeout_ms`.
    Active,
    /// Sink stopped acknowledging past `stale_timeout_ms` and awaits reconnect/probe recovery.
    Stale,
}

/// Read-only per-sink telemetry snapshot (intentionally omits `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelaySinkSnapshot {
    /// Sink node identifier (`!= 0`).
    pub sink_id: u32,
    /// Current liveness state.
    pub state: RelaySinkState,
    /// Total `"RM"` frames transmitted to this sink.
    pub frames_sent: u32,
    /// Total `"RA"` `Accepted` acknowledgements received from this sink.
    pub frames_acked: u32,
    /// Total older frames coalesced/dropped for this sink because it fell behind or went stale.
    pub frames_dropped: u32,
    /// Total CRC/corruption errors reported by or detected from this sink.
    pub crc_err_count: u32,
    /// Rolling P99 ACK round-trip latency in microseconds (over recent [`ACK_WINDOW`] ACKs).
    pub ack_p99_us: u32,
    /// All-time maximum ACK round-trip latency in microseconds.
    pub ack_max_us: u32,
    /// Number of times this sink transitioned `Active -> Stale`.
    pub stale_transitions: u32,
    /// Number of times this sink recovered from `Stale` or reconnect resync.
    pub recoveries: u32,
    /// Latest frame sequence transmitted to this sink (`0` if none).
    pub last_sent_seq: u32,
    /// Latest frame sequence acknowledged by this sink (`0` if none).
    pub last_acked_seq: u32,
    /// Currently unacknowledged in-flight frame sequence, if any.
    pub in_flight_seq: Option<u32>,
}

/// Outcome returned by [`super::FleetRelayMux::handle_ack_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayAckOutcome {
    /// Valid `"RA"` ACK applied to a registered sink.
    Applied {
        /// Acknowledging sink ID.
        sink_id: u32,
        /// Status reported by the sink.
        status: RelayAckStatus,
        /// Measured ACK round-trip latency in microseconds (present on matching `Accepted`).
        rtt_us: Option<u32>,
        /// True if this ACK recovered the sink from `Stale` or processed `Reconnected`.
        recovered: bool,
    },
    /// Valid `"RA"` ACK addressed to a different source node (ignored fail-closed).
    WrongSource {
        /// Source node ID inside the ACK.
        acked_source_id: u32,
    },
    /// Valid `"RA"` ACK from a sink ID not currently registered in the mux.
    UnknownSink {
        /// Unregistered sink ID.
        sink_id: u32,
    },
}

/// Cumulative counters kept by [`super::FleetRelayMux`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelayMuxStats {
    /// Total source frames accepted by [`super::FleetRelayMux::submit_frame`].
    pub frames_submitted: u32,
    /// Total `"RM"` packets transmitted across all sinks.
    pub packets_sent: u32,
    /// Total `"RA"` `Accepted` ACKs applied.
    pub acks_ok: u32,
    /// Total `"RA"` `CrcError` ACKs received from sinks.
    pub acks_crc_err: u32,
    /// Total `"RA"` `DroppedLate` ACKs received from sinks.
    pub acks_late_drop: u32,
    /// Total `"RA"` `Reconnected` ACKs received from sinks.
    pub acks_reconnected: u32,
    /// Total malformed or bad-CRC `"RA"` packets rejected fail-closed.
    pub acks_bad: u32,
    /// Total `"RA"` packets from unknown sink IDs ignored.
    pub acks_unknown_sink: u32,
    /// Total `Active -> Stale` transitions across all sinks.
    pub stale_transitions: u32,
    /// Total sink recoveries across all sinks.
    pub recoveries: u32,
    /// Total publishes deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Fixed-size circular ACK RTT window computing exact P99 and MAX with zero division and zero `min`.
#[derive(Clone, Copy, Debug)]
pub(super) struct AckLatencyWindow {
    samples: [u32; ACK_WINDOW],
    head: usize,
    len: usize,
    pub(super) p99_us: u32,
    pub(super) max_us: u32,
}

impl AckLatencyWindow {
    pub(super) const fn new() -> Self {
        Self {
            samples: [0; ACK_WINDOW],
            head: 0,
            len: 0,
            p99_us: 0,
            max_us: 0,
        }
    }

    pub(super) fn record(&mut self, rtt_us: u32) {
        let clamped = if rtt_us > RELAY_MAX_LAT_US {
            RELAY_MAX_LAT_US
        } else {
            rtt_us
        };
        if clamped > self.max_us {
            self.max_us = clamped;
        }
        self.samples[self.head] = clamped;
        self.head = (self.head + 1) & ACK_WINDOW_MASK;
        if self.len < ACK_WINDOW {
            self.len += 1;
        }

        let mut sorted = [0_u32; ACK_WINDOW];
        let mut i = 0;
        while i < self.len {
            let val = self.samples[i];
            let mut j = i;
            while j > 0 && sorted[j - 1] > val {
                sorted[j] = sorted[j - 1];
                j -= 1;
            }
            sorted[j] = val;
            i += 1;
        }
        // For every 1 <= len <= 100, floor((len - 1) * 99 / 100) == len.saturating_sub(2),
        // requiring zero integer division.
        let p99_idx = self.len.saturating_sub(2);
        self.p99_us = sorted[p99_idx];
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SinkSlot {
    pub(super) sink_id: u32,
    pub(super) state: RelaySinkState,
    pub(super) registered_seq: u32,
    pub(super) last_sent_seq: u32,
    pub(super) last_acked_seq: u32,
    pub(super) in_flight_seq: Option<u32>,
    pub(super) in_flight_tx_ms: u32,
    pub(super) in_flight_tx_us: u64,
    pub(super) last_ack_ms: u32,
    pub(super) last_probe_ms: u32,
    pub(super) coalesced_since_tx: bool,
    pub(super) force_keyframe_next: bool,
    pub(super) frames_sent: u32,
    pub(super) frames_acked: u32,
    pub(super) frames_dropped: u32,
    pub(super) crc_err_count: u32,
    pub(super) stale_transitions: u32,
    pub(super) recoveries: u32,
    pub(super) ack_lat: AckLatencyWindow,
}

impl SinkSlot {
    pub(super) const fn new(sink_id: u32, now_ms: u32, registered_seq: u32) -> Self {
        Self {
            sink_id,
            state: RelaySinkState::Active,
            registered_seq,
            last_sent_seq: 0,
            last_acked_seq: 0,
            in_flight_seq: None,
            in_flight_tx_ms: now_ms,
            in_flight_tx_us: 0,
            last_ack_ms: now_ms,
            last_probe_ms: now_ms,
            coalesced_since_tx: false,
            force_keyframe_next: true,
            frames_sent: 0,
            frames_acked: 0,
            frames_dropped: 0,
            crc_err_count: 0,
            stale_transitions: 0,
            recoveries: 0,
            ack_lat: AckLatencyWindow::new(),
        }
    }

    pub(super) const fn snapshot(&self) -> RelaySinkSnapshot {
        RelaySinkSnapshot {
            sink_id: self.sink_id,
            state: self.state,
            frames_sent: self.frames_sent,
            frames_acked: self.frames_acked,
            frames_dropped: self.frames_dropped,
            crc_err_count: self.crc_err_count,
            ack_p99_us: self.ack_lat.p99_us,
            ack_max_us: self.ack_lat.max_us,
            stale_transitions: self.stale_transitions,
            recoveries: self.recoveries,
            last_sent_seq: self.last_sent_seq,
            last_acked_seq: self.last_acked_seq,
            in_flight_seq: self.in_flight_seq,
        }
    }
}
