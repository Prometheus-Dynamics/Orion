//! Shared types, constants, and synchronization state for the 5-MCU mixed-transport
//! `FleetRelayMux` (`"RM"`/`"RA"` v1) soak test.

mod peers;

pub use peers::{
    spawn_corrupt_sink, spawn_fast_sink, spawn_reconnect_pty_sink, spawn_slow_sink,
    spawn_source_mcu,
};

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, Field, FieldType, RELAY_ACK_LEN, RELAY_FRAME_MAX_WIRE_LEN,
    SubscribeSpec, TopicSpec,
};

pub const SOURCE_ID: u32 = 101;
pub const SINK_IDS: [u32; 4] = [102, 103, 104, 105];
pub const FAST_SINK_ID: u32 = 102;
pub const SLOW_SINK_ID: u32 = 103;
pub const CORRUPT_SINK_ID: u32 = 104;
pub const RECONNECT_SINK_ID: u32 = 105;

pub const DEVICE_RX: usize = 4_096;
pub const DEVICE_TX: usize = 4_096;
pub const FRAME_PAYLOAD_LEN: usize = 512;
pub const FRAME_PERIOD_US: u64 = 16_666; // 60 Hz camera source
pub const SLOW_SINK_DELAY_MS: u64 = 70; // ~14 Hz slow sink -> coalesces ~3-4 frames/delivery

pub const TOPIC_RELAY_FRAMES: &str = "relay.frames";
pub const TOPIC_RELAY_TAGS: &str = "relay.tags";
pub const TOPIC_ACK_102: &str = "relay.ack.102";
pub const TOPIC_ACK_103: &str = "relay.ack.103";
pub const TOPIC_ACK_104: &str = "relay.ack.104";
pub const TOPIC_ACK_105: &str = "relay.ack.105";

static RM_FIELDS: [Field; 1] = [Field::new("rm", FieldType::Bytes, "")];
static RA_FIELDS: [Field; 1] = [Field::new("ra", FieldType::Bytes, "")];
static TAG_FIELDS: [Field; 1] = [Field::new("tags", FieldType::Bytes, "")];

pub static SOURCE_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_RELAY_FRAMES,
        fields: &RM_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: RELAY_FRAME_MAX_WIRE_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_RELAY_TAGS,
        fields: &TAG_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: DENSE_TAG_BATCH_MAX_LEN as u32,
    },
];

pub static SOURCE_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new(TOPIC_ACK_102),
    SubscribeSpec::new(TOPIC_ACK_103),
    SubscribeSpec::new(TOPIC_ACK_104),
    SubscribeSpec::new(TOPIC_ACK_105),
];

pub static FAST_SINK_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_ACK_102,
    fields: &RA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: RELAY_ACK_LEN as u32,
}];
pub static FAST_SINK_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new(TOPIC_RELAY_FRAMES),
    SubscribeSpec::new(TOPIC_RELAY_TAGS),
];

pub static SLOW_SINK_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_ACK_103,
    fields: &RA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: RELAY_ACK_LEN as u32,
}];
pub static CORRUPT_SINK_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_ACK_104,
    fields: &RA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: RELAY_ACK_LEN as u32,
}];
pub static RECONNECT_SINK_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_ACK_105,
    fields: &RA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: RELAY_ACK_LEN as u32,
}];
pub static SINK_FRAME_SUB: [SubscribeSpec; 1] = [SubscribeSpec::new(TOPIC_RELAY_FRAMES)];

/// Deterministic payload byte pattern so every sink can verify 0 silent corruption.
#[must_use]
pub const fn payload_byte(frame_seq: u32, offset: usize) -> u8 {
    ((frame_seq.wrapping_mul(29) as usize)
        .wrapping_add(offset.wrapping_mul(13))
        .wrapping_add(0x5A)) as u8
}

/// Fills `dst` with the deterministic pattern for `frame_seq`.
pub fn fill_payload(frame_seq: u32, dst: &mut [u8]) {
    for (i, b) in dst.iter_mut().enumerate() {
        *b = payload_byte(frame_seq, i);
    }
}

/// Verifies every byte of `payload` matches `frame_seq`.
#[must_use]
pub fn verify_payload(frame_seq: u32, payload: &[u8]) -> bool {
    payload.len() == FRAME_PAYLOAD_LEN
        && payload
            .iter()
            .enumerate()
            .all(|(i, &b)| b == payload_byte(frame_seq, i))
}

/// Atomically replaces `link` symlink with `target`.
pub fn swap_symlink(link: &Path, target: &Path) {
    let tmp = link.with_extension("new");
    let _ = std::fs::remove_file(&tmp);
    std::os::unix::fs::symlink(target, &tmp).expect("tmp symlink");
    std::fs::rename(&tmp, link).expect("atomic symlink swap");
}

/// Cross-thread coordination state for the 5-MCU `FleetRelayMux` soak.
pub struct Shared {
    pub epoch0: Instant,
    pub ready: [AtomicBool; 5],
    pub start: AtomicBool,
    pub stop: AtomicBool,

    /// Source live telemetry mirrors.
    pub src_frames_submitted: AtomicU32,
    pub src_active_sinks: AtomicU32,
    pub src_sink_acked: [AtomicU32; 4],
    pub src_sink_dropped: [AtomicU32; 4],
    pub src_sink_crc_err: [AtomicU32; 4],
    pub src_sink_stale_trans: [AtomicU32; 4],
    pub src_sink_recoveries: [AtomicU32; 4],
    pub src_sink_is_stale: [AtomicBool; 4],

    /// Corrupted-CRC burst control for Sink 104.
    pub corrupt_104_budget: AtomicU32,
    pub corrupt_104_injected: AtomicU32,

    /// Disconnect/reconnect control for USB-UART PTY Sink 105.
    pub disconnect_105: AtomicBool,
    pub disconnected_105: AtomicBool,
    pub reconnect_105: AtomicBool,
    pub reconnected_105_frames: AtomicU32,
    pub reconnect_105_t0_us: AtomicU32,
    pub reconnect_105_lat_us: AtomicU32,

    /// Fast sink 102 tag counter.
    pub tags_rx: AtomicU32,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            epoch0: Instant::now(),
            ready: std::array::from_fn(|_| AtomicBool::new(false)),
            start: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            src_frames_submitted: AtomicU32::new(0),
            src_active_sinks: AtomicU32::new(0),
            src_sink_acked: std::array::from_fn(|_| AtomicU32::new(0)),
            src_sink_dropped: std::array::from_fn(|_| AtomicU32::new(0)),
            src_sink_crc_err: std::array::from_fn(|_| AtomicU32::new(0)),
            src_sink_stale_trans: std::array::from_fn(|_| AtomicU32::new(0)),
            src_sink_recoveries: std::array::from_fn(|_| AtomicU32::new(0)),
            src_sink_is_stale: std::array::from_fn(|_| AtomicBool::new(false)),
            corrupt_104_budget: AtomicU32::new(0),
            corrupt_104_injected: AtomicU32::new(0),
            disconnect_105: AtomicBool::new(false),
            disconnected_105: AtomicBool::new(false),
            reconnect_105: AtomicBool::new(false),
            reconnected_105_frames: AtomicU32::new(0),
            reconnect_105_t0_us: AtomicU32::new(0),
            reconnect_105_lat_us: AtomicU32::new(0),
            tags_rx: AtomicU32::new(0),
        }
    }
}

impl Shared {
    #[must_use]
    pub fn now_us(&self) -> u64 {
        self.epoch0.elapsed().as_micros() as u64
    }

    #[must_use]
    pub fn now_ms(&self) -> u32 {
        self.epoch0.elapsed().as_millis() as u32
    }

    #[must_use]
    pub fn all_ready(&self) -> bool {
        self.ready.iter().all(|r| r.load(Ordering::Acquire))
    }

    pub fn wait_start(&self) {
        while !self.start.load(Ordering::Acquire) && !self.stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_micros(250));
        }
    }
}
