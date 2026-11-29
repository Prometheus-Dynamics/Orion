//! Shared types, constants, and synchronization state for the 5-MCU mixed-transport
//! closed-loop `FleetPacingCoordinator` (`"VH"` -> `"PC"` -> `"PA"` v1) soak test.

mod peers;

pub use peers::{
    spawn_coordinator_mcu, spawn_loop_breach_mcu, spawn_nominal_clamp_mcu, spawn_pty_reconnect_mcu,
    spawn_thermal_crc_mcu,
};

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Instant;

use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, Field, FieldType, PACING_ACK_LEN, PACING_CMD_LEN, SubscribeSpec,
    TopicSpec, VISION_HEALTH_LEN,
};

pub const COORD_ID: u32 = 101;
pub const NODE_IDS: [u32; 4] = [102, 103, 104, 105];

pub const DEVICE_RX: usize = 4_096;
pub const DEVICE_TX: usize = 4_096;
pub const VH_PERIOD_US: u64 = 16_666; // 60 Hz vision health & tag cadence

pub const TOPIC_PC: &str = "pacing.pc";
pub const TOPIC_TAGS: &str = "pacing.tags";
pub const TOPIC_VH_102: &str = "pacing.vh.102";
pub const TOPIC_VH_103: &str = "pacing.vh.103";
pub const TOPIC_VH_104: &str = "pacing.vh.104";
pub const TOPIC_VH_105: &str = "pacing.vh.105";
pub const TOPIC_PA_102: &str = "pacing.pa.102";
pub const TOPIC_PA_103: &str = "pacing.pa.103";
pub const TOPIC_PA_104: &str = "pacing.pa.104";
pub const TOPIC_PA_105: &str = "pacing.pa.105";

static PC_FIELDS: [Field; 1] = [Field::new("pc", FieldType::Bytes, "")];
static PA_FIELDS: [Field; 1] = [Field::new("pa", FieldType::Bytes, "")];
static VH_FIELDS: [Field; 1] = [Field::new("vh", FieldType::Bytes, "")];
static TAG_FIELDS: [Field; 1] = [Field::new("tags", FieldType::Bytes, "")];

pub static COORD_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_PC,
        fields: &PC_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: PACING_CMD_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_TAGS,
        fields: &TAG_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: DENSE_TAG_BATCH_MAX_LEN as u32,
    },
];

pub static COORD_SUBS: [SubscribeSpec; 8] = [
    SubscribeSpec::new(TOPIC_VH_102),
    SubscribeSpec::new(TOPIC_VH_103),
    SubscribeSpec::new(TOPIC_VH_104),
    SubscribeSpec::new(TOPIC_VH_105),
    SubscribeSpec::new(TOPIC_PA_102),
    SubscribeSpec::new(TOPIC_PA_103),
    SubscribeSpec::new(TOPIC_PA_104),
    SubscribeSpec::new(TOPIC_PA_105),
];

pub static NODE_102_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_VH_102,
        fields: &VH_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_PA_102,
        fields: &PA_FIELDS,
        history: 32,
        expiry_ms: 0,
        max_payload: PACING_ACK_LEN as u32,
    },
];
pub static NODE_102_SUBS: [SubscribeSpec; 2] =
    [SubscribeSpec::new(TOPIC_PC), SubscribeSpec::new(TOPIC_TAGS)];

pub static NODE_103_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_VH_103,
        fields: &VH_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_PA_103,
        fields: &PA_FIELDS,
        history: 32,
        expiry_ms: 0,
        max_payload: PACING_ACK_LEN as u32,
    },
];
pub static NODE_104_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_VH_104,
        fields: &VH_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_PA_104,
        fields: &PA_FIELDS,
        history: 32,
        expiry_ms: 0,
        max_payload: PACING_ACK_LEN as u32,
    },
];
pub static NODE_105_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_VH_105,
        fields: &VH_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_PA_105,
        fields: &PA_FIELDS,
        history: 32,
        expiry_ms: 0,
        max_payload: PACING_ACK_LEN as u32,
    },
];
pub static NODE_PC_SUB: [SubscribeSpec; 1] = [SubscribeSpec::new(TOPIC_PC)];

pub fn swap_symlink(link: &Path, target: &Path) {
    let tmp = link.with_extension("new");
    let _ = std::fs::remove_file(&tmp);
    std::os::unix::fs::symlink(target, &tmp).expect("tmp symlink");
    std::fs::rename(&tmp, link).expect("atomic symlink swap");
}

pub struct Shared {
    pub epoch0: Instant,
    pub ready: [AtomicBool; 5],
    pub start: AtomicBool,
    pub stop: AtomicBool,

    /// Coordinator scripted command channel (`(seq << 8) | kind`).
    pub coord_cmd: AtomicU32,
    pub coord_cmd_ack: AtomicU32,

    /// Coordinator live mirrors.
    pub coord_acks_ok: AtomicU32,
    pub coord_clamped_acks: AtomicU32,
    pub coord_auto_throttles: AtomicU32,
    pub coord_auto_restores: AtomicU32,
    pub coord_retries: AtomicU32,
    pub node_throttled: [AtomicBool; 4],
    pub node_applied_vts: [AtomicU32; 4],
    pub node_applied_period: [AtomicU32; 4],

    /// Node 102 clamp & idempotency counters.
    pub n102_apply_count: AtomicU32,
    pub n102_dup_replays: AtomicU32,
    pub tags_rx: AtomicU32,

    /// Node 103 & 104 fault controls and bad-CRC rejection mirror.
    pub fault_103_loop: AtomicBool,
    pub fault_104_thermal: AtomicBool,
    pub n104_cmds_bad: AtomicU32,

    /// Node 105 PTY disconnect/reconnect controls.
    pub disconnect_105: AtomicBool,
    pub disconnected_105: AtomicBool,
    pub reconnect_105: AtomicBool,
    pub reconnect_105_t0_us: AtomicU32,
    pub reconnect_105_lat_us: AtomicU32,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            epoch0: Instant::now(),
            ready: std::array::from_fn(|_| AtomicBool::new(false)),
            start: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            coord_cmd: AtomicU32::new(0),
            coord_cmd_ack: AtomicU32::new(0),
            coord_acks_ok: AtomicU32::new(0),
            coord_clamped_acks: AtomicU32::new(0),
            coord_auto_throttles: AtomicU32::new(0),
            coord_auto_restores: AtomicU32::new(0),
            coord_retries: AtomicU32::new(0),
            node_throttled: std::array::from_fn(|_| AtomicBool::new(false)),
            node_applied_vts: std::array::from_fn(|_| AtomicU32::new(0)),
            node_applied_period: std::array::from_fn(|_| AtomicU32::new(0)),
            n102_apply_count: AtomicU32::new(0),
            n102_dup_replays: AtomicU32::new(0),
            tags_rx: AtomicU32::new(0),
            fault_103_loop: AtomicBool::new(false),
            fault_104_thermal: AtomicBool::new(false),
            n104_cmds_bad: AtomicU32::new(0),
            disconnect_105: AtomicBool::new(false),
            disconnected_105: AtomicBool::new(false),
            reconnect_105: AtomicBool::new(false),
            reconnect_105_t0_us: AtomicU32::new(0),
            reconnect_105_lat_us: AtomicU32::new(0),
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
}
