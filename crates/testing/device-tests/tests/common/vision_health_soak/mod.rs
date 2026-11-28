//! Shared types, constants, and synchronization state for the 5-MCU mixed-transport
//! `FleetVisionHealthAggregator` (`"VH"`/`"VR"` v1) fault-injection soak test.

mod peers;

pub use peers::{
    spawn_aggregator_mcu, spawn_bus_fault_mcu, spawn_nominal_mcu, spawn_pty_reconnect_mcu,
    spawn_thermal_crc_mcu,
};

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Instant;

use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, Field, FieldType, SubscribeSpec, TopicSpec, VISION_HEALTH_LEN,
    VISION_HEALTH_ROLLUP_LEN,
};

pub const AGG_ID: u32 = 101;
pub const NODE_IDS: [u32; 4] = [102, 103, 104, 105];

pub const DEVICE_RX: usize = 4_096;
pub const DEVICE_TX: usize = 4_096;
pub const VH_PERIOD_US: u64 = 16_666; // 60 Hz vision health reporting

pub const TOPIC_VH_102: &str = "vhealth.vh.102";
pub const TOPIC_VH_103: &str = "vhealth.vh.103";
pub const TOPIC_VH_104: &str = "vhealth.vh.104";
pub const TOPIC_VH_105: &str = "vhealth.vh.105";
pub const TOPIC_VR: &str = "vhealth.vr";
pub const TOPIC_TAGS: &str = "vhealth.tags";

static VH_FIELDS: [Field; 1] = [Field::new("vh", FieldType::Bytes, "")];
static VR_FIELDS: [Field; 1] = [Field::new("vr", FieldType::Bytes, "")];
static TAG_FIELDS: [Field; 1] = [Field::new("tags", FieldType::Bytes, "")];

pub static AGG_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_VR,
        fields: &VR_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_ROLLUP_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_TAGS,
        fields: &TAG_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: DENSE_TAG_BATCH_MAX_LEN as u32,
    },
];

pub static AGG_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new(TOPIC_VH_102),
    SubscribeSpec::new(TOPIC_VH_103),
    SubscribeSpec::new(TOPIC_VH_104),
    SubscribeSpec::new(TOPIC_VH_105),
];

pub static NODE_102_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_VH_102,
    fields: &VH_FIELDS,
    history: 64,
    expiry_ms: 0,
    max_payload: VISION_HEALTH_LEN as u32,
}];
pub static NODE_102_SUBS: [SubscribeSpec; 2] =
    [SubscribeSpec::new(TOPIC_VR), SubscribeSpec::new(TOPIC_TAGS)];

pub static NODE_103_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_VH_103,
    fields: &VH_FIELDS,
    history: 64,
    expiry_ms: 0,
    max_payload: VISION_HEALTH_LEN as u32,
}];
pub static NODE_104_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_VH_104,
    fields: &VH_FIELDS,
    history: 64,
    expiry_ms: 0,
    max_payload: VISION_HEALTH_LEN as u32,
}];
pub static NODE_105_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_VH_105,
    fields: &VH_FIELDS,
    history: 64,
    expiry_ms: 0,
    max_payload: VISION_HEALTH_LEN as u32,
}];
pub static NODE_VR_SUB: [SubscribeSpec; 1] = [SubscribeSpec::new(TOPIC_VR)];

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

    /// Aggregator live rollup mirrors.
    pub agg_total: AtomicU32,
    pub agg_nominal: AtomicU32,
    pub agg_degraded: AtomicU32,
    pub agg_faulted: AtomicU32,
    pub agg_stale: AtomicU32,
    pub agg_worst_node: AtomicU32,
    pub agg_worst_loop: AtomicU32,
    pub agg_worst_det: AtomicU32,
    pub agg_crc_total: AtomicU32,
    pub agg_flags: AtomicU32,
    pub agg_bad_frames: AtomicU32,
    pub agg_stale_trans: AtomicU32,
    pub agg_pruned: AtomicU32,
    pub agg_recoveries: AtomicU32,
    pub agg_frames_ok: AtomicU32,

    /// Fault-injection controls.
    pub fault_103_dio40: AtomicBool,
    pub fault_104_thermal: AtomicBool,
    pub bad_crc_104_budget: AtomicU32,
    pub disconnect_105: AtomicBool,
    pub disconnected_105: AtomicBool,
    pub reconnect_105: AtomicBool,
    pub reconnected_105_t0_us: AtomicU32,
    pub reconnected_105_lat_us: AtomicU32,
    pub reconnected_105_vr_ok: AtomicU32,

    /// Node 102 live counters.
    pub n102_vr_ok: AtomicU32,
    pub tags_rx: AtomicU32,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            epoch0: Instant::now(),
            ready: std::array::from_fn(|_| AtomicBool::new(false)),
            start: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            agg_total: AtomicU32::new(0),
            agg_nominal: AtomicU32::new(0),
            agg_degraded: AtomicU32::new(0),
            agg_faulted: AtomicU32::new(0),
            agg_stale: AtomicU32::new(0),
            agg_worst_node: AtomicU32::new(0),
            agg_worst_loop: AtomicU32::new(0),
            agg_worst_det: AtomicU32::new(0),
            agg_crc_total: AtomicU32::new(0),
            agg_flags: AtomicU32::new(0),
            agg_bad_frames: AtomicU32::new(0),
            agg_stale_trans: AtomicU32::new(0),
            agg_pruned: AtomicU32::new(0),
            agg_recoveries: AtomicU32::new(0),
            agg_frames_ok: AtomicU32::new(0),
            fault_103_dio40: AtomicBool::new(false),
            fault_104_thermal: AtomicBool::new(false),
            bad_crc_104_budget: AtomicU32::new(0),
            disconnect_105: AtomicBool::new(false),
            disconnected_105: AtomicBool::new(false),
            reconnect_105: AtomicBool::new(false),
            reconnected_105_t0_us: AtomicU32::new(0),
            reconnected_105_lat_us: AtomicU32::new(0),
            reconnected_105_vr_ok: AtomicU32::new(0),
            n102_vr_ok: AtomicU32::new(0),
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
}
