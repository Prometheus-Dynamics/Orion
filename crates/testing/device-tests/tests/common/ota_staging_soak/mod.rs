//! Shared types, constants, and synchronization state for the 5-MCU mixed-transport
//! `FleetOtaStagingCoordinator` (`"OM"` / `"OC"` / `"OA"` v1) chunked OTA staging soak test.

mod coord;
mod peers;

pub use coord::spawn_coord_mcu;
pub use peers::{
    spawn_drop_corrupt_mcu, spawn_nominal_tag_mcu, spawn_pty_resume_mcu, spawn_rollback_drop_mcu,
};

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Instant;

use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, Field, FieldType, OTA_MANIFEST_LEN, OTA_STAGING_ACK_LEN,
    OTA_STAGING_CHUNK_MAX_WIRE_LEN, SubscribeSpec, TopicSpec,
};

pub const COORD_ID: u32 = 101;
pub const NODE_IDS: [u32; 4] = [102, 103, 104, 105];

pub const INITIAL_FW_VERSION: u32 = 0x0001_0000;
pub const ROLLBACK_FW_VERSION: u32 = 0x0001_0500;
pub const COMMIT_FW_VERSION: u32 = 0x0002_0000;

/// Non-power-of-two image size (`6000 B` = `11 * 512 + 368`, 12 chunks) to verify tail-chunk
/// framing as well as full `512 B` chunks.
pub const IMAGE_BYTES: usize = 6_000;
pub const CHUNK_SIZE: u16 = 512;
pub const TOTAL_CHUNKS: u16 = 12;

pub const DEVICE_RX: usize = 4_096;
pub const DEVICE_TX: usize = 4_096;
pub const TAG_PERIOD_US: u64 = 16_666; // 60 Hz concurrent detections

pub const TOPIC_OM: &str = "ota.stage.om";
pub const TOPIC_OC: &str = "ota.stage.oc";
pub const TOPIC_TAGS: &str = "ota.stage.tags";
pub const TOPIC_OA_102: &str = "ota.stage.oa.102";
pub const TOPIC_OA_103: &str = "ota.stage.oa.103";
pub const TOPIC_OA_104: &str = "ota.stage.oa.104";
pub const TOPIC_OA_105: &str = "ota.stage.oa.105";

static OM_FIELDS: [Field; 1] = [Field::new("om", FieldType::Bytes, "")];
static OC_FIELDS: [Field; 1] = [Field::new("oc", FieldType::Bytes, "")];
static OA_FIELDS: [Field; 1] = [Field::new("oa", FieldType::Bytes, "")];
static TAG_FIELDS: [Field; 1] = [Field::new("tags", FieldType::Bytes, "")];

pub static COORD_TOPICS: [TopicSpec; 3] = [
    TopicSpec {
        name: TOPIC_OM,
        fields: &OM_FIELDS,
        history: 32,
        expiry_ms: 0,
        max_payload: OTA_MANIFEST_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_OC,
        fields: &OC_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: OTA_STAGING_CHUNK_MAX_WIRE_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_TAGS,
        fields: &TAG_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: DENSE_TAG_BATCH_MAX_LEN as u32,
    },
];

pub static COORD_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new(TOPIC_OA_102),
    SubscribeSpec::new(TOPIC_OA_103),
    SubscribeSpec::new(TOPIC_OA_104),
    SubscribeSpec::new(TOPIC_OA_105),
];

pub static NODE_102_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_OA_102,
    fields: &OA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: OTA_STAGING_ACK_LEN as u32,
}];
pub static NODE_102_SUBS: [SubscribeSpec; 3] = [
    SubscribeSpec::new(TOPIC_OM),
    SubscribeSpec::new(TOPIC_OC),
    SubscribeSpec::new(TOPIC_TAGS),
];

pub static NODE_103_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_OA_103,
    fields: &OA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: OTA_STAGING_ACK_LEN as u32,
}];
pub static NODE_104_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_OA_104,
    fields: &OA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: OTA_STAGING_ACK_LEN as u32,
}];
pub static NODE_105_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_OA_105,
    fields: &OA_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: OTA_STAGING_ACK_LEN as u32,
}];
pub static NODE_OTA_SUBS: [SubscribeSpec; 2] =
    [SubscribeSpec::new(TOPIC_OM), SubscribeSpec::new(TOPIC_OC)];

/// Builds a deterministic firmware image (`6000 B`) seeded by `rollout_id`.
pub fn make_firmware_image(rollout_id: u32) -> [u8; IMAGE_BYTES] {
    let mut out = [0u8; IMAGE_BYTES];
    let seed = (rollout_id as u8).wrapping_mul(41).wrapping_add(13);
    for (i, b) in out.iter_mut().enumerate() {
        *b = seed.wrapping_add((i as u8).wrapping_mul(29)) ^ ((i >> 5) as u8).wrapping_mul(7);
    }
    out
}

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

    /// Rollout command: `(cmd_seq << 16) | rollout_id`.
    pub rollout_cmd: AtomicU32,
    pub rollout_version: AtomicU32,
    pub rollout_done_seq: AtomicU32,
    /// `1` = CompletedCommitted, `2` = CompletedRolledBack.
    pub last_rollout_result: AtomicU32,

    /// Fault injection controls.
    pub inject_bad_oc_to_103: AtomicU32,
    pub n103_drop_mask: AtomicU32,
    pub n104_corrupt_flash_rollout: AtomicU32,
    pub n104_drop_mask: AtomicU32,
    pub n105_unplug_on_rollout: AtomicU32,
    pub n105_unplugged_mid: AtomicBool,
    pub n105_reconnected_ready: AtomicBool,
    pub n105_reconnect_lat_us: AtomicU32,

    /// Node 102 concurrent 60 Hz tags counter.
    pub tags_rx: AtomicU32,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            epoch0: Instant::now(),
            ready: std::array::from_fn(|_| AtomicBool::new(false)),
            start: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            rollout_cmd: AtomicU32::new(0),
            rollout_version: AtomicU32::new(0),
            rollout_done_seq: AtomicU32::new(0),
            last_rollout_result: AtomicU32::new(0),
            inject_bad_oc_to_103: AtomicU32::new(0),
            n103_drop_mask: AtomicU32::new(0),
            n104_corrupt_flash_rollout: AtomicU32::new(0),
            n104_drop_mask: AtomicU32::new(0),
            n105_unplug_on_rollout: AtomicU32::new(0),
            n105_unplugged_mid: AtomicBool::new(false),
            n105_reconnected_ready: AtomicBool::new(false),
            n105_reconnect_lat_us: AtomicU32::new(0),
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
