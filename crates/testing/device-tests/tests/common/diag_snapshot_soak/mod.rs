//! Shared types, constants, and synchronization state for the 5-MCU mixed-transport
//! `FleetDiagRouter` (`"DQ"` / `"DR"` v1) diagnostic snapshot sweep soak test.

mod peers;

pub use peers::{
    spawn_busy_unsupported_mcu, spawn_corrupt_dr_mcu, spawn_nominal_dup_mcu,
    spawn_pty_reconnect_mcu, spawn_router_mcu,
};

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Instant;

use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, DIAG_QUERY_LEN, DIAG_REPLY_MAX_WIRE_LEN, DiagSnapshotKind, Field,
    FieldType, SubscribeSpec, TopicSpec,
};

pub const ROUTER_ID: u32 = 101;
pub const NODE_IDS: [u32; 4] = [102, 103, 104, 105];

pub const DEVICE_RX: usize = 4_096;
pub const DEVICE_TX: usize = 4_096;
pub const TAG_PERIOD_US: u64 = 16_666; // 60 Hz concurrent detections

pub const TOPIC_DQ: &str = "diag.dq";
pub const TOPIC_TAGS: &str = "diag.tags";
pub const TOPIC_DR_102: &str = "diag.dr.102";
pub const TOPIC_DR_103: &str = "diag.dr.103";
pub const TOPIC_DR_104: &str = "diag.dr.104";
pub const TOPIC_DR_105: &str = "diag.dr.105";

static DQ_FIELDS: [Field; 1] = [Field::new("dq", FieldType::Bytes, "")];
static DR_FIELDS: [Field; 1] = [Field::new("dr", FieldType::Bytes, "")];
static TAG_FIELDS: [Field; 1] = [Field::new("tags", FieldType::Bytes, "")];

pub static ROUTER_TOPICS: [TopicSpec; 2] = [
    TopicSpec {
        name: TOPIC_DQ,
        fields: &DQ_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: DIAG_QUERY_LEN as u32,
    },
    TopicSpec {
        name: TOPIC_TAGS,
        fields: &TAG_FIELDS,
        history: 64,
        expiry_ms: 0,
        max_payload: DENSE_TAG_BATCH_MAX_LEN as u32,
    },
];

pub static ROUTER_SUBS: [SubscribeSpec; 4] = [
    SubscribeSpec::new(TOPIC_DR_102),
    SubscribeSpec::new(TOPIC_DR_103),
    SubscribeSpec::new(TOPIC_DR_104),
    SubscribeSpec::new(TOPIC_DR_105),
];

pub static NODE_102_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_DR_102,
    fields: &DR_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: DIAG_REPLY_MAX_WIRE_LEN as u32,
}];
pub static NODE_102_SUBS: [SubscribeSpec; 2] =
    [SubscribeSpec::new(TOPIC_DQ), SubscribeSpec::new(TOPIC_TAGS)];

pub static NODE_103_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_DR_103,
    fields: &DR_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: DIAG_REPLY_MAX_WIRE_LEN as u32,
}];
pub static NODE_104_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_DR_104,
    fields: &DR_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: DIAG_REPLY_MAX_WIRE_LEN as u32,
}];
pub static NODE_105_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: TOPIC_DR_105,
    fields: &DR_FIELDS,
    history: 32,
    expiry_ms: 0,
    max_payload: DIAG_REPLY_MAX_WIRE_LEN as u32,
}];
pub static NODE_DQ_SUB: [SubscribeSpec; 1] = [SubscribeSpec::new(TOPIC_DQ)];

/// Builds a deterministic binary diagnostic receipt (`96 B`) tagged with `node_id` and `kind`.
pub fn make_receipt_bytes(node_id: u32, kind: DiagSnapshotKind) -> [u8; 96] {
    let mut out = [0_u8; 96];
    out[0..4].copy_from_slice(&node_id.to_le_bytes());
    out[4] = kind as u8;
    for (i, b) in out[5..].iter_mut().enumerate() {
        *b = ((node_id as u8).wrapping_mul(17))
            .wrapping_add((kind as u8).wrapping_mul(31))
            .wrapping_add(i as u8);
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

    /// Router sweep command channel: `(seq << 16) | (is_unicast_105 << 8) | kind_u8`.
    pub sweep_cmd: AtomicU32,
    pub sweep_done_seq: AtomicU32,

    /// Last completed sweep mirrors.
    pub last_received: AtomicU32,
    pub last_missing: AtomicU32,
    pub last_missing_first: AtomicU32,
    pub last_ok: AtomicU32,
    pub last_unsupported: AtomicU32,
    pub last_busy: AtomicU32,
    pub last_timed_out: AtomicBool,

    /// Cumulative router stats mirrors.
    pub router_full: AtomicU32,
    pub router_partial: AtomicU32,
    pub router_dups: AtomicU32,
    pub router_bad_dr: AtomicU32,

    /// Node fault/injection controls.
    pub n102_dup_next: AtomicBool,
    pub n103_busy_fullnode: AtomicBool,
    pub n104_bad_crc_budget: AtomicU32,
    pub disconnect_105: AtomicBool,
    pub disconnected_105: AtomicBool,
    pub reconnect_105: AtomicBool,
    pub reconnected_105_ready: AtomicBool,
    pub reconnect_105_t0_us: AtomicU32,
    pub reconnect_105_lat_us: AtomicU32,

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
            sweep_cmd: AtomicU32::new(0),
            sweep_done_seq: AtomicU32::new(0),
            last_received: AtomicU32::new(0),
            last_missing: AtomicU32::new(0),
            last_missing_first: AtomicU32::new(0),
            last_ok: AtomicU32::new(0),
            last_unsupported: AtomicU32::new(0),
            last_busy: AtomicU32::new(0),
            last_timed_out: AtomicBool::new(false),
            router_full: AtomicU32::new(0),
            router_partial: AtomicU32::new(0),
            router_dups: AtomicU32::new(0),
            router_bad_dr: AtomicU32::new(0),
            n102_dup_next: AtomicBool::new(false),
            n103_busy_fullnode: AtomicBool::new(false),
            n104_bad_crc_budget: AtomicU32::new(0),
            disconnect_105: AtomicBool::new(false),
            disconnected_105: AtomicBool::new(false),
            reconnect_105: AtomicBool::new(false),
            reconnected_105_ready: AtomicBool::new(false),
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
}
