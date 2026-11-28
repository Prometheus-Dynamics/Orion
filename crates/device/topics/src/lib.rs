//! Topics from a microcontroller.
//!
//! A firmware describes its topics once, as constants, and [`Topics`] does the rest: it
//! declares each one when a session starts, says it again if the answer does not come,
//! and from the answer on lets the firmware publish samples. Whether anyone listens comes
//! back as a demand, so a device can stop measuring what nobody reads.
//!
//! The declarations stay in flash: nothing about a topic is copied into RAM but where it
//! stands in this session. Samples go out one frame at a time, as the link takes them;
//! a sample the link has no room for is refused, never queued, so a device always sends
//! its newest value rather than a backlog.
//!
//! Payloads are the same bytes every other publisher writes: a number is 8 bytes little
//! endian, a bool 1 byte, text and bytes the whole payload. [`Topics::publish_f64`] and its
//! siblings write the fixed ones.
//!
//! ```
//! use orion_device_core::{DeviceConfig, StreamDevice};
//! use orion_device_topics::{Field, FieldType, Heard, TopicSpec, Topics};
//!
//! static TOPICS: [TopicSpec; 1] = [TopicSpec::latest(
//!     "imu",
//!     &[Field::new("yaw", FieldType::Float, "deg"), Field::new("ok", FieldType::Bool, "")],
//! )];
//!
//! let mut device = StreamDevice::<128, 128>::new(DeviceConfig::new("imu-board"));
//! let mut topics = Topics::new(&TOPICS);
//! # let bytes: &[u8] = &[];
//! device.receive(bytes, |link, frame| match topics.handle(frame) {
//!     Heard::Demand { subscribers, .. } => { /* start or stop measuring */ }
//!     _ => {}
//! });
//! device.link.poll(0);
//! topics.poll(&mut device.link, 0);
//! let _ = topics.publish_f64(&mut device.link, 0, 0, 0, 12.5);
//! ```

#![cfg_attr(not(test), no_std)]

mod batch;
pub mod calib;
pub mod calibration;
mod clock;
pub mod election;
mod events;
pub mod fault;
pub mod fleet_ctrl;
pub mod fused_pose;
mod health;
mod identity;
mod latest;
pub mod mesh;
pub mod motion;
mod ota_delta;
mod param;
pub mod perception;
pub mod power;
pub mod preview;
pub mod robotics;
pub mod sector_ota;
mod spec;
mod stream;
mod subscriptions;
pub mod vision;

pub use batch::{BatchStats, SampleBatch};
pub use calib::{
    CalibPubStats, CalibPublisher, CalibReceiver, CalibRxStats, CalibSyncManager, CalibSyncState,
    CalibSyncStats,
};
pub use calibration::{
    CalibrationPubStats, CalibrationPublisher, CalibrationRxOutcome, CalibrationSubStats,
    CalibrationSubscriber,
};
pub use clock::{ClockConfig, ClockHeard, ClockStats, ClockSync};
pub use election::{
    CoordinatorRole, ElectorConfig, ElectorEvent, ElectorStats, FleetCoordinatorElector,
};
pub use events::{EventEmitConfig, EventEmitter, EventEmitterStats};
pub use fault::{FleetFaultSubscriber, McuFaultPubStats, McuFaultPublisher};
pub use fleet_ctrl::{
    FleetControlAgent, FleetControlAgentStats, FleetControlMaster, FleetControlMasterStats,
    TimeSyncClient, TimeSyncClientConfig, TimeSyncClientStats, TimeSyncMaster, TimeSyncMasterStats,
};
pub use fused_pose::{
    ConsensusPose, FleetPoseAggregator, FleetPoseConfig, FleetPoseStats, FusedPosePubStats,
    FusedPosePublisher,
};
pub use health::{HealthReportConfig, HealthReporter, HealthReporterStats};
pub use identity::{IdentityAnnounceConfig, IdentityAnnouncer, IdentityAnnouncerStats};
pub use latest::{LatestQueue, LatestStats};
pub use mesh::{
    DenseTagPubStats, DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, MeshBeaconConfig,
    MeshBeaconPubStats, MeshBeaconPublisher, MeshBeaconSubStats, MeshBeaconSubscriber,
};
pub use motion::{
    EffectiveTwist, ImuPublisher, ImuSubscriber, MotionPubStats, MotionSubStats, SCALE_Q8_FULL,
    SafetyGatedTwistMux, TwistGateReason, TwistMuxConfig, TwistMuxStats, TwistPublisher,
    TwistSubscriber,
};
pub use orion_device_core::{RETRY_MS, Request, SendError};
pub use orion_msg_topics::{FieldType, SampleFlags, TopicStatus};
pub use orion_wire::batch::{BATCH_HEADER_LEN, BatchError, BatchReader, BatchRecord, BatchWriter};
pub use orion_wire::calib::{
    CALIB_ACCEL_BIAS_MAX_MG, CALIB_ACK_LEN, CALIB_ACK_MAGIC, CALIB_ACK_VERSION,
    CALIB_FLAG_CLOCK_LOCKED, CALIB_FLAG_FACTORY, CALIB_FLAG_FIELD, CALIB_FLAG_FORCE_APPLY,
    CALIB_FLAGS_MASK, CALIB_GYRO_BIAS_MAX_MDPS, CALIB_IMU_SCALE_MAX_Q14, CALIB_IMU_SCALE_MIN_Q14,
    CALIB_KIND_UNKNOWN, CALIB_Q14_ONE, CalibAck, CalibAckStatus, CalibError, CalibPayload,
    CalibSensorKind, CameraExtrinsicsCalib, CameraIntrinsicsCalib, ImuBiasCalib, SENSOR_CALIB_LEN,
    SENSOR_CALIB_MAGIC, SENSOR_CALIB_VERSION, SensorCalibRecord,
};
pub use orion_wire::calibration::{
    CALIB_Q15_ONE, CALIB_SRC_CLOCK_LOCKED, CALIB_SRC_EXTRINSICS_VALID, CALIB_SRC_FACTORY,
    CALIB_SRC_FIELD_BOARD, CALIB_SRC_SELF_CAL, CAMERA_CALIB_ACK_LEN, CAMERA_CALIB_LEN,
    CalibrationAckFrame, CalibrationAckStatus, CalibrationError, CameraCalibrationFrame,
    validate_calibration_frame,
};
pub use orion_wire::clock::{
    CLOCK_MONOTONIC, CLOCK_REALTIME, SYNC_REPLY_MAX_LEN, SYNC_REQUEST_MAX_LEN, SyncReply,
    SyncRequest, SyncSample,
};
pub use orion_wire::election::{
    COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN, CoordinatorLeaseFrame, CoordinatorLeaseState,
    CoordinatorVoteAckFrame, CoordinatorVoteStatus, ElectionError,
};
pub use orion_wire::events::{
    EVENT_BATCH_HEADER_LEN, EVENT_BATCH_MAGIC, EVENT_BATCH_MAX_RECORDS, EVENT_BATCH_VERSION,
    EVENT_RECORD_LEN, EventBatchReader, EventBatchWriter, EventError, EventRecord, EventRing,
    event_severity, event_subsystem,
};
pub use orion_wire::fault::{
    FaultError, FaultSeverity, FleetHealthAggregator, FleetHealthEvent, FleetHealthStats,
    MCU_FAULT_DETAIL_LEN, MCU_FAULT_LEN, MCU_FAULT_MAGIC, MCU_FAULT_VERSION, McuFaultCode,
    McuFaultFrame, PeerFaultRecord, fault_triggers_failover,
};
pub use orion_wire::fleet_ctrl::{
    CameraPipelineConfig, ClockSyncFilter, ClockSyncFilterConfig, ClockSyncFilterStats,
    FCTRL_EXPOSURE_MAX_US, FCTRL_EXPOSURE_MIN_US, FCTRL_FIELD_AE, FCTRL_FIELD_DICT,
    FCTRL_FIELD_EXPOSURE, FCTRL_FIELD_GAIN, FCTRL_FIELD_PIPELINE, FCTRL_FIELD_TAG_SIZE,
    FCTRL_FIELDS_ALL, FCTRL_FLAG_FORCE_APPLY, FCTRL_FLAG_PERSIST, FCTRL_FLAGS_MASK,
    FCTRL_GAIN_MAX_Q8, FCTRL_GAIN_MIN_Q8, FCTRL_GAIN_Q8_ONE, FCTRL_TAG_SIZE_MAX_MM,
    FCTRL_TAG_SIZE_MIN_MM, FLEET_CTRL_ACK_LEN, FLEET_CTRL_ACK_MAGIC, FLEET_CTRL_ACK_VERSION,
    FLEET_CTRL_CMD_LEN, FLEET_CTRL_CMD_MAGIC, FLEET_CTRL_CMD_VERSION, FiducialDict,
    FleetControlAck, FleetControlCmd, FleetControlStatus, FleetCtrlError, TIME_SYNC_LEN,
    TIME_SYNC_MAGIC, TIME_SYNC_VERSION, TS_FLAG_LOCKED, TS_FLAG_STRATUM_MASTER, TS_FLAGS_MASK,
    TS_STRATUM_UNSYNCED, TimeSyncBeacon, TimeSyncKind, TimeSyncSample,
};
pub use orion_wire::fused_pose::{
    FLAG_CLOCK_LOCKED, FLAG_COPLANAR_CONSENSUS, FLAG_EXTRINSICS_APPLIED, FLAG_LOW_AMBIGUITY,
    FLAG_MULTI_TAG, FUSED_POSE_LEN, FUSED_POSE_Q15_ONE, FusedPoseError, FusedPoseObservationFrame,
    validate_pose_observation,
};
pub use orion_wire::health::{
    HEALTH_BEACON_LEN, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_DEGRADED, HEALTH_FLAG_LOW_MEM,
    HEALTH_FLAG_OTA_PENDING, HEALTH_FLAG_STREAMING, HEALTH_FLAG_THERMAL_WARN, HealthBeacon,
    HealthError, PeerHealthConfig, PeerHealthEvent, PeerHealthMonitor, PeerHealthSnapshot,
    PeerHealthState, TEMP_UNAVAILABLE, health_reset,
};
pub use orion_wire::identity::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_PARAMS, CAP_TELEMETRY,
    CAP_TOUCH, CAP_VISION, CAP_WEB, DESCRIPTOR_LEN, DescriptorError, FleetDirectory,
    FleetDirectoryConfig, FleetEntry, FleetEvent, FleetNodeState, NodeDescriptor, SERIAL_MAX_LEN,
    chip_arch,
};
pub use orion_wire::media::{
    MEDIA_CHUNK_HEADER_LEN, MEDIA_FLAG_DELTA, MEDIA_FLAG_KEYFRAME, MEDIA_HEADER_LEN,
    MEDIA_MIN_CHUNK_BYTES, MediaChunkView, MediaDropReason, MediaError, MediaFrameHeader,
    MediaReassembler, MediaRxEvent, MediaRxStats, MediaSegmenter,
};
pub use orion_wire::mesh::{
    DENSE_TAG_2D_LEN, DENSE_TAG_BATCH_MAGIC, DENSE_TAG_BATCH_MAX_LEN, DENSE_TAG_BATCH_VERSION,
    DENSE_TAG_FLAG_CLOCK_LOCKED, DENSE_TAG_FLAG_EXPOSURE_VALID, DENSE_TAG_FLAG_MULTI_FAMILY,
    DENSE_TAG_FLAG_TRUNCATED, DENSE_TAG_FLAGS_MASK, DENSE_TAG_HEADER_LEN, DENSE_TAG_MAX_DETECTIONS,
    DENSE_TAG_POSE_LEN, DenseTag2d, DenseTagBatchFrame, DenseTagBatchHeader, DenseTagBatchView,
    DenseTagEntry, DenseTagIter, DenseTagPose, MCU_PEER_BEACON_LEN, MCU_PEER_BEACON_MAGIC,
    MCU_PEER_BEACON_VERSION, MESH_CAP_CAMERA, MESH_CAP_CLOCKSYNC, MESH_CAP_DISPLAY,
    MESH_CAP_GATEWAY, MESH_CAP_OTA, MESH_CAP_TELEMETRY, MESH_CAP_VISION, MESH_CAP_WEB_UI,
    MESH_CAPS_MASK, MESH_CRC_LEN, MESH_DEFAULT_PEERS, MESH_DEFAULT_PRIORITY,
    MESH_FLAG_CLOCK_LOCKED, MESH_FLAG_DEGRADED, MESH_FLAG_PRIMARY_CLAIM, MESH_FLAG_STREAMING,
    MESH_FLAGS_MASK, McuPeerBeacon, McuPeerEntry, McuPeerTable, McuPeerTableConfig,
    McuPeerTableStats, McuTransportKind, MeshError, PeerTableEvent, dense_tag_batch_len,
    tag_family,
};
pub use orion_wire::motion::{
    DRIVE_TWIST_LEN, DRIVE_TWIST_MAGIC, DRIVE_TWIST_VERSION, DriveTwistCommand,
    IMU_FLAG_ACCEL_VALID, IMU_FLAG_ATTITUDE_VALID, IMU_FLAG_CALIBRATED, IMU_FLAG_CLOCK_LOCKED,
    IMU_FLAG_GYRO_VALID, IMU_FLAG_TEMP_VALID, IMU_FLAG_VALID, IMU_FLAGS_MASK, IMU_ODOM_LEN,
    IMU_ODOM_MAGIC, IMU_ODOM_VERSION, ImuOdometryFrame, MOTION_MAX_ANGLE_CDEG, MotionError,
    TWIST_FLAG_ACTIVE, TWIST_FLAG_BRAKE, TWIST_FLAG_CLOCK_LOCKED, TWIST_FLAGS_MASK,
};
pub use orion_wire::ota_delta::{
    CopyBlock, DEFAULT_BLOCK_SIZE, DELTA_ACK_LEN, DELTA_BEGIN_LEN, DELTA_CHUNK_HEADER_LEN,
    DELTA_COMMIT_LEN, DELTA_COPY_BLOCK_LEN, DELTA_WRITE_HEADER_LEN, DeltaAck, DeltaBegin,
    DeltaCommit, DeltaError, DeltaFrame, DeltaPlanSummary, DeltaStatus, MAX_BLOCK_SIZE,
    MIN_BLOCK_SIZE, OTA_DELTA_ACK_MAGIC, OTA_DELTA_MAGIC, OTA_DELTA_VERSION, PlannedOp, WriteBlock,
    WriteChunk, block_size_shift, diff_blocks,
};
pub use orion_wire::param::{
    PARAM_ACK_LEN, PARAM_ENTRY_MAX_LEN, PARAM_FLAG_SNAPSHOT, PARAM_HEADER_LEN, ParamAck,
    ParamEntry, ParamError, ParamSetReader, ParamSetWriter, ParamStatus, ParamType, ParamValue,
};
pub use orion_wire::perception::{
    BLOB_FLAG_CLOCK_LOCKED, BLOB_FLAG_EXPOSURE_VALID, BLOB_FLAG_TRUNCATED, BLOB_FLAGS_MASK,
    BLOB_OBS_LEN, BlobObservation, BlobObservationIter, COLOR_BLOB_HEADER_LEN, COLOR_BLOB_MAGIC,
    COLOR_BLOB_MAX_BLOBS, COLOR_BLOB_VERSION, ColorBlobHeader, ColorBlobView, ColorBlobWriter,
    PERCEPTION_CRC_LEN, PERCEPTION_MAX_ANGLE_CDEG, PerceptionError, VISUAL_ODOM_LEN,
    VISUAL_ODOM_MAGIC, VISUAL_ODOM_VERSION, VO_FLAG_CLOCK_LOCKED, VO_FLAG_KEYFRAME,
    VO_FLAG_LOW_TEXTURE, VO_FLAG_SCALE_VALID, VO_FLAG_VALID, VO_FLAGS_MASK, VO_Q12_ONE,
    VisualOdometryFrame, color_blob_frame_len,
};
pub use orion_wire::power::{
    BUDGET_FLAG_CLOCK_LOCKED, BUDGET_FLAG_DERATE_DRIVE, BUDGET_FLAG_SHED_PREVIEW,
    BUDGET_FLAG_SHUTDOWN_IMMINENT, BUDGET_FLAG_THERMAL_LIMIT, BUDGET_FLAGS_MASK, POWER_BUDGET_LEN,
    POWER_BUDGET_MAGIC, POWER_BUDGET_VERSION, POWER_FLAG_BROWNOUT_WARN, POWER_FLAG_CHARGING,
    POWER_FLAG_CLOCK_LOCKED, POWER_FLAG_OVERCURRENT, POWER_FLAG_SOC_VALID, POWER_FLAG_THERMAL_WARN,
    POWER_FLAG_VALID, POWER_FLAGS_MASK, POWER_SOC_MAX_PERMILLE, POWER_SOC_UNKNOWN,
    POWER_STATUS_LEN, POWER_STATUS_MAGIC, POWER_STATUS_VERSION, PowerBudgetPolicy, PowerError,
    PowerStatusFrame, PowerTier,
};
pub use orion_wire::preview::{
    PREVIEW_CHUNK_CRC_LEN, PREVIEW_CHUNK_HEADER_LEN, PREVIEW_CHUNK_MAGIC,
    PREVIEW_CHUNK_MAX_PAYLOAD, PREVIEW_CHUNK_MAX_WIRE_LEN, PREVIEW_CHUNK_VERSION,
    PREVIEW_MAX_CHUNKS, PreviewChunkFrame, PreviewChunkHeader, PreviewChunker, PreviewCodec,
    PreviewError, PreviewFrame, PreviewReassembler, PreviewRxStats, compute_preview_chunk_count,
    preview_chunk_wire_len, preview_seq_newer,
};
pub use orion_wire::robotics::{
    FIELD_POSE_LEN, FIELD_POSE_MAGIC, FIELD_POSE_VERSION, FieldPoseFrame, MAX_ANGLE_CDEG,
    ObstacleRadarFrame, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_MULTI_CAM, POSE_FLAG_VALID,
    POSE_FLAG_VEL_VALID, RADAR_CRC_LEN, RADAR_HEADER_LEN, RADAR_INVALID_MM, RADAR_MAGIC,
    RADAR_MAX_FOV_CDEG, RADAR_MAX_SECTORS, RADAR_NO_RETURN_MM, RADAR_VERSION, RoboticsError,
    radar_frame_len,
};
pub use orion_wire::sector_ota::{
    MemSectorFlash, OTA_ACK_LEN, OTA_CHUNK_MAX_WIRE_LEN, OTA_SECTOR_BYTES, OtaDeltaAck,
    OtaDeltaAckStatus, OtaDeltaChunkFrame, OtaDeltaChunkHeader, OtaDeltaError, OtaDeltaEvent,
    OtaDeltaRxStats, SectorDeltaPlan, SectorFlashBackend, SectorOp, SectorPlanEntry,
    plan_sector_delta,
};
pub use orion_wire::vision::{
    MAX_TAG_HAMMING, QUAT_Q14_ONE, TAG_OBS_LEN, TagObservation, TagObservationIter, VISION_CRC_LEN,
    VISION_FLAG_CLOCK_LOCKED, VISION_FLAG_EXPOSURE_VALID, VISION_FLAG_TRUNCATED, VISION_HEADER_LEN,
    VISION_MAGIC, VISION_MAX_TAGS, VISION_VERSION, VisionError, VisionFrameHeader, VisionFrameView,
    VisionFrameWriter, vision_frame_len,
};
pub use ota_delta::{DeltaRxError, DeltaRxEvent, DeltaRxStats, OtaDeltaReceiver, delta_reject};
pub use param::{ParamBounds, ParamPolicy, ParamSpec, ParamTable, ParamTableStats};
pub use perception::{
    ColorBlobPublisher, ColorBlobSubscriber, DeadReckoningConfig, DeadReckoningIntegrator,
    DeadReckoningMode, DeadReckoningStats, PerceptionPubStats, PerceptionSubStats,
    VisualOdometryPublisher, VisualOdometrySubscriber,
};
pub use power::{
    BrownoutConfig, BrownoutGovernor, BrownoutStats, PowerBudgetPublisher, PowerBudgetSubscriber,
    PowerPubStats, PowerPublisher, PowerSubStats, PowerSubscriber,
};
pub use preview::{PreviewPubStats, PreviewPublisher, PreviewSubscriber};
pub use robotics::{
    FieldPosePublisher, FieldPoseSubscriber, ObstacleRadarPublisher, ObstacleRadarSubscriber,
    RoboticsPubStats, RoboticsSubStats, SafetyConfig, SafetyReason, SafetyState,
    SafetyStopWatchdog, SafetyWatchdogStats, safety_fault,
};
pub use sector_ota::{
    SectorOtaPubStats, SectorOtaPublisher, SectorOtaSubStats, SectorOtaSubscriber,
};
pub use spec::{Field, TopicSpec};
pub use stream::{FrameStreamRx, FrameStreamTx, FrameStreamTxStats};
pub use subscriptions::{
    Sample, SubscribeSpec, SubscriptionHeard, SubscriptionState, Subscriptions,
};
pub use vision::{
    FusedSnapshot, FusionConfig, FusionReject, FusionStats, MultiCamFusionBuffer, StoredCamFrame,
    VisionPubStats, VisionPublisher, VisionSubStats, VisionSubscriber,
};

use orion_device_core::codec::{Reader, Writer};
use orion_device_core::{Link, Requests};
use orion_wire::{FrameView, kind};

/// Room for a payload's length: three varint bytes cover any frame a device sends.
const LEN_ROOM: usize = 3;

/// Where one topic stands in this session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopicState {
    /// Not declared in this session, or declared with no answer yet.
    Declaring(Request),
    /// The host took it: samples may be published.
    Open {
        /// The host's number for it, which samples carry.
        handle: u32,
        /// How many listen.
        subscribers: u32,
    },
    /// The host said no, with an error code. It is not asked again in this session.
    Refused {
        /// The error's code.
        code: u16,
    },
}

/// What a frame from the host meant to the topics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heard<'a> {
    /// Not about a topic of this device: for another layer.
    Other,
    /// About one, and nothing for the firmware to do.
    Quiet,
    /// The host took topic `topic`: it can be published from now.
    Open {
        /// Its index in the declarations.
        topic: usize,
    },
    /// The host refused topic `topic`.
    Refused {
        /// Its index in the declarations.
        topic: usize,
        /// The error's code.
        code: u16,
    },
    /// How many listen to topic `topic` changed, or one asked for something.
    Demand {
        /// Its index in the declarations.
        topic: usize,
        /// How many listen now.
        subscribers: u32,
        /// A subscriber's request, unread by Orion. Empty when unchanged.
        request: &'a [u8],
    },
}

/// Why a sample was not published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishError {
    /// There is no topic with that index.
    NoSuchTopic,
    /// The host has not taken the topic in this session.
    NotOpen,
    /// The link did not take the frame.
    Link(SendError),
}

/// The topics of a device, `N` of them.
#[derive(Debug)]
pub struct Topics<const N: usize> {
    specs: &'static [TopicSpec],
    declared: Requests<N>,
    /// For each open topic: its handle and how many listen.
    open: [Option<(u32, u32)>; N],
}

impl<const N: usize> Topics<N> {
    /// Topics that are not declared yet.
    #[must_use]
    pub const fn new(specs: &'static [TopicSpec; N]) -> Self {
        Self::from_slice(specs)
    }

    /// Topics from a table filled in at run time, as a C API does: up to `N` of them, and
    /// any after the `N`th are left out.
    #[must_use]
    pub const fn from_slice(specs: &'static [TopicSpec]) -> Self {
        Self {
            specs,
            declared: Requests::new(),
            open: [None; N],
        }
    }

    /// Where topic `topic` stands.
    #[must_use]
    pub fn state(&self, topic: usize) -> Option<TopicState> {
        let request = self.declared.get(topic)?;
        Some(match (request, self.open.get(topic).copied().flatten()) {
            (Request::Answered, Some((handle, subscribers))) => TopicState::Open {
                handle,
                subscribers,
            },
            (Request::Refused { code }, _) => TopicState::Refused { code },
            (request, _) => TopicState::Declaring(request),
        })
    }

    /// Declares what is not declared in this session, and again what was not answered in
    /// [`RETRY_MS`], one frame a call while the link has room. A new session starts every
    /// topic over. Call it after [`Link::poll`], with the same counter.
    pub fn poll<const TX: usize>(&mut self, link: &mut Link<TX>, now_ms: u32) {
        let specs = self.specs;
        let new_session = self
            .declared
            .poll(link, now_ms, kind::TOPIC_DECLARE, |topic, out| {
                specs.get(topic)?.write_declare(out)
            });
        if new_session {
            self.open = [None; N];
        }
    }

    /// Reads a frame the session did not take: the answer to a declaration, a refusal of
    /// one, or a demand.
    pub fn handle<'a>(&mut self, frame: &FrameView<'a>) -> Heard<'a> {
        let mut r = Reader::new(frame.payload());
        match frame.kind() {
            kind::TOPIC_OPENED => {
                let (Some(seq), Some(handle)) = (r.u16(), r.u32()) else {
                    return Heard::Other;
                };
                let Some(topic) = self.declared.answer(seq) else {
                    return Heard::Other;
                };
                if let Some(open) = self.open.get_mut(topic) {
                    *open = Some((handle, 0));
                }
                Heard::Open { topic }
            }
            kind::REFUSAL => {
                let (Some(seq), Some(code)) = (r.u16(), r.u16()) else {
                    return Heard::Other;
                };
                match self.declared.refuse(seq, code) {
                    Some(topic) => Heard::Refused { topic, code },
                    None => Heard::Other,
                }
            }
            kind::TOPIC_DEMAND => {
                let (Some(handle), Some(count)) = (r.u32(), r.u32()) else {
                    return Heard::Other;
                };
                let request = r.bytes().unwrap_or_default();
                for (topic, open) in self.open.iter_mut().enumerate() {
                    if let Some((open, subscribers)) = open
                        && *open == handle
                    {
                        *subscribers = count;
                        return Heard::Demand {
                            topic,
                            subscribers: count,
                            request,
                        };
                    }
                }
                Heard::Quiet
            }
            _ => Heard::Other,
        }
    }

    /// Whether topic `topic` has been accepted by the host in this session.
    #[must_use]
    pub fn is_open(&self, topic: usize) -> bool {
        matches!(self.open.get(topic), Some(Some(_)))
    }

    /// How many listen to topic `topic`. Zero before the host takes it.
    #[must_use]
    pub fn subscribers(&self, topic: usize) -> u32 {
        self.open
            .get(topic)
            .copied()
            .flatten()
            .map_or(0, |(_, subscribers)| subscribers)
    }

    /// Publishes one sample of field `field` of topic `topic`, at `time_ns` on the host's
    /// clock, whose payload `write` writes.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_with<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        flags: SampleFlags,
        write: impl FnOnce(&mut Writer<'_>),
    ) -> Result<u16, PublishError> {
        let handle = match self.open.get(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(Some((handle, _))) => *handle,
            Some(None) => return Err(PublishError::NotOpen),
        };
        link.send_with(kind::TOPIC_SAMPLE, |out| {
            let head = Writer::new(out)
                .varint(u64::from(handle))
                .varint(u64::from(field))
                .varint(time_ns)
                .u8(flags.0)
                .finish()?;
            // The payload's length goes before it and is known only once it is written, so
            // the payload is written after room for the longest length a frame can have
            // and moved down to meet it.
            let at = head + LEN_ROOM;
            let len = {
                let mut w = Writer::new(out.get_mut(at..)?);
                write(&mut w);
                w.finish()?
            };
            let len_len = Writer::new(out.get_mut(head..at)?)
                .varint(len as u64)
                .finish()?;
            let start = head + len_len;
            if start != at {
                for i in 0..len {
                    let byte = *out.get(at + i)?;
                    *out.get_mut(start + i)? = byte;
                }
            }
            Some(start + len)
        })
        .map_err(PublishError::Link)
    }

    /// Publishes a sample of known byte length `len`, letting `write` fill the exact `len`-byte
    /// payload slice straight inside the link's send buffer with no scratch buffer and no
    /// second copy.
    ///
    /// Return `Some(())` once the payload has been written, or `None` to abort without sending.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_bytes_with<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        len: usize,
        write: impl FnOnce(&mut [u8]) -> Option<()>,
    ) -> Result<u16, PublishError> {
        self.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (time_ns, SampleFlags::NONE),
            len,
            write,
        )
    }

    /// As [`Topics::publish_bytes_with`], with [`SampleFlags`].
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_bytes_flagged_with<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        len: usize,
        write: impl FnOnce(&mut [u8]) -> Option<()>,
    ) -> Result<u16, PublishError> {
        let handle = match self.open.get(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(Some((handle, _))) => *handle,
            Some(None) => return Err(PublishError::NotOpen),
        };
        link.send_with(kind::TOPIC_SAMPLE, |out| {
            let head = Writer::new(out)
                .varint(u64::from(handle))
                .varint(u64::from(field))
                .varint(time_ns)
                .u8(flags.0)
                .varint(len as u64)
                .finish()?;
            let end = head.checked_add(len)?;
            let payload = out.get_mut(head..end)?;
            write(payload)?;
            Some(end)
        })
        .map_err(PublishError::Link)
    }

    /// Publishes a sample of known total payload length `total_len` whose bytes come from the
    /// iterator `slices`, copied straight into the link's send buffer in one pass with no
    /// scratch buffer and no intermediate copy.
    ///
    /// Fails with [`SendError::TooLarge`] without sending anything if `total_len` exceeds the
    /// link's frame capacity or if the bytes yielded by `slices` do not total exactly
    /// `total_len`.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_iter_len<'a, const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        total_len: usize,
        slices: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<u16, PublishError> {
        self.publish_bytes_flagged_with(link, topic, field, (time_ns, flags), total_len, |dst| {
            let mut at = 0_usize;
            for part in slices {
                let end = at.checked_add(part.len())?;
                // Same length by construction; zip avoids slice_len_mismatch panic formatting.
                for (to, from) in dst.get_mut(at..end)?.iter_mut().zip(part) {
                    *to = *from;
                }
                at = end;
            }
            (at == total_len).then_some(())
        })
    }

    /// Publishes a sample whose payload is `header` followed by the byte slices yielded by
    /// `slices`, copied straight into the link's send buffer with no scratch buffer and no
    /// intermediate copy.
    ///
    /// Ideal for non-contiguous or strided data slices yielded by an iterator without
    /// materializing a contiguous staging buffer.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_slices<'a, const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        header: &[u8],
        slices: impl IntoIterator<Item = &'a [u8]> + Clone,
    ) -> Result<u16, PublishError> {
        self.publish_slices_flagged(
            link,
            topic,
            field,
            (time_ns, SampleFlags::NONE),
            header,
            slices,
        )
    }

    /// As [`Topics::publish_slices`], with [`SampleFlags`].
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_slices_flagged<'a, const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        header: &[u8],
        slices: impl IntoIterator<Item = &'a [u8]> + Clone,
    ) -> Result<u16, PublishError> {
        let mut total = header.len();
        for part in slices.clone() {
            total = total
                .checked_add(part.len())
                .ok_or(PublishError::Link(SendError::TooLarge))?;
        }
        self.publish_bytes_flagged_with(link, topic, field, (time_ns, flags), total, |dst| {
            let mut at = header.len();
            for (to, from) in dst.get_mut(..at)?.iter_mut().zip(header) {
                *to = *from;
            }
            for part in slices {
                let end = at.checked_add(part.len())?;
                for (to, from) in dst.get_mut(at..end)?.iter_mut().zip(part) {
                    *to = *from;
                }
                at = end;
            }
            (at == total).then_some(())
        })
    }

    /// Publishes a sample whose payload is the concatenation of `parts`, copied directly into
    /// the link's send buffer in one pass with no scratch buffer and no bounce copy.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_parts<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        parts: &[&[u8]],
    ) -> Result<u16, PublishError> {
        self.publish_parts_flagged(link, topic, field, time_ns, SampleFlags::NONE, parts)
    }

    /// As [`Topics::publish_parts`], with [`SampleFlags`].
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_parts_flagged<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        flags: SampleFlags,
        parts: &[&[u8]],
    ) -> Result<u16, PublishError> {
        let mut total = 0_usize;
        for part in parts {
            total = total
                .checked_add(part.len())
                .ok_or(PublishError::Link(SendError::TooLarge))?;
        }
        self.publish_bytes_flagged_with(link, topic, field, (time_ns, flags), total, |dst| {
            let mut at = 0;
            for part in parts {
                let end = at + part.len();
                // Same length by construction; zip avoids slice_len_mismatch panic formatting.
                for (to, from) in dst.get_mut(at..end)?.iter_mut().zip(*part) {
                    *to = *from;
                }
                at = end;
            }
            Some(())
        })
    }

    /// Publishes `payload` as it is, copied directly into the link's send buffer in one pass.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        payload: &[u8],
    ) -> Result<u16, PublishError> {
        self.publish_parts(link, topic, field, time_ns, &[payload])
    }

    /// Publishes a `Float` field.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_f64<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        value: f64,
    ) -> Result<u16, PublishError> {
        self.publish(link, topic, field, time_ns, &value.to_le_bytes())
    }

    /// Publishes an `Int` field.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_i64<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        value: i64,
    ) -> Result<u16, PublishError> {
        self.publish(link, topic, field, time_ns, &value.to_le_bytes())
    }

    /// Publishes a `Bool` field.
    ///
    /// # Errors
    ///
    /// [`PublishError`]. Nothing was sent.
    pub fn publish_bool<const TX: usize>(
        &mut self,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
        value: bool,
    ) -> Result<u16, PublishError> {
        self.publish(link, topic, field, time_ns, &[u8::from(value)])
    }
}
