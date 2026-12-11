//! The one wire. Every carrier sends the same frames:
//!
//! `[version u8][kind u8][seq u16 LE][payload][crc32c u32 LE]`
//!
//! Byte streams wrap a frame in COBS ([`stream`]), CAN splits it into segments ([`packet`]), and
//! sockets put a plain length in front of it ([`socket`]). Bodies are postcard, follow the
//! append-only rules in `docs/wire.md`, and are declared with [`body!`]. The whole kind table is in
//! [`kind`], so no two crates can claim the same number.
//!
//! `no_std`, no allocator. Bodies borrow from the receive buffer.

#![cfg_attr(not(feature = "std"), no_std)]
// What a peer sends is read with `get`, never `[i]` or `[a..b]`: a panic there would be the
// peer's to cause (I95).
#![cfg_attr(not(test), deny(clippy::indexing_slicing))]

pub mod batch;
pub mod body;
pub mod calib;
pub mod calibration;
pub mod clock;
mod codec_io;
mod crc;
pub mod diag_alert;
pub mod diag_snapshot;
pub mod election;
pub mod events;
pub mod exposure_sync;
pub mod fault;
pub mod fleet_ctrl;
pub mod frame;
pub mod fused_pose;
pub mod health;
pub mod identity;
pub mod kind;
pub mod media;
pub mod mesh;
pub mod motion;
pub mod ota_delta;
pub mod ota_rollout;
pub mod ota_staging;
pub mod pacing;
pub mod packet;
pub mod param;
pub mod perception;
pub mod power;
pub mod preview;
pub mod relay_mux;
pub mod robotics;
pub mod sector_ota;
pub mod socket;
mod source;
pub mod stream;
pub mod trigger_sync;
pub mod vision;
pub mod vision_health;
pub mod vision_sync;

pub use batch::{BATCH_HEADER_LEN, BatchError, BatchReader, BatchRecord, BatchWriter};
pub use body::{Body, Bytes, Decode, List, body_frame_len, decode_body, encode_body};
pub use calib::{
    CALIB_ACCEL_BIAS_MAX_MG, CALIB_ACK_LEN, CALIB_ACK_MAGIC, CALIB_ACK_VERSION,
    CALIB_FLAG_CLOCK_LOCKED, CALIB_FLAG_FACTORY, CALIB_FLAG_FIELD, CALIB_FLAG_FORCE_APPLY,
    CALIB_FLAGS_MASK, CALIB_GYRO_BIAS_MAX_MDPS, CALIB_IMU_SCALE_MAX_Q14, CALIB_IMU_SCALE_MIN_Q14,
    CALIB_KIND_UNKNOWN, CALIB_Q14_ONE, CalibAck, CalibAckStatus, CalibError, CalibPayload,
    CalibSensorKind, CameraExtrinsicsCalib, CameraIntrinsicsCalib, ImuBiasCalib, SENSOR_CALIB_LEN,
    SENSOR_CALIB_MAGIC, SENSOR_CALIB_VERSION, SensorCalibRecord,
};
pub use calibration::{
    CALIB_MAX_DIST_E6, CALIB_MAX_REPROJ_ERR_UPX, CALIB_MAX_TRANS_UM, CALIB_Q15_NORM_SQ_TARGET,
    CALIB_Q15_NORM_SQ_TOL, CALIB_Q15_ONE, CALIB_SRC_CLOCK_LOCKED, CALIB_SRC_EXTRINSICS_VALID,
    CALIB_SRC_FACTORY, CALIB_SRC_FIELD_BOARD, CALIB_SRC_FLAGS_MASK, CALIB_SRC_SELF_CAL,
    CALIB_UPX_PER_PX, CAMERA_CALIB_ACK_LEN, CAMERA_CALIB_ACK_MAGIC, CAMERA_CALIB_LEN,
    CAMERA_CALIB_MAGIC, CAMERA_CALIB_VERSION, CalibrationAckFrame, CalibrationAckStatus,
    CalibrationError, CameraCalibrationFrame, validate_calibration_frame,
};
pub use clock::{
    CLOCK_MONOTONIC, CLOCK_REALTIME, SYNC_REPLY_MAX_LEN, SYNC_REQUEST_MAX_LEN, SyncReply,
    SyncRequest, SyncSample, ns_to_us_i64, ns_to_us_u64,
};
pub use crc::{Crc32c, crc32c};
pub use diag_alert::{
    ALERT_BIT_MASK, ALERT_BROWNOUT, ALERT_CAMERA_FAULT, ALERT_LINK_DEGRADED, ALERT_MEM_LOW,
    ALERT_TASK_HUNG, ALERT_THERMAL_CRIT, ALERT_THERMAL_WARN, ALERT_WDT_CRASH, AlertSeverity,
    CAM_FAULT_BLANK_FRAME, CAM_FAULT_CSI_TIMEOUT, CAM_FAULT_DMA_UNDERRUN, CAM_FAULT_ISP_ERR,
    CAM_FAULT_MASK, CAM_FAULT_SENSOR_I2C, CAM_FAULT_STUCK_FRAME, CrashKind, DIAG_ACTION_FLAGS_MASK,
    DIAG_ACTION_HALT_OTA, DIAG_ACTION_ISOLATE_PEER, DIAG_ACTION_NONE, DIAG_ACTION_SHED_LOAD,
    DIAG_ACTION_STALE_EPOCH, DIAG_ACTION_WRONG_COORDINATOR, DIAG_ALERT_ACK_LEN,
    DIAG_ALERT_ACK_MAGIC, DIAG_ALERT_LEN, DIAG_ALERT_MAGIC, DIAG_ALERT_VERSION, DIAG_TEMP_MAX_CX10,
    DIAG_TEMP_MIN_CX10, DIAG_TEMP_UNAVAILABLE, DiagAlertAckFrame, DiagAlertError,
    DiagAlertReportFrame,
};
pub use diag_snapshot::{
    DIAG_CRC_LEN, DIAG_KIND_COUNT, DIAG_QUERY_LEN, DIAG_QUERY_MAGIC, DIAG_REPLY_HEADER_LEN,
    DIAG_REPLY_MAGIC, DIAG_REPLY_MAX_PAYLOAD, DIAG_REPLY_MAX_WIRE_LEN, DIAG_REPLY_OVERHEAD,
    DIAG_SNAPSHOT_VERSION, DIAG_TARGET_BROADCAST, DQ_FLAG_REQUIRE_FRESH, DQ_FLAG_URGENT,
    DQ_FLAGS_MASK, DiagQueryFrame, DiagReplyFrame, DiagReplyHeader, DiagReplyStatus, DiagReplyView,
    DiagSnapshotError, DiagSnapshotKind, decode_diag_reply, diag_reply_wire_len, encode_diag_reply,
};
pub use election::{
    COORDINATOR_ELECTION_VERSION, COORDINATOR_LEASE_LEN, COORDINATOR_LEASE_MAGIC,
    COORDINATOR_VOTE_ACK_LEN, COORDINATOR_VOTE_ACK_MAGIC, CoordinatorLeaseFrame,
    CoordinatorLeaseState, CoordinatorVoteAckFrame, CoordinatorVoteStatus,
    ELECT_HEALTH_CLOCK_LOCKED, ELECT_HEALTH_DEGRADED, ELECT_HEALTH_FAULTED,
    ELECT_HEALTH_FLAGS_MASK, ELECT_HEALTH_OK, ELECT_MAX_LEASE_TTL_MS, ELECT_MIN_LEASE_TTL_MS,
    ElectionError, candidate_outranks,
};
pub use events::{
    EVENT_BATCH_HEADER_LEN, EVENT_BATCH_MAGIC, EVENT_BATCH_MAX_RECORDS, EVENT_BATCH_VERSION,
    EVENT_RECORD_LEN, EventBatchReader, EventBatchWriter, EventError, EventRecord, EventRing,
    event_severity, event_subsystem,
};
pub use exposure_sync::{
    AWB_GAIN_MAX_Q8_8, AWB_GAIN_MIN_Q8_8, EXP_ACK_ANTI_FLICKER_UNSUPPORTED, EXP_ACK_CLAMP_AWB,
    EXP_ACK_CLAMP_EXPOSURE, EXP_ACK_CLAMP_GAIN, EXP_ACK_CLAMP_MASK, EXP_ACK_FLAGS_MASK,
    EXP_ACK_SENSOR_FAULT, EXP_ACK_STALE_EPOCH, EXP_ACK_WRONG_COORDINATOR, EXP_FLAG_FORCE_APPLY,
    EXP_LOCK_ANTI_FLICKER, EXP_LOCK_AWB, EXP_LOCK_EXPOSURE, EXP_LOCK_FLAGS_MASK, EXP_LOCK_GAIN,
    EXPOSURE_ACK_LEN, EXPOSURE_ACK_MAGIC, EXPOSURE_GAIN_MAX_Q8_8, EXPOSURE_GAIN_MIN_Q8_8,
    EXPOSURE_MAX_US, EXPOSURE_MIN_US, EXPOSURE_Q8_8_ONE, EXPOSURE_SYNC_LEN, EXPOSURE_SYNC_MAGIC,
    EXPOSURE_SYNC_VERSION, ExposureAckFrame, ExposureAckStatus, ExposureSyncError,
    ExposureSyncFrame,
};
pub use fault::{
    FaultError, FaultSeverity, FleetHealthAggregator, FleetHealthEvent, FleetHealthStats,
    MCU_FAULT_DETAIL_LEN, MCU_FAULT_LEN, MCU_FAULT_MAGIC, MCU_FAULT_VERSION, McuFaultCode,
    McuFaultFrame, PeerFaultRecord, fault_triggers_failover,
};
pub use fleet_ctrl::{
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
pub use frame::{
    CRC_LEN, FRAME_OVERHEAD, FrameError, FrameHeader, FrameView, HEADER_LEN, INTERFACE_LEVEL,
    INTERFACE_REVISION, OUTBOX_BYTES, PROTOCOL_VERSION, frame_len, seq_newer,
};
pub use fused_pose::{
    FLAG_CLOCK_LOCKED, FLAG_COPLANAR_CONSENSUS, FLAG_EXTRINSICS_APPLIED, FLAG_LOW_AMBIGUITY,
    FLAG_MULTI_TAG, FUSED_POSE_FLAGS_MASK, FUSED_POSE_LEN, FUSED_POSE_MAGIC,
    FUSED_POSE_MAX_AMBIGUITY_MILLI, FUSED_POSE_MAX_COORD_UM, FUSED_POSE_MAX_REPROJ_UPX,
    FUSED_POSE_Q15_NORM_SQ_TARGET, FUSED_POSE_Q15_NORM_SQ_TOL, FUSED_POSE_Q15_ONE,
    FUSED_POSE_VERSION, FusedPoseError, FusedPoseObservationFrame, div_round_i64_u32, isqrt_u64,
    validate_pose_observation,
};
pub use health::{
    HEALTH_BEACON_LEN, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_DEGRADED, HEALTH_FLAG_LOW_MEM,
    HEALTH_FLAG_OTA_PENDING, HEALTH_FLAG_STREAMING, HEALTH_FLAG_THERMAL_WARN, HealthBeacon,
    HealthError, PeerHealthConfig, PeerHealthEvent, PeerHealthMonitor, PeerHealthSnapshot,
    PeerHealthState, TEMP_UNAVAILABLE, health_reset,
};
pub use identity::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_PARAMS, CAP_TELEMETRY,
    CAP_TOUCH, CAP_VISION, CAP_WEB, DESCRIPTOR_LEN, DescriptorError, FleetDirectory,
    FleetDirectoryConfig, FleetEntry, FleetEvent, FleetNodeState, NodeDescriptor, SERIAL_MAX_LEN,
    chip_arch,
};
pub use media::{
    MEDIA_CHUNK_HEADER_LEN, MEDIA_FLAG_DELTA, MEDIA_FLAG_KEYFRAME, MEDIA_HEADER_LEN,
    MEDIA_MIN_CHUNK_BYTES, MediaChunkView, MediaDropReason, MediaError, MediaFrameHeader,
    MediaReassembler, MediaRxEvent, MediaRxStats, MediaSegmenter, compute_chunk_count,
    decode_chunk, frame_id_newer,
};
pub use mesh::{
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
pub use motion::{
    DRIVE_TWIST_LEN, DRIVE_TWIST_MAGIC, DRIVE_TWIST_VERSION, DriveTwistCommand,
    IMU_FLAG_ACCEL_VALID, IMU_FLAG_ATTITUDE_VALID, IMU_FLAG_CALIBRATED, IMU_FLAG_CLOCK_LOCKED,
    IMU_FLAG_GYRO_VALID, IMU_FLAG_TEMP_VALID, IMU_FLAG_VALID, IMU_FLAGS_MASK, IMU_ODOM_LEN,
    IMU_ODOM_MAGIC, IMU_ODOM_VERSION, ImuOdometryFrame, MOTION_MAX_ANGLE_CDEG, MotionError,
    TWIST_FLAG_ACTIVE, TWIST_FLAG_BRAKE, TWIST_FLAG_CLOCK_LOCKED, TWIST_FLAGS_MASK,
};
pub use orion_types as types;
pub use ota_delta::{
    CopyBlock, DEFAULT_BLOCK_SIZE, DELTA_ACK_LEN, DELTA_BEGIN_LEN, DELTA_CHUNK_HEADER_LEN,
    DELTA_COMMIT_LEN, DELTA_COPY_BLOCK_LEN, DELTA_WRITE_HEADER_LEN, DeltaAck, DeltaBegin,
    DeltaCommit, DeltaError, DeltaFrame, DeltaPlanSummary, DeltaStatus, MAX_BLOCK_SIZE,
    MIN_BLOCK_SIZE, OTA_DELTA_ACK_MAGIC, OTA_DELTA_MAGIC, OTA_DELTA_VERSION, PlannedOp, WriteBlock,
    WriteChunk, block_size_shift, diff_blocks,
};
pub use ota_rollout::{
    OTA_ROLLOUT_ACK_LEN, OTA_ROLLOUT_ACK_MAGIC, OTA_ROLLOUT_LEN, OTA_ROLLOUT_MAGIC,
    OTA_ROLLOUT_MAX_BOOT_ATTEMPT, OTA_ROLLOUT_MAX_DEADLINE_MS, OTA_ROLLOUT_MAX_HEALTHY_TICKS,
    OTA_ROLLOUT_MIN_DEADLINE_MS, OTA_ROLLOUT_MIN_HEALTHY_TICKS, OTA_ROLLOUT_VERSION,
    OtaRolloutAckFrame, OtaRolloutDirectiveFrame, OtaRolloutError, OtaRolloutPhase, OtaSlotState,
    ROLLOUT_FAULT_BROWNOUT, ROLLOUT_FAULT_CAMERA, ROLLOUT_FAULT_FLASH, ROLLOUT_FAULT_LINK,
    ROLLOUT_FAULT_MASK, ROLLOUT_FAULT_STALE_EPOCH, ROLLOUT_FAULT_WATCHDOG,
    ROLLOUT_FAULT_WRONG_COORDINATOR, ROLLOUT_HW_FAULT_MASK,
};
pub use ota_staging::{
    OM_FLAG_FORCE_REWRITE, OM_FLAG_REQUIRE_ALL_NODES, OM_FLAG_URGENT, OM_FLAGS_MASK,
    OTA_CHUNK_MAGIC, OTA_MANIFEST_LEN, OTA_MANIFEST_MAGIC, OTA_MISSING_WINDOW_BITS,
    OTA_STAGING_ACK_LEN, OTA_STAGING_ACK_MAGIC, OTA_STAGING_CHUNK_HEADER_LEN,
    OTA_STAGING_CHUNK_MAX_PAYLOAD, OTA_STAGING_CHUNK_MAX_WIRE_LEN, OTA_STAGING_CHUNK_OVERHEAD,
    OTA_STAGING_CRC_LEN, OTA_STAGING_VERSION, OTA_TARGET_BROADCAST, OtaAckFrame, OtaChunkFrame,
    OtaChunkHeader, OtaChunkView, OtaManifestFrame, OtaStagingError, OtaStagingPhase,
    OtaStagingStatus, decode_ota_chunk, encode_ota_chunk, ota_staging_chunk_wire_len,
};
pub use pacing::{
    PACING_ACK_LEN, PACING_ACK_MAGIC, PACING_CMD_LEN, PACING_CMD_MAGIC, PACING_EXPOSURE_HI_US,
    PACING_HEADROOM_HI_US, PACING_MAX_SLICES, PACING_PERIOD_HI_US, PACING_PERIOD_LO_US,
    PACING_VERSION, PACING_VTS_HI, PC_FLAG_REQUIRE_ACK, PC_FLAG_SAFE_EXPOSURE_FIRST,
    PC_FLAG_URGENT, PC_FLAGS_MASK, PacingAckFrame, PacingAckStatus, PacingAction,
    PacingCommandFrame, PacingError,
};
pub use packet::{CanLinkIds, Reassembler, Segment, SegmentMtu, Segmenter};
pub use param::{
    PARAM_ACK_LEN, PARAM_ENTRY_MAX_LEN, PARAM_FLAG_SNAPSHOT, PARAM_HEADER_LEN, ParamAck,
    ParamEntry, ParamError, ParamSetReader, ParamSetWriter, ParamStatus, ParamType, ParamValue,
};
pub use perception::{
    BLOB_FLAG_CLOCK_LOCKED, BLOB_FLAG_EXPOSURE_VALID, BLOB_FLAG_TRUNCATED, BLOB_FLAGS_MASK,
    BLOB_OBS_LEN, BlobObservation, BlobObservationIter, COLOR_BLOB_HEADER_LEN, COLOR_BLOB_MAGIC,
    COLOR_BLOB_MAX_BLOBS, COLOR_BLOB_VERSION, ColorBlobHeader, ColorBlobView, ColorBlobWriter,
    PERCEPTION_CRC_LEN, PERCEPTION_MAX_ANGLE_CDEG, PerceptionError, VISUAL_ODOM_LEN,
    VISUAL_ODOM_MAGIC, VISUAL_ODOM_VERSION, VO_FLAG_CLOCK_LOCKED, VO_FLAG_KEYFRAME,
    VO_FLAG_LOW_TEXTURE, VO_FLAG_SCALE_VALID, VO_FLAG_VALID, VO_FLAGS_MASK, VO_Q12_ONE,
    VisualOdometryFrame, color_blob_frame_len,
};
pub use power::{
    BUDGET_FLAG_CLOCK_LOCKED, BUDGET_FLAG_DERATE_DRIVE, BUDGET_FLAG_SHED_PREVIEW,
    BUDGET_FLAG_SHUTDOWN_IMMINENT, BUDGET_FLAG_THERMAL_LIMIT, BUDGET_FLAGS_MASK, POWER_BUDGET_LEN,
    POWER_BUDGET_MAGIC, POWER_BUDGET_VERSION, POWER_FLAG_BROWNOUT_WARN, POWER_FLAG_CHARGING,
    POWER_FLAG_CLOCK_LOCKED, POWER_FLAG_OVERCURRENT, POWER_FLAG_SOC_VALID, POWER_FLAG_THERMAL_WARN,
    POWER_FLAG_VALID, POWER_FLAGS_MASK, POWER_SOC_MAX_PERMILLE, POWER_SOC_UNKNOWN,
    POWER_STATUS_LEN, POWER_STATUS_MAGIC, POWER_STATUS_VERSION, PowerBudgetPolicy, PowerError,
    PowerStatusFrame, PowerTier,
};
pub use preview::{
    PREVIEW_CHUNK_CRC_LEN, PREVIEW_CHUNK_HEADER_LEN, PREVIEW_CHUNK_MAGIC,
    PREVIEW_CHUNK_MAX_PAYLOAD, PREVIEW_CHUNK_MAX_WIRE_LEN, PREVIEW_CHUNK_VERSION,
    PREVIEW_MAX_CHUNKS, PreviewChunkFrame, PreviewChunkHeader, PreviewChunker, PreviewCodec,
    PreviewError, PreviewFrame, PreviewReassembler, PreviewRxStats, compute_preview_chunk_count,
    preview_chunk_wire_len, preview_seq_newer,
};
pub use relay_mux::{
    RELAY_ACK_LEN, RELAY_ACK_MAGIC, RELAY_CRC_LEN, RELAY_FLAG_COALESCED, RELAY_FLAG_END_OF_FRAME,
    RELAY_FLAG_KEYFRAME, RELAY_FLAGS_MASK, RELAY_FRAME_HEADER_LEN, RELAY_FRAME_MAGIC,
    RELAY_FRAME_MAX_WIRE_LEN, RELAY_FRAME_OVERHEAD, RELAY_MAX_CHUNKS, RELAY_MAX_DIM,
    RELAY_MAX_LAT_US, RELAY_MAX_PAYLOAD, RELAY_MUX_VERSION, RELAY_SINK_BROADCAST, RelayAckFrame,
    RelayAckStatus, RelayCodec, RelayFrameHeader, RelayFrameView, RelayMuxError,
    decode_relay_frame, encode_relay_frame, relay_frame_wire_len,
};
pub use robotics::{
    FIELD_POSE_LEN, FIELD_POSE_MAGIC, FIELD_POSE_VERSION, FieldPoseFrame, MAX_ANGLE_CDEG,
    ObstacleRadarFrame, POSE_FLAG_CLOCK_LOCKED, POSE_FLAG_MULTI_CAM, POSE_FLAG_VALID,
    POSE_FLAG_VEL_VALID, RADAR_CRC_LEN, RADAR_HEADER_LEN, RADAR_INVALID_MM, RADAR_MAGIC,
    RADAR_MAX_FOV_CDEG, RADAR_MAX_SECTORS, RADAR_NO_RETURN_MM, RADAR_VERSION, RoboticsError,
    radar_frame_len,
};
pub use sector_ota::{
    MemSectorFlash, OTA_ACK_LEN, OTA_CHUNK_CRC_LEN, OTA_CHUNK_HEADER_LEN, OTA_CHUNK_MAX_PAYLOAD,
    OTA_CHUNK_MAX_WIRE_LEN, OTA_SECTOR_ACK_MAGIC, OTA_SECTOR_BYTES, OTA_SECTOR_MAGIC,
    OTA_SECTOR_MAX_CHUNKS, OTA_SECTOR_VERSION, OtaDeltaAck, OtaDeltaAckStatus, OtaDeltaChunkFrame,
    OtaDeltaChunkHeader, OtaDeltaError, OtaDeltaEvent, OtaDeltaReceiver, OtaDeltaRxStats,
    SectorDeltaPlan, SectorFlashBackend, SectorOp, SectorPlanEntry, compute_ota_chunk_count,
    ota_chunk_wire_len, ota_full_chunk_mask, plan_sector_delta,
};
pub use stream::{StreamDecoder, StreamEncoder, encode_frame, encode_message, max_encoded_len};
pub use trigger_sync::{
    FLAG_HOLD_AWB, FLAG_LOCK_EXPOSURE, FLAG_LOCK_GAIN, FLAG_STROBE, TRIGGER_ACK_LEN,
    TRIGGER_ACK_MAGIC, TRIGGER_FLAGS_MASK, TRIGGER_GAIN_Q8_ONE, TRIGGER_MAX_EXPOSURE_US,
    TRIGGER_MAX_GAIN_Q8, TRIGGER_MIN_EXPOSURE_US, TRIGGER_MIN_GAIN_Q8, TRIGGER_SYNC_LEN,
    TRIGGER_SYNC_MAGIC, TRIGGER_SYNC_VERSION, TriggerAckFrame, TriggerAckStatus, TriggerSyncError,
    TriggerSyncFrame,
};
pub use vision::{
    MAX_TAG_HAMMING, QUAT_Q14_ONE, TAG_OBS_LEN, TagObservation, TagObservationIter, VISION_CRC_LEN,
    VISION_FLAG_CLOCK_LOCKED, VISION_FLAG_EXPOSURE_VALID, VISION_FLAG_TRUNCATED, VISION_HEADER_LEN,
    VISION_MAGIC, VISION_MAX_TAGS, VISION_VERSION, VisionError, VisionFrameHeader, VisionFrameView,
    VisionFrameWriter, vision_frame_len,
};
pub use vision_health::{
    VH_FLAG_BUS_MISMATCH, VH_FLAG_THERMAL_WARN, VH_FLAG_VSYNC_SLIP, VH_FLAGS_MASK,
    VH_MAX_CPU_PERMILLE, VH_MAX_FPS_X10, VH_MAX_LAT_US, VH_MAX_XIP_MHZ, VH_TEMP_HI_DC,
    VH_TEMP_LO_DC, VH_TEMP_UNAVAILABLE, VISION_HEALTH_LEN, VISION_HEALTH_MAGIC,
    VISION_HEALTH_ROLLUP_LEN, VISION_HEALTH_ROLLUP_MAGIC, VISION_HEALTH_VERSION,
    VR_FLAG_ANY_BUS_MISMATCH, VR_FLAG_ANY_CRC_ERR, VR_FLAG_ANY_LOOP_BREACH, VR_FLAG_ANY_STALE,
    VR_FLAG_ANY_THERMAL_WARN, VR_FLAG_ANY_VSYNC_SLIP, VR_FLAGS_MASK, VR_MAX_NODES,
    VisionHealthError, VisionHealthFrame, VisionHealthRollupFrame, XipBusMode,
};
pub use vision_sync::{
    VISION_SYNC_ACK_LEN, VISION_SYNC_ACK_MAGIC, VISION_SYNC_FLAG_POSE_VALID,
    VISION_SYNC_FLAGS_MASK, VISION_SYNC_LEN, VISION_SYNC_MAGIC, VISION_SYNC_MAX_FPS_X10,
    VISION_SYNC_MAX_LAT_US, VISION_SYNC_MAX_NODES, VISION_SYNC_MAX_REPROJ_X100,
    VISION_SYNC_VERSION, VisionSyncAckFrame, VisionSyncAckStatus, VisionSyncAnnounceFrame,
    VisionSyncError,
};

#[doc(hidden)]
pub use serde as __serde;
