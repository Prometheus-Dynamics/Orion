//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

// What several test files share, once for the binary.
mod common;

#[path = "actions_burst.rs"]
mod actions_burst;
#[path = "devices.rs"]
mod devices;
#[path = "firmware.rs"]
mod firmware;
#[path = "fleet_backpressure.rs"]
mod fleet_backpressure;
#[path = "fleet_calib_sync_soak.rs"]
mod fleet_calib_sync_soak;
#[path = "fleet_calibration_sync_soak.rs"]
mod fleet_calibration_sync_soak;
#[path = "fleet_camera_fanout.rs"]
mod fleet_camera_fanout;
#[path = "fleet_clock_ctrl_soak.rs"]
mod fleet_clock_ctrl_soak;
#[path = "fleet_diag_alert_soak.rs"]
mod fleet_diag_alert_soak;
#[path = "fleet_diag_snapshot_soak.rs"]
mod fleet_diag_snapshot_soak;
#[path = "fleet_directory_soak.rs"]
mod fleet_directory_soak;
#[path = "fleet_election_failover_soak.rs"]
mod fleet_election_failover_soak;
#[path = "fleet_event_replay_soak.rs"]
mod fleet_event_replay_soak;
#[path = "fleet_exposure_sync_soak.rs"]
mod fleet_exposure_sync_soak;
#[path = "fleet_fanin.rs"]
mod fleet_fanin;
#[path = "fleet_fault_failover_soak.rs"]
mod fleet_fault_failover_soak;
#[path = "fleet_full_mission_soak.rs"]
mod fleet_full_mission_soak;
#[path = "fleet_fused_pose_soak.rs"]
mod fleet_fused_pose_soak;
#[path = "fleet_hotplug.rs"]
mod fleet_hotplug;
#[path = "fleet_mesh_dense_tags_soak.rs"]
mod fleet_mesh_dense_tags_soak;
#[path = "fleet_motion_drive_soak.rs"]
mod fleet_motion_drive_soak;
#[path = "fleet_ota_clock_soak.rs"]
mod fleet_ota_clock_soak;
#[path = "fleet_ota_delta_soak.rs"]
mod fleet_ota_delta_soak;
#[path = "fleet_ota_rollout_soak.rs"]
mod fleet_ota_rollout_soak;
#[path = "fleet_ota_staging_soak.rs"]
mod fleet_ota_staging_soak;
#[path = "fleet_pacing_soak.rs"]
mod fleet_pacing_soak;
#[path = "fleet_perception_vo_soak.rs"]
mod fleet_perception_vo_soak;
#[path = "fleet_power_brownout_soak.rs"]
mod fleet_power_brownout_soak;
#[path = "fleet_preview_stream_soak.rs"]
mod fleet_preview_stream_soak;
#[path = "fleet_relay_mux_soak.rs"]
mod fleet_relay_mux_soak;
#[path = "fleet_robotics_autonomy_soak.rs"]
mod fleet_robotics_autonomy_soak;
#[path = "fleet_sector_ota_soak.rs"]
mod fleet_sector_ota_soak;
#[path = "fleet_soak.rs"]
mod fleet_soak;
#[path = "fleet_soak_subs.rs"]
mod fleet_soak_subs;
#[path = "fleet_trigger_sync_soak.rs"]
mod fleet_trigger_sync_soak;
#[path = "fleet_usbfs_budget_soak.rs"]
mod fleet_usbfs_budget_soak;
#[path = "fleet_vision_fusion_soak.rs"]
mod fleet_vision_fusion_soak;
#[path = "fleet_vision_health_soak.rs"]
mod fleet_vision_health_soak;
#[path = "fleet_vision_sync_soak.rs"]
mod fleet_vision_sync_soak;
#[path = "ota_ports.rs"]
mod ota_ports;
#[path = "socket.rs"]
mod socket;
#[path = "socket_actions.rs"]
mod socket_actions;
#[path = "stepped_clock.rs"]
mod stepped_clock;
#[path = "stream_burst.rs"]
mod stream_burst;
#[path = "stream_pubsub.rs"]
mod stream_pubsub;
#[path = "stream_resilience.rs"]
mod stream_resilience;
#[path = "telemetry_batch.rs"]
mod telemetry_batch;
