//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[global_allocator]
static GLOBAL: orion_measure::CountingAlloc = orion_measure::CountingAlloc::system();

#[path = "batch.rs"]
mod batch;
#[path = "calib.rs"]
mod calib;
#[path = "calibration.rs"]
mod calibration;
#[path = "clock.rs"]
mod clock;
#[path = "diag_alert.rs"]
mod diag_alert;
#[path = "diag_snapshot.rs"]
mod diag_snapshot;
#[path = "election.rs"]
mod election;
#[path = "events.rs"]
mod events;
#[path = "exposure_sync.rs"]
mod exposure_sync;
#[path = "fault.rs"]
mod fault;
#[path = "fleet_ctrl.rs"]
mod fleet_ctrl;
#[path = "fused_pose.rs"]
mod fused_pose;
#[path = "health.rs"]
mod health;
#[path = "identity.rs"]
mod identity;
#[path = "latest.rs"]
mod latest;
#[path = "mesh.rs"]
mod mesh;
#[path = "motion.rs"]
mod motion;
#[path = "ota_delta.rs"]
mod ota_delta;
#[path = "ota_rollout.rs"]
mod ota_rollout;
#[path = "ota_staging.rs"]
mod ota_staging;
#[path = "pacing.rs"]
mod pacing;
#[path = "param.rs"]
mod param;
#[path = "perception.rs"]
mod perception;
#[path = "power.rs"]
mod power;
#[path = "preview.rs"]
mod preview;
#[path = "relay_mux.rs"]
mod relay_mux;
#[path = "robotics.rs"]
mod robotics;
#[path = "sector_ota.rs"]
mod sector_ota;
#[path = "stream.rs"]
mod stream;
#[path = "subscriptions.rs"]
mod subscriptions;
#[path = "topics.rs"]
mod topics;
#[path = "trigger_sync.rs"]
mod trigger_sync;
#[path = "vision.rs"]
mod vision;
#[path = "vision_health.rs"]
mod vision_health;
#[path = "vision_sync.rs"]
mod vision_sync;
