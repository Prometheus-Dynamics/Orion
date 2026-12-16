//! 5-board Tag-Occlusion Visual-Odometry Fallback & Target-Track soak test.
//!
//! - Board 1 (PTY ColorBlob MCU): 120 Hz `"CB"` v1 `ColorBlobFrame` target tracking + health.
//! - Board 2 (PTY VO MCU): 60 Hz `"VO"` v1 `VisualOdometryFrame` deltas + health.
//! - Board 3 (PTY Tag-Pose MCU): 50 Hz `"FP"` v1 fiducial `FieldPoseFrame` w/ 400 ms occlusion.
//! - Board 0 (TCP Coordinator MCU): runs `DeadReckoningIntegrator`, seamlessly switching to VO
//!   dead reckoning during the 400 ms tag blackout and snapping back on tag re-lock.
//! - Board 4 (PTY Display/Controller MCU): subscribes to unified `fused.pose` & 120 Hz
//!   `perception.blobs`, verifying uninterrupted pose continuity & 0 gaps.
//! - Host `PeerHealthMonitor<5>`: tracks all 5 boards `Online`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer, spawn_fleet_health_host};
use crate::common::perception_soak::{
    BOARDS, DR_TAG_LOCKED, DR_VO_FALLBACK, Shared, now_host_us, spawn_blob_mcu,
    spawn_display_controller, spawn_dr_coordinator, spawn_tag_pose_mcu, spawn_vo_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_perception_vo_soak(
    baseline_tag_poses: u32,
    blackout_ms: u64,
    tail_tag_poses: u32,
    print_report: bool,
) {
    let scratch = dir("fleet-perception");
    let (mut links, mut masters) = (Vec::with_capacity(4), Vec::with_capacity(4));
    for bid in 1..BOARDS {
        let (m, slave) = pty();
        let link = scratch.join(format!("tty-{bid}"));
        symlink(&slave, &link).expect("symlink");
        links.push(link);
        masters.push(m);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &links);
    let (tcp_addr, sock) = (board.network(), board.socket().to_owned());
    let logic = Logic::start(settings(scratch.path()));
    let sim_clk = SteppedClock::start(Duration::from_millis(5));
    let host_stop = Arc::new(AtomicBool::new(false));
    let min_hb = Arc::new(AtomicU32::new(0));
    let host_h = spawn_fleet_health_host::<BOARDS>(
        sock,
        "perception-health-host",
        Arc::clone(&host_stop),
        Arc::clone(&min_hb),
        sim_clk.handle(),
    );
    let sh = Arc::new(Shared::default());

    let mut mit = masters.into_iter();
    let coord_h = spawn_dr_coordinator(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let blob_h = spawn_blob_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let vo_h = spawn_vo_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let tag_h = spawn_tag_pose_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let ctrl_h = spawn_display_controller(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());

    until("all 5 boards ClockSync settled & subscribed", || {
        sh.all_ready().then_some(())
    });

    // Phase 1: Tag-locked nominal run + 120 Hz ColorBlobs + 60 Hz VO.
    let run_t0 = Instant::now();
    sh.epoch_host_us.store(now_host_us(), Ordering::Release);
    until("tag-locked baseline poses delivered", || {
        (sh.dr_mode.load(Ordering::Acquire) == DR_TAG_LOCKED
            && sh.ctrl_tag_poses.load(Ordering::Acquire) >= baseline_tag_poses)
            .then_some(())
    });

    // Phase 2: 400 ms fiducial occlusion blackout -> seamless VO dead reckoning!
    let blackout_start_ms = sim_clk.now_ms();
    sh.tag_occluded.store(true, Ordering::Release);
    until(
        "coordinator holds VO fallback across full occlusion",
        || {
            (sh.dr_mode.load(Ordering::Acquire) == DR_VO_FALLBACK
                && sh.dr_blackouts.load(Ordering::Acquire) == 1
                && sh.dr_vo_steps.load(Ordering::Acquire) >= 15
                && sh.ctrl_vo_poses.load(Ordering::Acquire) >= 15
                && sim_clk.now_ms().wrapping_sub(blackout_start_ms) >= blackout_ms as u32)
                .then_some(())
        },
    );

    // Phase 3: Fiducial re-lock -> snaps cleanly back to TagLocked!
    let pre_relock_tags = sh.ctrl_tag_poses.load(Ordering::Acquire);
    sh.tag_occluded.store(false, Ordering::Release);
    until("coordinator re-locks onto fresh fiducial pose", || {
        (sh.dr_mode.load(Ordering::Acquire) == DR_TAG_LOCKED
            && sh.dr_relocks.load(Ordering::Acquire) == 1
            && sh.ctrl_tag_poses.load(Ordering::Acquire) >= pre_relock_tags + tail_tag_poses
            && sh.blob_tx.load(Ordering::Acquire) >= 60
            && sh.vo_tx.load(Ordering::Acquire) >= 30
            && sh.tag_tx.load(Ordering::Acquire) >= 15
            && min_hb.load(Ordering::Acquire) >= 2)
            .then_some(())
    });

    let wall_s = run_t0.elapsed().as_secs_f64();
    sh.stop.store(true, Ordering::Release);
    host_stop.store(true, Ordering::Release);

    let coord = coord_h.join().expect("coord");
    let blob = blob_h.join().expect("blob");
    let vo = vo_h.join().expect("vo");
    let tag = tag_h.join().expect("tag");
    let ctrl = ctrl_h.join().expect("ctrl");
    let host = host_h.join().expect("host");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    let blob_lat = summarize_latencies(ctrl.blob_lat_us);
    let vo_lat = summarize_latencies(coord.vo_lat_us);
    let pose_lat = summarize_latencies(ctrl.pose_lat_us);

    if print_report {
        println!("\n=== 5-Board Tag-Occlusion Visual-Odometry Fallback & Target-Track Soak ===");
        println!(
            "  Run: {wall_s:.2} s | blobs_rx={} (gaps={}) vo_rx={} fused_poses_rx={} (tag={} vo_fallback={})",
            ctrl.bsub.frames_ok,
            ctrl.blob_seq_gaps,
            coord.vosub.frames_ok,
            ctrl.psub.frames_ok,
            ctrl.tag_poses,
            ctrl.vo_poses
        );
        println!("  120 Hz Blob lat:     {blob_lat}");
        println!("  60 Hz VO lat:        {vo_lat}");
        println!("  End-to-end Pose lat: {pose_lat}");
        println!(
            "  DeadReckoning:       blackouts={} vo_steps={} relocks={} relock_err={} mm (max={} mm) | max_pose_gap={:.1} ms (during {blackout_ms} ms blackout!)",
            coord.dr.blackout_entries,
            coord.dr.vo_steps_integrated,
            coord.dr.tag_relocks,
            coord.dr.last_relock_err_mm,
            coord.dr.max_relock_err_mm,
            ctrl.max_pose_gap_us as f64 / 1_000.0
        );
        println!(
            "  Health: all_online={} heartbeats={:?} | teardown={teardown_ms:.1} ms",
            host.all_healthy, host.heartbeats
        );
    }

    assert_eq!(
        (
            coord.psub.malformed,
            coord.vosub.malformed,
            ctrl.psub.malformed,
            ctrl.bsub.malformed,
            ctrl.blob_seq_gaps,
            host.malformed_health
        ),
        (0, 0, 0, 0, 0, 0)
    );
    assert!(host.all_healthy && host.heartbeats.iter().all(|&h| h >= 2));
    for p in [coord.port, blob.port, vo.port, tag.port, ctrl.port] {
        assert_eq!((p.busy_drops, p.rx_errors), (0, 0));
    }
    assert!(
        coord.clock_err_us < 50_000
            && blob.clock_err_us < 50_000
            && vo.clock_err_us < 50_000
            && tag.clock_err_us < 50_000
            && ctrl.clock_err_us < 50_000
    );
    assert_eq!((coord.dr.blackout_entries, coord.dr.tag_relocks), (1, 1));
    assert!(coord.dr.vo_steps_integrated >= 15 && ctrl.vo_poses >= 15);
    assert!(
        ctrl.max_pose_gap_us < 150_000,
        "pose continuity gap exceeded 150 ms during 400 ms blackout: {} us",
        ctrl.max_pose_gap_us
    );
    assert!(
        coord.dr.last_relock_err_mm <= 120,
        "VO drift error on re-lock too large: {} mm",
        coord.dr.last_relock_err_mm
    );
    assert!(
        blob.bpub.frames_sent >= 60 && vo.vopub.frames_sent >= 30 && tag.ppub.frames_sent >= 15
    );
    td.assert_within("perception vo teardown");
}

#[test]
fn five_board_tag_occlusion_vo_fallback_soak() {
    run_perception_vo_soak(12, 400, 10, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_tag_occlusion_vo_fallback_soak() {
    run_perception_vo_soak(30, 400, 25, true);
}
