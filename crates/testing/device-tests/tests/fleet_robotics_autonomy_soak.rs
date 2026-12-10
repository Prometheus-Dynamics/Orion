//! 5-board closed-loop robotics autonomy & fail-safe `SafetyStopWatchdog` soak test.
//!
//! - Boards 1 & 2 (PTY Vision MCUs): 120 Hz `ClockSync`-aligned `"VF"` v1 `VisionFrame`s + health.
//! - Board 0 (TCP Coordinator MCU): `MultiCamFusionBuffer<2, 8>` -> 100 Hz `"FP"` v1 `FieldPoseFrame`.
//! - Board 3 (PTY Stereo Radar MCU): 60 Hz 16-sector `"OR"` v1 `ObstacleRadarFrame` w/ fault gates.
//! - Board 4 (PTY Controller MCU): subscribes to pose & radar, runs `SafetyStopWatchdog` + health.
//! - Host `PeerHealthMonitor<5>`: tracks all 5 boards `Online`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::autonomy::{
    BOARDS, CTRL_CLEAR, CTRL_STOP_OBSTACLE, CTRL_STOP_RADAR_TIMEOUT, RADAR_BREACH, RADAR_CLEAR,
    RADAR_DEADBAND, RADAR_SILENT, Shared, now_host_us, spawn_controller_mcu, spawn_coordinator,
    spawn_radar_mcu, spawn_vision_cam,
};
use crate::common::clock::{SteppedClock, UsableTimer, spawn_fleet_health_host};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_autonomy_soak(nominal_poses: u32, tail_poses: u32, print_report: bool) {
    let scratch = dir("fleet-autonomy");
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
        "autonomy-health-host",
        Arc::clone(&host_stop),
        Arc::clone(&min_hb),
        sim_clk.handle(),
    );
    let sh = Arc::new(Shared::default());

    let mut mit = masters.into_iter();
    let coord_h = spawn_coordinator(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cam1_h = spawn_vision_cam(1, mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let cam2_h = spawn_vision_cam(2, mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let radar_h = spawn_radar_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let ctrl_h = spawn_controller_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());

    until("all 5 boards ClockSync settled & subscribed", || {
        sh.all_ready().then_some(())
    });

    // Phase 1: Nominal closed-loop autonomy (120 Hz Vision -> 100 Hz Pose + 60 Hz Radar -> Clear).
    let run_t0 = Instant::now();
    sh.start_shutter_us
        .store(now_host_us() + 10_000, Ordering::Release);
    until("controller armed -> Clear with nominal poses", || {
        (sh.ctrl_state.load(Ordering::Acquire) == CTRL_CLEAR
            && sh.ctrl_pose_rx.load(Ordering::Acquire) >= nominal_poses)
            .then_some(())
    });

    // Phase 2: Sudden near-obstacle breach -> hysteresis deadband hold -> clear recovery.
    sh.radar_mode.store(RADAR_BREACH, Ordering::Release);
    until("controller latches ObstacleBreach E-stop", || {
        (sh.ctrl_state.load(Ordering::Acquire) == CTRL_STOP_OBSTACLE
            && sh.breach_latch_us.load(Ordering::Acquire) > 0)
            .then_some(())
    });
    sh.radar_mode.store(RADAR_DEADBAND, Ordering::Release);
    until("controller holds Stopped across deadband", || {
        (sh.ctrl_deadband_frames.load(Ordering::Acquire) >= 6).then_some(())
    });
    assert_eq!(
        (
            sh.ctrl_state.load(Ordering::Acquire),
            sh.ctrl_recoveries.load(Ordering::Acquire),
        ),
        (CTRL_STOP_OBSTACLE, 0)
    );

    sh.radar_mode.store(RADAR_CLEAR, Ordering::Release);
    until("controller unlatches after 5 clear frames", || {
        (sh.ctrl_state.load(Ordering::Acquire) == CTRL_CLEAR
            && sh.ctrl_recoveries.load(Ordering::Acquire) == 1)
            .then_some(())
    });

    // Phase 3: Stereo radar silence timeout -> RadarTimeout E-stop -> clear recovery.
    sh.silence_started_us
        .store(sim_clk.now_us().max(1), Ordering::Release);
    sh.radar_mode.store(RADAR_SILENT, Ordering::Release);
    until("controller latches RadarTimeout E-stop", || {
        (sh.ctrl_state.load(Ordering::Acquire) == CTRL_STOP_RADAR_TIMEOUT
            && sh.timeout_latch_us.load(Ordering::Acquire) > 0)
            .then_some(())
    });
    let latch_t0 = sim_clk.now_ms();
    until(
        "controller holds RadarTimeout across 25 ms logical window",
        || (sim_clk.now_ms().wrapping_sub(latch_t0) >= 25).then_some(()),
    );
    assert_eq!(
        sh.ctrl_state.load(Ordering::Acquire),
        CTRL_STOP_RADAR_TIMEOUT
    );

    sh.radar_mode.store(RADAR_CLEAR, Ordering::Release);
    until("controller recovers from RadarTimeout", || {
        (sh.ctrl_state.load(Ordering::Acquire) == CTRL_CLEAR
            && sh.ctrl_recoveries.load(Ordering::Acquire) == 2)
            .then_some(())
    });
    let goal_poses = sh.ctrl_pose_rx.load(Ordering::Acquire) + tail_poses;
    until("post-recovery nominal run", || {
        (sh.ctrl_state.load(Ordering::Acquire) == CTRL_CLEAR
            && sh.ctrl_pose_rx.load(Ordering::Acquire) >= goal_poses
            && min_hb.load(Ordering::Acquire) >= 2)
            .then_some(())
    });

    let wall_s = run_t0.elapsed().as_secs_f64();
    sh.stop.store(true, Ordering::Release);
    host_stop.store(true, Ordering::Release);

    let coord = coord_h.join().expect("coord");
    let cams = [cam1_h.join().expect("cam1"), cam2_h.join().expect("cam2")];
    let radar = radar_h.join().expect("radar");
    let ctrl = ctrl_h.join().expect("ctrl");
    let host = host_h.join().expect("host");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    let pose_lat = summarize_latencies(ctrl.pose_lat_us);
    let radar_lat = summarize_latencies(ctrl.radar_lat_us);
    let skew_sum = summarize_latencies(coord.skew_us);
    let breach_us = sh.breach_latch_us.load(Ordering::Acquire);
    let timeout_us = sh.timeout_latch_us.load(Ordering::Acquire);
    let deadband_n = sh.ctrl_deadband_frames.load(Ordering::Acquire);

    if print_report {
        println!("\n=== 5-Board Closed-Loop Robotics Autonomy & SafetyStopWatchdog Soak ===");
        println!(
            "  Run: {wall_s:.2} s | fused_snaps={} poses_tx={} poses_rx={} radar_tx={} radar_rx={}",
            coord.fstats.snapshots_emitted,
            coord.ppub.frames_sent,
            ctrl.psub.frames_ok,
            radar.rpub.frames_sent,
            ctrl.rsub.frames_ok
        );
        println!("  End-to-end Pose lat: {pose_lat}");
        println!("  Stereo Radar lat:    {radar_lat}");
        println!(
            "  Inter-cam ClockSync: {skew_sum} (max_obs={} us)",
            coord.fstats.max_skew_observed_us
        );
        println!(
            "  SafetyStopWatchdog:  latches={} obstacle_trips={} radar_timeouts={} recoveries={} deadband_holds={deadband_n} | breach_latch={breach_us} us timeout_latch={timeout_us} us",
            ctrl.wd.estop_latches,
            ctrl.wd.obstacle_trips,
            ctrl.wd.radar_timeouts,
            ctrl.wd.recoveries
        );
        println!(
            "  Health: all_online={} heartbeats={:?} | teardown={teardown_ms:.1} ms",
            host.all_healthy, host.heartbeats
        );
        for c in &cams {
            println!(
                "  Cam {} (PTY): vis_tx={} ({} tags, busy_skips={}) busy={} clk<={} us",
                c.bid,
                c.vpub.frames_sent,
                c.vpub.tags_sent,
                c.vpub.busy_skips,
                c.port.busy_drops,
                c.clock_err_us
            );
        }
    }

    assert_eq!(
        (
            coord.vsub.malformed,
            ctrl.psub.malformed,
            ctrl.rsub.malformed,
            host.malformed_health
        ),
        (0, 0, 0, 0)
    );
    assert!(host.all_healthy && host.heartbeats.iter().all(|&h| h >= 2));
    for p in [
        coord.port,
        cams[0].port,
        cams[1].port,
        radar.port,
        ctrl.port,
    ] {
        assert_eq!((p.busy_drops, p.rx_errors), (0, 0));
    }
    assert!(
        cams.iter()
            .all(|c| c.vpub.frames_sent >= nominal_poses && c.clock_err_us < 50_000)
    );
    assert!(
        coord.fstats.max_skew_observed_us <= 4_000
            && coord.clock_err_us < 50_000
            && radar.clock_err_us < 50_000
            && ctrl.clock_err_us < 50_000
    );
    assert_eq!(
        (
            ctrl.wd.estop_latches,
            ctrl.wd.recoveries,
            ctrl.wd.pose_timeouts
        ),
        (2, 2, 0)
    );
    assert!(ctrl.wd.obstacle_trips >= 1 && ctrl.wd.radar_timeouts >= 1 && deadband_n >= 6);
    let breach_clk_us = sh.breach_latch_clk_us.load(Ordering::Acquire);
    assert!(
        breach_clk_us < 80_000,
        "obstacle E-stop latch too slow: {breach_clk_us} us logical (wall {breach_us} us)"
    );
    assert!(
        (45_000..220_000).contains(&timeout_us),
        "radar timeout latch out of range: {timeout_us} us"
    );
    td.assert_within("robotics autonomy teardown");
}

#[test]
fn five_board_robotics_autonomy_safety_soak() {
    run_autonomy_soak(40, 20, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_robotics_autonomy_soak() {
    run_autonomy_soak(150, 60, true);
}
