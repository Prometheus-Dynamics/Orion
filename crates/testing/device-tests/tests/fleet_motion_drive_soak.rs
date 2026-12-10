//! 5-board Autonomy + Teleop Override + 200 Hz IMU + 60 Hz Stereo Radar safety-gated drive soak.
//!
//! - Board 0 (TCP Autonomous Planner MCU): 50 Hz `DriveTwistCommand` (prio 1, TTL 100 ms) + health.
//! - Board 1 (PTY Teleop Override MCU): 50 Hz `DriveTwistCommand` (prio 2, TTL 80 ms) + health.
//! - Board 2 (PTY 200 Hz IMU MCU): 200 Hz `ClockSync`-aligned `"IM"` v1 `ImuOdometryFrame` + health.
//! - Board 3 (PTY 60 Hz Stereo Radar MCU): 60 Hz 16-sector `"OR"` v1 `ObstacleRadarFrame` + health.
//! - Board 4 (PTY Drive Controller MCU): runs `SafetyStopWatchdog` + `SafetyGatedTwistMux<4>` +
//!   `ClockSync` + health.
//! - Host `PeerHealthMonitor<5>`: tracks all 5 boards `Online`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion_device_topics::SCALE_Q8_FULL;
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer, spawn_fleet_health_host};
use crate::common::motion_soak::{
    BOARDS, DRIVE_ACTIVE, DRIVE_CAUTION, DRIVE_NO_SOURCE, DRIVE_SAFETY_STOPPED, RADAR_BREACH,
    RADAR_CAUTION, RADAR_CLEAR, Shared, spawn_auto_planner, spawn_drive_controller, spawn_imu_mcu,
    spawn_radar_mcu, spawn_teleop_override,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_motion_drive_soak(nominal_imu: u32, print_report: bool) {
    let scratch = dir("fleet-motion");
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
        "motion-health-host",
        Arc::clone(&host_stop),
        Arc::clone(&min_hb),
        sim_clk.handle(),
    );
    let sh = Arc::new(Shared::default());

    let mut mit = masters.into_iter();
    let auto_h = spawn_auto_planner(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let teleop_h = spawn_teleop_override(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let imu_h = spawn_imu_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let radar_h = spawn_radar_mcu(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let ctrl_h = spawn_drive_controller(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());

    until("all 5 boards ClockSync settled & subscribed", || {
        sh.all_ready().then_some(())
    });

    // Phase 1: Autonomous cruise (prio 1 full speed, 200 Hz IMU + 60 Hz clear radar).
    let run_t0 = Instant::now();
    sh.auto_enabled.store(true, Ordering::Release);
    sh.live.store(true, Ordering::Release);
    until("autonomous prio 1 driving at full speed", || {
        (sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_ACTIVE
            && sh.ctrl_eff_source.load(Ordering::Acquire) == 1
            && sh.ctrl_eff_vx.load(Ordering::Acquire) == 1_400
            && sh.ctrl_eff_scale_q8.load(Ordering::Acquire) == SCALE_Q8_FULL
            && sh.ctrl_imu_rx.load(Ordering::Acquire) >= nominal_imu)
            .then_some(())
    });

    // Phase 2: Teleop prio 2 preempts autonomous prio 1 (symmetrically clamped to 2000/-1200/4500).
    sh.teleop_enabled.store(true, Ordering::Release);
    until(
        "teleop prio 2 preempts autonomous with symmetric clamp",
        || {
            (sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_ACTIVE
                && sh.ctrl_eff_source.load(Ordering::Acquire) == 2
                && sh.ctrl_eff_vx.load(Ordering::Acquire) == 2_000
                && sh.ctrl_eff_vy.load(Ordering::Acquire) == -1_200
                && sh.ctrl_eff_omega.load(Ordering::Acquire) == 4_500
                && sh.ctrl_preemptions.load(Ordering::Acquire) >= 1)
                .then_some(())
        },
    );

    // Phase 3: Caution-zone proportional linear derating (962 mm -> exact 50%, scale_q8 = 128).
    sh.radar_mode.store(RADAR_CAUTION, Ordering::Release);
    until(
        "caution zone linearly derates teleop to 50% (1000, -600, 4500)",
        || {
            (sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_CAUTION
                && sh.ctrl_eff_source.load(Ordering::Acquire) == 2
                && sh.ctrl_eff_scale_q8.load(Ordering::Acquire) == 128
                && sh.ctrl_eff_vx.load(Ordering::Acquire) == 1_000
                && sh.ctrl_eff_vy.load(Ordering::Acquire) == -600
                && sh.ctrl_eff_omega.load(Ordering::Acquire) == 4_500)
                .then_some(())
        },
    );

    // Phase 4: Sudden obstacle breach (320 mm) under active full-speed teleop -> HARD (0, 0, 0)!
    sh.radar_mode.store(RADAR_BREACH, Ordering::Release);
    until(
        "hard (0, 0, 0) E-stop clamp under active full-speed teleop",
        || {
            (sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_SAFETY_STOPPED
                && sh.ctrl_eff_vx.load(Ordering::Acquire) == 0
                && sh.ctrl_eff_vy.load(Ordering::Acquire) == 0
                && sh.ctrl_eff_omega.load(Ordering::Acquire) == 0
                && sh.breach_estop_us.load(Ordering::Acquire) > 0)
                .then_some(())
        },
    );
    // Hold breach for 60 ms while full-speed teleop keeps firing: output must remain (0, 0, 0)!
    let clamps_before = sh.ctrl_safety_clamps.load(Ordering::Acquire);
    let hold_t0 = sim_clk.now_ms();
    until("hold breach 60 ms with teleop clamped to zero", || {
        (sim_clk.now_ms().wrapping_sub(hold_t0) >= 60
            && sh.ctrl_safety_clamps.load(Ordering::Acquire) > clamps_before)
            .then_some(())
    });
    assert_eq!(
        sh.ctrl_eff_gate.load(Ordering::Acquire),
        DRIVE_SAFETY_STOPPED
    );
    assert_eq!(
        (
            sh.ctrl_eff_vx.load(Ordering::Acquire),
            sh.ctrl_eff_vy.load(Ordering::Acquire),
            sh.ctrl_eff_omega.load(Ordering::Acquire),
        ),
        (0, 0, 0)
    );
    assert!(sh.ctrl_safety_clamps.load(Ordering::Acquire) > clamps_before);

    // Phase 5: Clear radar -> recover -> drop teleop (80 ms TTL handback to prio 1) -> drop auto (100 ms TTL fail-safe zero).
    sh.radar_mode.store(RADAR_CLEAR, Ordering::Release);
    until("recover from E-stop back to active teleop", || {
        (sh.ctrl_recoveries.load(Ordering::Acquire) >= 1
            && sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_ACTIVE
            && sh.ctrl_eff_source.load(Ordering::Acquire) == 2)
            .then_some(())
    });

    sh.teleop_enabled.store(false, Ordering::Release);
    until(
        "teleop TTL expires -> handback to autonomous prio 1",
        || {
            (sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_ACTIVE
                && sh.ctrl_eff_source.load(Ordering::Acquire) == 1
                && sh.ctrl_eff_vx.load(Ordering::Acquire) == 1_400
                && sh.ctrl_handbacks.load(Ordering::Acquire) >= 1)
                .then_some(())
        },
    );

    sh.auto_enabled.store(false, Ordering::Release);
    until("all sources expired -> fail-safe hard (0, 0, 0)", || {
        (sh.ctrl_eff_gate.load(Ordering::Acquire) == DRIVE_NO_SOURCE
            && sh.ctrl_eff_vx.load(Ordering::Acquire) == 0
            && sh.ctrl_eff_vy.load(Ordering::Acquire) == 0
            && sh.ctrl_eff_omega.load(Ordering::Acquire) == 0
            && sh.ctrl_expiry_zeroes.load(Ordering::Acquire) >= 1
            && min_hb.load(Ordering::Acquire) >= 2)
            .then_some(())
    });

    let wall_s = run_t0.elapsed().as_secs_f64();
    sh.stop.store(true, Ordering::Release);
    host_stop.store(true, Ordering::Release);

    let auto = auto_h.join().expect("auto");
    let teleop = teleop_h.join().expect("teleop");
    let imu = imu_h.join().expect("imu");
    let radar = radar_h.join().expect("radar");
    let ctrl = ctrl_h.join().expect("ctrl");
    let host = host_h.join().expect("host");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    let imu_lat = summarize_latencies(ctrl.imu_lat_us);
    let radar_lat = summarize_latencies(ctrl.radar_lat_us);
    let twist_lat = summarize_latencies(ctrl.twist_lat_us);
    let breach_us = sh.breach_estop_us.load(Ordering::Acquire);

    if print_report {
        println!(
            "\n=== 5-Board Autonomy + Teleop + 200 Hz IMU + Stereo Radar Safety-Gated Drive Soak ==="
        );
        println!(
            "  Run: {wall_s:.2} s | imu_tx={} imu_rx={} radar_tx={} radar_rx={} auto_tx={} teleop_tx={} twist_rx={}",
            imu.ipub.frames_sent,
            ctrl.isub.frames_ok,
            radar.rpub.frames_sent,
            ctrl.rsub.frames_ok,
            auto.tpub.frames_sent,
            teleop.tpub.frames_sent,
            ctrl.tsub.frames_ok
        );
        println!("  200 Hz IMU lat:      {imu_lat}");
        println!("  60 Hz Radar lat:     {radar_lat}");
        println!("  50 Hz Twist lat:     {twist_lat}");
        println!(
            "  SafetyGatedTwistMux: preemptions={} handbacks={} caution_evals={} safety_clamps={} expiry_zeroes={} non_zero_stopped={} | breach_estop={breach_us} us",
            ctrl.mux.preemptions,
            ctrl.mux.handbacks,
            ctrl.mux.caution_evals,
            ctrl.mux.safety_clamps,
            ctrl.mux.expiry_zeroes,
            ctrl.non_zero_while_stopped
        );
        println!(
            "  SafetyStopWatchdog:  latches={} obstacle_trips={} recoveries={} pose_to={} radar_to={}",
            ctrl.wd.estop_latches,
            ctrl.wd.obstacle_trips,
            ctrl.wd.recoveries,
            ctrl.wd.pose_timeouts,
            ctrl.wd.radar_timeouts
        );
        println!(
            "  Health: all_online={} heartbeats={:?} | teardown={teardown_ms:.1} ms",
            host.all_healthy, host.heartbeats
        );
    }

    assert_eq!(
        (
            ctrl.isub.malformed,
            ctrl.tsub.malformed,
            ctrl.rsub.malformed,
            host.malformed_health,
            ctrl.non_zero_while_stopped
        ),
        (0, 0, 0, 0, 0)
    );
    assert!(host.all_healthy && host.heartbeats.iter().all(|&h| h >= 2));
    for p in [auto.port, teleop.port, imu.port, radar.port, ctrl.port] {
        assert_eq!((p.busy_drops, p.rx_errors), (0, 0));
    }
    assert!(
        auto.clock_err_us < 50_000
            && teleop.clock_err_us < 50_000
            && imu.clock_err_us < 50_000
            && radar.clock_err_us < 50_000
            && ctrl.clock_err_us < 50_000
    );
    assert_eq!((ctrl.wd.pose_timeouts, ctrl.wd.radar_timeouts), (0, 0));
    assert!(
        ctrl.wd.estop_latches >= 1
            && ctrl.wd.obstacle_trips >= 1
            && ctrl.wd.recoveries >= 1
            && ctrl.mux.preemptions >= 1
            && ctrl.mux.handbacks >= 1
            && ctrl.mux.caution_evals >= 1
            && ctrl.mux.safety_clamps >= 2
            && ctrl.mux.expiry_zeroes >= 1
    );
    let breach_clk_us = sh.breach_estop_clk_us.load(Ordering::Acquire);
    assert!(
        breach_clk_us < 80_000,
        "breach hard-zero E-stop too slow: {breach_clk_us} us logical (wall {breach_us} us)"
    );
    td.assert_within("motion drive teardown");
}

#[test]
fn five_board_motion_drive_safety_soak() {
    run_motion_drive_soak(60, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_motion_drive_soak() {
    run_motion_drive_soak(250, true);
}
