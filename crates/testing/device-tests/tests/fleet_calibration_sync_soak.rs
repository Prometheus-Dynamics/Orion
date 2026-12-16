//! 5-MCU Mixed-Transport Fleet Calibration Sync (`"CB"` v1 / `"CA"` v1: multi-camera intrinsics
//! & camera-to-body extrinsics, selective unicast retry on wire drop, monotonic anti-rollback
//! `StaleIgnored`, physically invalid `RejectedInvalid`) + Concurrent 60 Hz Detections
//! (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::calibration_soak::{
    PEERS, Shared, spawn_calib_host, spawn_pty_peer, spawn_tcp_peer,
};
use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_calibration_soak(valid_pairs: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-calibration-sync");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let host_h = spawn_calib_host(tcp_addr, valid_pairs, Arc::clone(&sh), sim_clk.handle());
    let p0_h = spawn_tcp_peer(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p1_h = spawn_tcp_peer(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p2_h = spawn_tcp_peer(2, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p3_h = spawn_pty_peer(3, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);
    until(
        "all 4 peers complete multi-camera calibration rollouts, reject stale/invalid probes, and stream 60 Hz tags",
        || (sh.host_done.load(Ordering::Acquire) && sh.min_tags_ok() >= min_tags).then_some(()),
    );

    let run_elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let host = host_h.join().expect("host join");
    let peers = [
        p0_h.join().expect("p0 join"),
        p1_h.join().expect("p1 join"),
        p2_h.join().expect("p2 join"),
        p3_h.join().expect("p3 join"),
    ];
    drop(sim_clk);
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet calibration sync teardown");

    let expected_steps = (valid_pairs as usize) * 2 + 4;
    let expected_applied_per_peer = valid_pairs * 2 + 1;
    assert_eq!(host.port.busy_drops, 0, "host busy_drops");
    assert_eq!(host.port.rx_errors, 0, "host rx_errors");
    assert_eq!(host.calib_pub.acks_bad, 0, "host bad ACKs");
    assert_eq!(host.steps_completed, expected_steps);
    assert_eq!(host.calib_pub.injected_drops, 1);
    assert!(
        host.calib_pub.selective_retries >= 2,
        "expected selective unicast retries after broadcast drop and peer-1 drop"
    );
    assert_eq!(
        host.stale_acks_total, PEERS,
        "all 4 peers must reply StaleIgnored to rollback attempt"
    );
    assert_eq!(
        host.rejected_invalid_acks_total,
        PEERS * 2,
        "all 4 peers must reply RejectedInvalid to both fx=0 and non-unit quaternion"
    );

    let mut all_calib = Vec::new();
    let mut tcp_calib = Vec::new();
    let mut pty_calib = Vec::new();
    let mut all_tags = Vec::new();
    let mut total_tags = 0_u32;

    for (idx, p) in peers.iter().enumerate() {
        assert_eq!(p.port.busy_drops, 0, "peer {} busy_drops", p.node_id);
        assert_eq!(p.port.rx_errors, 0, "peer {} rx_errors", p.node_id);
        assert_eq!(p.calib_sub.bad_crc, 0, "peer {} bad_crc", p.node_id);
        assert_eq!(
            p.calib_sub.applied, expected_applied_per_peer,
            "peer {} applied count",
            p.node_id
        );
        assert_eq!(
            p.calib_sub.stale_ignored, 1,
            "peer {} stale_ignored count",
            p.node_id
        );
        assert_eq!(
            p.calib_sub.rejected_invalid, 2,
            "peer {} rejected_invalid count",
            p.node_id
        );
        assert_eq!(
            p.active_cam0,
            Some((host.final_cam0_seq, host.final_cam0_crc)),
            "peer {} final cam0 calibration",
            p.node_id
        );
        assert_eq!(
            p.active_cam1,
            Some((host.final_cam1_seq, host.final_cam1_crc)),
            "peer {} final cam1 calibration",
            p.node_id
        );
        if idx == 1 {
            assert!(
                p.simulated_peer_drop,
                "peer 1 must have executed simulated drop"
            );
        } else {
            assert!(
                p.calib_sub.other_target_ignored >= 1,
                "peer {} should ignore unicast retry addressed to peer 1",
                p.node_id
            );
        }
        assert_eq!(p.tag_sub.malformed, 0, "peer {} malformed tags", p.node_id);
        assert_eq!(p.tag_sub.seq_gaps, 0, "peer {} tag seq gaps", p.node_id);
        assert!(p.tag_sub.frames_ok >= min_tags);

        total_tags += p.tag_sub.frames_ok;
        all_calib.extend_from_slice(&p.calib_lat_us);
        all_tags.extend_from_slice(&p.tag_lat_us);
        if idx < 3 {
            tcp_calib.extend_from_slice(&p.calib_lat_us);
        } else {
            pty_calib.extend_from_slice(&p.calib_lat_us);
        }
    }

    if print_report {
        let c_sum = summarize_latencies(all_calib);
        let tcp_sum = summarize_latencies(tcp_calib);
        let pty_sum = summarize_latencies(pty_calib);
        let conv_sum = summarize_latencies(host.rollout_converge_lat_us);
        let t_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU Multi-Camera Fleet Calibration Sync (CB/CA v1) & 60 Hz Detections Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | rollouts: {} valid (4/4 converged) + 1 stale rollback (4/4 StaleIgnored) + 2 invalid physics (8/8 RejectedInvalid) | selective_retries: {} | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            expected_applied_per_peer,
            host.calib_pub.selective_retries,
            teardown_ms,
        );
        println!("Calib Frame Delivery (All 4 Peers):         {c_sum}");
        println!("Calib Frame TCP Peers (USB-NCM + 2x Wi-Fi): {tcp_sum}");
        println!("Calib Frame USB-UART/PTY COBS Peer:         {pty_sum}");
        println!("Fleet 4/4 Rollout Convergence (w/ Retry):   {conv_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {t_sum}");
        println!(
            "Hygiene: 0 bad_crc, 0 tag_seq_gaps, 0 malformed_tags, 0 busy_drops, 0 rx_errors, 4/4 StaleIgnored, 8/8 RejectedInvalid"
        );
    }
}

#[test]
fn five_mcu_fleet_calibration_sync_with_retry_anti_rollback_invalid_guard_and_60hz_tags() {
    run_calibration_soak(2, 12, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_calibration_sync_and_60hz_tags_soak() {
    run_calibration_soak(15, 60, true);
}
