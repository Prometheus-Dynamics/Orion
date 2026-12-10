//! 5-MCU Mixed-Transport 60 Hz Fused 3D Pose Consensus (`"FP"` v1 + `FleetPoseAggregator`)
//! & Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::fused_pose_soak::{
    Shared, spawn_fusion_host, spawn_pty_pose_peer, spawn_tcp_pose_peer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_fused_pose_soak(min_fusions: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-fused-pose");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let host_h = spawn_fusion_host(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p0_h = spawn_tcp_pose_peer(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p1_h = spawn_tcp_pose_peer(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p2_h = spawn_tcp_pose_peer(2, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p3_h = spawn_pty_pose_peer(3, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);
    until(
        "fleet fuses 60 Hz poses while rejecting ambiguity/outlier/stale/faulted probes and streaming 60 Hz tags",
        || {
            (sh.fusions_ok.load(Ordering::Acquire) >= min_fusions
                && sh.rej_ambiguous.load(Ordering::Acquire) >= 1
                && sh.rej_outliers.load(Ordering::Acquire) >= 1
                && sh.rej_stale.load(Ordering::Acquire) >= 1
                && sh.rej_faulted.load(Ordering::Acquire) >= 1
                && sh.fault_cleared.load(Ordering::Acquire)
                && sh.min_tags_ok() >= min_tags)
                .then_some(())
        },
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
    td.assert_within("fleet fused pose teardown");

    assert_eq!(host.port.busy_drops, 0, "host busy_drops");
    assert_eq!(host.port.rx_errors, 0, "host rx_errors");
    assert_eq!(host.agg.obs_malformed, 0, "host malformed pose obs");
    assert_eq!(
        host.consensus_bound_violations, 0,
        "consensus pose exceeded tight position/quaternion error bound (max_pos_err={} um, max_quat_err={})",
        host.max_pos_err_um, host.max_quat_err_q15
    );
    assert!(host.agg.fusions_ok >= min_fusions);
    assert!(host.agg.rejected_ambiguous >= 1, "ambiguity rejections");
    assert!(host.agg.rejected_outliers >= 1, "outlier rejections");
    assert!(host.agg.rejected_stale >= 1, "stale rejections");
    assert!(host.agg.rejected_faulted >= 1, "faulted rejections");

    let mut all_tags = Vec::new();
    let mut total_tags = 0_u32;
    for p in &peers {
        assert_eq!(p.port.busy_drops, 0, "peer {} busy_drops", p.node_id);
        assert_eq!(p.port.rx_errors, 0, "peer {} rx_errors", p.node_id);
        assert_eq!(p.tag_sub.malformed, 0, "peer {} malformed tags", p.node_id);
        assert_eq!(p.tag_sub.seq_gaps, 0, "peer {} tag seq gaps", p.node_id);
        assert!(p.tag_sub.frames_ok >= min_tags);
        total_tags += p.tag_sub.frames_ok;
        all_tags.extend_from_slice(&p.tag_lat_us);
    }

    if print_report {
        let obs_sum = summarize_latencies(host.all_obs_lat_us);
        let tcp_sum = summarize_latencies(host.tcp_obs_lat_us);
        let pty_sum = summarize_latencies(host.pty_obs_lat_us);
        let tag_sum = summarize_latencies(all_tags);
        println!("\n=== 5-MCU 60 Hz Fused 3D Pose Consensus (FP v1) & 60 Hz Detections Soak ===");
        println!(
            "Elapsed: {:.2}s | fusions_ok: {} | rej(amb={}, outlier={}, stale={}, faulted={}) | max_err: {} um / {} Q15 | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            host.agg.fusions_ok,
            host.agg.rejected_ambiguous,
            host.agg.rejected_outliers,
            host.agg.rejected_stale,
            host.agg.rejected_faulted,
            host.max_pos_err_um,
            host.max_quat_err_q15,
            teardown_ms,
        );
        println!("Pose Obs Delivery (All 4 Peers):            {obs_sum}");
        println!("Pose Obs TCP Peers (USB-NCM + 2x Wi-Fi):    {tcp_sum}");
        println!("Pose Obs USB-UART/PTY COBS Peer:            {pty_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_sum}");
        println!(
            "Hygiene: 0 malformed_obs, 0 consensus_bound_violations, 0 tag_seq_gaps, 0 malformed_tags, 0 busy_drops, 0 rx_errors"
        );
    }
}

#[test]
fn five_mcu_60hz_fused_pose_consensus_rejects_ambiguous_outlier_stale_faulted_with_60hz_tags() {
    run_fused_pose_soak(120, 36, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_60hz_fused_pose_consensus_and_tags_soak() {
    run_fused_pose_soak(320, 80, true);
}
