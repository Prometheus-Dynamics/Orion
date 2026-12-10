//! 5-MCU Mixed-Transport `FleetVisionSync` (`"VS"`/`"VA"` v1 + `FleetVisionTracker` +
//! `FleetVisionSync`) + Worst-Node Tracking + Stale-Node Pruning + Out-of-Order/Dup Rejection +
//! Live Coordinator Failover + Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::vision_sync_soak::{
    NODE_DET_MAX, NODE_LOOP_MAX, PEER_IDS, Shared, spawn_mcu0_primary, spawn_mcu1_runner_up,
    spawn_pty_follower, spawn_tcp_follower,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_mcu0(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu0_cmd.store(val, Ordering::Release);
    until("mcu0 executes vision_sync command", || {
        (sh.mcu0_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_vision_sync_soak(min_post_failover_vs: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-vision-sync");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let m0_h = spawn_mcu0_primary(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let m1_h = spawn_mcu1_runner_up(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f0_h = spawn_tcp_follower(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f1_h = spawn_tcp_follower(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f2_h = spawn_pty_follower(2, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: Elect 101 -> verify all 3 followers tracked with exact worst-node loop_max & det_max!
    until("Phase 1: all 5 peers elect 101", || {
        (sh.all_agree_on(PEER_IDS[0]) && sh.coord_mask.load(Ordering::Acquire) == 0b00001)
            .then_some(())
    });
    until(
        "Phase 1: coordinator tracks all 3 nodes with exact worst loop & det",
        || {
            (sh.mcu0_active.load(Ordering::Acquire) == 3
                && sh.mcu0_pose_valid.load(Ordering::Acquire) == 2
                && sh.mcu0_worst_loop.load(Ordering::Acquire) == NODE_LOOP_MAX[2]
                && sh.mcu0_worst_det.load(Ordering::Acquire) == NODE_DET_MAX[1]
                && sh.mcu0_union_tags.load(Ordering::Acquire) == 0b0111)
                .then_some(())
        },
    );

    // Phase 2: Inject duplicate + out-of-order + CRC-tampered VS probes -> rejected cleanly!
    sh.f0_cmd.store(1, Ordering::Release);
    until("Phase 2: f0 emits dup/ooo/tampered VS probes", || {
        (sh.f0_cmd_ack.load(Ordering::Acquire) == 1).then_some(())
    });
    until(
        "Phase 2: coordinator rejects dup/ooo (>=2) and bad CRC (>=1)",
        || {
            (sh.mcu0_ooo_dup.load(Ordering::Acquire) >= 2
                && sh.mcu0_bad_vs.load(Ordering::Acquire) >= 1)
                .then_some(())
        },
    );

    // Phase 3: Silence USB-UART Peer 105 (worst loop 14_800 us) -> stale-node pruning drops
    // active_nodes 3 -> 2 and worst_loop_max_us 14_800 -> 10_200, then resume!
    sh.silence_peer4.store(true, Ordering::Release);
    until(
        "Phase 3: coordinator prunes stale Peer 105 & recomputes worst_loop",
        || {
            (sh.mcu0_pruned.load(Ordering::Acquire) >= 1
                && sh.mcu0_active.load(Ordering::Acquire) == 2
                && sh.mcu0_worst_loop.load(Ordering::Acquire) == NODE_LOOP_MAX[1])
                .then_some(())
        },
    );
    sh.silence_peer4.store(false, Ordering::Release);
    until("Phase 3: Peer 105 rejoins active fleet tracker", || {
        (sh.mcu0_active.load(Ordering::Acquire) == 3
            && sh.mcu0_worst_loop.load(Ordering::Acquire) == NODE_LOOP_MAX[2])
            .then_some(())
    });

    // Phase 4: Live coordinator failover 101 -> 102 + stale-epoch & tampered VA rejection +
    // continued real-time vision sync under new coordinator 102!
    sh.failover_done_us.store(0, Ordering::Release);
    issue_mcu0(&sh, 1, 1);
    until("Phase 4: instant failover 101 -> 102", || {
        (sh.followers_agree_on(PEER_IDS[1])
            && sh.coord_mask.load(Ordering::Acquire) == 0b00010
            && sh.failover_done_us.load(Ordering::Acquire) != 0)
            .then_some(())
    });
    let failover_us = sh
        .failover_done_us
        .load(Ordering::Acquire)
        .saturating_sub(sh.fault_inject_us.load(Ordering::Acquire));

    issue_mcu0(&sh, 2, 2); // Stale-epoch VA (epoch=1)
    issue_mcu0(&sh, 3, 3); // CRC-tampered VA
    until(
        "Phase 4: all 3 followers reject stale-epoch & tampered VA",
        || (sh.min_follower_stale_va() >= 1 && sh.min_follower_bad_va() >= 1).then_some(()),
    );
    until(
        "Phase 4: new coordinator 102 tracks all 3 nodes & target VS count",
        || {
            (sh.mcu1_active.load(Ordering::Acquire) == 3
                && sh.mcu1_pose_valid.load(Ordering::Acquire) == 2
                && sh.mcu1_worst_loop.load(Ordering::Acquire) == NODE_LOOP_MAX[2]
                && sh.mcu1_worst_det.load(Ordering::Acquire) == NODE_DET_MAX[1]
                && sh.mcu1_announces_ok.load(Ordering::Acquire) >= min_post_failover_vs)
                .then_some(())
        },
    );

    until("60 Hz detections target reached across all 4 peers", || {
        (sh.min_tags_ok() >= min_tags).then_some(())
    });

    let run_elapsed = run_t0.elapsed();
    let split_brain = sh.split_brain_ticks.load(Ordering::Acquire);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let m0 = m0_h.join().expect("m0 join");
    let m1 = m1_h.join().expect("m1 join");
    let followers = [
        f0_h.join().expect("f0 join"),
        f1_h.join().expect("f1 join"),
        f2_h.join().expect("f2 join"),
    ];
    drop(sim_clk);
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet vision sync teardown");

    assert_eq!(split_brain, 0, "ZERO split-brain invariant violated!");
    assert_eq!(m0.port.busy_drops, 0);
    assert_eq!(m0.port.rx_errors, 0);
    assert_eq!(m0.tracker.bad_frames, 1);
    assert!(m0.tracker.rejected_ooo_dup >= 2);
    assert!(m0.tracker.stale_nodes_pruned >= 1);
    assert_eq!(m1.port.busy_drops, 0);
    assert_eq!(m1.port.rx_errors, 0);
    assert_eq!(m1.tracker.bad_frames, 0);
    assert_eq!(m1.tag_sub.malformed, 0);
    assert_eq!(m1.tag_sub.seq_gaps, 0);

    let mut all_vs = m0.vs_delivery_us.clone();
    all_vs.extend_from_slice(&m1.vs_delivery_us);
    let mut all_rtt = Vec::new();
    let mut all_tags = m1.tag_lat_us.clone();
    let mut total_tags = m1.tag_sub.frames_ok;
    for f in &followers {
        assert_eq!(f.port.busy_drops, 0, "peer {} busy_drops", f.peer_id);
        assert_eq!(f.port.rx_errors, 0, "peer {} rx_errors", f.peer_id);
        assert_eq!(f.client.acks_bad, 1, "peer {} tampered VA", f.peer_id);
        assert!(
            f.client.acks_stale_epoch >= 1,
            "peer {} stale VA",
            f.peer_id
        );
        assert_eq!(f.tag_sub.malformed, 0);
        assert_eq!(f.tag_sub.seq_gaps, 0);
        total_tags += f.tag_sub.frames_ok;
        all_rtt.extend_from_slice(&f.vs_va_rtt_us);
        all_tags.extend_from_slice(&f.tag_lat_us);
    }

    if print_report {
        let vs_sum = summarize_latencies(all_vs);
        let rtt_sum = summarize_latencies(all_rtt);
        let tag_sum = summarize_latencies(all_tags);
        println!("\n=== 5-MCU FleetVisionSync (VS/VA v1) + Stale Pruning + Failover Soak ===");
        println!(
            "Elapsed: {:.2}s | failover_101_to_102: {failover_us} us | split_brain: {split_brain} | announces_ok: {} | dup_ooo_rej: {} | stale_pruned: {} | vs_tamper_rej: 1 | va_stale_rej: 3/3 | va_tamper_rej: 3/3 | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            m0.tracker.announces_ok + m1.tracker.announces_ok,
            m0.tracker.rejected_ooo_dup + m1.tracker.rejected_ooo_dup,
            m0.tracker.stale_nodes_pruned + m1.tracker.stale_nodes_pruned,
            teardown_ms,
        );
        println!("VS Telemetry Delivery (40 Hz Urgent):       {vs_sum}");
        println!("VisionSync Round-Trip (VS + VA):            {rtt_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_sum}");
        println!(
            "Hygiene: 0 split_brain, worst_loop_max={}us, worst_det_max={}us, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors",
            NODE_LOOP_MAX[2], NODE_DET_MAX[1],
        );
    }
}

#[test]
fn five_mcu_fleet_vision_sync_worst_node_stale_prune_ooo_failover_and_60hz_tags() {
    run_vision_sync_soak(6, 16, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_vision_sync_soak() {
    run_vision_sync_soak(90, 90, true);
}
