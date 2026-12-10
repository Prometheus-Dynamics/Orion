//! 5-MCU Mixed-Transport Staged Canary-then-Fleet OTA Rollout & Trial-Boot Health Consensus
//! (`"OR"`/`"OA"` v1 + `FleetOtaRolloutCoordinator` + `OtaRolloutSubscriber`) + Live Mid-Rollout
//! Coordinator Failover + Canary Camera-Fault Auto Fleet-Wide Rollback + Concurrent 60 Hz
//! Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::ota_rollout_soak::{
    PEER_IDS, RELEASE_2, Shared, spawn_mcu0_primary, spawn_mcu1_runner_up, spawn_pty_follower,
    spawn_tcp_follower,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_mcu0(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu0_cmd.store(val, Ordering::Release);
    until("mcu0 executes rollout command", || {
        (sh.mcu0_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn issue_mcu1(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu1_cmd.store(val, Ordering::Release);
    until("mcu1 executes rollout command", || {
        (sh.mcu1_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_ota_rollout_soak(
    extra_clean_rollouts: u32,
    extra_abort_rollouts: u32,
    min_tags: u32,
    print_report: bool,
) {
    let scratch = dir("fleet-ota-rollout");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    sh.mcu1_next_rid.store(3, Ordering::Release);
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

    // Phase 1: Initial election -> 101 coordinator + clean Rollout #1 (Canary -> Fleet -> Commit)!
    until("Phase 1: all 5 peers elect 101", || {
        (sh.all_agree_on(PEER_IDS[0]) && sh.coord_mask.load(Ordering::Acquire) == 0b00001)
            .then_some(())
    });
    let mut seq0 = 1_u32;
    issue_mcu0(&sh, seq0, 1);
    until("Phase 1: Rollout #1 commits across all 3 followers", || {
        (sh.mcu0_commits.load(Ordering::Acquire) >= 1 && sh.min_follower_commits() >= 1)
            .then_some(())
    });

    // Phase 2: Mid-rollout coordinator failover (101 -> 102) during Rollout #2!
    // Hold non-canary healthy ticks so failover occurs strictly mid-rollout during Fleet phase.
    sh.hold_non_canary_ticks.store(true, Ordering::Release);
    seq0 += 1;
    issue_mcu0(&sh, seq0, 2);
    until(
        "Phase 2: Canary 103 confirms & MCU 0 advances Rollout #2 to Fleet",
        || {
            (sh.mcu0_fleet_advances.load(Ordering::Acquire) >= 2
                && sh.follower_trials[1].load(Ordering::Acquire) >= 2
                && sh.follower_trials[2].load(Ordering::Acquire) >= 2)
                .then_some(())
        },
    );

    // Inject Critical fault on coordinator 101 -> instant failover to runner-up 102!
    sh.failover_done_us.store(0, Ordering::Release);
    seq0 += 1;
    issue_mcu0(&sh, seq0, 3);
    until("Phase 2: instant failover 101 -> 102 mid-rollout", || {
        (sh.followers_agree_on(PEER_IDS[1])
            && sh.coord_mask.load(Ordering::Acquire) == 0b00010
            && sh.failover_done_us.load(Ordering::Acquire) != 0)
            .then_some(())
    });
    let failover_us = sh
        .failover_done_us
        .load(Ordering::Acquire)
        .saturating_sub(sh.fault_inject_us.load(Ordering::Acquire));

    // MCU 1 adopts Rollout #2 in Fleet phase under epoch >= 2; release non-canary ticks -> Commit!
    let mut seq1 = 1_u32;
    issue_mcu1(&sh, seq1, 1);
    sh.hold_non_canary_ticks.store(false, Ordering::Release);
    until(
        "Phase 2: Rollout #2 commits cleanly under new coordinator 102",
        || {
            (sh.mcu1_commits.load(Ordering::Acquire) >= 1 && sh.min_follower_commits() >= 2)
                .then_some(())
        },
    );

    // Deposed 101 injects stale-epoch OR + CRC-tampered OR -> all 3 followers reject fail-closed!
    seq0 += 1;
    issue_mcu0(&sh, seq0, 4);
    seq0 += 1;
    issue_mcu0(&sh, seq0, 5);
    until(
        "Phase 2: all 3 followers reject stale-epoch & CRC-tampered OR",
        || (sh.min_follower_stale() >= 1 && sh.min_follower_bad() >= 1).then_some(()),
    );

    // Phase 3: Canary camera-fault (CsiTimeout Critical) triggers automatic fleet-wide
    // AbortRollback without non-canary peers ever trial-booting the bad release!
    let total_aborts = 1 + extra_abort_rollouts;
    for ab in 1..=total_aborts {
        let prev_canary_trials = sh.follower_trials[0].load(Ordering::Acquire);
        sh.hold_canary_ticks.store(true, Ordering::Release);
        seq1 += 1;
        issue_mcu1(&sh, seq1, 2);
        until(
            "Phase 3: Canary 103 enters TrialPending for bad release",
            || (sh.follower_trials[0].load(Ordering::Acquire) > prev_canary_trials).then_some(()),
        );
        seq0 += 1;
        issue_mcu0(&sh, seq0, 6); // Inject Critical CsiTimeout on canary 103!
        until("Phase 3: Fleet-wide AbortRollback converges", || {
            (sh.mcu1_aborts.load(Ordering::Acquire) >= ab
                && sh.mcu1_rollback_converged.load(Ordering::Acquire) >= ab)
                .then_some(())
        });
        // Clear canary camera fault cleanly before next rollout.
        seq0 += 1;
        issue_mcu0(&sh, seq0, 7);
        until("Phase 3: Canary 103 clears camera fault", || {
            (sh.canary_fault_cleared.load(Ordering::Acquire) >= ab).then_some(())
        });
        sh.hold_canary_ticks.store(false, Ordering::Release);
    }

    // Phase 4: Optional extra clean Canary -> Fleet -> Commit rollouts (for release stats).
    let mut expected_final_hash = RELEASE_2;
    for c in 0..extra_clean_rollouts {
        let next_rid = sh.mcu1_next_rid.load(Ordering::Acquire);
        expected_final_hash = 0xEEEE_0000 + u64::from(next_rid);
        let want_m1 = c + 2;
        let want_commits = c + 3;
        seq1 += 1;
        issue_mcu1(&sh, seq1, 3);
        until("Phase 4: extra clean rollout commits across fleet", || {
            (sh.mcu1_commits.load(Ordering::Acquire) >= want_m1
                && sh.min_follower_commits() >= want_commits)
                .then_some(())
        });
    }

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
    td.assert_within("fleet ota rollout teardown");

    assert_eq!(split_brain, 0, "ZERO split-brain invariant violated!");
    assert_eq!(m0.port.busy_drops, 0);
    assert_eq!(m0.port.rx_errors, 0);
    assert_eq!(m0.coord.acks_bad, 0);
    assert_eq!(m1.port.busy_drops, 0);
    assert_eq!(m1.port.rx_errors, 0);
    assert_eq!(m1.coord.acks_bad, 0);
    assert_eq!(m1.coord.rollouts_aborted, total_aborts);
    assert_eq!(m1.coord.rollouts_committed, 1 + extra_clean_rollouts);
    assert_eq!(m1.tag_sub.malformed, 0);
    assert_eq!(m1.tag_sub.seq_gaps, 0);

    let expected_clean_total = 2 + extra_clean_rollouts;
    let mut all_or = Vec::new();
    let mut all_clean = m0.clean_rollout_us.clone();
    all_clean.extend_from_slice(&m1.clean_rollout_us);
    let mut all_tags = m1.tag_lat_us.clone();
    let mut total_tags = m1.tag_sub.frames_ok;

    for (idx, f) in followers.iter().enumerate() {
        assert_eq!(f.port.busy_drops, 0, "peer {} busy_drops", f.peer_id);
        assert_eq!(f.port.rx_errors, 0, "peer {} rx_errors", f.peer_id);
        assert_eq!(f.sub.bad_frames, 1, "peer {} tamper reject", f.peer_id);
        assert!(
            f.sub.stale_epoch_rejected >= 1,
            "peer {} stale-epoch reject",
            f.peer_id
        );
        assert_eq!(f.sub.commits_applied, expected_clean_total);
        assert_eq!(f.final_committed_hash, expected_final_hash);
        if idx == 0 {
            // Canary ran all clean rollouts + all aborted canary trials.
            assert_eq!(f.sub.trials_started, expected_clean_total + total_aborts);
        } else {
            // Non-canary followers NEVER booted ANY aborted bad release!
            assert_eq!(
                f.sub.trials_started, expected_clean_total,
                "non-canary peer {} must never trial-boot aborted bad release!",
                f.peer_id
            );
        }
        assert_eq!(f.tag_sub.malformed, 0);
        assert_eq!(f.tag_sub.seq_gaps, 0);
        total_tags += f.tag_sub.frames_ok;
        all_or.extend_from_slice(&f.or_delivery_us);
        all_tags.extend_from_slice(&f.tag_lat_us);
    }

    if print_report {
        let or_sum = summarize_latencies(all_or);
        let clean_sum = summarize_latencies(all_clean);
        let ab_sum = summarize_latencies(m1.abort_rollback_us);
        let tag_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU Staged Canary-then-Fleet OTA Rollout & Trial-Boot Consensus (OR/OA v1) Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | mid_rollout_failover_101_to_102: {failover_us} us | split_brain: {split_brain} | committed_rollouts: {expected_clean_total} | canary_fault_aborts: {total_aborts} | non_canary_bad_boots: 0 | stale_rej: 3/3 | tamper_rej: 3/3 | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            teardown_ms,
        );
        println!("OR Directive Delivery (Urgent Broadcast):   {or_sum}");
        println!("Clean Canary->Fleet->Commit Rollout:        {clean_sum}");
        println!("Canary Fault -> Fleet AbortRollback:        {ab_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_sum}");
        println!(
            "Hygiene: 0 split_brain, 0 acks_bad, 0 non_canary_bad_boots, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors, final_release=0x{expected_final_hash:08X}"
        );
    }
}

#[test]
fn five_mcu_canary_fleet_ota_rollout_mid_failover_and_camera_fault_auto_rollback() {
    run_ota_rollout_soak(0, 0, 16, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_canary_fleet_ota_rollout_and_failover_soak() {
    run_ota_rollout_soak(12, 5, 60, true);
}
