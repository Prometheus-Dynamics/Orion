//! 5-MCU Mixed-Transport Fleet-Wide Exposure/Gain & AWB Synchronization (`"EX"`/`"EA"` v1 +
//! `ExposureSyncPublisher` + `ExposureSyncSubscriber`) + Live Coordinator Failover + Stale-Epoch &
//! CRC-Tamper Rejection + Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::exposure_sync_soak::{
    FINAL_LOCK_SETTINGS, PEER_IDS, Shared, spawn_mcu0_primary, spawn_mcu1_runner_up,
    spawn_pty_follower, spawn_tcp_follower,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_mcu0(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu0_cmd.store(val, Ordering::Release);
    until("mcu0 executes exposure command", || {
        (sh.mcu0_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn issue_mcu1(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu1_cmd.store(val, Ordering::Release);
    until("mcu1 executes exposure command", || {
        (sh.mcu1_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_exposure_sync_soak(
    phase1_updates: u32,
    clamp_updates: u32,
    phase3_updates: u32,
    faulted_updates: u32,
    min_tags: u32,
    print_report: bool,
) {
    let scratch = dir("fleet-exposure-sync");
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

    // Phase 1: Initial election -> 101 coordinator, synchronized exposure/gain/AWB lock (4/4).
    until("Phase 1: all 5 peers elect 101", || {
        (sh.all_agree_on(PEER_IDS[0]) && sh.coord_mask.load(Ordering::Acquire) == 0b00001)
            .then_some(())
    });
    let mut seq0 = 0_u32;
    for i in 1..=phase1_updates {
        seq0 += 1;
        issue_mcu0(&sh, seq0, 1);
        until("Phase 1: 4/4 Applied exposure/AWB lock", || {
            (sh.mcu0_full_applied.load(Ordering::Acquire) >= i).then_some(())
        });
    }

    // Phase 2: High-exposure/gain/AWB profile -> 3 Applied + 1 AppliedClamped on Peer 104,
    // followed by CRC-tampered EX frame -> 4/4 bad_frames rejected fail-closed!
    for i in 1..=clamp_updates {
        seq0 += 1;
        issue_mcu0(&sh, seq0, 2);
        until("Phase 2: 3 Applied + 1 AppliedClamped", || {
            (sh.mcu0_clamp_cycles.load(Ordering::Acquire) >= i).then_some(())
        });
    }
    seq0 += 1;
    issue_mcu0(&sh, seq0, 3);
    until("Phase 2: all 4 followers reject CRC-tampered EX", || {
        (sh.min_bad_frames() >= 1).then_some(())
    });

    // Phase 3: Live coordinator failover 101 -> 102 in higher epoch, new-epoch exposure lock,
    // then stale-epoch EX from deposed 101 -> 3/3 StaleEpochRejected!
    sh.failover_done_us.store(0, Ordering::Release);
    seq0 += 1;
    issue_mcu0(&sh, seq0, 4);
    until("Phase 3: instant failover to runner-up 102", || {
        (sh.followers_agree_on(PEER_IDS[1])
            && sh.coord_mask.load(Ordering::Acquire) == 0b00010
            && sh.failover_done_us.load(Ordering::Acquire) != 0)
            .then_some(())
    });
    let failover_us = sh
        .failover_done_us
        .load(Ordering::Acquire)
        .saturating_sub(sh.fault_inject_us.load(Ordering::Acquire));

    let mut seq1 = 0_u32;
    for i in 1..=phase3_updates {
        seq1 += 1;
        issue_mcu1(&sh, seq1, 1);
        until(
            "Phase 3: new-epoch 3/3 Applied under coordinator 102",
            || (sh.mcu1_full_applied.load(Ordering::Acquire) >= i).then_some(()),
        );
    }

    // Deposed 101 injects stale-epoch=1 EX -> followers 103, 104, 105 reject fail-closed!
    seq0 += 1;
    issue_mcu0(&sh, seq0, 5);
    until("Phase 3: followers reject stale-epoch EX", || {
        (sh.mcu0_stale_acks.load(Ordering::Acquire) >= 3).then_some(())
    });

    // Phase 4: Local sensor fault on USB-UART Peer 105 -> FaultedSkipped while 103 & 104 keep
    // applying, then FaultSeverity::Cleared + final unified exposure/AWB lock!
    seq0 += 1;
    issue_mcu0(&sh, seq0, 6);
    until("Phase 4: Peer 105 observes Critical fault", || {
        sh.peer4_faulted.load(Ordering::Acquire).then_some(())
    });
    for i in 1..=faulted_updates {
        seq1 += 1;
        issue_mcu1(&sh, seq1, 1);
        until(
            "Phase 4: faulted cycle 2 Applied + 1 FaultedSkipped",
            || (sh.mcu1_faulted_cycles.load(Ordering::Acquire) >= i).then_some(()),
        );
    }
    seq0 += 1;
    issue_mcu0(&sh, seq0, 7);
    until("Phase 4: Peer 105 observes FaultSeverity::Cleared", || {
        (!sh.peer4_faulted.load(Ordering::Acquire)).then_some(())
    });
    let want_final = sh.mcu1_full_applied.load(Ordering::Acquire) + 1;
    seq1 += 1;
    issue_mcu1(&sh, seq1, 2);
    until("Phase 4: final unified lock 3/3 Applied", || {
        (sh.mcu1_full_applied.load(Ordering::Acquire) >= want_final).then_some(())
    });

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
    td.assert_within("fleet exposure sync teardown");

    assert_eq!(split_brain, 0, "ZERO split-brain invariant violated!");
    assert_eq!(m0.port.busy_drops, 0);
    assert_eq!(m0.port.rx_errors, 0);
    assert_eq!(m0.exp_pub.acks_bad, 0);
    assert!(m0.exp_pub.acks_stale_epoch >= 3);
    assert_eq!(m1.port.busy_drops, 0);
    assert_eq!(m1.port.rx_errors, 0);
    assert_eq!(m1.exp_pub.acks_bad, 0);
    assert_eq!(m1.exp_sub.bad_frames, 1);
    assert_eq!(m1.tag_sub.malformed, 0);
    assert_eq!(m1.tag_sub.seq_gaps, 0);

    let mut all_delivery = m1.ex_delivery_us.clone();
    let mut all_converge = m0.converge_us.clone();
    all_converge.extend_from_slice(&m1.converge_us);
    let mut all_tags = m1.tag_lat_us.clone();
    let mut total_tags = m1.tag_sub.frames_ok;

    for (idx, f) in followers.iter().enumerate() {
        assert_eq!(f.port.busy_drops, 0, "peer {} busy_drops", f.peer_id);
        assert_eq!(f.port.rx_errors, 0, "peer {} rx_errors", f.peer_id);
        assert_eq!(f.exp_sub.bad_frames, 1, "peer {} tamper reject", f.peer_id);
        assert!(
            f.exp_sub.stale_epoch_rejected >= 1,
            "peer {} stale-epoch reject",
            f.peer_id
        );
        if idx == 1 {
            assert_eq!(
                f.exp_sub.applied_clamped, clamp_updates,
                "constrained peer 104 must report AppliedClamped"
            );
        } else {
            assert_eq!(f.exp_sub.applied_clamped, 0);
        }
        if idx == 2 {
            assert_eq!(
                f.exp_sub.faulted_skipped, faulted_updates,
                "peer 105 must report FaultedSkipped during fault window"
            );
        } else {
            assert_eq!(f.exp_sub.faulted_skipped, 0);
        }
        assert_eq!(f.final_applied.exposure_us, FINAL_LOCK_SETTINGS.exposure_us);
        assert_eq!(f.final_applied.gain_q8_8, FINAL_LOCK_SETTINGS.gain_q8_8);
        assert_eq!(f.final_applied.awb_r_q8_8, FINAL_LOCK_SETTINGS.awb_r_q8_8);
        assert_eq!(f.final_applied.awb_g_q8_8, FINAL_LOCK_SETTINGS.awb_g_q8_8);
        assert_eq!(f.final_applied.awb_b_q8_8, FINAL_LOCK_SETTINGS.awb_b_q8_8);
        assert_eq!(
            f.final_applied.anti_flicker_hz,
            FINAL_LOCK_SETTINGS.anti_flicker_hz
        );
        assert!(f.final_applied.epoch >= 2);
        assert_eq!(f.tag_sub.malformed, 0);
        assert_eq!(f.tag_sub.seq_gaps, 0);
        total_tags += f.tag_sub.frames_ok;
        all_delivery.extend_from_slice(&f.ex_delivery_us);
        all_tags.extend_from_slice(&f.tag_lat_us);
    }

    if print_report {
        let del_sum = summarize_latencies(all_delivery);
        let conv_sum = summarize_latencies(all_converge);
        let tag_sum = summarize_latencies(all_tags);
        println!("\n=== 5-MCU Exposure/Gain & AWB Synchronization + Failover (EX/EA v1) Soak ===");
        println!(
            "Elapsed: {:.2}s | failover_101_to_102: {failover_us} us | split_brain: {split_brain} | clamped_acks: {} | stale_epoch_rej: {} | faulted_skip: {} | tamper_rej: 4/4 | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            m0.exp_pub.acks_clamped,
            m0.exp_pub.acks_stale_epoch,
            m1.exp_pub.acks_faulted,
            teardown_ms,
        );
        println!("EX Wire Delivery (Urgent Broadcast):        {del_sum}");
        println!("Fleet Exposure/AWB Lock Convergence (EX+EA):{conv_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_sum}");
        println!(
            "Hygiene: 0 split_brain, 0 acks_bad, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors, final_lock=({}us, gain={}, awb=({},{},{}), {}Hz)",
            FINAL_LOCK_SETTINGS.exposure_us,
            FINAL_LOCK_SETTINGS.gain_q8_8,
            FINAL_LOCK_SETTINGS.awb_r_q8_8,
            FINAL_LOCK_SETTINGS.awb_g_q8_8,
            FINAL_LOCK_SETTINGS.awb_b_q8_8,
            FINAL_LOCK_SETTINGS.anti_flicker_hz,
        );
    }
}

#[test]
fn five_mcu_exposure_awb_sync_failover_clamp_stale_tamper_and_60hz_tags() {
    run_exposure_sync_soak(4, 2, 4, 2, 16, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_exposure_awb_sync_and_failover_soak() {
    run_exposure_sync_soak(25, 8, 25, 10, 80, true);
}
