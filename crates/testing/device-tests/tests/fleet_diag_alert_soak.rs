//! 5-MCU Mixed-Transport Diagnostic Alert & NVRAM Crash-Breadcrumb Aggregation
//! (`"AL"`/`"AA"` v1 + `FleetAlertAggregator` + `AlertReporter`) + Live Coordinator Failover +
//! Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_device_topics::{AlertSeverity, CrashKind, DIAG_ACTION_NONE};
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::diag_alert_soak::{
    CRIT_ACTIONS, PEER_IDS, Shared, spawn_mcu0_primary, spawn_mcu1_runner_up, spawn_pty_follower,
    spawn_tcp_follower,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_mcu0(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu0_cmd.store(val, Ordering::Release);
    until("mcu0 executes diag command", || {
        (sh.mcu0_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn issue_follower(sh: &Shared, fidx: usize, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.follower_cmd[fidx].store(val, Ordering::Release);
    until("follower executes diag command", || {
        (sh.follower_cmd_ack[fidx].load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_diag_alert_soak(cycles_after_failover: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-diag-alert");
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

    // Phase 1: Elect 101 -> inject Camera Fault (103), WDT Crash Breadcrumb (104), and Thermal
    // Critical (105 over USB-UART PTY) -> verify immediate isolation + HaltOta + clean recovery!
    until("Phase 1: all 5 peers elect 101", || {
        (sh.all_agree_on(PEER_IDS[0]) && sh.coord_mask.load(Ordering::Acquire) == 0b00001)
            .then_some(())
    });

    let mut fseq = [0_u32; 3];
    for (fidx, seq) in fseq.iter_mut().enumerate() {
        *seq += 1;
        let prev_acks = sh.follower_ack_cnt[fidx].load(Ordering::Acquire);
        issue_follower(&sh, fidx, *seq, 1);
        until(
            "Phase 1: Critical/Fatal alert isolated & HaltOta ACKed",
            || {
                (sh.follower_ack_cnt[fidx].load(Ordering::Acquire) > prev_acks
                    && sh.follower_action_flags[fidx].load(Ordering::Acquire)
                        == u32::from(CRIT_ACTIONS))
                .then_some(())
            },
        );
    }
    until(
        "Phase 1: coordinator sees Fatal + all 3 peers isolated",
        || {
            (sh.mcu0_worst.load(Ordering::Acquire) == AlertSeverity::Fatal as u32
                && sh.mcu0_isolated_mask.load(Ordering::Acquire) == 0b0111)
                .then_some(())
        },
    );
    // Clean recovery on all 3 peers!
    for (fidx, seq) in fseq.iter_mut().enumerate() {
        *seq += 1;
        let prev_acks = sh.follower_ack_cnt[fidx].load(Ordering::Acquire);
        issue_follower(&sh, fidx, *seq, 2);
        until("Phase 1: peer recovery ACKed", || {
            (sh.follower_ack_cnt[fidx].load(Ordering::Acquire) > prev_acks).then_some(())
        });
    }
    until("Phase 1: coordinator restores fleet health to None", || {
        (sh.mcu0_worst.load(Ordering::Acquire) == AlertSeverity::None as u32
            && sh.mcu0_isolated_mask.load(Ordering::Acquire) == 0)
            .then_some(())
    });

    // Phase 2: Live coordinator failover 101 -> 102 + stale-epoch & CRC-tampered AA rejection!
    sh.failover_done_us.store(0, Ordering::Release);
    issue_mcu0(&sh, 1, 1);
    until("Phase 2: instant failover 101 -> 102", || {
        (sh.followers_agree_on(PEER_IDS[1])
            && sh.coord_mask.load(Ordering::Acquire) == 0b00010
            && sh.failover_done_us.load(Ordering::Acquire) != 0)
            .then_some(())
    });
    let failover_us = sh
        .failover_done_us
        .load(Ordering::Acquire)
        .saturating_sub(sh.fault_inject_us.load(Ordering::Acquire));

    issue_mcu0(&sh, 2, 2); // Stale-epoch AA (epoch=1)
    issue_mcu0(&sh, 3, 3); // CRC-tampered AA
    until(
        "Phase 2: all 3 followers reject stale-epoch & tampered AA",
        || (sh.min_follower_stale() >= 1 && sh.min_follower_bad() >= 1).then_some(()),
    );

    // Phase 3: Repeated Critical/Fatal escalation + recovery cycles under new coordinator 102!
    for _ in 0..cycles_after_failover {
        for (fidx, seq) in fseq.iter_mut().enumerate() {
            *seq += 1;
            let prev_acks = sh.follower_ack_cnt[fidx].load(Ordering::Acquire);
            issue_follower(&sh, fidx, *seq, 1);
            until(
                "Phase 3: Critical/Fatal ACKed by new coordinator 102",
                || {
                    (sh.follower_ack_cnt[fidx].load(Ordering::Acquire) > prev_acks
                        && sh.follower_action_flags[fidx].load(Ordering::Acquire)
                            == u32::from(CRIT_ACTIONS))
                    .then_some(())
                },
            );
        }
        until(
            "Phase 3: coordinator 102 sees Fatal + all 3 peers isolated",
            || {
                (sh.mcu1_worst.load(Ordering::Acquire) == AlertSeverity::Fatal as u32
                    && sh.mcu1_isolated_mask.load(Ordering::Acquire) == 0b0111)
                    .then_some(())
            },
        );
        for (fidx, seq) in fseq.iter_mut().enumerate() {
            *seq += 1;
            let prev_acks = sh.follower_ack_cnt[fidx].load(Ordering::Acquire);
            issue_follower(&sh, fidx, *seq, 2);
            until("Phase 3: recovery ACKed by new coordinator 102", || {
                (sh.follower_ack_cnt[fidx].load(Ordering::Acquire) > prev_acks).then_some(())
            });
        }
        until(
            "Phase 3: coordinator 102 restores fleet health to None",
            || {
                (sh.mcu1_worst.load(Ordering::Acquire) == AlertSeverity::None as u32
                    && sh.mcu1_isolated_mask.load(Ordering::Acquire) == 0)
                    .then_some(())
            },
        );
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
    td.assert_within("fleet diag alert teardown");

    assert_eq!(split_brain, 0, "ZERO split-brain invariant violated!");
    assert_eq!(m0.port.busy_drops, 0);
    assert_eq!(m0.port.rx_errors, 0);
    assert_eq!(m0.agg.reports_bad, 0);
    assert_eq!(m0.agg.isolations_triggered, 3);
    assert_eq!(m1.port.busy_drops, 0);
    assert_eq!(m1.port.rx_errors, 0);
    assert_eq!(m1.agg.reports_bad, 0);
    assert_eq!(m1.agg.isolations_triggered, 3 * cycles_after_failover);
    assert_eq!(m0.wdt_breadcrumb, Some((0, CrashKind::None as u8, 0)));
    assert_eq!(m1.wdt_breadcrumb, Some((0, CrashKind::None as u8, 0)));
    assert_eq!(m1.tag_sub.malformed, 0);
    assert_eq!(m1.tag_sub.seq_gaps, 0);

    let mut all_prop = m0.crit_prop_us.clone();
    all_prop.extend_from_slice(&m1.crit_prop_us);
    let mut all_rtt = Vec::new();
    let mut all_tags = m1.tag_lat_us.clone();
    let mut total_tags = m1.tag_sub.frames_ok;
    let total_escalations = 1 + cycles_after_failover;

    for f in &followers {
        assert_eq!(f.port.busy_drops, 0, "peer {} busy_drops", f.peer_id);
        assert_eq!(f.port.rx_errors, 0, "peer {} rx_errors", f.peer_id);
        assert_eq!(f.rep.acks_bad, 1, "peer {} tamper reject", f.peer_id);
        assert!(
            f.rep.acks_stale_epoch >= 1,
            "peer {} stale reject",
            f.peer_id
        );
        assert_eq!(f.rep.urgent_escalations, total_escalations);
        assert_eq!(f.final_severity, AlertSeverity::None);
        assert_eq!(f.tag_sub.malformed, 0);
        assert_eq!(f.tag_sub.seq_gaps, 0);
        total_tags += f.tag_sub.frames_ok;
        all_rtt.extend_from_slice(&f.alert_rtt_us);
        all_tags.extend_from_slice(&f.tag_lat_us);
    }
    assert_eq!(followers[2].final_actions, DIAG_ACTION_NONE);

    if print_report {
        let prop_sum = summarize_latencies(all_prop);
        let rtt_sum = summarize_latencies(all_rtt);
        let tag_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU Diagnostic Alert & NVRAM Crash-Breadcrumb Aggregation (AL/AA v1) Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | failover_101_to_102: {failover_us} us | split_brain: {split_brain} | crit_fatal_escalations: {} | isolations: {} | stale_rej: 3/3 | tamper_rej: 3/3 | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            3 * total_escalations,
            m0.agg.isolations_triggered + m1.agg.isolations_triggered,
            teardown_ms,
        );
        println!("Immediate Critical/Fatal AL Propagation:    {prop_sum}");
        println!("Alert -> Isolate/HaltOta Action RTT (AL+AA):{rtt_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_sum}");
        println!(
            "Hygiene: 0 split_brain, 0 reports_bad, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors, final_fleet_state=Healthy"
        );
    }
}

#[test]
fn five_mcu_diag_alert_wdt_breadcrumb_isolation_failover_and_60hz_tags() {
    run_diag_alert_soak(1, 16, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_diag_alert_and_crash_breadcrumb_soak() {
    run_diag_alert_soak(12, 80, true);
}
