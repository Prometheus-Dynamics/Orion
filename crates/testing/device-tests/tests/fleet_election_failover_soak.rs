//! 5-MCU Mixed-Transport Deterministic Fleet Coordinator Election & Instant Fault-Triggered
//! Failover (`"EL"`/`"EA"` v1 + `FleetCoordinatorElector` + `McuFaultFrame`) + Concurrent 60 Hz
//! Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::election_soak::{
    PEER_IDS, Shared, spawn_mcu0_primary, spawn_pty_elect_peer, spawn_tcp_elect_peer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_cmd(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu0_cmd.store(val, Ordering::Release);
    until("mcu0 executes command", || {
        (sh.mcu0_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_election_soak(cycles: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-election-failover");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let m0_h = spawn_mcu0_primary(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p0_h = spawn_tcp_elect_peer(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p1_h = spawn_tcp_elect_peer(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p2_h = spawn_tcp_elect_peer(2, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p3_h = spawn_pty_elect_peer(3, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: Initial convergence — all 5 peers agree on highest-priority healthy coordinator 101!
    until("Phase 1: all 5 peers elect 101", || {
        (sh.all_agree_on(PEER_IDS[0]) && sh.coord_mask.load(Ordering::Acquire) == 0b00001)
            .then_some(())
    });

    let mut failover_us = Vec::with_capacity(cycles as usize);
    let mut handoff_us = Vec::with_capacity(cycles as usize);
    let mut cmd_seq = 0_u32;

    for cyc in 0..cycles {
        // Phase 2: Inject Critical McuFaultFrame on active coordinator 101 -> instant failover to 102!
        sh.failover_done_us.store(0, Ordering::Release);
        cmd_seq += 1;
        issue_cmd(&sh, cmd_seq, 1);
        until("Phase 2: instant failover to runner-up 102", || {
            (sh.healthy_peers_agree_on(PEER_IDS[1])
                && sh.coord_mask.load(Ordering::Acquire) == 0b00010
                && sh.failover_done_us.load(Ordering::Acquire) != 0)
                .then_some(())
        });
        let f_inj = sh.fault_inject_us.load(Ordering::Acquire);
        let f_done = sh.failover_done_us.load(Ordering::Acquire);
        failover_us.push(f_done.saturating_sub(f_inj));

        // Clear fault on 101 before stale-term probe so peers reject strictly on DeniedStaleTerm!
        let want_cleared = cyc + 1;
        cmd_seq += 1;
        issue_cmd(&sh, cmd_seq, 2);
        until("peers observe FaultSeverity::Cleared on 101", || {
            (sh.min_fault_cleared_cnt() >= want_cleared).then_some(())
        });

        // Phase 3: Inject stale-term claim (term=1) from deposed 101 -> 4/4 DeniedStaleTerm!
        let prev_stale = sh.stale_denials_rx.load(Ordering::Acquire);
        cmd_seq += 1;
        issue_cmd(&sh, cmd_seq, 3);
        until("Phase 3: all 4 peers deny stale-term claim", || {
            (sh.stale_denials_rx.load(Ordering::Acquire) >= prev_stale + 4).then_some(())
        });
        assert_eq!(
            sh.coord_mask.load(Ordering::Acquire),
            0b00010,
            "102 must remain sole coordinator during stale-term probe"
        );

        // Phase 4: Higher-term rejoin & clean step-down handoff back to 101!
        sh.handoff_done_us.store(0, Ordering::Release);
        cmd_seq += 1;
        issue_cmd(&sh, cmd_seq, 4);
        until("Phase 4: clean higher-term handoff back to 101", || {
            (sh.all_agree_on(PEER_IDS[0])
                && sh.coord_mask.load(Ordering::Acquire) == 0b00001
                && sh.handoff_done_us.load(Ordering::Acquire) != 0)
                .then_some(())
        });
        let h_start = sh.handoff_start_us.load(Ordering::Acquire);
        let h_done = sh.handoff_done_us.load(Ordering::Acquire);
        handoff_us.push(h_done.saturating_sub(h_start));
    }

    until("60 Hz detections target reached across all 4 peers", || {
        (sh.min_tags_ok() >= min_tags).then_some(())
    });

    let run_elapsed = run_t0.elapsed();
    let split_brain = sh.split_brain_ticks.load(Ordering::Acquire);
    let stale_denials = sh.stale_denials_rx.load(Ordering::Acquire);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let m0 = m0_h.join().expect("m0 join");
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
    td.assert_within("fleet election failover teardown");

    assert_eq!(split_brain, 0, "ZERO split-brain invariant violated!");
    assert_eq!(m0.port.busy_drops, 0, "m0 busy_drops");
    assert_eq!(m0.port.rx_errors, 0, "m0 rx_errors");
    assert_eq!(m0.elector.bad_frames, 0, "m0 bad election frames");
    assert_eq!(m0.elector.lease_expiries, 0, "m0 unexpected lease expiry");
    assert!(
        stale_denials >= cycles * 4,
        "expected >= {} DeniedStaleTerm ACKs, got {stale_denials}",
        cycles * 4
    );

    let mut all_tags = Vec::new();
    let mut total_tags = 0_u32;
    for p in &peers {
        assert_eq!(p.port.busy_drops, 0, "peer {} busy_drops", p.peer_id);
        assert_eq!(p.port.rx_errors, 0, "peer {} rx_errors", p.peer_id);
        assert_eq!(
            p.elector.bad_frames, 0,
            "peer {} bad election frames",
            p.peer_id
        );
        assert_eq!(
            p.elector.lease_expiries, 0,
            "peer {} must failover via McuFaultFrame, not lease expiry",
            p.peer_id
        );
        assert!(
            p.elector.denied_stale_term >= cycles,
            "peer {} must deny stale-term claims",
            p.peer_id
        );
        assert_eq!(p.tag_sub.malformed, 0, "peer {} malformed tags", p.peer_id);
        assert_eq!(p.tag_sub.seq_gaps, 0, "peer {} tag seq gaps", p.peer_id);
        assert!(p.tag_sub.frames_ok >= min_tags);
        total_tags += p.tag_sub.frames_ok;
        all_tags.extend_from_slice(&p.tag_lat_us);
    }
    assert!(
        peers[0].elector.elections_won >= cycles,
        "runner-up 102 must win every failover cycle"
    );
    assert!(
        peers[0].elector.step_downs >= cycles,
        "runner-up 102 must cleanly step down on every handoff cycle"
    );

    if print_report {
        let f_sum = summarize_latencies(failover_us);
        let h_sum = summarize_latencies(handoff_us);
        let t_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU Deterministic Fleet Coordinator Election & Fault Failover (EL/EA v1) Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | cycles: {cycles} | split_brain_ticks: {split_brain} | lease_expiries: 0 | stale_term_denials: {stale_denials} | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            teardown_ms,
        );
        println!("Fault-Triggered Failover (101->102):        {f_sum}");
        println!("Clean Step-Down Handoff  (102->101):        {h_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {t_sum}");
        println!(
            "Hygiene: 0 split_brain, 0 lease_expiries, 0 bad_frames, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors"
        );
    }
}

#[test]
fn five_mcu_deterministic_coordinator_election_fault_failover_and_60hz_tags() {
    run_election_soak(2, 16, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_deterministic_coordinator_election_and_failover_soak() {
    run_election_soak(12, 60, true);
}
