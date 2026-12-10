//! 5-MCU Mixed-Transport `FleetDiagRouter` (`"DQ"` / `"DR"` v1) Broadcast + Unicast Diagnostic
//! Snapshot Sweep Soak Test & Release Benchmark.
//!
//! Exercises:
//! - MCU 101 (Ethernet/TCP): `FleetDiagRouter<8>` + concurrent 60 Hz 16-tag `DenseTagPublisher`
//! - MCU 102 (USB-NCM/TCP): all 9 snapshot kinds `Ok` + duplicate `"DR"` emission (deduplicated)
//!   + 60 Hz 16-tag subscriber (`0 seq_gaps`)
//! - MCU 103 (Wi-Fi/TCP): `Igmp` -> `Unsupported`, `FullNode` -> `Busy` burst then `Ok`
//! - MCU 104 (Wi-Fi/TCP): all kinds `Ok` + 4/4 corrupted-CRC `"DR"` frames rejected fail-closed
//! - MCU 105 (USB-UART/PTY COBS): real PTY hot-unplug -> partial-response deadline timeout (3/4,
//!   missing=[105]) -> atomic PTY symlink swap reconnect -> unicast & full 4/4 broadcast sweeps!

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_device_topics::DiagSnapshotKind;
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::diag_snapshot_soak::{
    NODE_IDS, Shared, spawn_busy_unsupported_mcu, spawn_corrupt_dr_mcu, spawn_nominal_dup_mcu,
    spawn_pty_reconnect_mcu, spawn_router_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_sweep(sh: &Shared, seq: u32, is_unicast_105: bool, kind: DiagSnapshotKind) {
    let val = (seq << 16) | (u32::from(is_unicast_105) << 8) | u32::from(kind as u8);
    sh.sweep_cmd.store(val, Ordering::Release);
    until("router completes diagnostic sweep", || {
        (sh.sweep_done_seq.load(Ordering::Acquire) == seq).then_some(())
    });
}

fn run_diag_snapshot_soak(extra_sweeps: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-diag-snap");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board =
        Board::start_for_node_with_links(scratch.path(), std::slice::from_ref(&pty_link));
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let r_h = spawn_router_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n2_h = spawn_nominal_dup_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n3_h = spawn_busy_unsupported_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n4_h = spawn_corrupt_dr_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n5_h = spawn_pty_reconnect_mcu(pty_master, pty_link, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: Full 4/4 broadcast Health sweep (with duplicate DR from 102 -> deduplicated!) +
    // broadcast Igmp sweep (103 reports Unsupported, 3/4 Ok).
    // Note: arm dup on a broadcast sweep while 105 is offline OR arm dup right before a sweep
    // where 102 is NOT the final responder? Even better: on a partial sweep (Phase 2) the sweep
    // stays active until deadline so 102's duplicate ALWAYS hits the active sweep! Let's run
    // Phase 1 clean 4/4 Health + Igmp first, and trigger 102's duplicate in Phase 2 so it is 100%
    // deterministic regardless of arrival order!
    run_sweep(&sh, 1, false, DiagSnapshotKind::Health);
    assert_eq!(sh.last_received.load(Ordering::Acquire), 4);
    assert_eq!(sh.last_missing.load(Ordering::Acquire), 0);
    assert_eq!(sh.last_ok.load(Ordering::Acquire), 4);
    assert!(!sh.last_timed_out.load(Ordering::Acquire));

    run_sweep(&sh, 2, false, DiagSnapshotKind::Igmp);
    assert_eq!(sh.last_received.load(Ordering::Acquire), 4);
    assert_eq!(sh.last_ok.load(Ordering::Acquire), 3);
    assert_eq!(sh.last_unsupported.load(Ordering::Acquire), 1);
    assert!(!sh.last_timed_out.load(Ordering::Acquire));

    // Phase 2: Hot-unplug PTY MCU 105 + Busy on MCU 103 + duplicate DR on MCU 102 + 4 bad-CRC DR
    // packets on MCU 104 -> broadcast FullNode sweep MUST complete via partial deadline timeout
    // (3/4 received, missing=[105], ok=2, busy=1, dups>=1, bad_dr>=4)!
    sh.disconnect_105.store(true, Ordering::Release);
    until("Phase 2a: PTY 105 unplugged", || {
        sh.disconnected_105.load(Ordering::Acquire).then_some(())
    });
    sh.n103_busy_fullnode.store(true, Ordering::Release);
    sh.n102_dup_next.store(true, Ordering::Release);
    sh.n104_bad_crc_budget.store(4, Ordering::Release);

    run_sweep(&sh, 3, false, DiagSnapshotKind::FullNode);
    assert!(sh.last_timed_out.load(Ordering::Acquire));
    assert_eq!(sh.last_received.load(Ordering::Acquire), 3);
    assert_eq!(sh.last_missing.load(Ordering::Acquire), 1);
    assert_eq!(sh.last_missing_first.load(Ordering::Acquire), NODE_IDS[3]);
    assert_eq!(sh.last_ok.load(Ordering::Acquire), 2);
    assert_eq!(sh.last_busy.load(Ordering::Acquire), 1);
    until(
        "Phase 2b: router rejected >=4 bad-CRC DR & deduped >=1 duplicate",
        || {
            (sh.router_bad_dr.load(Ordering::Acquire) >= 4
                && sh.router_dups.load(Ordering::Acquire) >= 1)
                .then_some(())
        },
    );

    // Phase 3: Clear Busy on 103 & replug PTY MCU 105 -> unicast query to 105 + full 4/4 sweep!
    sh.n103_busy_fullnode.store(false, Ordering::Release);
    sh.reconnect_105.store(true, Ordering::Release);
    until("Phase 3a: PTY 105 reconnected & subscribed", || {
        sh.reconnected_105_ready
            .load(Ordering::Acquire)
            .then_some(())
    });

    run_sweep(&sh, 4, true, DiagSnapshotKind::Lldp);
    assert!(!sh.last_timed_out.load(Ordering::Acquire));
    assert_eq!(sh.last_received.load(Ordering::Acquire), 1);
    assert_eq!(sh.last_ok.load(Ordering::Acquire), 1);

    run_sweep(&sh, 5, false, DiagSnapshotKind::FullNode);
    assert!(!sh.last_timed_out.load(Ordering::Acquire));
    assert_eq!(sh.last_received.load(Ordering::Acquire), 4);
    assert_eq!(sh.last_missing.load(Ordering::Acquire), 0);
    assert_eq!(sh.last_ok.load(Ordering::Acquire), 4);

    // Extra multi-kind broadcast sweeps for release benchmark sampling.
    let kinds = [
        DiagSnapshotKind::Health,
        DiagSnapshotKind::Peers,
        DiagSnapshotKind::StackStats,
        DiagSnapshotKind::Lldp,
        DiagSnapshotKind::TimeSync,
        DiagSnapshotKind::Mdns,
        DiagSnapshotKind::Arp,
        DiagSnapshotKind::FullNode,
    ];
    for i in 0..extra_sweeps {
        let kind = kinds[(i as usize) % kinds.len()];
        run_sweep(&sh, 6 + i, false, kind);
        assert!(!sh.last_timed_out.load(Ordering::Acquire));
        assert_eq!(sh.last_received.load(Ordering::Acquire), 4);
        assert_eq!(sh.last_ok.load(Ordering::Acquire), 4);
    }

    until("concurrent 60 Hz tags reached", || {
        (sh.tags_rx.load(Ordering::Acquire) >= min_tags).then_some(())
    });

    let elapsed = run_t0.elapsed();
    sh.stop.store(true, Ordering::Release);

    let rtr = r_h.join().expect("router join");
    let n2 = n2_h.join().expect("n2 join");
    let n3 = n3_h.join().expect("n3 join");
    let n4 = n4_h.join().expect("n4 join");
    let n5 = n5_h.join().expect("n5 join");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet diag snapshot teardown");

    let tag_sub = n2.tag_sub.expect("n2 tag stats");

    if print_report {
        let mut dq_del = Vec::new();
        dq_del.extend_from_slice(&n2.dq_delivery_us);
        dq_del.extend_from_slice(&n3.dq_delivery_us);
        dq_del.extend_from_slice(&n4.dq_delivery_us);
        dq_del.extend_from_slice(&n5.dq_delivery_us);
        let dq_s = summarize_latencies(dq_del);
        let rtt_s = summarize_latencies(rtr.reply_rtt_us.clone());
        let sw_s = summarize_latencies(rtr.sweep_full_us.clone());
        let tag_s = summarize_latencies(n2.tag_lat_us.clone());
        let pty_rec = sh.reconnect_105_lat_us.load(Ordering::Acquire);
        println!("\n=== 5-MCU FleetDiagRouter (DQ/DR v1) Binary Diagnostic Sweep Soak ===");
        println!(
            "Elapsed: {:.2}s | sweeps_full/partial: {}/{} | replies_ok: {} | dup_dedup: {} | bad_dr_rej: {} | pty_rec: {} us | 60Hz tags: {} | teardown: {:.1} ms",
            elapsed.as_secs_f64(),
            rtr.stats.sweeps_completed_full,
            rtr.stats.sweeps_completed_partial,
            rtr.stats.replies_ok,
            rtr.stats.duplicate_replies,
            rtr.stats.replies_bad,
            pty_rec,
            tag_sub.frames_ok,
            teardown_ms,
        );
        println!("DQ Query Delivery (Urgent Broadcast):       {dq_s}");
        println!("Per-Node DQ -> DR Receipt RTT:              {rtt_s}");
        println!("Full Fleet Sweep Completion (4/4 or Uni):   {sw_s}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_s}");
        println!(
            "Hygiene: receipt_verify_err={}, queries_bad={}, tag_gaps={}, busy_drops={}, rx_errors={}",
            rtr.receipt_verify_errors,
            n2.responder.queries_bad
                + n3.responder.queries_bad
                + n4.responder.queries_bad
                + n5.responder.queries_bad,
            tag_sub.seq_gaps,
            rtr.port.busy_drops
                + n2.port.busy_drops
                + n3.port.busy_drops
                + n4.port.busy_drops
                + n5.port.busy_drops,
            rtr.port.rx_errors
                + n2.port.rx_errors
                + n3.port.rx_errors
                + n4.port.rx_errors
                + n5.port.rx_errors,
        );
    }

    assert_eq!(rtr.receipt_verify_errors, 0);
    assert_eq!(rtr.stats.sweeps_completed_full, 4 + extra_sweeps);
    assert_eq!(rtr.stats.sweeps_completed_partial, 1);
    assert_eq!(rtr.stats.missing_node_timeouts, 1);
    assert!(rtr.stats.duplicate_replies >= 1);
    assert!(rtr.stats.replies_bad >= 4);
    assert_eq!(rtr.port.busy_drops, 0);
    assert_eq!(rtr.port.rx_errors, 0);
    for n in [&n2, &n3, &n4, &n5] {
        assert_eq!(n.responder.queries_bad, 0);
        assert_eq!(n.port.busy_drops, 0, "node {} busy drops", n.node_id);
        assert_eq!(n.port.rx_errors, 0, "node {} rx errors", n.node_id);
    }
    assert_eq!(tag_sub.seq_gaps, 0);
    assert!(tag_sub.frames_ok >= min_tags);
    assert!(rtr.tag_pub.frames_sent >= min_tags);
}

#[test]
fn five_mcu_fleet_diag_snapshot_broadcast_unicast_partial_timeout_crc_and_60hz_tags() {
    run_diag_snapshot_soak(0, 25, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_diag_snapshot_soak() {
    run_diag_snapshot_soak(24, 90, true);
}
