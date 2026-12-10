//! 5-MCU Mixed-Transport Fail-Loud Fault Observability (`"FE"` v1 `McuFaultFrame` +
//! `FleetHealthAggregator<16>`) & Instant Primary Camera-Host Failover / Auto-Recovery soak test.
//!
//! - MCU 0 (`node_id=101`, Ethernet/TCP): Primary camera host (`priority=200`). Stays ONLINE
//!   emitting beacons (`LEASE_MS = 2_000 ms`) while injecting `CsiTimeout` + `IspError` faults
//!   followed by `FaultSeverity::Cleared` auto-recovery.
//! - MCU 1 (`node_id=102`, USB-NCM/TCP): Backup camera host (`priority=150`). Runs
//!   `FleetFaultSubscriber<16>` integrated directly with `McuPeerTable<16>` so a critical fault
//!   on `101` triggers IMMEDIATE failover (0 lease expirations!) and takeover of dense tag
//!   streaming, then cleanly yields back to `101` on `Severity::Cleared`.
//! - MCU 2 (`103`, Wi-Fi/TCP), MCU 3 (`104`, Wi-Fi/TCP), MCU 4 (`105`, USB-UART/PTY COBS):
//!   Mesh consumers measuring fault alert propagation latency (`AVG/P50/P90/P99/MAX`), proving
//!   unanimous instant failover (`101 -> 102`) & clean auto-recovery (`102 -> 101`), `0` lease
//!   expirations, `0` corrupt, `0` `busy_drops`, `0` `rx_errors`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::fault_soak::{
    FaultCommand, LEASE_MS, NODE_IDS, Shared, spawn_backup_cam1, spawn_primary_cam0,
    spawn_pty_consumer, spawn_tcp_consumer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_fault_failover_soak(cycles: u32, frames_per_phase: u32, print_report: bool) {
    let scratch = dir("fleet-fault-failover");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let cam0_h = spawn_primary_cam0(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cam1_h = spawn_backup_cam1(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cons2_h = spawn_tcp_consumer(2, 0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cons3_h = spawn_tcp_consumer(3, 1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cons4_h = spawn_pty_consumer(4, 2, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs ready", || sh.all_ready().then_some(()));

    let run_t0 = Instant::now();
    until("all 5 MCUs discover 5 peers & elect primary 101", || {
        sh.all_elected(NODE_IDS[0]).then_some(())
    });
    sh.stream_active.store(true, Ordering::Release);
    until("consumers receive baseline frames from primary 101", || {
        (sh.min_src0() >= frames_per_phase).then_some(())
    });
    assert_eq!(
        sh.min_src1(),
        0,
        "backup must stay silent while 101 healthy"
    );

    let mut failover_times_us = Vec::with_capacity(cycles as usize);
    let mut failover_clk_us = Vec::with_capacity(cycles as usize);
    let mut recovery_times_us = Vec::with_capacity(cycles as usize);
    let mut expected_faults_rx = 0_u32;

    for _cycle in 0..cycles {
        // Inject CsiTimeout + IspError Critical burst on 101 -> IMMEDIATE failover to 102!
        let f_t0 = Instant::now();
        let f_clk0 = sim_clk.now_us();
        let prev_src1 = sh.min_src1();
        expected_faults_rx += 2;
        sh.send_cam0_cmd(FaultCommand::InjectCsiAndIspBurst);
        until(
            "all 4 peers receive CsiTimeout+IspError & fail over to 102",
            || {
                (sh.peers_elected(NODE_IDS[1]) && sh.min_fault_rx() >= expected_faults_rx)
                    .then_some(())
            },
        );
        failover_times_us.push(f_t0.elapsed().as_micros() as u64);
        failover_clk_us.push(sim_clk.now_us().saturating_sub(f_clk0));

        // Verify backup 102 immediately streams dense tag frames!
        until("consumers receive failover frames from backup 102", || {
            (sh.min_src1() >= prev_src1 + frames_per_phase).then_some(())
        });

        // Emit Severity::Cleared on 101 -> clean auto-recovery back to 101!
        let r_t0 = Instant::now();
        let prev_src0 = sh.min_src0();
        expected_faults_rx += 1;
        sh.send_cam0_cmd(FaultCommand::ClearRecovery);
        until(
            "all 4 peers receive Cleared & auto-recover primary 101",
            || {
                (sh.peers_elected(NODE_IDS[0]) && sh.min_fault_rx() >= expected_faults_rx)
                    .then_some(())
            },
        );
        recovery_times_us.push(r_t0.elapsed().as_micros() as u64);

        // Verify primary 101 cleanly resumes streaming!
        until(
            "consumers receive recovered frames from primary 101",
            || (sh.min_src0() >= prev_src0 + frames_per_phase).then_some(()),
        );
    }

    // Clean teardown.
    let run_elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let cam0 = cam0_h.join().expect("cam0 join");
    let cam1 = cam1_h.join().expect("cam1 join");
    let consumers = [
        cons2_h.join().expect("cons2 join"),
        cons3_h.join().expect("cons3 join"),
        cons4_h.join().expect("cons4 join"),
    ];
    drop(sim_clk);
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet fault failover teardown");

    // Hygiene & instant-failover assertions (0 lease expirations proves 100% fault-driven!).
    assert_eq!(cam0.port.busy_drops, 0);
    assert_eq!(cam0.port.rx_errors, 0);
    assert_eq!(cam0.table.expirations, 0);
    assert_eq!(cam0.fault_pub.frames_sent, cycles * 3);
    assert_eq!(cam0.fault_pub.ring_overwrites, 0);

    assert_eq!(cam1.port.busy_drops, 0);
    assert_eq!(cam1.port.rx_errors, 0);
    assert_eq!(
        cam1.table.expirations, 0,
        "failover must NOT wait for lease expiry"
    );
    assert_eq!(cam1.health.malformed, 0);
    assert_eq!(cam1.health.failovers_triggered, cycles);
    assert_eq!(cam1.health.recoveries_completed, cycles);

    let mut all_fault_lat = cam1.fault_lat_us.clone();
    let mut tcp_fault_lat = cam1.fault_lat_us.clone();
    let mut pty_fault_lat = Vec::new();
    for (idx, c) in consumers.iter().enumerate() {
        assert_eq!(c.port.busy_drops, 0, "cons {} busy_drops", c.node_id);
        assert_eq!(c.port.rx_errors, 0, "cons {} rx_errors", c.node_id);
        assert_eq!(
            c.table.expirations, 0,
            "cons {} unexpected lease expiry",
            c.node_id
        );
        assert_eq!(c.health.malformed, 0, "cons {} malformed faults", c.node_id);
        assert_eq!(c.health.critical_events, cycles * 2);
        assert_eq!(c.health.clear_events, cycles);
        assert_eq!(c.health.failovers_triggered, cycles);
        assert_eq!(c.health.recoveries_completed, cycles);
        assert_eq!(c.tag_sub.malformed, 0, "cons {} malformed tags", c.node_id);
        assert!(
            c.tag_sub.source_switches >= cycles * 2,
            "cons {} expected >= {} switches, got {}",
            c.node_id,
            cycles * 2,
            c.tag_sub.source_switches
        );
        all_fault_lat.extend_from_slice(&c.fault_lat_us);
        if idx < 2 {
            tcp_fault_lat.extend_from_slice(&c.fault_lat_us);
        } else {
            pty_fault_lat.extend_from_slice(&c.fault_lat_us);
        }
    }

    // Prove every failover completed far faster than LEASE_MS (2,000 ms) in logical fleet time!
    for &ft_us in &failover_clk_us {
        assert!(
            ft_us < 250_000,
            "fault-driven failover took {ft_us} us (expected << {LEASE_MS} ms lease)"
        );
    }

    if print_report {
        let all_sum = summarize_latencies(all_fault_lat);
        let tcp_sum = summarize_latencies(tcp_fault_lat);
        let pty_sum = summarize_latencies(pty_fault_lat);
        let fo_sum = summarize_latencies(failover_times_us);
        let rec_sum = summarize_latencies(recovery_times_us);
        println!("\n=== 5-MCU Fail-Loud Fault Observability & Instant Failover Soak ===");
        println!(
            "Elapsed: {:.2}s | cycles: {} (CsiTimeout+IspError -> failover -> Cleared -> recover) | lease_ms: {} (0 expirations!) | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            cycles,
            LEASE_MS,
            teardown_ms,
        );
        println!("Fault Alert Prop lat (all 4 peers): {all_sum}");
        println!("Fault Alert Prop lat (TCP peers):   {tcp_sum}");
        println!("Fault Alert Prop lat (USB-UART):    {pty_sum}");
        println!("4-Peer Consensus Failover Time:     {fo_sum}");
        println!("4-Peer Consensus Recovery Time:     {rec_sum}");
        println!(
            "Hygiene: 0 lease expirations, 0 corrupt, 0 busy_drops, 0 rx_errors across all 5 MCUs"
        );
    }
}

#[test]
fn five_mcu_csi_isp_fault_instant_failover_and_auto_recovery() {
    run_fault_failover_soak(1, 5, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fault_instant_failover_and_recovery_soak() {
    run_fault_failover_soak(10, 6, true);
}
