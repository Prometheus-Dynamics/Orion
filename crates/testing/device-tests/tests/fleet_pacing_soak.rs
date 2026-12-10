//! 5-MCU Mixed-Transport Closed-Loop `FleetPacingCoordinator` (`"VH"` -> `"PC"` -> `"PA"` v1)
//! Soak Test & Release Benchmark.
//!
//! Exercises:
//! - MCU 101 (Ethernet/TCP): `FleetPacingCoordinator<8>` consuming 60 Hz `"VH"` telemetry and
//!   automatically issuing `"PC"` `ThrottleFps` / `RestoreDefault` commands + 60 Hz 16-tag stream
//! - MCU 102 (USB-NCM/TCP): out-of-range `SetVts(50_000)` hardware clamping (`Clamped` -> `4_096`)
//!   + idempotent duplicate `cmd_seq` replay (0 double-apply) + `RestoreDefault`
//! - MCU 103 (Wi-Fi/TCP): injected loop-max breach (`28_500 us`) -> automatic `ThrottleFps`
//!   (`33_333 us`) -> recovery -> automatic `RestoreDefault` (`16_666 us`)
//! - MCU 104 (Wi-Fi/TCP): injected thermal warn (`82.0 C`) -> automatic `ThrottleFps` + 4/4
//!   corrupted-CRC `"PC"` packets rejected fail-closed -> cool -> automatic `RestoreDefault`
//! - MCU 105 (USB-UART/PTY COBS): real PTY hot-unplug during command -> bounded retries -> atomic
//!   PTY symlink swap reconnect -> resynced `SetVts(2_000)` ACKed cleanly.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::pacing_soak::{
    Shared, spawn_coordinator_mcu, spawn_loop_breach_mcu, spawn_nominal_clamp_mcu,
    spawn_pty_reconnect_mcu, spawn_thermal_crc_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_coord(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.coord_cmd.store(val, Ordering::Release);
    until("coordinator processes scripted pacing command", || {
        (sh.coord_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_pacing_soak(extra_cycles: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-pacing");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board =
        Board::start_for_node_with_links(scratch.path(), std::slice::from_ref(&pty_link));
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let c_h = spawn_coordinator_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n2_h = spawn_nominal_clamp_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n3_h = spawn_loop_breach_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n4_h = spawn_thermal_crc_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n5_h = spawn_pty_reconnect_mcu(pty_master, pty_link, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: Out-of-range SetVts(50_000) clamping on 102 + duplicate cmd_seq idempotency +
    // initial SetVts(1_800) on PTY 105!
    issue_coord(&sh, 1, 1);
    issue_coord(&sh, 2, 5);
    until("Phase 1a: 102 clamped to 4096 & 105 applied 1800", || {
        (sh.coord_clamped_acks.load(Ordering::Acquire) >= 1
            && sh.node_applied_vts[0].load(Ordering::Acquire) == 4_096
            && sh.n102_apply_count.load(Ordering::Acquire) == 1
            && sh.node_applied_vts[3].load(Ordering::Acquire) == 1_800)
            .then_some(())
    });

    // Replay exact duplicate wire bytes to 102 -> must NOT increment apply_count!
    issue_coord(&sh, 3, 2);
    until(
        "Phase 1b: 102 replays duplicate cmd_seq idempotently",
        || (sh.n102_dup_replays.load(Ordering::Acquire) >= 1).then_some(()),
    );
    assert_eq!(
        sh.n102_apply_count.load(Ordering::Acquire),
        1,
        "duplicate cmd_seq must never double-apply"
    );
    issue_coord(&sh, 4, 3); // RestoreDefault on 102
    until("Phase 1c: 102 restored to default VTS 1200", || {
        (sh.node_applied_vts[0].load(Ordering::Acquire) == 1_200).then_some(())
    });

    // Phase 2: Closed-loop VH fault injection + corrupted-CRC PC + PTY hot-unplug & retry:
    // - 103: loop-max breach (28_500 us) -> auto ThrottleFps (33_333 us)
    // - 104: thermal warn (82.0 C) -> auto ThrottleFps + 4 bad-CRC PC frames rejected fail-closed
    // - 105: PTY hot-unplug -> coordinator issues SetVts(2_000) -> bounded retries!
    sh.disconnect_105.store(true, Ordering::Release);
    until("Phase 2a: PTY 105 unplugged", || {
        sh.disconnected_105.load(Ordering::Acquire).then_some(())
    });

    sh.fault_103_loop.store(true, Ordering::Release);
    sh.fault_104_thermal.store(true, Ordering::Release);
    issue_coord(&sh, 5, 4); // 4 corrupted-CRC PC frames
    issue_coord(&sh, 6, 6); // SetVts(2_000) to unplugged PTY 105 -> triggers bounded retries

    until(
        "Phase 2b: 103 & 104 auto-throttled to 33333us, 104 rejected >=4 bad CRC, 105 retried",
        || {
            (sh.node_throttled[1].load(Ordering::Acquire)
                && sh.node_applied_period[1].load(Ordering::Acquire) == 33_333
                && sh.node_throttled[2].load(Ordering::Acquire)
                && sh.node_applied_period[2].load(Ordering::Acquire) == 33_333
                && sh.coord_auto_throttles.load(Ordering::Acquire) >= 2
                && sh.n104_cmds_bad.load(Ordering::Acquire) >= 4
                && sh.coord_retries.load(Ordering::Acquire) >= 1)
                .then_some(())
        },
    );

    // Phase 3: Clear faults on 103 & 104 -> automatic RestoreDefault; replug PTY 105 -> resync!
    sh.fault_103_loop.store(false, Ordering::Release);
    sh.fault_104_thermal.store(false, Ordering::Release);
    sh.reconnect_105.store(true, Ordering::Release);

    until(
        "Phase 3: 103 & 104 auto-restored to 16666us and PTY 105 resynced to VTS 2000",
        || {
            (!sh.node_throttled[1].load(Ordering::Acquire)
                && sh.node_applied_period[1].load(Ordering::Acquire) == 16_666
                && !sh.node_throttled[2].load(Ordering::Acquire)
                && sh.node_applied_period[2].load(Ordering::Acquire) == 16_666
                && sh.coord_auto_restores.load(Ordering::Acquire) >= 2
                && sh.node_applied_vts[3].load(Ordering::Acquire) == 2_000)
                .then_some(())
        },
    );

    // Optional extra throttle/restore cycles for release benchmark sampling.
    for cyc in 0..extra_cycles {
        let want_t = sh.coord_auto_throttles.load(Ordering::Acquire) + 2;
        sh.fault_103_loop.store(true, Ordering::Release);
        sh.fault_104_thermal.store(true, Ordering::Release);
        until("extra cycle throttle", || {
            (sh.coord_auto_throttles.load(Ordering::Acquire) >= want_t
                && sh.node_throttled[1].load(Ordering::Acquire)
                && sh.node_throttled[2].load(Ordering::Acquire))
            .then_some(())
        });

        let want_r = sh.coord_auto_restores.load(Ordering::Acquire) + 2;
        sh.fault_103_loop.store(false, Ordering::Release);
        sh.fault_104_thermal.store(false, Ordering::Release);
        until("extra cycle restore", || {
            (sh.coord_auto_restores.load(Ordering::Acquire) >= want_r
                && !sh.node_throttled[1].load(Ordering::Acquire)
                && !sh.node_throttled[2].load(Ordering::Acquire))
            .then_some(())
        });
        let _ = cyc;
    }

    until("concurrent 60 Hz tags reached", || {
        (sh.tags_rx.load(Ordering::Acquire) >= min_tags).then_some(())
    });

    let elapsed = run_t0.elapsed();
    sh.stop.store(true, Ordering::Release);

    let coord = c_h.join().expect("coord join");
    let n2 = n2_h.join().expect("n2 join");
    let n3 = n3_h.join().expect("n3 join");
    let n4 = n4_h.join().expect("n4 join");
    let n5 = n5_h.join().expect("n5 join");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet pacing teardown");

    let tag_sub = n2.tag_sub.expect("n2 tag stats");

    if print_report {
        let rtt = summarize_latencies(coord.pc_pa_rtt_us.clone());
        let mut pc_del = Vec::new();
        pc_del.extend_from_slice(&n2.pc_delivery_us);
        pc_del.extend_from_slice(&n3.pc_delivery_us);
        pc_del.extend_from_slice(&n4.pc_delivery_us);
        pc_del.extend_from_slice(&n5.pc_delivery_us);
        let del = summarize_latencies(pc_del);
        let tag_lat = summarize_latencies(n2.tag_lat_us.clone());
        let pty_rec_lat = sh.reconnect_105_lat_us.load(Ordering::Acquire);
        println!("\n=== 5-MCU FleetPacingCoordinator (VH -> PC -> PA v1) Closed-Loop Soak ===");
        println!(
            "Elapsed: {:.2}s | cmds: {} | acks_ok: {} | clamped: {} | dup_replays: {} | auto_thr/rest: {}/{} | retries: {} | bad_pc_rej: {} | pty_resync: {} us | 60Hz tags: {} | teardown: {:.1} ms",
            elapsed.as_secs_f64(),
            coord.stats.cmds_issued,
            coord.stats.acks_ok,
            coord.stats.clamped_acks,
            n2.responder.duplicate_replays,
            coord.stats.auto_throttles,
            coord.stats.auto_restores,
            coord.stats.retries,
            n4.responder.cmds_bad,
            pty_rec_lat,
            tag_sub.frames_ok,
            teardown_ms,
        );
        println!("PC Command Delivery (Urgent):               {del}");
        println!("Closed-Loop PC -> PA RTT:                   {rtt}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_lat}");
        println!(
            "Hygiene: acks_bad={}, timeouts={}, tag_gaps={}, busy_drops={}, rx_errors={}",
            coord.stats.acks_bad,
            coord.stats.timeouts,
            tag_sub.seq_gaps,
            coord.port.busy_drops
                + n2.port.busy_drops
                + n3.port.busy_drops
                + n4.port.busy_drops
                + n5.port.busy_drops,
            coord.port.rx_errors
                + n2.port.rx_errors
                + n3.port.rx_errors
                + n4.port.rx_errors
                + n5.port.rx_errors,
        );
    }

    assert_eq!(coord.stats.acks_bad, 0);
    assert_eq!(coord.stats.timeouts, 0);
    assert!(coord.stats.clamped_acks >= 1);
    assert!(coord.stats.auto_throttles >= 2 + extra_cycles * 2);
    assert!(coord.stats.auto_restores >= 2 + extra_cycles * 2);
    assert!(coord.stats.retries >= 1);
    assert!(n2.responder.duplicate_replays >= 1);
    assert_eq!(n2.final_vts, 1_200);
    assert_eq!(n3.final_period_us, 16_666);
    assert_eq!(n4.final_period_us, 16_666);
    assert!(n4.responder.cmds_bad >= 4);
    assert_eq!(n5.final_vts, 2_000);
    assert_eq!(coord.port.busy_drops, 0);
    assert_eq!(coord.port.rx_errors, 0);
    for n in [&n2, &n3, &n4, &n5] {
        assert_eq!(n.port.busy_drops, 0, "node {} busy drops", n.node_id);
        assert_eq!(n.port.rx_errors, 0, "node {} rx errors", n.node_id);
    }
    assert_eq!(tag_sub.seq_gaps, 0);
    assert!(tag_sub.frames_ok >= min_tags);
    assert!(coord.tag_pub.frames_sent >= min_tags);
}

#[test]
fn five_mcu_fleet_pacing_closed_loop_clamp_idempotency_crc_pty_resync_and_60hz_tags() {
    run_pacing_soak(0, 25, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_pacing_soak() {
    run_pacing_soak(6, 90, true);
}
