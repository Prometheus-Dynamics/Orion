//! 5-MCU Mixed-Transport `FleetVisionHealthAggregator` (`"VH"`/`"VR"` v1) Fault-Injection Soak.
//!
//! Exercises live 60 Hz `"VH"` reporting across Ethernet/TCP, USB-NCM/TCP, Wi-Fi/TCP, and
//! USB-UART/PTY COBS with:
//! - Injected `DIO @ 40 MHz` (`XipBusMode::Dual`, `xip_mhz = 40`) bus-mode mismatch + loop-max
//!   ceiling breach (`28_500 us`) on MCU 103
//! - Injected thermal spike (`88.5 C`) + 4 corrupted-CRC `"VH"` packets on MCU 104
//! - Real PTY hot-unplug -> `Stale` -> auto-prune -> atomic PTY symlink swap reconnect recovery
//!   on MCU 105
//! - Concurrent 60 Hz 16-tag detections (`Lane::High`) with 0 sequence gaps.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_device_topics::{
    VR_FLAG_ANY_BUS_MISMATCH, VR_FLAG_ANY_CRC_ERR, VR_FLAG_ANY_LOOP_BREACH, VR_FLAG_ANY_STALE,
    VR_FLAG_ANY_THERMAL_WARN,
};
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::vision_health_soak::{
    NODE_IDS, Shared, spawn_aggregator_mcu, spawn_bus_fault_mcu, spawn_nominal_mcu,
    spawn_pty_reconnect_mcu, spawn_thermal_crc_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_vision_health_soak(min_post_rec_vr: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-vision-health");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board =
        Board::start_for_node_with_links(scratch.path(), std::slice::from_ref(&pty_link));
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let agg_h = spawn_aggregator_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n2_h = spawn_nominal_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n3_h = spawn_bus_fault_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n4_h = spawn_thermal_crc_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n5_h = spawn_pty_reconnect_mcu(pty_master, pty_link, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: All 4 camera nodes reporting Nominal QIO @ 80 MHz.
    until(
        "Phase 1: all 4 nodes Nominal in FleetVisionHealthAggregator",
        || {
            (sh.agg_total.load(Ordering::Acquire) == 4
                && sh.agg_nominal.load(Ordering::Acquire) == 4
                && sh.agg_faulted.load(Ordering::Acquire) == 0
                && sh.agg_stale.load(Ordering::Acquire) == 0
                && sh.n102_vr_ok.load(Ordering::Acquire) >= 2)
                .then_some(())
        },
    );

    // Phase 2: Fault injection across MCUs 103, 104, and 105 simultaneously:
    // - 103: DIO @ 40 MHz bus-mode mismatch + loop-max ceiling breach (28_500 us)
    // - 104: 88.5 C thermal spike + 4 corrupted-CRC VH frames
    // - 105: USB-UART PTY hot-unplug -> Stale -> Pruned!
    sh.fault_103_dio40.store(true, Ordering::Release);
    sh.fault_104_thermal.store(true, Ordering::Release);
    sh.bad_crc_104_budget.store(4, Ordering::Release);
    sh.disconnect_105.store(true, Ordering::Release);

    until("Phase 2a: MCU 105 PTY unplugged", || {
        sh.disconnected_105.load(Ordering::Acquire).then_some(())
    });
    until(
        "Phase 2b: Aggregator classifies DIO@40MHz + thermal + >=4 bad CRC + Stale on 105",
        || {
            let flags = sh.agg_flags.load(Ordering::Acquire) as u8;
            let want_faults = VR_FLAG_ANY_BUS_MISMATCH
                | VR_FLAG_ANY_LOOP_BREACH
                | VR_FLAG_ANY_THERMAL_WARN
                | VR_FLAG_ANY_CRC_ERR;
            ((flags & want_faults) == want_faults
                && sh.agg_faulted.load(Ordering::Acquire) == 2
                && sh.agg_worst_node.load(Ordering::Acquire) == NODE_IDS[1]
                && sh.agg_worst_loop.load(Ordering::Acquire) == 28_500
                && sh.agg_worst_det.load(Ordering::Acquire) == 6_400
                && sh.agg_bad_frames.load(Ordering::Acquire) >= 4
                && sh.agg_stale_trans.load(Ordering::Acquire) >= 1)
                .then_some(())
        },
    );

    // Wait for auto-prune of Stale MCU 105 (total drops from 4 -> 3).
    until("Phase 2c: Stale MCU 105 auto-pruned (total=3)", || {
        (sh.agg_pruned.load(Ordering::Acquire) >= 1
            && sh.agg_total.load(Ordering::Acquire) == 3
            && (sh.agg_flags.load(Ordering::Acquire) as u8 & VR_FLAG_ANY_STALE) == 0)
            .then_some(())
    });

    // Phase 3: Clear faults on 103 & 104 and replug USB-UART PTY MCU 105 -> full Nominal recovery!
    sh.fault_103_dio40.store(false, Ordering::Release);
    sh.fault_104_thermal.store(false, Ordering::Release);
    sh.reconnect_105.store(true, Ordering::Release);

    until(
        "Phase 3: All 4 nodes recovered & Nominal + post-reconnect rollups + 60 Hz tags",
        || {
            (sh.agg_total.load(Ordering::Acquire) == 4
                && sh.agg_nominal.load(Ordering::Acquire) == 4
                && sh.agg_faulted.load(Ordering::Acquire) == 0
                && sh.agg_degraded.load(Ordering::Acquire) == 0
                && sh.agg_stale.load(Ordering::Acquire) == 0
                && sh.agg_recoveries.load(Ordering::Acquire) >= 1
                && sh.reconnected_105_vr_ok.load(Ordering::Acquire) >= min_post_rec_vr
                && sh.tags_rx.load(Ordering::Acquire) >= min_tags)
                .then_some(())
        },
    );

    let elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);

    let agg = agg_h.join().expect("agg join");
    let n2 = n2_h.join().expect("n2 join");
    let n3 = n3_h.join().expect("n3 join");
    let n4 = n4_h.join().expect("n4 join");
    let n5 = n5_h.join().expect("n5 join");
    drop(sim_clk);

    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet vision health teardown");

    let tag_sub = n2.tag_sub.expect("n2 tag stats");

    if print_report {
        let vh_del = summarize_latencies(agg.vh_delivery_us.clone());
        let mut vr_all = Vec::new();
        vr_all.extend_from_slice(&n2.vr_delivery_us);
        vr_all.extend_from_slice(&n3.vr_delivery_us);
        vr_all.extend_from_slice(&n4.vr_delivery_us);
        vr_all.extend_from_slice(&n5.vr_delivery_us);
        let vr_del = summarize_latencies(vr_all);
        let tag_lat = summarize_latencies(n2.tag_lat_us.clone());
        let rec_lat = sh.reconnected_105_lat_us.load(Ordering::Acquire);
        println!("\n=== 5-MCU FleetVisionHealthAggregator (VH/VR v1) Fault-Injection Soak ===");
        println!(
            "Elapsed: {:.2}s | vh_ok: {} | bad_crc_rej: {} | stale/pruned/rec: {}/{}/{} | pty_rec_lat: {} us | vr_sent: {} | 60Hz tags: {} | teardown: {:.1} ms",
            elapsed.as_secs_f64(),
            agg.agg.frames_ok,
            agg.agg.bad_frames,
            agg.agg.stale_transitions,
            agg.agg.nodes_pruned,
            agg.agg.recoveries,
            rec_lat,
            agg.agg.rollups_sent,
            tag_sub.frames_ok,
            teardown_ms,
        );
        println!("VH Telemetry Delivery (60 Hz Urgent):       {vh_del}");
        println!("VR Rollup Fan-Out Delivery (Urgent):        {vr_del}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_lat}");
        println!(
            "Final Rollup: total={} nominal={} degraded={} faulted={} stale={} worst_node={} worst_loop={}us worst_det={}us fleet_crc={}",
            agg.final_rollup.total_nodes,
            agg.final_rollup.nominal_nodes,
            agg.final_rollup.degraded_nodes,
            agg.final_rollup.faulted_nodes,
            agg.final_rollup.stale_nodes,
            agg.final_rollup.worst_node_id,
            agg.final_rollup.worst_loop_max_us,
            agg.final_rollup.worst_det_max_us,
            agg.final_rollup.fleet_crc_err_total,
        );
        println!(
            "Hygiene: vr_bad={}, dup_ooo={}, tag_gaps={}, busy_drops={}, rx_errors={}",
            n2.reporter.rollups_bad
                + n3.reporter.rollups_bad
                + n4.reporter.rollups_bad
                + n5.reporter.rollups_bad,
            agg.agg.frames_dup_or_ooo,
            tag_sub.seq_gaps,
            agg.port.busy_drops
                + n2.port.busy_drops
                + n3.port.busy_drops
                + n4.port.busy_drops
                + n5.port.busy_drops,
            agg.port.rx_errors
                + n2.port.rx_errors
                + n3.port.rx_errors
                + n4.port.rx_errors
                + n5.port.rx_errors,
        );
    }

    assert_eq!(agg.final_rollup.total_nodes, 4);
    assert_eq!(agg.final_rollup.nominal_nodes, 4);
    assert_eq!(agg.final_rollup.degraded_nodes, 0);
    assert_eq!(agg.final_rollup.faulted_nodes, 0);
    assert_eq!(agg.final_rollup.stale_nodes, 0);
    assert_eq!(agg.final_rollup.worst_node_id, NODE_IDS[3]);
    assert_eq!(agg.final_rollup.worst_loop_max_us, 9_400);
    assert_eq!(agg.final_rollup.worst_det_max_us, 3_900);
    assert!(agg.agg.bad_frames >= 4);
    assert!(agg.agg.stale_transitions >= 1);
    assert!(agg.agg.nodes_pruned >= 1);
    assert!(agg.agg.recoveries >= 1);
    assert_eq!(agg.agg.frames_dup_or_ooo, 0);
    assert_eq!(agg.port.busy_drops, 0);
    assert_eq!(agg.port.rx_errors, 0);
    for n in [&n2, &n3, &n4, &n5] {
        assert_eq!(n.reporter.rollups_bad, 0, "node {} bad VR", n.node_id);
        assert_eq!(n.port.busy_drops, 0, "node {} busy drops", n.node_id);
        assert_eq!(n.port.rx_errors, 0, "node {} rx errors", n.node_id);
    }
    assert_eq!(tag_sub.seq_gaps, 0);
    assert!(tag_sub.frames_ok >= min_tags);
    assert!(agg.tag_pub.frames_sent >= min_tags);
}

#[test]
fn five_mcu_fleet_vision_health_dio40_thermal_crc_stale_prune_reconnect_and_60hz_tags() {
    run_vision_health_soak(4, 30, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_vision_health_soak() {
    run_vision_health_soak(25, 100, true);
}
