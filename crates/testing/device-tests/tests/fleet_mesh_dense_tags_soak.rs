//! 5-MCU Multi-MCU Mesh Discovery, Primary Camera-Host Election, 100 Hz 64-Tag Dense Vision
//! Streaming, & Automatic Failover soak test.
//!
//! - MCU 0 (`node_id=101`, Ethernet/TCP, `CAMERA | VISION | WEB_UI`, prio 200): Primary camera
//!   host streaming 64-detection + 64-pose `"DT"` v1 (`3,116 B`) batches at 100 Hz.
//! - MCU 1 (`node_id=102`, USB-NCM/TCP, `CAMERA | VISION`, prio 150): Standby backup camera host;
//!   stays silent while `101` is primary, then automatically elects itself on `101`'s lease expiry
//!   and seamlessly takes over 100 Hz 64-tag streaming.
//! - MCU 2 (`node_id=103`, Wi-Fi/TCP, `DISPLAY | WEB_UI`), MCU 3 (`node_id=104`, Wi-Fi/TCP,
//!   `VISION | DISPLAY`), MCU 4 (`node_id=105`, USB-UART/PTY COBS, `DISPLAY`): Mesh consumers
//!   running `McuPeerTable<16>` + `DenseTagSubscriber`, verifying consensus election (`101 -> 102`),
//!   full 64-tag + 64-pose integrity, 0 corrupt, 0 seq gaps, 0 `busy_drops`, 0 `rx_errors`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_device_topics::DENSE_TAG_MAX_DETECTIONS;
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::mesh_soak::{
    BOARDS, LEASE_MS, NODE_IDS, Shared, now_host_us, spawn_camera_mcu, spawn_pty_consumer,
    spawn_tcp_consumer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_mesh_soak(primary_target: u32, failover_target: u32, print_report: bool) {
    let scratch = dir("fleet-mesh-tags");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let cam0_h = spawn_camera_mcu(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cam1_h = spawn_camera_mcu(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cons2_h = spawn_tcp_consumer(2, 0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cons3_h = spawn_tcp_consumer(3, 1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let cons4_h = spawn_pty_consumer(4, 2, pty_master, Arc::clone(&sh), sim_clk.handle());

    until(
        "all 5 MCUs ClockSync settled, topics open, & subscribed",
        || sh.all_ready().then_some(()),
    );

    // Phase 1: Verify all 5 MCUs discover each other and reach unanimous primary consensus (101).
    let run_t0 = Instant::now();
    until("all 5 MCUs discover 5 peers and elect primary 101", || {
        sh.all_discovered_and_elected(BOARDS as u8, NODE_IDS[0])
            .then_some(())
    });
    let discovery_ms = run_t0.elapsed().as_secs_f64() * 1_000.0;

    // Phase 2: Primary MCU 0 streams 64-tag + 64-pose frames at 100 Hz while backup stays silent.
    sh.stream_active.store(true, Ordering::Release);
    until(
        "all 3 consumers receive primary 64-tag batch target",
        || (sh.min_primary_frames() >= primary_target).then_some(()),
    );
    assert_eq!(
        sh.min_failover_frames(),
        0,
        "standby camera host must remain silent while primary is healthy"
    );

    // Phase 3: Drop primary MCU 0; verify lease expiry & unanimous failover election to MCU 1 (102).
    let drop_host_us = now_host_us();
    let drop_t0 = Instant::now();
    sh.drop_primary.store(true, Ordering::Release);
    let cam0 = cam0_h.join().expect("cam0 join");

    until(
        "all 4 surviving MCUs expire 101 and elect backup 102",
        || {
            sh.survivors_elected((BOARDS - 1) as u8, NODE_IDS[1])
                .then_some(())
        },
    );
    let elect_failover_ms = drop_t0.elapsed().as_secs_f64() * 1_000.0;

    // Phase 4: Verify seamless 100 Hz 64-tag takeover by MCU 1 across all 3 consumers.
    until(
        "all 3 consumers receive failover 64-tag batch target",
        || (sh.min_failover_frames() >= failover_target).then_some(()),
    );
    let first_tx_us = sh.backup_first_tx_us.load(Ordering::Acquire);
    let first_frame_failover_ms = first_tx_us.saturating_sub(drop_host_us) as f64 / 1_000.0;

    // Clean teardown.
    let run_elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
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
    td.assert_within("fleet mesh dense tags teardown");

    // Zero-error / zero-drop / zero-gap assertions across all 5 MCUs.
    for cam in [&cam0, &cam1] {
        assert_eq!(cam.port.busy_drops, 0, "cam {} busy_drops", cam.node_id);
        assert_eq!(cam.port.rx_errors, 0, "cam {} rx_errors", cam.node_id);
        assert_eq!(
            cam.beacon_sub.malformed, 0,
            "cam {} malformed beacons",
            cam.node_id
        );
        assert_eq!(cam.table.full_rejects, 0, "cam {} table full", cam.node_id);
        assert!(
            cam.tag_pub.frames_sent > 0,
            "cam {} sent 0 tag frames",
            cam.node_id
        );
        assert_eq!(
            cam.tag_pub.tags_sent,
            cam.tag_pub.frames_sent * (DENSE_TAG_MAX_DETECTIONS as u32)
        );
        assert_eq!(
            cam.tag_pub.poses_sent,
            cam.tag_pub.frames_sent * (DENSE_TAG_MAX_DETECTIONS as u32)
        );
    }
    assert!(
        cam1.table.expirations >= 1,
        "backup cam1 must record primary lease expiry"
    );

    let mut all_lat_us = Vec::new();
    let mut tcp_lat_us = Vec::new();
    let mut pty_lat_us = Vec::new();
    let mut total_rx_frames = 0_u32;
    let mut total_rx_tags = 0_u32;
    let mut total_rx_poses = 0_u32;

    for (idx, c) in consumers.iter().enumerate() {
        assert_eq!(c.port.busy_drops, 0, "cons {} busy_drops", c.node_id);
        assert_eq!(c.port.rx_errors, 0, "cons {} rx_errors", c.node_id);
        assert_eq!(
            c.beacon_sub.malformed, 0,
            "cons {} malformed beacons",
            c.node_id
        );
        assert_eq!(c.tag_sub.malformed, 0, "cons {} malformed tags", c.node_id);
        assert_eq!(c.tag_sub.seq_gaps, 0, "cons {} seq gaps", c.node_id);
        assert_eq!(
            c.bad_tag_counts, 0,
            "cons {} bad tag/pose counts",
            c.node_id
        );
        assert_eq!(
            c.tag_sub.source_switches, 1,
            "cons {} expected exactly 1 primary failover switch",
            c.node_id
        );
        assert!(
            c.table.expirations >= 1,
            "cons {} missed lease expiry",
            c.node_id
        );
        assert!(c.primary_frames >= primary_target);
        assert!(c.failover_frames >= failover_target);
        total_rx_frames += c.tag_sub.frames_ok;
        total_rx_tags += c.tag_sub.tags_received;
        total_rx_poses += c.tag_sub.poses_received;
        all_lat_us.extend_from_slice(&c.lat_us);
        if idx < 2 {
            tcp_lat_us.extend_from_slice(&c.lat_us);
        } else {
            pty_lat_us.extend_from_slice(&c.lat_us);
        }
    }

    if print_report {
        let all_sum = summarize_latencies(all_lat_us);
        let tcp_sum = summarize_latencies(tcp_lat_us);
        let pty_sum = summarize_latencies(pty_lat_us);
        println!("\n=== 5-MCU Mesh Discovery & 100 Hz 64-Tag Failover Soak ===");
        println!(
            "Elapsed: {:.2}s | discovery: {:.1} ms | lease_ms: {} | failover_elect: {:.1} ms | failover_first_frame: {:.1} ms | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            discovery_ms,
            LEASE_MS,
            elect_failover_ms,
            first_frame_failover_ms,
            teardown_ms,
        );
        println!(
            "TX: cam0(101)={} frames, cam1(102)={} frames | RX across 3 consumers: {} frames ({} tags, {} 6-DOF poses)",
            cam0.tag_pub.frames_sent,
            cam1.tag_pub.frames_sent,
            total_rx_frames,
            total_rx_tags,
            total_rx_poses,
        );
        println!("64-Tag+64-Pose (3,116 B) All Consumers lat: {all_sum}");
        println!("64-Tag+64-Pose (3,116 B) Wi-Fi/TCP lat:     {tcp_sum}");
        println!("64-Tag+64-Pose (3,116 B) USB-UART/PTY lat:  {pty_sum}");
        println!("Hygiene: 0 corrupt, 0 seq_gaps, 0 busy_drops, 0 rx_errors across all 5 MCUs");
    }
}

#[test]
fn five_mcu_mesh_discovery_election_64_tag_stream_and_failover() {
    run_mesh_soak(25, 25, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_mesh_discovery_64_tag_failover_soak() {
    run_mesh_soak(80, 80, true);
}
