//! 5-MCU Mixed-Transport `FleetOtaStagingCoordinator` (`"OM"` / `"OC"` / `"OA"` v1) Chunked OTA
//! Staging, Selective Retransmit, Atomic Commit/Rollback & PTY Resume Soak Test & Benchmark.
//!
//! Exercises:
//! - MCU 101 (Ethernet/TCP): `FleetOtaStagingCoordinator<8>` + concurrent 60 Hz 16-tag
//!   `DenseTagPublisher` (`Lane::High`)
//! - MCU 102 (USB-NCM/TCP): nominal clean `OtaNodeStager<64>` + 60 Hz 16-tag subscriber
//!   (`0 seq_gaps`)
//! - MCU 103 (Wi-Fi/TCP): drops 4 initial broadcast chunks -> triggers selective
//!   `missing_window_mask` unicast retransmits + rejects 4/4 corrupt-CRC `"OC"` chunks fail-closed
//! - MCU 104 (Wi-Fi/TCP): Phase 1 flash bit-flip -> `CrcMismatch` -> fleet-wide fail-closed
//!   `AbortRollback` (all 4 peers keep initial firmware version); Phase 2 drops 2 chunks ->
//!   recovers selectively -> `VerifiedReady` -> atomic `Committed`
//! - MCU 105 (USB-UART/PTY COBS): Phase 2 real PTY hot-unplug mid-transfer (after 5 chunks
//!   staged) -> atomic PTY symlink swap reconnect -> preserves staged chunks -> resumes missing
//!   chunks via selective `missing_window_mask` -> `VerifiedReady` -> fleet `Committed`!

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::ota_staging_soak::{
    COMMIT_FW_VERSION, ROLLBACK_FW_VERSION, Shared, spawn_coord_mcu, spawn_drop_corrupt_mcu,
    spawn_nominal_tag_mcu, spawn_pty_resume_mcu, spawn_rollback_drop_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_rollout(sh: &Shared, cmd_seq: u32, rollout_id: u32, version: u32, expected_result: u32) {
    sh.rollout_version.store(version, Ordering::Release);
    sh.rollout_cmd
        .store((cmd_seq << 16) | (rollout_id & 0xFFFF), Ordering::Release);
    until("coordinator completes OTA staging rollout", || {
        (sh.rollout_done_seq.load(Ordering::Acquire) == cmd_seq).then_some(())
    });
    assert_eq!(
        sh.last_rollout_result.load(Ordering::Acquire),
        expected_result,
        "rollout {rollout_id} outcome mismatch"
    );
}

fn run_ota_staging_soak(extra_commit_rollouts: u32, target_tags: u32, print_report: bool) {
    let scratch = dir("fleet-ota-staging");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board =
        Board::start_for_node_with_links(scratch.path(), std::slice::from_ref(&pty_link));
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let c_h = spawn_coord_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n2_h = spawn_nominal_tag_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n3_h = spawn_drop_corrupt_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n4_h = spawn_rollback_drop_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let n5_h = spawn_pty_resume_mcu(pty_master, pty_link, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: Rollout 1 — MCU 104 suffers flash corruption -> full-image CRC-32C mismatch ->
    // coordinator broadcasts fail-closed AbortRollback -> all 4 peers roll back cleanly!
    sh.n104_corrupt_flash_rollout.store(1, Ordering::Release);
    run_rollout(&sh, 1, 1, ROLLBACK_FW_VERSION, 2);

    // Phase 2: Rollout 2 — MCU 103 drops chunks {1, 4, 7, 10} + receives 4/4 corrupt-CRC OC
    // chunks (rejected fail-closed); MCU 104 drops chunks {2, 8}; MCU 105 (PTY) hot-unplugs
    // mid-transfer after 5 chunks -> reconnects -> preserves staged chunks -> resumes missing
    // chunks selectively -> all 4 reach VerifiedReady -> atomic fleet Commit!
    sh.n104_corrupt_flash_rollout.store(0, Ordering::Release);
    sh.inject_bad_oc_to_103.store(4, Ordering::Release);
    sh.n103_drop_mask.store(
        (1 << 1) | (1 << 4) | (1 << 7) | (1 << 10),
        Ordering::Release,
    );
    sh.n104_drop_mask
        .store((1 << 2) | (1 << 8), Ordering::Release);
    sh.n105_unplug_on_rollout.store(2, Ordering::Release);
    run_rollout(&sh, 2, 2, COMMIT_FW_VERSION, 1);

    assert!(sh.n105_unplugged_mid.load(Ordering::Acquire));
    assert!(sh.n105_reconnected_ready.load(Ordering::Acquire));
    assert_eq!(sh.inject_bad_oc_to_103.load(Ordering::Acquire), 0);

    // Optional extra commit rollouts with selective chunk drops for release benchmark sampling.
    let mut final_version = COMMIT_FW_VERSION;
    for i in 0..extra_commit_rollouts {
        let seq = 3 + i;
        let rid = 3 + i;
        let ver = COMMIT_FW_VERSION + i + 1;
        final_version = ver;
        sh.n103_drop_mask
            .store((1 << 3) | (1 << 9), Ordering::Release);
        run_rollout(&sh, seq, rid, ver, 1);
    }

    until("concurrent 60 Hz tags reached", || {
        (sh.tags_rx.load(Ordering::Acquire) >= target_tags).then_some(())
    });

    let elapsed = run_t0.elapsed();
    sh.stop.store(true, Ordering::Release);

    let crd = c_h.join().expect("coord join");
    let n2 = n2_h.join().expect("n2 join");
    let n3 = n3_h.join().expect("n3 join");
    let n4 = n4_h.join().expect("n4 join");
    let n5 = n5_h.join().expect("n5 join");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet ota staging teardown");

    let tag_sub = n2.tag_sub.expect("n2 tag stats");

    if print_report {
        let mut om_del = Vec::new();
        let mut oc_del = Vec::new();
        for n in [&n2, &n3, &n4, &n5] {
            om_del.extend_from_slice(&n.om_delivery_us);
            oc_del.extend_from_slice(&n.oc_delivery_us);
        }
        let om_s = summarize_latencies(om_del);
        let oc_s = summarize_latencies(oc_del);
        let oa_s = summarize_latencies(crd.oa_delivery_us.clone());
        let tag_s = summarize_latencies(n2.tag_lat_us.clone());
        let pty_rec = sh.n105_reconnect_lat_us.load(Ordering::Acquire);

        println!("\n=== 5-MCU FleetOtaStagingCoordinator (OM/OC/OA v1) Chunked OTA Soak ===");
        println!(
            "Elapsed: {:.2}s | committed/rolled_back: {}/{} | sel_retransmit: {} | n103_bad_oc_rej: {} | pty_rec: {} us | 60Hz tags: {} | teardown: {:.1} ms",
            elapsed.as_secs_f64(),
            crd.stats.rollouts_committed,
            crd.stats.rollouts_rolled_back,
            crd.stats.selective_retransmits_tx,
            n3.stager.chunks_bad_crc,
            pty_rec,
            tag_sub.frames_ok,
            teardown_ms,
        );
        println!("OM Manifest Delivery (Stage/Commit/Abort):  {om_s}");
        println!("OC Chunk Delivery (Broadcast + Retransmit): {oc_s}");
        println!("OA Selective-NACK Ack Delivery:             {oa_s}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_s}");
        println!(
            "Hygiene: acks_bad={}, manifests_bad={}, tag_gaps={}, busy_drops={}, rx_errors={}",
            crd.stats.acks_bad,
            n2.stager.manifests_bad
                + n3.stager.manifests_bad
                + n4.stager.manifests_bad
                + n5.stager.manifests_bad,
            tag_sub.seq_gaps,
            crd.port.busy_drops
                + n2.port.busy_drops
                + n3.port.busy_drops
                + n4.port.busy_drops
                + n5.port.busy_drops
                + crd.stats.busy_drops
                + n2.stager.busy_drops
                + n3.stager.busy_drops
                + n4.stager.busy_drops
                + n5.stager.busy_drops,
            crd.port.rx_errors
                + n2.port.rx_errors
                + n3.port.rx_errors
                + n4.port.rx_errors
                + n5.port.rx_errors,
        );
    }

    assert_eq!(crd.stats.rollouts_rolled_back, 1);
    assert_eq!(crd.stats.rollouts_committed, 1 + extra_commit_rollouts);
    assert_eq!(crd.stats.rollbacks_triggered, 1);
    assert!(
        crd.stats.selective_retransmits_tx >= 11,
        "expected selective retransmits for n103(4) + n104(2) + n105 PTY resume(>=5), got {}",
        crd.stats.selective_retransmits_tx
    );
    assert_eq!(crd.stats.acks_bad, 0);
    assert_eq!(crd.stats.busy_drops, 0);
    assert_eq!(crd.port.busy_drops, 0);
    assert_eq!(crd.port.rx_errors, 0);

    assert_eq!(n3.stager.chunks_bad_crc, 4);
    assert!(n3.dropped_chunks >= 4);
    assert_eq!(n4.dropped_chunks, 2);
    assert_eq!(n4.stager.crc_mismatches, 1);

    for n in [&n2, &n3, &n4, &n5] {
        assert_eq!(
            n.active_version, final_version,
            "node {} did not converge to final committed version",
            n.node_id
        );
        assert_eq!(
            n.stager.commits_ok,
            1 + extra_commit_rollouts,
            "node {} commits_ok",
            n.node_id
        );
        assert_eq!(n.stager.rollbacks_ok, 1, "node {} rollbacks_ok", n.node_id);
        assert_eq!(
            n.stager.manifests_bad, 0,
            "node {} manifests_bad",
            n.node_id
        );
        assert_eq!(
            n.stager.busy_drops, 0,
            "node {} stager busy drops",
            n.node_id
        );
        assert_eq!(n.port.busy_drops, 0, "node {} port busy drops", n.node_id);
        assert_eq!(n.port.rx_errors, 0, "node {} port rx errors", n.node_id);
    }

    assert_eq!(tag_sub.seq_gaps, 0);
    assert!(tag_sub.frames_ok >= target_tags);
    assert!(crd.tag_pub.frames_sent >= target_tags);
}

#[test]
fn five_mcu_fleet_ota_staging_selective_retransmit_crc_rollback_pty_resume_and_60hz_tags() {
    run_ota_staging_soak(0, 25, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_ota_staging_soak() {
    run_ota_staging_soak(6, 90, true);
}
