//! 5-MCU Mixed-Transport 4-Sector Delta OTA (`"OD"` v1 / `"OA"` v1: `WriteData` + `CopyBase` +
//! `EraseFF`, simulated dropped & tampered chunk selective-ACK retry, atomic commit gate refusal
//! on tampered target CRC) + Concurrent 60 Hz Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::sector_ota_soak::{
    BAD_TARGET_SESSION_ID, PEERS, Shared, spawn_ota_host, spawn_pty_peer, spawn_tcp_peer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_sector_ota_soak(valid_sessions: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-sector-ota");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let host_h = spawn_ota_host(tcp_addr, valid_sessions, Arc::clone(&sh), sim_clk.handle());
    let p0_h = spawn_tcp_peer(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p1_h = spawn_tcp_peer(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p2_h = spawn_tcp_peer(2, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p3_h = spawn_pty_peer(3, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);
    until(
        "all 4 peers commit valid 4-sector delta OTA sessions, refuse tampered target CRC, and stream 60 Hz tags",
        || {
            (sh.host_done.load(Ordering::Acquire)
                && sh.min_commits() >= valid_sessions
                && sh.min_bad_target_refused() >= 1
                && sh.min_tags_ok() >= min_tags)
                .then_some(())
        },
    );

    let run_elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let host = host_h.join().expect("host join");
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
    td.assert_within("fleet sector ota teardown");

    assert_eq!(host.port.busy_drops, 0, "host busy_drops");
    assert_eq!(host.port.rx_errors, 0, "host rx_errors");
    assert_eq!(host.acks_bad, 0, "host bad ACKs");
    assert_eq!(host.valid_sessions_done, valid_sessions);
    assert_eq!(host.bad_target_rejected_peers, PEERS);
    assert_eq!(host.total_injected_drops, valid_sessions);
    assert_eq!(host.total_injected_tampers, valid_sessions);
    assert!(
        host.total_retransmits >= valid_sessions * 2,
        "expected selective-ACK retries for dropped + tampered chunks"
    );

    let mut tcp_chunks = Vec::new();
    let mut pty_chunks = Vec::new();
    let mut all_chunks = Vec::new();
    let mut all_tags = Vec::new();
    let mut total_tags = 0_u32;

    for (idx, p) in peers.iter().enumerate() {
        assert_eq!(p.port.busy_drops, 0, "peer {} busy_drops", p.node_id);
        assert_eq!(p.port.rx_errors, 0, "peer {} rx_errors", p.node_id);
        assert_eq!(
            p.image_mismatches, 0,
            "peer {} reconstructed target mismatch",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.commits_ok, valid_sessions,
            "peer {} commits_ok",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.bad_chunk_crc, valid_sessions,
            "peer {} must reject every injected tampered chunk",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.bad_sector_crc, 0,
            "peer {} unexpected bad_sector_crc",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.bad_target_crc, 1,
            "peer {} must refuse the tampered-target-CRC session at atomic commit gate",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.sectors_copied,
            valid_sessions + 1,
            "peer {} CopyBase count",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.sectors_erased,
            valid_sessions + 1,
            "peer {} EraseFF count",
            p.node_id
        );
        assert_eq!(
            p.ota_rx.sectors_written,
            (valid_sessions + 1) * 2,
            "peer {} WriteData count",
            p.node_id
        );
        let committed = p.committed_session.expect("committed valid session");
        assert_eq!(
            committed.0, valid_sessions,
            "peer {} last valid session",
            p.node_id
        );
        assert_ne!(committed.0, BAD_TARGET_SESSION_ID);
        assert!(
            p.flash_aborts >= 1,
            "peer {} abort on bad target CRC",
            p.node_id
        );
        assert_eq!(p.tag_sub.malformed, 0, "peer {} malformed tags", p.node_id);
        assert_eq!(p.tag_sub.seq_gaps, 0, "peer {} tag seq gaps", p.node_id);
        assert!(p.tag_sub.frames_ok >= min_tags);

        total_tags += p.tag_sub.frames_ok;
        all_chunks.extend_from_slice(&p.chunk_lat_us);
        all_tags.extend_from_slice(&p.tag_lat_us);
        if idx < 3 {
            tcp_chunks.extend_from_slice(&p.chunk_lat_us);
        } else {
            pty_chunks.extend_from_slice(&p.chunk_lat_us);
        }
    }

    if print_report {
        let c_sum = summarize_latencies(all_chunks);
        let tcp_sum = summarize_latencies(tcp_chunks);
        let pty_sum = summarize_latencies(pty_chunks);
        let s_sum = summarize_latencies(host.session_commit_lat_us);
        let t_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU 4-Sector Delta OTA (WriteData+CopyBase+EraseFF+Retry+CommitGate) & 60 Hz Detections Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | valid_sessions: {valid_sessions} (4/4 peers committed) | bad_target_crc_refused: 4/4 | chunks_tx: {} (retransmits: {}, drops: {}, tampers: {}) | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            host.total_chunks_sent,
            host.total_retransmits,
            host.total_injected_drops,
            host.total_injected_tampers,
            teardown_ms,
        );
        println!("OTA Chunk Delivery (All 4 Peers):           {c_sum}");
        println!("OTA Chunk TCP Peers (USB-NCM + 2x Wi-Fi):   {tcp_sum}");
        println!("OTA Chunk USB-UART/PTY COBS Peer:           {pty_sum}");
        println!("Full 4-Sector Delta Commit (w/ Drop+Tamper):{s_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {t_sum}");
        println!(
            "Hygiene: 0 image_mismatch, 0 bad_sector_crc, 0 tag_seq_gaps, 0 malformed_tags, 0 busy_drops, 0 rx_errors, 4/4 bad_target_crc refused"
        );
    }
}

#[test]
fn five_mcu_sector_delta_ota_with_retry_commit_gate_and_concurrent_60hz_tags() {
    run_sector_ota_soak(1, 12, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_sector_delta_ota_and_60hz_tags_soak() {
    run_sector_ota_soak(8, 60, true);
}
