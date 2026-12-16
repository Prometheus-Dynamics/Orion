//! 5-MCU Mixed-Transport 30 FPS Chunked Camera Preview (`"PC"` v1: 4 KiB JPEG + 12 KiB BTC4)
//! + Concurrent 60 Hz Detections + Simulated Chunk-Loss Recovery soak test.
//!
//! - MCU 0 (`101`, Ethernet/TCP): Primary camera host streaming 30 FPS alternating 4 KiB
//!   `JpegGray` (4 × 1024 B chunks) and 12 KiB `Btc4` (12 × 1024 B chunks) on `Lane::Bulk`
//!   concurrently with 60 Hz fiducial detections on `Lane::High` via `TxPacer`, injecting 1
//!   simulated chunk drop to prove clean stale-frame drop & recovery.
//! - MCU 1 (`102`, USB-NCM/TCP), MCU 2 (`103`, Wi-Fi/TCP), MCU 3 (`104`, Wi-Fi/TCP),
//!   MCU 4 (`105`, USB-UART/PTY COBS): 4 peer MCUs simultaneously reassembling every 4 KiB JPEG
//!   & 12 KiB BTC4 frame with whole-frame Castagnoli CRC-32C verification + bit-exact pattern
//!   checks while consuming 60 Hz detections with 0 gaps, 0 corrupt, 0 `busy_drops`, 0 `rx_errors`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::preview_soak::{
    BTC4_BYTES, JPEG_BYTES, Shared, spawn_camera_host, spawn_pty_peer, spawn_tcp_peer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_preview_soak(target_preview_frames: u32, drop_chunk_frame_seq: u32, print_report: bool) {
    let scratch = dir("fleet-preview-stream");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let cam_h = spawn_camera_host(
        tcp_addr,
        drop_chunk_frame_seq,
        Arc::clone(&sh),
        sim_clk.handle(),
    );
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
        "all 4 peers receive target 30 FPS previews + stale-frame recovery + 60 Hz tags",
        || {
            (sh.min_preview_ok() >= target_preview_frames
                && sh.min_stale_drops() >= 1
                && sh.min_tags_ok() >= target_preview_frames)
                .then_some(())
        },
    );

    let run_elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let cam = cam_h.join().expect("cam join");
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
    td.assert_within("fleet preview stream teardown");

    assert!(cam.dropped_chunk_injected, "expected simulated chunk loss");
    assert_eq!(cam.port.busy_drops, 0, "cam busy_drops");
    assert_eq!(cam.port.rx_errors, 0, "cam rx_errors");

    let mut all_jpeg = Vec::new();
    let mut all_btc4 = Vec::new();
    let mut tcp_prev = Vec::new();
    let mut pty_prev = Vec::new();
    let mut all_tags = Vec::new();
    let mut total_frames = 0_u32;
    let mut total_tags = 0_u32;

    for (idx, p) in peers.iter().enumerate() {
        assert_eq!(p.port.busy_drops, 0, "peer {} busy_drops", p.node_id);
        assert_eq!(p.port.rx_errors, 0, "peer {} rx_errors", p.node_id);
        assert_eq!(
            p.pattern_mismatches, 0,
            "peer {} payload mismatch",
            p.node_id
        );
        assert_eq!(
            p.preview_rx.malformed_chunks, 0,
            "peer {} malformed chunks",
            p.node_id
        );
        assert_eq!(
            p.preview_rx.bad_crc_frames, 0,
            "peer {} bad frame CRC",
            p.node_id
        );
        assert_eq!(
            p.preview_rx.oversize_dropped, 0,
            "peer {} oversize",
            p.node_id
        );
        assert_eq!(
            p.preview_rx.stale_frames_dropped, 1,
            "peer {} must drop exactly 1 stale frame from simulated chunk loss",
            p.node_id
        );
        assert!(p.preview_rx.frames_completed >= target_preview_frames);
        assert!(!p.jpeg_lat_us.is_empty() && !p.btc4_lat_us.is_empty());
        assert_eq!(p.tag_sub.malformed, 0, "peer {} malformed tags", p.node_id);
        assert_eq!(p.tag_sub.seq_gaps, 0, "peer {} tag seq gaps", p.node_id);
        total_frames += p.preview_rx.frames_completed;
        total_tags += p.tag_sub.frames_ok;
        all_jpeg.extend_from_slice(&p.jpeg_lat_us);
        all_btc4.extend_from_slice(&p.btc4_lat_us);
        all_tags.extend_from_slice(&p.tag_lat_us);
        if idx < 3 {
            tcp_prev.extend_from_slice(&p.jpeg_lat_us);
            tcp_prev.extend_from_slice(&p.btc4_lat_us);
        } else {
            pty_prev.extend_from_slice(&p.jpeg_lat_us);
            pty_prev.extend_from_slice(&p.btc4_lat_us);
        }
    }

    if print_report {
        let j_sum = summarize_latencies(all_jpeg);
        let b_sum = summarize_latencies(all_btc4);
        let tcp_sum = summarize_latencies(tcp_prev);
        let pty_sum = summarize_latencies(pty_prev);
        let t_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU 30 FPS Chunked Preview (4 KiB JPEG + 12 KiB BTC4) & 60 Hz Detections Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | cam_tx: {} frames ({} chunks) | peer_rx: {} frames + {} 60 Hz tag frames | stale_drops: 1/peer (4/4 recovered!) | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            cam.preview_pub.frames_submitted,
            cam.preview_pub.chunks_sent,
            total_frames,
            total_tags,
            teardown_ms,
        );
        println!("4 KiB JPEG ({JPEG_BYTES} B) Complete-Frame lat:  {j_sum}");
        println!("12 KiB BTC4 ({BTC4_BYTES} B) Complete-Frame lat: {b_sum}");
        println!("Preview TCP Peers (USB-NCM + 2x Wi-Fi):     {tcp_sum}");
        println!("Preview USB-UART/PTY COBS Peer:             {pty_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {t_sum}");
        println!(
            "Hygiene: 0 corrupt, 0 bad_frame_crc, 0 payload_mismatch, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors"
        );
    }
}

#[test]
fn five_mcu_30fps_chunked_preview_with_concurrent_60hz_tags_and_loss_recovery() {
    run_preview_soak(10, 4, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_30fps_chunked_preview_and_60hz_tags_soak() {
    run_preview_soak(45, 10, true);
}
