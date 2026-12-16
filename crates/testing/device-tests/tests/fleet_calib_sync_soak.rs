//! 5-board Fleet Calibration Push, Tamper-Rejection & Hot-Apply soak test.
//!
//! - Board 0 (TCP Coordinator MCU): runs `CalibSyncManager<12>` pushing unique per-board
//!   `CameraIntrinsics`, `CameraExtrinsics`, and `ImuBias` (`"SC"` v1, 64 B) to all 4 PTY MCUs,
//!   injecting a tampered CRC-32C packet, and verifying 100% continuous 120 Hz Vision reception.
//! - Boards 1..=4 (4 PTY MCUs): seed factory rev 1 at boot, stream 120 Hz `ClockSync`-aligned
//!   Vision continuously, hot-apply rev 2, reject tampered CRC-32C fail-closed preserving rev 2,
//!   and hot-apply valid rev 3 retry to 4/4 (12/12 targets) ACKed.
//! - Host `PeerHealthMonitor<5>`: tracks all 5 boards `Online`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::calib_soak::{
    BOARDS, NODES, PHASE_INJECT_TAMPER, PHASE_PUSH_REV2, PHASE_PUSH_REV3, Shared, TOTAL_TARGETS,
    calib_trio, spawn_calib_coordinator, spawn_calib_node,
};
use crate::common::clock::{SteppedClock, UsableTimer, spawn_fleet_health_host};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_calib_sync_soak(min_vis_frames: u32, print_report: bool) {
    let scratch = dir("fleet-calib");
    let (mut links, mut masters) = (Vec::with_capacity(NODES), Vec::with_capacity(NODES));
    for bid in 1..BOARDS {
        let (m, slave) = pty();
        let link = scratch.join(format!("tty-{bid}"));
        symlink(&slave, &link).expect("symlink");
        links.push(link);
        masters.push(m);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &links);
    let (tcp_addr, sock) = (board.network(), board.socket().to_owned());
    let logic = Logic::start(settings(scratch.path()));
    let sim_clk = SteppedClock::start(Duration::from_millis(5));
    let host_stop = Arc::new(AtomicBool::new(false));
    let min_hb = Arc::new(AtomicU32::new(0));
    let host_h = spawn_fleet_health_host::<BOARDS>(
        sock,
        "calib-health-host",
        Arc::clone(&host_stop),
        Arc::clone(&min_hb),
        sim_clk.handle(),
    );
    let sh = Arc::new(Shared::default());

    let coord_h = spawn_calib_coordinator(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let node_hs: Vec<_> = masters
        .into_iter()
        .enumerate()
        .map(|(i, m)| spawn_calib_node(i + 1, m, Arc::clone(&sh), sim_clk.handle()))
        .collect();

    until("all 5 boards ClockSync settled & subscribed", || {
        sh.all_ready().then_some(())
    });

    // Phase 1: Simultaneous 4-board Rev 2 calibration push (12 targets) under live 120 Hz Vision.
    let run_t0 = Instant::now();
    sh.live.store(true, Ordering::Release);
    sh.phase.store(PHASE_PUSH_REV2, Ordering::Release);
    until("all 4 boards (12/12 targets) hot-applied Rev 2", || {
        (sh.coord_synced.load(Ordering::Acquire) == TOTAL_TARGETS as u32
            && sh
                .node_min_rev
                .iter()
                .all(|r| r.load(Ordering::Acquire) == 2))
        .then_some(())
    });

    // Phase 2: Inject tampered CRC-32C packet -> fail-closed refusal on all 4 MCUs, Rev 2 preserved.
    sh.phase.store(PHASE_INJECT_TAMPER, Ordering::Release);
    until("all 4 boards rejected tampered CRC-32C packet", || {
        (sh.tamper_sent.load(Ordering::Acquire)
            && sh
                .node_crc_rejects
                .iter()
                .all(|c| c.load(Ordering::Acquire) >= 1)
            && sh.coord_nacks.load(Ordering::Acquire) >= NODES as u32)
            .then_some(())
    });
    assert!(
        sh.node_min_rev
            .iter()
            .all(|r| r.load(Ordering::Acquire) == 2)
    );

    // Phase 3: Valid field retry to Rev 3 -> 4/4 boards (12/12 targets) ACKed under 120 Hz Vision!
    sh.phase.store(PHASE_PUSH_REV3, Ordering::Release);
    until(
        "all 4 boards (12/12 targets) hot-applied Rev 3 + vision tail",
        || {
            (sh.coord_synced.load(Ordering::Acquire) == TOTAL_TARGETS as u32
                && sh
                    .node_min_rev
                    .iter()
                    .all(|r| r.load(Ordering::Acquire) == 3)
                && sh.coord_vis_rx.load(Ordering::Acquire) >= min_vis_frames
                && min_hb.load(Ordering::Acquire) >= 2)
                .then_some(())
        },
    );

    let wall_s = run_t0.elapsed().as_secs_f64();
    sh.stop.store(true, Ordering::Release);
    host_stop.store(true, Ordering::Release);

    let coord = coord_h.join().expect("coord");
    let nodes: Vec<_> = node_hs
        .into_iter()
        .map(|h| h.join().expect("node"))
        .collect();
    let host = host_h.join().expect("host");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet calib sync teardown");

    let vis_lat = summarize_latencies(coord.vision_lat_us);
    let rtt_lat = summarize_latencies(coord.calib_rtt_us);

    if print_report {
        println!("\n=== 5-Board Fleet Calibration Push, Tamper-Rejection & Hot-Apply Soak ===");
        println!(
            "  Run: {wall_s:.2} s | pushes={} acks={} nacks={} all_synced={} | 120 Hz vis_rx={} (gaps={})",
            coord.sync.pushes_sent,
            coord.sync.acks_received,
            coord.sync.nacks_received,
            coord.all_synced,
            coord.vsub.frames_ok,
            coord.vis_seq_gaps
        );
        println!("  120 Hz Vision lat:   {vis_lat}");
        println!("  Calib Push->ACK RTT: {rtt_lat}");
        println!(
            "  Health: all_online={} heartbeats={:?} | teardown={teardown_ms:.1} ms",
            host.all_healthy, host.heartbeats
        );
        for n in &nodes {
            println!(
                "  MCU {} (PTY): vis_tx={} | calib applied={} crc_rej={} acks_tx={} rev2_preserved={} busy={} clk<={} us",
                n.bid,
                n.vpub.frames_sent,
                n.rx.applied,
                n.rx.rejected_crc,
                n.rx.acks_sent,
                n.rev2_preserved_after_tamper,
                n.port.busy_drops,
                n.clock_err_us
            );
        }
    }

    assert!(coord.all_synced);
    assert_eq!(
        (
            coord.sync.malformed_acks,
            coord.vsub.malformed,
            coord.vis_seq_gaps,
            host.malformed_health
        ),
        (0, 0, 0, 0)
    );
    assert!(coord.sync.nacks_received >= NODES as u32);
    assert!(host.all_healthy && host.heartbeats.iter().all(|&h| h >= 2));
    assert_eq!((coord.port.busy_drops, coord.port.rx_errors), (0, 0));
    assert!(coord.clock_err_us < 50_000);

    for n in &nodes {
        assert_eq!((n.port.busy_drops, n.port.rx_errors), (0, 0));
        assert!(n.clock_err_us < 50_000);
        assert!(n.rev2_preserved_after_tamper);
        assert_eq!(n.rx.rejected_crc, 1);
        assert_eq!(n.rx.applied, 6); // 3 kinds * (Rev 2 + Rev 3).
        let want3 = calib_trio(n.bid as u16, 3, false);
        for (k, want) in want3.iter().enumerate() {
            let got = n.final_trio[k].expect("final calib");
            assert_eq!((got.calib_rev, got.payload), (3, want.payload));
        }
    }
}

#[test]
fn five_board_calib_push_tamper_hot_apply_soak() {
    run_calib_sync_soak(160, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_calib_push_tamper_hot_apply_soak() {
    run_calib_sync_soak(600, true);
}
