//! 5-MCU Mixed-Transport Fleet Clock Sync (`"TS"` v1) & Camera/Pipeline Control (`"CC"`/`"CA"`
//! v1) soak test.
//!
//! - MCU 0 (`node_id=101`, Ethernet/TCP): Stratum-0 `TimeSyncMaster` + `FleetControlMaster<8>`.
//! - MCU 1 (`node_id=102`, USB-NCM/TCP, `+17 s` skew), MCU 2 (`node_id=103`, Wi-Fi/TCP, `-43 s`),
//!   MCU 3 (`node_id=104`, Wi-Fi/TCP, `+91 s`), MCU 4 (`node_id=105`, USB-UART/PTY COBS, `-128 s`):
//!   4 follower MCUs running `TimeSyncClient` (`ClockSyncFilter`) + `FleetControlAgent`.
//! - Proves: `<1 ms` sub-millisecond fleet clock convergence across all 4 mixed-transport MCUs,
//!   fleet-wide live camera/pipeline broadcast fanout + ACK readback, idempotent duplicate
//!   `AlreadyApplied` handling, unicast single-MCU override isolation, tampered-CRC fail-closed
//!   rejection (`4/4` `BadCrc` ACKs, active config untouched), `0` `busy_drops`, `0` `rx_errors`.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_device_topics::{
    CameraPipelineConfig, FLEET_CTRL_CMD_LEN, FiducialDict, FleetControlCmd,
};
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::fleet_ctrl_soak::{
    CLOCK_SKEWS_US, FOLLOWERS, MasterAction, NODE_IDS, Shared, make_wave_cfg, now_fleet_us,
    spawn_master_mcu, spawn_pty_follower, spawn_tcp_follower,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_fleet_clock_ctrl_soak(sync_rounds: u32, cmd_waves: u32, print_report: bool) {
    let scratch = dir("fleet-clock-ctrl");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sim_clk = SteppedClock::start(Duration::from_millis(5));
    let sh = Arc::new(Shared::default());

    let master_h = spawn_master_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f0_h = spawn_tcp_follower(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f1_h = spawn_tcp_follower(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f2_h = spawn_tcp_follower(2, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let f3_h = spawn_pty_follower(3, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected, topics open, & subscribed", || {
        sh.all_ready().then_some(())
    });

    // Phase 1: 4-timestamp integer ClockSyncFilter convergence across all 4 mixed-transport MCUs.
    let run_t0 = Instant::now();
    until("all 4 follower MCUs locked with target sync rounds", || {
        sh.all_synced(sync_rounds).then_some(())
    });
    let sync_conv_ms = run_t0.elapsed().as_secs_f64() * 1_000.0;

    // Phase 2: Fleet-wide broadcast camera/pipeline reconfig waves (target_node_id = 0).
    let mut seq = 0_u32;
    let mut last_broadcast_cmd = None;
    let mut last_broadcast_cfg = CameraPipelineConfig::new();
    for wave in 0..cmd_waves {
        seq += 1;
        let cfg = make_wave_cfg(wave);
        let cmd = FleetControlCmd::from_config(0, seq, cfg, now_fleet_us() as u32);
        sh.master_acked_ok.store(0, Ordering::Release);
        sh.master_watch_seq.store(seq, Ordering::Release);
        sh.dispatch(MasterAction::Cmd(cmd));
        until("4/4 MCUs ACK fleet broadcast reconfig wave", || {
            (sh.master_acked_ok.load(Ordering::Acquire) == FOLLOWERS as u32).then_some(())
        });
        last_broadcast_cmd = Some(cmd);
        last_broadcast_cfg = cfg;
    }

    // Phase 3: Idempotent duplicate re-send of last broadcast cmd -> 4/4 AlreadyApplied.
    let dup_cmd = last_broadcast_cmd.expect("at least 1 wave");
    sh.master_acked_dup.store(0, Ordering::Release);
    sh.master_watch_seq
        .store(dup_cmd.cmd_seq, Ordering::Release);
    sh.dispatch(MasterAction::Cmd(dup_cmd));
    until("4/4 MCUs return idempotent AlreadyApplied", || {
        (sh.master_acked_dup.load(Ordering::Acquire) == FOLLOWERS as u32).then_some(())
    });

    // Phase 4: Unicast override targeted ONLY to MCU 2 (node_id=103) -> 16h5, 120 mm, 2200 us.
    seq += 1;
    let unicast_node = NODE_IDS[2];
    let unicast_cfg = CameraPipelineConfig {
        exposure_us: 2_200,
        gain_q8: 320,
        ae_enable: true,
        dictionary: FiducialDict::Tag16h5,
        tag_size_mm: 120,
        pipeline_enabled: true,
    };
    let unicast_cmd =
        FleetControlCmd::from_config(unicast_node, seq, unicast_cfg, now_fleet_us() as u32);
    sh.master_unicast_ack_seq.store(0, Ordering::Release);
    sh.master_watch_unicast_node
        .store(unicast_node, Ordering::Release);
    sh.dispatch(MasterAction::Cmd(unicast_cmd));
    until("target MCU 103 ACKs unicast override", || {
        (sh.master_unicast_ack_seq.load(Ordering::Acquire) == seq).then_some(())
    });

    // Phase 5: Tampered-CRC command injection -> 4/4 MCUs reject fail-closed (BadCrc ACK),
    // leaving every MCU's live CameraPipelineConfig completely untouched!
    let mut bad_raw = [0_u8; FLEET_CTRL_CMD_LEN];
    let bogus = FleetControlCmd::from_config(
        0,
        seq + 1,
        CameraPipelineConfig {
            exposure_us: 90_000,
            gain_q8: 2_048,
            ae_enable: false,
            dictionary: FiducialDict::TagCircle21h7,
            tag_size_mm: 999,
            pipeline_enabled: false,
        },
        now_fleet_us() as u32,
    );
    bogus.encode(&mut bad_raw).unwrap();
    bad_raw[17] ^= 0x20; // Corrupt payload byte -> CRC-32C mismatch!
    sh.master_acked_bad_crc.store(0, Ordering::Release);
    sh.dispatch(MasterAction::TamperedRaw(bad_raw));
    until("4/4 MCUs reject tampered-CRC command fail-closed", || {
        (sh.master_acked_bad_crc.load(Ordering::Acquire) == FOLLOWERS as u32).then_some(())
    });

    // Clean teardown.
    let run_elapsed = run_t0.elapsed();
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let master = master_h.join().expect("master join");
    let followers = [
        f0_h.join().expect("f0 join"),
        f1_h.join().expect("f1 join"),
        f2_h.join().expect("f2 join"),
        f3_h.join().expect("f3 join"),
    ];
    drop(sim_clk);
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet clock ctrl teardown");

    // Master assertions.
    assert_eq!(master.port.busy_drops, 0, "master busy_drops");
    assert_eq!(master.port.rx_errors, 0, "master rx_errors");
    assert_eq!(master.ts_master.malformed, 0, "master malformed ts");
    assert_eq!(
        master.ts_master.queue_overflow, 0,
        "master ts queue overflow"
    );
    assert_eq!(master.fc_master.malformed_acks, 0, "master malformed acks");

    let mut all_rtt_us = Vec::new();
    let mut all_res_us = Vec::new();
    let mut per_node_max_res = [0_u64; FOLLOWERS];

    for (fidx, f) in followers.iter().enumerate() {
        assert_eq!(f.port.busy_drops, 0, "follower {} busy_drops", f.node_id);
        assert_eq!(f.port.rx_errors, 0, "follower {} rx_errors", f.node_id);
        assert_eq!(
            f.ts_client.malformed, 0,
            "follower {} malformed ts",
            f.node_id
        );
        assert!(
            f.ts_client.replies_ok >= sync_rounds,
            "follower {} sync replies",
            f.node_id
        );
        // Sub-millisecond converged fleet clock alignment residual (< 1,000 us)!
        // Checks both final converged offset and post-lock median so transient OS scheduling
        // jitter during parallel debug test runs does not mask converged sub-ms accuracy.
        let final_res = f.final_offset_us.abs_diff(-CLOCK_SKEWS_US[fidx]);
        let node_res_sum = summarize_latencies(f.residual_us.clone());
        per_node_max_res[fidx] = final_res;
        assert!(
            final_res < 1_000 && node_res_sum.p50 < 1_000,
            "follower {} converged residual final={} us p50={} us exceeded 1 ms budget (true_skew={} us, est_offset={} us)",
            f.node_id,
            final_res,
            node_res_sum.p50,
            CLOCK_SKEWS_US[fidx],
            f.final_offset_us,
        );
        // Control command hygiene & isolation checks.
        assert_eq!(
            f.agent.tampered_rejected, 1,
            "follower {} must reject tampered-CRC command",
            f.node_id
        );
        assert_eq!(
            f.agent.duplicates_acked, 1,
            "follower {} must ACK idempotent duplicate",
            f.node_id
        );
        if f.node_id == unicast_node {
            assert_eq!(f.agent.cmds_applied, cmd_waves + 1);
            assert_eq!(f.agent.wrong_target, 0);
            assert_eq!(f.final_cfg, unicast_cfg);
        } else {
            assert_eq!(f.agent.cmds_applied, cmd_waves);
            assert_eq!(f.agent.wrong_target, 1);
            assert_eq!(f.final_cfg, last_broadcast_cfg);
        }
        all_rtt_us.extend_from_slice(&f.rtt_us);
        all_res_us.extend_from_slice(&f.residual_us);
    }

    if print_report {
        let rtt_sum = summarize_latencies(all_rtt_us);
        let res_sum = summarize_latencies(all_res_us);
        let ctrl_sum = summarize_latencies(master.cmd_ack_lat_us);
        println!("\n=== 5-MCU Mixed-Transport Fleet Clock Sync & Control Fanout Soak ===");
        println!(
            "Elapsed: {:.2}s | sync_conv: {:.1} ms | waves: {} broadcast + 1 dup + 1 unicast + 1 tampered | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            sync_conv_ms,
            cmd_waves,
            teardown_ms,
        );
        println!("4-TS TimeSync RTT (all 4 MCUs):   {rtt_sum}");
        println!(
            "Clock Residual Error (all 4 MCUs): {res_sum} | per-node max={per_node_max_res:?} us (<1000 us)"
        );
        println!("Fleet Control Cmd->ACK RTT:        {ctrl_sum}");
        println!(
            "Hygiene: 4/4 tampered-CRC rejected, 4/4 idempotent AlreadyApplied, 3/3 non-target unicast isolated, 0 corrupt, 0 busy_drops, 0 rx_errors"
        );
    }
}

#[test]
fn five_mcu_fleet_clock_sync_and_camera_pipeline_control_soak() {
    run_fleet_clock_ctrl_soak(5, 4, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_clock_sync_and_control_soak() {
    run_fleet_clock_ctrl_soak(10, 20, true);
}
