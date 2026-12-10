//! 5-MCU Mixed-Transport `FleetRelayMux` (`"RM"`/`"RA"` v1) Camera-Relay Fan-Out Soak Test.
//!
//! Exercises 1 source MCU (Ethernet/TCP, 60 Hz BTC4 + concurrent 60 Hz 16-tag detections) fanning
//! out to 4 sinks across mixed transports:
//! - MCU 102 (USB-NCM/TCP): fast full-rate 60 Hz sink + 16-tag subscriber
//! - MCU 103 (Wi-Fi/TCP): slow (~14 Hz) sink proving latest-frame coalescing without stalling source
//! - MCU 104 (Wi-Fi/TCP): corrupted-CRC burst sink proving fail-closed CRC-32C rejection & recovery
//! - MCU 105 (USB-UART/PTY COBS): hot-unplug -> `Stale` -> replug -> `Active` keyframe recovery

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_device_topics::RelaySinkState;
use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::relay_mux_soak::{
    Shared, spawn_corrupt_sink, spawn_fast_sink, spawn_reconnect_pty_sink, spawn_slow_sink,
    spawn_source_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn run_relay_mux_soak(min_post_reconnect: u32, min_tags: u32, print_report: bool) {
    let scratch = dir("fleet-relay-mux");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board =
        Board::start_for_node_with_links(scratch.path(), std::slice::from_ref(&pty_link));
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let src_h = spawn_source_mcu(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let s1_h = spawn_fast_sink(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let s2_h = spawn_slow_sink(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let s3_h = spawn_corrupt_sink(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let s4_h = spawn_reconnect_pty_sink(pty_master, pty_link, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: All 4 sinks active and acknowledging clean frames.
    until("Phase 1: all 4 sinks active & ACKing clean frames", || {
        (sh.src_active_sinks.load(Ordering::Acquire) == 4
            && sh.src_sink_acked[0].load(Ordering::Acquire) >= 6
            && sh.src_sink_acked[1].load(Ordering::Acquire) >= 1
            && sh.src_sink_acked[2].load(Ordering::Acquire) >= 4
            && sh.src_sink_acked[3].load(Ordering::Acquire) >= 4)
            .then_some(())
    });

    // Phase 2: Inject 6 CRC errors on Sink 104 AND hot-unplug USB-UART PTY Sink 105.
    let pre_p2_fast = sh.src_sink_acked[0].load(Ordering::Acquire);
    sh.corrupt_104_budget.store(6, Ordering::Release);
    sh.disconnect_105.store(true, Ordering::Release);

    until("Phase 2: Sink 105 unplugged", || {
        sh.disconnected_105.load(Ordering::Acquire).then_some(())
    });
    until(
        "Phase 2: Sink 105 marked Stale, Sink 104 reports >=6 CRC errs & recovers, Slow Sink 103 coalesces",
        || {
            (sh.src_sink_is_stale[3].load(Ordering::Acquire)
                && sh.src_sink_stale_trans[3].load(Ordering::Acquire) >= 1
                && sh.src_active_sinks.load(Ordering::Acquire) == 3
                && sh.src_sink_crc_err[2].load(Ordering::Acquire) >= 6
                && sh.corrupt_104_budget.load(Ordering::Acquire) == 0
                && sh.src_sink_dropped[1].load(Ordering::Acquire) >= 6
                && sh.src_sink_acked[0].load(Ordering::Acquire) >= pre_p2_fast + 15)
                .then_some(())
        },
    );

    // Verify Sink 104 resumes clean Accepted frames immediately after the CRC corruption burst.
    let post_crc_104 = sh.src_sink_acked[2].load(Ordering::Acquire);
    until(
        "Phase 2b: Sink 104 resumes clean Accepted frames after CRC burst",
        || (sh.src_sink_acked[2].load(Ordering::Acquire) >= post_crc_104 + 6).then_some(()),
    );

    // Phase 3: Replug USB-UART PTY Sink 105 -> deterministic Stale -> Active recovery + keyframes.
    sh.reconnect_105.store(true, Ordering::Release);
    until(
        "Phase 3: Sink 105 recovers Active & receives post-reconnect frames + 60 Hz tags",
        || {
            (!sh.src_sink_is_stale[3].load(Ordering::Acquire)
                && sh.src_sink_recoveries[3].load(Ordering::Acquire) >= 1
                && sh.src_active_sinks.load(Ordering::Acquire) == 4
                && sh.reconnected_105_frames.load(Ordering::Acquire) >= min_post_reconnect
                && sh.tags_rx.load(Ordering::Acquire) >= min_tags)
                .then_some(())
        },
    );

    let elapsed = run_t0.elapsed();
    sh.stop.store(true, Ordering::Release);

    let src = src_h.join().expect("src join");
    let s_fast = s1_h.join().expect("fast sink join");
    let s_slow = s2_h.join().expect("slow sink join");
    let s_corrupt = s3_h.join().expect("corrupt sink join");
    let s_rec = s4_h.join().expect("reconnect sink join");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;
    td.assert_within("fleet relay mux teardown");

    let [sn_fast, sn_slow, sn_corrupt, sn_rec] = src.sinks;
    let tag_sub = s_fast.tag_sub.expect("fast sink tag stats");

    if print_report {
        let src_loop = summarize_latencies(src.submit_loop_us.clone());
        let fast_del = summarize_latencies(s_fast.delivery_us.clone());
        let fast_rtt = summarize_latencies(src.fast_ack_rtt_us.clone());
        let tag_lat = summarize_latencies(s_fast.tag_lat_us.clone());
        let rec_lat = sh.reconnect_105_lat_us.load(Ordering::Acquire);
        println!("\n=== 5-MCU FleetRelayMux (RM/RA v1) Coalescing, CRC & Reconnect Soak ===");
        println!(
            "Elapsed: {:.2}s | src_frames: {} | fast_102(sent/ack/drop): {}/{}/{} | slow_103(sent/ack/drop/coal): {}/{}/{}/{} | corrupt_104(crc/ack): {}/{} | rec_105(stale/rec/kf/lat): {}/{}/{}/{} us | 60Hz tags: {} | teardown: {:.1} ms",
            elapsed.as_secs_f64(),
            src.mux.frames_submitted,
            sn_fast.frames_sent,
            sn_fast.frames_acked,
            sn_fast.frames_dropped,
            sn_slow.frames_sent,
            sn_slow.frames_acked,
            sn_slow.frames_dropped,
            s_slow.endpoint.frames_coalesced,
            sn_corrupt.crc_err_count,
            sn_corrupt.frames_acked,
            sn_rec.stale_transitions,
            sn_rec.recoveries,
            s_rec.post_reconnect_keyframes,
            rec_lat,
            tag_sub.frames_ok,
            teardown_ms,
        );
        println!("Source 60 Hz Frame Interval (0 stalls):     {src_loop}");
        println!("Fast Sink 102 RM Delivery (Urgent):         {fast_del}");
        println!("Fast Sink 102 RA RTT (mux tracked):         {fast_rtt}");
        println!(
            "Per-Sink Mux ACK Telemetry (us):            fast(p99={},max={}) slow(p99={},max={}) corrupt(p99={},max={}) rec(p99={},max={})",
            sn_fast.ack_p99_us,
            sn_fast.ack_max_us,
            sn_slow.ack_p99_us,
            sn_slow.ack_max_us,
            sn_corrupt.ack_p99_us,
            sn_corrupt.ack_max_us,
            sn_rec.ack_p99_us,
            sn_rec.ack_max_us,
        );
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_lat}");
        println!(
            "Hygiene: 0 corrupt_accepted, acks_bad={}, tag_gaps={}, busy_drops={}, rx_errors={}",
            src.mux.acks_bad,
            tag_sub.seq_gaps,
            src.port.busy_drops
                + s_fast.port.busy_drops
                + s_slow.port.busy_drops
                + s_corrupt.port.busy_drops
                + s_rec.port.busy_drops,
            src.port.rx_errors
                + s_fast.port.rx_errors
                + s_slow.port.rx_errors
                + s_corrupt.port.rx_errors
                + s_rec.port.rx_errors,
        );
    }

    // Strict assertions across all 5 MCUs.
    assert_eq!(src.mux.acks_bad, 0, "no malformed RA frames");
    assert_eq!(src.port.busy_drops, 0);
    assert_eq!(src.port.rx_errors, 0);
    for r in [&s_fast, &s_slow, &s_corrupt, &s_rec] {
        assert_eq!(
            r.corrupt_payloads_accepted, 0,
            "sink {} must never accept corrupt payload",
            r.sink_id
        );
        assert_eq!(r.port.busy_drops, 0, "sink {} busy drops", r.sink_id);
        assert_eq!(r.port.rx_errors, 0, "sink {} rx errors", r.sink_id);
    }

    // Fast sink 102 stays active, high-rate, and unblocked by slow/corrupt/stale sinks.
    assert_eq!(sn_fast.state, RelaySinkState::Active);
    assert_eq!(sn_fast.stale_transitions, 0);
    assert_eq!(sn_fast.crc_err_count, 0);
    assert!(sn_fast.frames_acked >= 20);
    assert!(sn_fast.ack_max_us > 0 && sn_fast.ack_p99_us <= sn_fast.ack_max_us);

    // Slow sink 103 coalesces cleanly without stalling source or fast sink.
    assert_eq!(sn_slow.state, RelaySinkState::Active);
    assert_eq!(sn_slow.stale_transitions, 0);
    assert!(sn_slow.frames_dropped >= 6, "slow sink must coalesce drops");
    assert!(
        sn_slow.frames_dropped > sn_fast.frames_dropped,
        "slow sink drops ({}) must exceed fast sink drops ({})",
        sn_slow.frames_dropped,
        sn_fast.frames_dropped
    );
    assert!(s_slow.endpoint.frames_coalesced >= 1);
    assert!(sn_fast.frames_acked > sn_slow.frames_acked);

    // Corrupted-CRC sink 104 rejects all 6 corrupted frames fail-closed and recovers cleanly.
    assert_eq!(sn_corrupt.state, RelaySinkState::Active);
    assert!(sn_corrupt.crc_err_count >= 6);
    assert!(s_corrupt.endpoint.crc_err_count >= 6);
    assert!(sn_corrupt.frames_acked >= 10);

    // Disconnect/reconnect PTY sink 105 deterministically transitioned Active->Stale->Active.
    assert_eq!(sn_rec.state, RelaySinkState::Active);
    assert!(sn_rec.stale_transitions >= 1);
    assert!(sn_rec.recoveries >= 1);
    assert!(s_rec.post_reconnect_keyframes >= 1);
    assert!(sn_rec.frames_dropped >= 5);

    // Concurrent 60 Hz 16-tag stream had zero sequence gaps.
    assert_eq!(tag_sub.seq_gaps, 0);
    assert!(tag_sub.frames_ok >= min_tags);
    assert!(src.tag_pub.frames_sent >= min_tags);
}

#[test]
fn five_mcu_fleet_relay_mux_coalescing_crc_stale_reconnect_and_60hz_tags() {
    run_relay_mux_soak(6, 25, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_fleet_relay_mux_soak() {
    run_relay_mux_soak(30, 90, true);
}
