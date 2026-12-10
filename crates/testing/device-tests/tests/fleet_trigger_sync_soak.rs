//! 5-MCU Mixed-Transport Term-Gated Synchronized Camera Trigger & Exposure-Lock Pulse
//! (`"TS"`/`"TA"` v1 + `FleetTriggerScheduler` + `TriggerSyncSubscriber`) + Concurrent 60 Hz
//! Detections (`Lane::High`) soak test.

use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use orion_stubs::Board;

use crate::common::clock::{SteppedClock, UsableTimer};
use crate::common::trigger_sync_soak::{
    EXP_UPDATED_US, GAIN_UPDATED_Q8, Shared, TRIG_FLAGS, spawn_mcu0_coordinator,
    spawn_pty_trig_peer, spawn_tcp_trig_peer,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

fn issue_cmd(sh: &Shared, seq: u32, kind: u32) {
    let val = (seq << 8) | (kind & 0xFF);
    sh.mcu0_cmd.store(val, Ordering::Release);
    until("mcu0 executes trigger command", || {
        (sh.mcu0_cmd_ack.load(Ordering::Acquire) == val).then_some(())
    });
}

fn run_trigger_sync_soak(
    phase1_cycles: u32,
    faulted_cycles: u32,
    phase4_cycles: u32,
    min_tags: u32,
    print_report: bool,
) {
    let scratch = dir("fleet-trigger-sync");
    let (pty_master, slave) = pty();
    let pty_link = scratch.join("tty-4");
    symlink(&slave, &pty_link).expect("symlink");

    let mut board = Board::start_for_node_with_links(scratch.path(), &[pty_link]);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sh = Arc::new(Shared::default());
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let m0_h = spawn_mcu0_coordinator(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p0_h = spawn_tcp_trig_peer(0, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p1_h = spawn_tcp_trig_peer(1, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p2_h = spawn_tcp_trig_peer(2, tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let p3_h = spawn_pty_trig_peer(3, pty_master, Arc::clone(&sh), sim_clk.handle());

    until("all 5 MCUs connected & subscribed", || {
        sh.all_ready().then_some(())
    });

    let run_t0 = Instant::now();
    sh.start.store(true, Ordering::Release);

    // Phase 1: Synchronized 30 Hz triggers across all 4 peers (4/4 Captured).
    until("Phase 1: 4/4 synchronized capture cycles", || {
        (sh.cycles_done_full.load(Ordering::Acquire) >= phase1_cycles).then_some(())
    });

    // Phase 2: Inject stale-term trigger (term=1 < 2) + late/expired trigger (-8 ms) -> 4/4 ACKs!
    issue_cmd(&sh, 1, 1);
    until("Phase 2: 4/4 StaleTermRejected + 4/4 LateDropped", || {
        (sh.acks_stale_rx.load(Ordering::Acquire) >= 4
            && sh.acks_late_rx.load(Ordering::Acquire) >= 4)
            .then_some(())
    });

    // Phase 3: Fault Peer 3 (USB-UART PTY) -> Peers 0..2 keep capturing 3/3 in sync while Peer 3
    // reports FaultedSkipped!
    issue_cmd(&sh, 2, 2);
    until("Phase 3: Peer 3 observes Critical McuFaultFrame", || {
        sh.peer3_is_faulted.load(Ordering::Acquire).then_some(())
    });
    until(
        "Phase 3: faulted-window cycles converge (3 captured + 1 faulted)",
        || {
            (sh.cycles_done_faulted.load(Ordering::Acquire) >= faulted_cycles
                && sh.acks_faulted_rx.load(Ordering::Acquire) >= faulted_cycles)
                .then_some(())
        },
    );

    // Phase 4: Clear fault on Peer 3 + update locked exposure/gain -> resume 4/4 synchronized
    // captures with new exposure lock across all 4 peers!
    let base_full = sh.cycles_done_full.load(Ordering::Acquire);
    issue_cmd(&sh, 3, 3);
    until("Phase 4: Peer 3 observes FaultSeverity::Cleared", || {
        (!sh.peer3_is_faulted.load(Ordering::Acquire)).then_some(())
    });
    until("Phase 4: 4/4 synchronized capture cycles resumed", || {
        (sh.cycles_done_full.load(Ordering::Acquire) >= base_full + phase4_cycles).then_some(())
    });

    until("60 Hz detections target reached across all 4 peers", || {
        (sh.min_tags_ok() >= min_tags).then_some(())
    });

    let run_elapsed = run_t0.elapsed();

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    sh.stop.store(true, Ordering::Release);
    let m0 = m0_h.join().expect("m0 join");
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
    td.assert_within("fleet trigger sync teardown");

    assert_eq!(m0.port.busy_drops, 0, "m0 busy_drops");
    assert_eq!(m0.port.rx_errors, 0, "m0 rx_errors");
    assert_eq!(m0.sched.acks_bad, 0, "m0 bad TA frames");
    assert_eq!(
        m0.sched.acks_stale_term, 4,
        "expected exactly 4 StaleTermRejected ACKs"
    );
    assert_eq!(
        m0.sched.acks_late, 4,
        "expected exactly 4 LateDropped ACKs (normal 30 Hz triggers must never drop late)"
    );
    assert!(
        m0.sched.acks_faulted >= faulted_cycles,
        "expected >= {faulted_cycles} FaultedSkipped ACKs, got {}",
        m0.sched.acks_faulted
    );
    assert!(
        m0.inter_cam_skew_us.len() as u32 >= phase1_cycles + faulted_cycles + phase4_cycles,
        "missing converged trigger cycles"
    );

    let mut all_delivery = Vec::new();
    let mut all_skew = Vec::new();
    let mut all_tags = Vec::new();
    let mut total_tags = 0_u32;
    for (idx, p) in peers.iter().enumerate() {
        assert_eq!(p.port.busy_drops, 0, "peer {} busy_drops", p.peer_id);
        assert_eq!(p.port.rx_errors, 0, "peer {} rx_errors", p.peer_id);
        assert_eq!(p.sub.bad_frames, 0, "peer {} bad TS frames", p.peer_id);
        assert_eq!(
            p.sub.stale_term_rejected, 1,
            "peer {} stale rejection",
            p.peer_id
        );
        assert_eq!(p.sub.late_dropped, 1, "peer {} late drop", p.peer_id);
        if idx < 3 {
            assert_eq!(
                p.sub.faulted_skipped, 0,
                "healthy peer {} must never skip",
                p.peer_id
            );
            assert!(p.sub.captured >= phase1_cycles + faulted_cycles + phase4_cycles);
        } else {
            assert!(
                p.sub.faulted_skipped >= faulted_cycles,
                "faulted peer 105 must skip faulted triggers"
            );
            assert!(p.sub.captured >= phase1_cycles + phase4_cycles);
        }
        assert_eq!(
            p.final_exposure_lock,
            (EXP_UPDATED_US, GAIN_UPDATED_Q8, TRIG_FLAGS),
            "peer {} must apply updated exposure/gain lock",
            p.peer_id
        );
        assert_eq!(p.tag_sub.malformed, 0, "peer {} malformed tags", p.peer_id);
        assert_eq!(p.tag_sub.seq_gaps, 0, "peer {} tag seq gaps", p.peer_id);
        assert!(p.tag_sub.frames_ok >= min_tags);
        total_tags += p.tag_sub.frames_ok;
        all_delivery.extend_from_slice(&p.trig_delivery_us);
        all_skew.extend_from_slice(&p.capture_skew_us);
        all_tags.extend_from_slice(&p.tag_lat_us);
    }

    if print_report {
        let del_sum = summarize_latencies(all_delivery);
        let skew_sum = summarize_latencies(all_skew);
        let ic_sum = summarize_latencies(m0.inter_cam_skew_us);
        let ack_sum = summarize_latencies(m0.ack_lat_us);
        let tag_sum = summarize_latencies(all_tags);
        println!(
            "\n=== 5-MCU Synchronized Camera Trigger & Exposure-Lock Pulse (TS/TA v1) Soak ==="
        );
        println!(
            "Elapsed: {:.2}s | triggers_tx: {} | captured_acks: {} | stale_rej: {} | late_drop: {} | faulted_skip: {} | 60 Hz tags_rx: {total_tags} | teardown: {:.1} ms",
            run_elapsed.as_secs_f64(),
            m0.sched.triggers_sent,
            m0.sched.acks_captured,
            m0.sched.acks_stale_term,
            m0.sched.acks_late,
            m0.sched.acks_faulted,
            teardown_ms,
        );
        println!("Trigger Wire Delivery (30 Hz Urgent):       {del_sum}");
        println!("Per-Peer Capture Skew |actual - target|:    {skew_sum}");
        println!("Inter-Camera Capture Skew (peer spread):    {ic_sum}");
        println!("Trigger ACK Return Latency (TA v1):         {ack_sum}");
        println!("Concurrent 60 Hz Detections (Lane::High):   {tag_sum}");
        println!(
            "Hygiene: 0 bad_frames, 0 unexpected_late_drops, 0 tag_seq_gaps, 0 busy_drops, 0 rx_errors, exposure_lock=({EXP_UPDATED_US}us, gain_q8={GAIN_UPDATED_Q8})"
        );
    }
}

#[test]
fn five_mcu_30hz_synchronized_camera_trigger_and_60hz_tags() {
    run_trigger_sync_soak(6, 4, 6, 20, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_mcu_30hz_trigger_sync_and_60hz_tags_soak() {
    run_trigger_sync_soak(35, 15, 35, 120, true);
}
