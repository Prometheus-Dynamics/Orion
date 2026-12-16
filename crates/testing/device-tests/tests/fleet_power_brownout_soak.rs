//! 5-board Battery-Sag & Thermal Load-Shedding soak test (`BrownoutGovernor`).
//!
//! - Board 1 (PTY Power Monitor MCU): 50 Hz `"PW"` v1 `PowerStatusFrame` + health.
//! - Board 0 (TCP Coordinator MCU): runs `BrownoutGovernor`, broadcasts `"PB"` v1
//!   `PowerBudgetPolicy`, and verifies 100% continuous delivery of 120 Hz Vision (×2) & 60 Hz
//!   Safety Radar across every power transition.
//! - Boards 2 & 3 (PTY Vision + Media Preview MCUs): 120 Hz Vision (never shed) + media preview
//!   throttled 60 -> 15 -> 0 Hz (shed in `Survival`) -> 60 Hz on recovery.
//! - Board 4 (PTY Safety Controller MCU): 60 Hz 16-sector Safety Radar (never shed) + tracks
//!   drive speed cap (`255 -> 160 -> 96 -> 255`).
//! - Host `PeerHealthMonitor<5>`: tracks all 5 boards `Online` and subscribes to preview streams.

use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::Next;
use orion::{Address, Orion};
use orion_device_topics::{PeerHealthConfig, PeerHealthMonitor, PeerHealthState, PowerTier};
use orion_stubs::Board;

use crate::common::clock::{ClockHandle, SteppedClock, UsableTimer};
use crate::common::power_soak::{
    BOARDS, PWR_CONSERVE, PWR_INRUSH, PWR_NOMINAL, PWR_SURVIVAL, Shared, spawn_coord_governor,
    spawn_power_monitor, spawn_safety_controller, spawn_vision_media_mcu,
};
use crate::common::{Logic, dir, pty, settings, summarize_latencies, until};

struct HostReport {
    malformed_health: u32,
    all_healthy: bool,
    heartbeats: [u32; BOARDS],
    preview_rx: [u32; 2],
}

fn spawn_power_host(
    sock: PathBuf,
    stop: Arc<AtomicBool>,
    min_hb: Arc<AtomicU32>,
    clk_h: ClockHandle,
) -> JoinHandle<HostReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let host = Orion::connect(&Address::Local(sock), "power-soak-host").expect("connect");
        let mut h_readers: Vec<_> = (0..BOARDS)
            .map(|b| host.subscribe(&format!("node.{b}.ctrl")).expect("sub ctrl"))
            .collect();
        let mut p_readers = [
            host.subscribe("media.2.prev").expect("sub prev2"),
            host.subscribe("media.3.prev").expect("sub prev3"),
        ];
        let mut hmon = PeerHealthMonitor::<BOARDS>::with_config(PeerHealthConfig {
            stale_ms: 1_500,
            dead_ms: 4_500,
        });
        let (mut malformed_health, mut preview_rx) = (0_u32, [0_u32; 2]);
        while !stop.load(Ordering::Acquire) {
            let (now_ms, mut any) = (clk.now_ms(), false);
            let mut saw_hb = false;
            for (bid, r) in h_readers.iter_mut().enumerate() {
                let _ = r.wait(Duration::ZERO);
                loop {
                    let s = match r.next() {
                        Next::Sample(s) => s,
                        Next::Skipped(_) => continue,
                        Next::Empty => break,
                    };
                    any = true;
                    if hmon.observe_bytes(bid, now_ms, s.payload).is_err() {
                        malformed_health += 1;
                    } else {
                        saw_hb = true;
                    }
                }
            }
            if saw_hb {
                let lo = (0..BOARDS)
                    .map(|b| hmon.snapshot(b, now_ms).map_or(0, |s| s.heartbeats))
                    .min()
                    .unwrap_or(0);
                min_hb.store(lo, Ordering::Release);
            }
            for (idx, r) in p_readers.iter_mut().enumerate() {
                let _ = r.wait(Duration::ZERO);
                loop {
                    match r.next() {
                        Next::Sample(_) => {
                            any = true;
                            preview_rx[idx] += 1;
                        }
                        Next::Skipped(_) => continue,
                        Next::Empty => break,
                    }
                }
            }
            clk.checkpoint();
            if !any {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        let now_ms = clk.now_ms();
        hmon.poll_all(now_ms, |_| {});
        let heartbeats =
            std::array::from_fn(|b| hmon.snapshot(b, now_ms).map_or(0, |s| s.heartbeats));
        HostReport {
            malformed_health,
            all_healthy: hmon.count_in_state(PeerHealthState::Online) == BOARDS,
            heartbeats,
            preview_rx,
        }
    })
}

fn run_power_brownout_soak(
    nominal_vis: u32,
    conserve_hold_ms: u64,
    survival_hold_ms: u64,
    print_report: bool,
) {
    let scratch = dir("fleet-power");
    let (mut links, mut masters) = (Vec::with_capacity(4), Vec::with_capacity(4));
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
    let host_h = spawn_power_host(
        sock,
        Arc::clone(&host_stop),
        Arc::clone(&min_hb),
        sim_clk.handle(),
    );
    let sh = Arc::new(Shared::default());

    let mut mit = masters.into_iter();
    let coord_h = spawn_coord_governor(tcp_addr, Arc::clone(&sh), sim_clk.handle());
    let pwr_h = spawn_power_monitor(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let cam2_h = spawn_vision_media_mcu(2, mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let cam3_h = spawn_vision_media_mcu(3, mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());
    let safety_h = spawn_safety_controller(mit.next().unwrap(), Arc::clone(&sh), sim_clk.handle());

    until("all 5 boards ClockSync settled & subscribed", || {
        sh.all_ready().then_some(())
    });

    // Phase 1: Nominal (12.3 V) — 120 Hz Vision + 60 Hz Safety + 60 Hz Preview.
    let run_t0 = Instant::now();
    sh.live.store(true, Ordering::Release);
    until("nominal baseline vision and preview streaming", || {
        (sh.coord_vis_rx.load(Ordering::Acquire) >= nominal_vis
            && sh.cam_preview_tx[0].load(Ordering::Acquire) >= 6
            && sh.cam_preview_tx[1].load(Ordering::Acquire) >= 6)
            .then_some(())
    });

    // Phase 2: Brief 3-sample motor-inrush dip (10.1 V) — MUST NOT trip BrownoutGovernor!
    sh.power_mode.store(PWR_INRUSH, Ordering::Release);
    until("brief inrush dip rejected without tripping", || {
        (sh.inrush_done.load(Ordering::Acquire)
            && sh.gov_dips_rejected.load(Ordering::Acquire) >= 1)
            .then_some(())
    });
    assert_eq!(
        sh.gov_tier.load(Ordering::Acquire),
        PowerTier::Nominal.as_u8()
    );
    assert_eq!(sh.gov_escalations.load(Ordering::Acquire), 0);
    assert_eq!(sh.safety_drive_q8.load(Ordering::Acquire), 255);

    // Phase 3: Sustained voltage sag (10.9 V) -> Conserve (preview 15 Hz, drive cap 160).
    let prev_before_conserve = [
        sh.cam_preview_tx[0].load(Ordering::Acquire),
        sh.cam_preview_tx[1].load(Ordering::Acquire),
    ];
    sh.power_mode.store(PWR_CONSERVE, Ordering::Release);
    until("fleet transitions Nominal -> Conserve", || {
        let c = PowerTier::Conserve.as_u8();
        (sh.gov_tier.load(Ordering::Acquire) == c
            && sh.cam_tier[0].load(Ordering::Acquire) == c
            && sh.cam_tier[1].load(Ordering::Acquire) == c
            && sh.safety_tier.load(Ordering::Acquire) == c
            && sh.safety_drive_q8.load(Ordering::Acquire) == 160)
            .then_some(())
    });
    let conserve_t0 = sim_clk.now_ms();
    until("hold Conserve tier across logical window", || {
        (sim_clk.now_ms().wrapping_sub(conserve_t0) >= conserve_hold_ms as u32).then_some(())
    });
    let prev_conserve = [
        sh.cam_preview_tx[0].load(Ordering::Acquire) - prev_before_conserve[0],
        sh.cam_preview_tx[1].load(Ordering::Acquire) - prev_before_conserve[1],
    ];

    // Phase 4: Deep sustained voltage sag (10.2 V) -> Survival (preview 0 Hz SHED, drive cap 96).
    sh.power_mode.store(PWR_SURVIVAL, Ordering::Release);
    until("fleet transitions Conserve -> Survival", || {
        let s = PowerTier::Survival.as_u8();
        (sh.gov_tier.load(Ordering::Acquire) == s
            && sh.cam_tier[0].load(Ordering::Acquire) == s
            && sh.cam_tier[1].load(Ordering::Acquire) == s
            && sh.safety_tier.load(Ordering::Acquire) == s
            && sh.safety_drive_q8.load(Ordering::Acquire) == 96)
            .then_some(())
    });
    let prev_at_survival = [
        sh.cam_preview_tx[0].load(Ordering::Acquire),
        sh.cam_preview_tx[1].load(Ordering::Acquire),
    ];
    let vis_at_survival = sh.coord_vis_rx.load(Ordering::Acquire);
    let survival_t0 = sim_clk.now_ms();
    until(
        "hold Survival tier while 120 Hz Vision stays uninterrupted",
        || {
            (sim_clk.now_ms().wrapping_sub(survival_t0) >= survival_hold_ms as u32
                && sh.coord_vis_rx.load(Ordering::Acquire) >= vis_at_survival + 20)
                .then_some(())
        },
    );
    let prev_during_survival = [
        sh.cam_preview_tx[0].load(Ordering::Acquire) - prev_at_survival[0],
        sh.cam_preview_tx[1].load(Ordering::Acquire) - prev_at_survival[1],
    ];
    let vis_during_survival = sh.coord_vis_rx.load(Ordering::Acquire) - vis_at_survival;
    assert_eq!(
        prev_during_survival,
        [0, 0],
        "preview must be 100% shed in Survival"
    );
    assert!(
        vis_during_survival >= 20,
        "120 Hz Vision must stay uninterrupted in Survival"
    );

    // Phase 5: Voltage recovers (12.3 V) -> Nominal (preview 60 Hz resumed, drive cap 255).
    sh.power_mode.store(PWR_NOMINAL, Ordering::Release);
    until("fleet recovers Survival -> Nominal", || {
        let n = PowerTier::Nominal.as_u8();
        (sh.gov_tier.load(Ordering::Acquire) == n
            && sh.cam_tier[0].load(Ordering::Acquire) == n
            && sh.cam_tier[1].load(Ordering::Acquire) == n
            && sh.safety_tier.load(Ordering::Acquire) == n
            && sh.safety_drive_q8.load(Ordering::Acquire) == 255
            && sh.gov_recoveries.load(Ordering::Acquire) >= 1)
            .then_some(())
    });
    let prev_at_recover = [
        sh.cam_preview_tx[0].load(Ordering::Acquire),
        sh.cam_preview_tx[1].load(Ordering::Acquire),
    ];
    until("preview cleanly resumes after recovery to Nominal", || {
        let p0 = sh.cam_preview_tx[0].load(Ordering::Acquire);
        let p1 = sh.cam_preview_tx[1].load(Ordering::Acquire);
        (p0 >= (prev_at_recover[0] + 4).max(12)
            && p1 >= (prev_at_recover[1] + 4).max(12)
            && sh.cam_vis_tx[0].load(Ordering::Acquire) >= 50
            && sh.cam_vis_tx[1].load(Ordering::Acquire) >= 50
            && sh.safety_radar_tx.load(Ordering::Acquire) >= 30
            && min_hb.load(Ordering::Acquire) >= 2)
            .then_some(())
    });

    let wall_s = run_t0.elapsed().as_secs_f64();
    sh.stop.store(true, Ordering::Release);
    host_stop.store(true, Ordering::Release);

    let coord = coord_h.join().expect("coord");
    let pwr = pwr_h.join().expect("pwr");
    let cams = [cam2_h.join().expect("cam2"), cam3_h.join().expect("cam3")];
    let safety = safety_h.join().expect("safety");
    let host = host_h.join().expect("host");
    drop(sim_clk);

    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    let mut budget_all = Vec::new();
    budget_all.extend_from_slice(&cams[0].budget_lat_us);
    budget_all.extend_from_slice(&cams[1].budget_lat_us);
    budget_all.extend_from_slice(&safety.budget_lat_us);

    let pwr_lat = summarize_latencies(coord.power_lat_us);
    let pol_lat = summarize_latencies(budget_all);
    let vis_lat = summarize_latencies(coord.vision_lat_us);
    let rad_lat = summarize_latencies(coord.radar_lat_us);

    if print_report {
        println!("\n=== 5-Board Battery-Sag & Thermal Load-Shedding (BrownoutGovernor) Soak ===");
        println!(
            "  Run: {wall_s:.2} s | pwr_tx={} pwr_rx={} pol_tx={} vis_rx={} (gaps={}) radar_rx={} (gaps={})",
            pwr.ppub.frames_sent,
            coord.psub.frames_ok,
            coord.bpub.frames_sent,
            coord.vsub.frames_ok,
            coord.vis_seq_gaps,
            coord.rsub.frames_ok,
            coord.radar_seq_gaps
        );
        println!("  50 Hz Power lat:     {pwr_lat}");
        println!("  Budget fanout lat:   {pol_lat}");
        println!("  120 Hz Vision lat:   {vis_lat}");
        println!("  60 Hz Safety lat:    {rad_lat}");
        println!(
            "  BrownoutGovernor:    dips_rejected={} escalations={} recoveries={} policy_changes={}",
            coord.gov.transient_dips_rejected,
            coord.gov.escalations,
            coord.gov.recoveries,
            coord.gov.policy_changes
        );
        println!(
            "  Preview shed:        conserve_sent={prev_conserve:?} survival_sent={prev_during_survival:?} cam_survival_viol=[{}, {}] total_rx={:?}",
            cams[0].preview_in_survival, cams[1].preview_in_survival, host.preview_rx
        );
        println!(
            "  Health: all_online={} heartbeats={:?} | teardown={teardown_ms:.1} ms",
            host.all_healthy, host.heartbeats
        );
    }

    assert_eq!(
        (
            coord.psub.malformed,
            coord.vsub.malformed,
            coord.rsub.malformed,
            cams[0].bsub.malformed,
            cams[1].bsub.malformed,
            safety.bsub.malformed,
            host.malformed_health
        ),
        (0, 0, 0, 0, 0, 0, 0)
    );
    assert_eq!(
        (
            coord.vis_seq_gaps,
            coord.radar_seq_gaps,
            cams[0].preview_in_survival,
            cams[1].preview_in_survival
        ),
        (0, 0, 0, 0)
    );
    assert!(host.all_healthy && host.heartbeats.iter().all(|&h| h >= 2));
    for p in [
        coord.port,
        pwr.port,
        cams[0].port,
        cams[1].port,
        safety.port,
    ] {
        assert_eq!((p.busy_drops, p.rx_errors), (0, 0));
    }
    assert!(
        coord.clock_err_us < 50_000
            && pwr.clock_err_us < 50_000
            && cams[0].clock_err_us < 50_000
            && cams[1].clock_err_us < 50_000
            && safety.clock_err_us < 50_000
    );
    assert_eq!(
        (
            coord.gov.transient_dips_rejected,
            coord.gov.escalations,
            coord.gov.recoveries,
            coord.gov.policy_changes
        ),
        (1, 2, 1, 3)
    );
    assert!(
        cams.iter()
            .all(|c| c.preview_sent >= 12 && c.vpub.frames_sent >= 50)
    );
    assert!(safety.rpub.frames_sent >= 30);
    td.assert_within("power brownout teardown");
}

#[test]
fn five_board_power_brownout_shedding_soak() {
    run_power_brownout_soak(40, 140, 180, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_power_brownout_soak() {
    run_power_brownout_soak(120, 320, 400, true);
}
