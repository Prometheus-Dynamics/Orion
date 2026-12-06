//! Coordinator (MCU 101) and 4-node (MCUs 102–105) tasks for the 5-MCU mixed-transport
//! closed-loop `FleetPacingCoordinator` (`"VH"` -> `"PC"` -> `"PA"` v1) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, FleetPacingCoordinator,
    PACING_CMD_LEN, PC_FLAG_REQUIRE_ACK, PC_FLAG_SAFE_EXPOSURE_FIRST, PC_FLAG_URGENT,
    PacingAckOutcome, PacingAction, PacingCmdOutcome, PacingCommandFrame, PacingCoordStats,
    PacingCoordinatorConfig, PacingHardwareCaps, PacingNodeResponder, PacingResponderStats,
    SubscriptionHeard, SubscriptionState, Subscriptions, Topics, VH_FLAG_THERMAL_WARN,
    VisionHealthFrame, VisionHealthReporter, VisionHealthSample, XipBusMode, tag_family,
};

use super::{
    COORD_ID, COORD_SUBS, COORD_TOPICS, DEVICE_RX, DEVICE_TX, NODE_102_SUBS, NODE_102_TOPICS,
    NODE_103_TOPICS, NODE_104_TOPICS, NODE_105_TOPICS, NODE_IDS, NODE_PC_SUB, Shared, VH_PERIOD_US,
};
use crate::common::clock::{ClockHandle, swap_symlink};
use crate::common::{PollPty, PollTcp, pty};

pub struct CoordReport {
    pub port: PortStats,
    pub stats: PacingCoordStats,
    pub tag_pub: DenseTagPubStats,
    pub pc_pa_rtt_us: Vec<u64>,
}

pub struct NodeReport {
    pub node_id: u32,
    pub port: PortStats,
    pub responder: PacingResponderStats,
    pub pc_delivery_us: Vec<u64>,
    pub tag_sub: Option<DenseTagSubStats>,
    pub tag_lat_us: Vec<u64>,
    pub final_vts: u32,
    pub final_period_us: u32,
}

fn make_tags_16(seq: u32) -> [DenseTagEntry; 16] {
    let shift = ((seq & 0x1F) as i16) * 2;
    std::array::from_fn(|i| DenseTagEntry {
        tag: DenseTag2d {
            tag_id: (i as u16) + 1,
            family_id: tag_family::TAG_36H11,
            hamming: 0,
            decision_margin_q4: 600,
            corners_q4: [
                100 + shift,
                80,
                160 + shift,
                80,
                160 + shift,
                140,
                100 + shift,
                140,
            ],
        },
        pose: Some(DenseTagPose {
            translation_q12_mm: [(1_000 + (i as i32) * 30) << 12, -100 << 12, 1_800 << 12],
            quat_q14: [16_384, 0, 0, 0],
            reproj_err_q8: 24,
        }),
    })
}

fn all_subs_open<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

fn nominal_vh(det_max: u32, loop_max: u32, temp_dc: i16) -> VisionHealthSample {
    VisionHealthSample {
        fps_x10: 600,
        det_avg_us: det_max / 2,
        det_p99_us: det_max.saturating_sub(300),
        det_max_us: det_max,
        loop_avg_us: loop_max / 2,
        loop_p99_us: loop_max.saturating_sub(500),
        loop_max_us: loop_max,
        cpu_permille: 430,
        temp_dc,
        xip_bus_mode: XipBusMode::Quad,
        xip_mhz: 80,
        crc_err_count: 0,
        flags: 0,
    }
}

/// Coordinator MCU 101 (Ethernet/TCP): closed-loop `"VH"` -> `"PC"` -> `"PA"` pacing coordinator +
/// concurrent 60 Hz 16-tag `DenseTagPublisher`.
pub fn spawn_coordinator_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CoordReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "pc-coord");
        let mut topics = Topics::<2>::new(&COORD_TOPICS);
        let mut subs = Subscriptions::<8>::new(&COORD_SUBS);
        let mut coord = FleetPacingCoordinator::<8>::with_config(
            COORD_ID,
            PacingCoordinatorConfig {
                loop_breach_us: 22_000,
                loop_restore_us: 14_000,
                thermal_warn_dc: 750,
                thermal_restore_dc: 650,
                throttled_vts: 2_400,
                throttled_period_us: 33_333,
                throttled_slices: 2,
                ack_timeout_ms: 70,
                max_retries: 16,
                require_subscriber: true,
            },
        );
        for &nid in &NODE_IDS {
            assert!(coord.register_node(nid));
        }
        let mut tpub = DenseTagPublisher::new(COORD_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut last_cmd = 0_u32;
        let mut saved_dup_wire: Option<[u8; PACING_CMD_LEN]> = None;
        let mut raw_inject_queue: Vec<[u8; PACING_CMD_LEN]> = Vec::with_capacity(8);
        let mut pc_pa_rtt_us = Vec::with_capacity(128);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && sh.start.load(Ordering::Acquire)
                {
                    if s.topic < 4 {
                        if let Ok(vh) = VisionHealthFrame::decode(s.payload) {
                            let _ = coord.evaluate_vision_health(now_ms, &vh);
                        }
                    } else if let Ok(PacingAckOutcome::Completed { rtt_us, .. }) =
                        coord.handle_ack_bytes(sh.now_us(), s.payload)
                    {
                        pc_pa_rtt_us.push(u64::from(rtt_us));
                    }
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[0].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 4
                && topics.is_open(1)
                && topics.subscribers(1) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let cmd_val = sh.coord_cmd.load(Ordering::Acquire);
                if cmd_val != 0 && cmd_val != last_cmd {
                    last_cmd = cmd_val;
                    match cmd_val & 0xFF {
                        1 => {
                            // Out-of-range SetVts(50_000) to Node 102 -> expects Clamped(4_096)!
                            if let Ok(c) = coord.issue_command(
                                NODE_IDS[0],
                                PacingAction::SetVts,
                                50_000,
                                0,
                                1,
                                PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                                now_ms,
                            ) {
                                let mut raw = [0_u8; PACING_CMD_LEN];
                                c.encode(&mut raw).expect("encode saved dup");
                                saved_dup_wire = Some(raw);
                            }
                        }
                        2 => {
                            // Replay exact duplicate wire bytes of Node 102's last command!
                            if let Some(raw) = saved_dup_wire {
                                raw_inject_queue.push(raw);
                            }
                        }
                        3 => {
                            // Restore Node 102 to defaults after clamp + dup replay test.
                            let _ = coord.issue_command(
                                NODE_IDS[0],
                                PacingAction::RestoreDefault,
                                0,
                                0,
                                0,
                                PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                                now_ms,
                            );
                        }
                        4 => {
                            // Inject 4 corrupted-CRC PC frames targeting Node 104!
                            for k in 1_u32..=4 {
                                let probe = PacingCommandFrame {
                                    coordinator_id: COORD_ID,
                                    target_node_id: NODE_IDS[2],
                                    cmd_seq: 90_000 + k,
                                    action: PacingAction::SetVts,
                                    requested_vts: 2_200,
                                    requested_period_us: 0,
                                    requested_slices: 1,
                                    flags: PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK,
                                };
                                let mut raw = [0_u8; PACING_CMD_LEN];
                                probe.encode(&mut raw).expect("encode bad pc");
                                raw[16] ^= 0x5A;
                                raw_inject_queue.push(raw);
                            }
                        }
                        5 => {
                            // Initial SetVts(1_800) to PTY Node 105 before hot-unplug.
                            let _ = coord.issue_command(
                                NODE_IDS[3],
                                PacingAction::SetVts,
                                1_800,
                                0,
                                1,
                                PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                                now_ms,
                            );
                        }
                        6 => {
                            // SetVts(2_000) to PTY Node 105 while unplugged -> retries until replug!
                            let _ = coord.issue_command(
                                NODE_IDS[3],
                                PacingAction::SetVts,
                                2_000,
                                0,
                                2,
                                PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                                now_ms,
                            );
                        }
                        _ => {}
                    }
                    sh.coord_cmd_ack.store(cmd_val, Ordering::Release);
                }

                let clk_us = clk.now_us();
                if pending_tags.is_none() && (next_tag_us == 0 || clk_us >= next_tag_us) {
                    pending_tags = Some((sh.now_us(), make_tags_16(tpub.next_seq())));
                    next_tag_us = clk_us + VH_PERIOD_US;
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let tus = sh.now_us();
                            let tms = clk.now_ms();
                            if !raw_inject_queue.is_empty()
                                && link.is_free()
                                && topics.is_open(0)
                                && topics.subscribers(0) > 0
                            {
                                let raw = raw_inject_queue.remove(0);
                                if topics.publish(link, 0, 0, tus * 1_000, &raw).is_ok() {
                                    return Ok(true);
                                }
                            }
                            Ok(coord
                                .poll_publish(&mut topics, link, (0, 0), tms, tus, tus * 1_000)
                                .unwrap_or(None)
                                .is_some())
                        }
                        Lane::High => {
                            if let Some((cap_us, ref entries)) = pending_tags
                                && tpub
                                    .publish_entries_wanted(
                                        &mut topics,
                                        link,
                                        (1, 0),
                                        (cap_us, 1_050, DENSE_TAG_FLAG_CLOCK_LOCKED),
                                        cap_us * 1_000,
                                        entries,
                                    )
                                    .unwrap_or(false)
                            {
                                pending_tags = None;
                                return Ok(true);
                            }
                            Ok(false)
                        }
                        Lane::Bulk => Ok(false),
                    })
                });

                let st = coord.stats();
                sh.coord_acks_ok.store(st.acks_ok, Ordering::Release);
                sh.coord_clamped_acks
                    .store(st.clamped_acks, Ordering::Release);
                sh.coord_auto_throttles
                    .store(st.auto_throttles, Ordering::Release);
                sh.coord_auto_restores
                    .store(st.auto_restores, Ordering::Release);
                sh.coord_retries.store(st.retries, Ordering::Release);
                for (i, &nid) in NODE_IDS.iter().enumerate() {
                    if let Some(sn) = coord.node_snapshot(nid) {
                        sh.node_throttled[i].store(sn.throttled, Ordering::Release);
                        if let Some(ack) = sn.last_ack {
                            sh.node_applied_vts[i].store(ack.applied_vts, Ordering::Release);
                            sh.node_applied_period[i]
                                .store(ack.applied_period_us, Ordering::Release);
                        }
                    }
                }
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        CoordReport {
            port: port.stats(),
            stats: coord.stats(),
            tag_pub: tpub.stats(),
            pc_pa_rtt_us,
        }
    })
}

/// MCU 102 (USB-NCM/TCP): exercises out-of-range VTS clamping + idempotent duplicate replay +
/// concurrent 60 Hz 16-tag subscriber.
pub fn spawn_nominal_clamp_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "pc-ncm");
        let mut topics = Topics::<2>::new(&NODE_102_TOPICS);
        let mut subs = Subscriptions::<2>::new(&NODE_102_SUBS);
        let mut vh_rep = VisionHealthReporter::new(NODE_IDS[0]);
        let mut resp = PacingNodeResponder::new(NODE_IDS[0], COORD_ID, PacingHardwareCaps::new());
        let mut tsub = DenseTagSubscriber::new();
        let mut pacer = TxPacer::new(4);

        let mut next_vh_us = 0_u64;
        let mut pc_delivery_us = Vec::with_capacity(64);
        let mut tag_lat_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = sh.now_us();
                    if s.topic == 0 {
                        if let Ok(Some(PacingCmdOutcome::Processed(_))) =
                            resp.handle_cmd_bytes(s.payload)
                            && s.time_ns > 0
                        {
                            pc_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                        }
                        sh.n102_apply_count
                            .store(resp.stats().apply_count, Ordering::Release);
                        sh.n102_dup_replays
                            .store(resp.stats().duplicate_replays, Ordering::Release);
                    } else if s.topic == 1
                        && let Ok(view) = tsub.decode(s.payload)
                    {
                        tag_lat_us.push(rx_us.saturating_sub(view.header().capture_ts_us));
                        sh.tags_rx.store(tsub.stats().frames_ok, Ordering::Release);
                    }
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[1].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 1
                && topics.is_open(1)
                && topics.subscribers(1) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[1].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let clk_us = clk.now_us();
                if next_vh_us == 0 || clk_us >= next_vh_us {
                    let _ = vh_rep.stage(nominal_vh(3_400, 8_200, 480));
                    next_vh_us = clk_us + VH_PERIOD_US;
                }
                let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = sh.now_us() * 1_000;
                            if resp
                                .poll_ack(&mut topics, link, (1, 0), hns)
                                .unwrap_or(false)
                            {
                                return Ok(true);
                            }
                            Ok(vh_rep
                                .poll_publish(&mut topics, link, (0, 0), hns)
                                .unwrap_or(false))
                        }
                        _ => Ok(false),
                    })
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[0],
            port: port.stats(),
            responder: resp.stats(),
            pc_delivery_us,
            tag_sub: Some(tsub.stats()),
            tag_lat_us,
            final_vts: resp.active().vts,
            final_period_us: resp.active().period_us,
        }
    })
}

/// MCU 103 (Wi-Fi/TCP): closed-loop loop-max breach (`28_500 us`) -> auto `ThrottleFps` -> cool ->
/// auto `RestoreDefault`.
pub fn spawn_loop_breach_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "pc-wf1");
        let mut topics = Topics::<2>::new(&NODE_103_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_PC_SUB);
        let mut vh_rep = VisionHealthReporter::new(NODE_IDS[1]);
        let mut resp = PacingNodeResponder::new(NODE_IDS[1], COORD_ID, PacingHardwareCaps::new());
        let mut pacer = TxPacer::new(4);

        let mut next_vh_us = 0_u64;
        let mut pc_delivery_us = Vec::with_capacity(64);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok(Some(PacingCmdOutcome::Processed(_))) =
                        resp.handle_cmd_bytes(s.payload)
                    && s.time_ns > 0
                {
                    pc_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[2].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 1
                && topics.is_open(1)
                && topics.subscribers(1) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[2].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let clk_us = clk.now_us();
                if next_vh_us == 0 || clk_us >= next_vh_us {
                    let loop_max = if sh.fault_103_loop.load(Ordering::Acquire) {
                        28_500
                    } else {
                        9_200
                    };
                    let _ = vh_rep.stage(nominal_vh(3_600, loop_max, 510));
                    next_vh_us = clk_us + VH_PERIOD_US;
                }
                let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = sh.now_us() * 1_000;
                            if resp
                                .poll_ack(&mut topics, link, (1, 0), hns)
                                .unwrap_or(false)
                            {
                                return Ok(true);
                            }
                            Ok(vh_rep
                                .poll_publish(&mut topics, link, (0, 0), hns)
                                .unwrap_or(false))
                        }
                        _ => Ok(false),
                    })
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[1],
            port: port.stats(),
            responder: resp.stats(),
            pc_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
            final_vts: resp.active().vts,
            final_period_us: resp.active().period_us,
        }
    })
}

/// MCU 104 (Wi-Fi/TCP): closed-loop thermal warn (`82.0 C`) -> auto `ThrottleFps` + rejects 4
/// corrupted-CRC `"PC"` packets fail-closed -> cool -> auto `RestoreDefault`.
pub fn spawn_thermal_crc_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "pc-wf2");
        let mut topics = Topics::<2>::new(&NODE_104_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_PC_SUB);
        let mut vh_rep = VisionHealthReporter::new(NODE_IDS[2]);
        let mut resp = PacingNodeResponder::new(NODE_IDS[2], COORD_ID, PacingHardwareCaps::new());
        let mut pacer = TxPacer::new(4);

        let mut next_vh_us = 0_u64;
        let mut pc_delivery_us = Vec::with_capacity(64);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if let Ok(Some(PacingCmdOutcome::Processed(_))) =
                        resp.handle_cmd_bytes(s.payload)
                        && s.time_ns > 0
                    {
                        pc_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
                    }
                    sh.n104_cmds_bad
                        .store(resp.stats().cmds_bad, Ordering::Release);
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[3].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 1
                && topics.is_open(1)
                && topics.subscribers(1) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[3].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let clk_us = clk.now_us();
                if next_vh_us == 0 || clk_us >= next_vh_us {
                    let sample = if sh.fault_104_thermal.load(Ordering::Acquire) {
                        VisionHealthSample {
                            temp_dc: 820,
                            flags: VH_FLAG_THERMAL_WARN,
                            ..nominal_vh(3_700, 9_400, 500)
                        }
                    } else {
                        nominal_vh(3_700, 9_400, 500)
                    };
                    let _ = vh_rep.stage(sample);
                    next_vh_us = clk_us + VH_PERIOD_US;
                }
                let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = sh.now_us() * 1_000;
                            if resp
                                .poll_ack(&mut topics, link, (1, 0), hns)
                                .unwrap_or(false)
                            {
                                return Ok(true);
                            }
                            Ok(vh_rep
                                .poll_publish(&mut topics, link, (0, 0), hns)
                                .unwrap_or(false))
                        }
                        _ => Ok(false),
                    })
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[2],
            port: port.stats(),
            responder: resp.stats(),
            pc_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
            final_vts: resp.active().vts,
            final_period_us: resp.active().period_us,
        }
    })
}

/// MCU 105 (USB-UART/PTY COBS): receives initial `SetVts(1_800)` -> real PTY hot-unplug ->
/// coordinator retries `SetVts(2_000)` -> atomic PTY symlink swap reconnect -> resyncs to `2_000`.
pub fn spawn_pty_reconnect_mcu(
    master: File,
    pty_link: PathBuf,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            "pc-pty4",
        ));
        let mut topics = Topics::<2>::new(&NODE_105_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_PC_SUB);
        let mut vh_rep = VisionHealthReporter::new(NODE_IDS[3]);
        let mut resp = PacingNodeResponder::new(NODE_IDS[3], COORD_ID, PacingHardwareCaps::new());
        let mut pacer = TxPacer::new(4);

        let mut last_port_stats = PortStats::default();
        let mut next_vh_us = 0_u64;
        let mut pc_delivery_us = Vec::with_capacity(64);
        let mut disconnected = false;
        let mut reconnected = false;
        let mut recorded_rec_lat = false;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();

            if !disconnected && sh.disconnect_105.load(Ordering::Acquire) {
                disconnected = true;
                if let Some(p) = port.take() {
                    last_port_stats = p.stats();
                }
                let _ = std::fs::remove_file(&pty_link);
                sh.disconnected_105.store(true, Ordering::Release);
            }

            if disconnected && !reconnected && sh.reconnect_105.load(Ordering::Acquire) {
                reconnected = true;
                sh.reconnect_105_t0_us
                    .store(sh.now_us() as u32, Ordering::Release);
                let (new_master, new_slave) = pty();
                swap_symlink(&pty_link, &new_slave);
                topics = Topics::<2>::new(&NODE_105_TOPICS);
                subs = Subscriptions::<1>::new(&NODE_PC_SUB);
                resp.reset_session();
                port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
                    PollPty::new(new_master),
                    "pc-pty4",
                ));
                next_vh_us = 0;
            }

            if let Some(p) = port.as_mut() {
                let _ = p.pump_until_idle(|_, frame| {
                    let _ = topics.handle(frame);
                    if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                        && let Ok(Some(PacingCmdOutcome::Processed(_))) =
                            resp.handle_cmd_bytes(s.payload)
                    {
                        let rx_us = sh.now_us();
                        if s.time_ns > 0 {
                            pc_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                        }
                        if reconnected && !recorded_rec_lat {
                            recorded_rec_lat = true;
                            let t0 = u64::from(sh.reconnect_105_t0_us.load(Ordering::Acquire));
                            sh.reconnect_105_lat_us
                                .store(rx_us.saturating_sub(t0) as u32, Ordering::Release);
                        }
                    }
                });

                let _ = p.poll_and_write(now_ms, |link, t| {
                    topics.poll(link, t);
                    subs.poll(link, t);
                });

                if !sh.ready[4].load(Ordering::Relaxed)
                    && topics.is_open(0)
                    && topics.subscribers(0) >= 1
                    && topics.is_open(1)
                    && topics.subscribers(1) >= 1
                    && all_subs_open(&subs)
                {
                    sh.ready[4].store(true, Ordering::Release);
                }

                if sh.start.load(Ordering::Acquire) {
                    let clk_us = clk.now_us();
                    if next_vh_us == 0 || clk_us >= next_vh_us {
                        let _ = vh_rep.stage(nominal_vh(3_500, 8_800, 495));
                        next_vh_us = clk_us + VH_PERIOD_US;
                    }
                    let _ = p.pump_burst_n(8, |link| -> Result<bool, ()> {
                        pacer.schedule_one(link, |lane, link| match lane {
                            Lane::Urgent => {
                                let hns = sh.now_us() * 1_000;
                                if resp
                                    .poll_ack(&mut topics, link, (1, 0), hns)
                                    .unwrap_or(false)
                                {
                                    return Ok(true);
                                }
                                Ok(vh_rep
                                    .poll_publish(&mut topics, link, (0, 0), hns)
                                    .unwrap_or(false))
                            }
                            _ => Ok(false),
                        })
                    });
                }
                last_port_stats = p.stats();
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[3],
            port: last_port_stats,
            responder: resp.stats(),
            pc_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
            final_vts: resp.active().vts,
            final_period_us: resp.active().period_us,
        }
    })
}
