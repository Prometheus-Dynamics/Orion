//! Aggregator (MCU 101) and 4-node (MCUs 102–105) tasks for the 5-MCU mixed-transport
//! `FleetVisionHealthAggregator` (`"VH"`/`"VR"` v1) soak test.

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
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, FleetVisionHealthAggregator,
    SubscriptionHeard, SubscriptionState, Subscriptions, Topics, VH_FLAG_BUS_MISMATCH,
    VH_FLAG_THERMAL_WARN, VISION_HEALTH_LEN, VisionHealthAggStats, VisionHealthFrame,
    VisionHealthPolicy, VisionHealthReporter, VisionHealthReporterStats, VisionHealthRollupFrame,
    VisionHealthSample, XipBusMode, tag_family,
};

use super::{
    AGG_ID, AGG_SUBS, AGG_TOPICS, DEVICE_RX, DEVICE_TX, NODE_102_SUBS, NODE_102_TOPICS,
    NODE_103_TOPICS, NODE_104_TOPICS, NODE_105_TOPICS, NODE_IDS, NODE_VR_SUB, Shared, VH_PERIOD_US,
};
use crate::common::clock::{ClockHandle, swap_symlink};
use crate::common::{PollPty, PollTcp, pty};

pub struct AggregatorReport {
    pub port: PortStats,
    pub agg: VisionHealthAggStats,
    pub final_rollup: VisionHealthRollupFrame,
    pub tag_pub: DenseTagPubStats,
    pub vh_delivery_us: Vec<u64>,
}

pub struct NodeReport {
    pub node_id: u32,
    pub port: PortStats,
    pub reporter: VisionHealthReporterStats,
    pub vr_delivery_us: Vec<u64>,
    pub tag_sub: Option<DenseTagSubStats>,
    pub tag_lat_us: Vec<u64>,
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

fn nominal_sample(det_max: u32, loop_max: u32, temp_dc: i16) -> VisionHealthSample {
    VisionHealthSample {
        fps_x10: 600,
        det_avg_us: det_max / 2,
        det_p99_us: det_max.saturating_sub(300),
        det_max_us: det_max,
        loop_avg_us: loop_max / 2,
        loop_p99_us: loop_max.saturating_sub(600),
        loop_max_us: loop_max,
        cpu_permille: 420,
        temp_dc,
        xip_bus_mode: XipBusMode::Quad,
        xip_mhz: 80,
        crc_err_count: 0,
        flags: 0,
    }
}

/// Aggregator MCU 101 (Ethernet/TCP): ingests 60 Hz `"VH"` from MCUs 102–105, broadcasts `"VR"`
/// rollups, and streams concurrent 60 Hz 16-tag detections (`Lane::High`).
pub fn spawn_aggregator_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<AggregatorReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "vh-agg");
        let mut topics = Topics::<2>::new(&AGG_TOPICS);
        let mut subs = Subscriptions::<4>::new(&AGG_SUBS);
        let mut agg = FleetVisionHealthAggregator::<8>::with_policy(
            AGG_ID,
            VisionHealthPolicy {
                expected_xip_bus_mode: XipBusMode::Quad,
                required_xip_mhz: 80,
                thermal_warn_dc: 750,
                thermal_fault_dc: 850,
                loop_warn_us: 16_666,
                loop_fault_us: 25_000,
                stale_timeout_ms: 240,
                prune_after_stale_ms: 180,
                rollup_period_ms: 25,
                require_subscriber: true,
            },
        );
        let mut tpub = DenseTagPublisher::new(AGG_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut vh_delivery_us = Vec::with_capacity(512);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && sh.start.load(Ordering::Acquire)
                {
                    let rx_us = sh.now_us();
                    if agg.ingest_bytes(now_ms, s.payload).is_ok() && s.time_ns > 0 {
                        vh_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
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
                let _ = agg.poll_stale(now_ms);
                let sim_us = clk.now_us();
                if pending_tags.is_none() && (next_tag_us == 0 || sim_us >= next_tag_us) {
                    pending_tags = Some((sh.now_us(), make_tags_16(tpub.next_seq())));
                    next_tag_us = sim_us + VH_PERIOD_US;
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let tus = sh.now_us();
                            let tms = clk.now_ms();
                            Ok(agg
                                .poll_rollup(&mut topics, link, (0, 0), tms, tus * 1_000)
                                .unwrap_or(false))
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

                let vr = agg.rollup();
                let st = agg.stats();
                sh.agg_total
                    .store(u32::from(vr.total_nodes), Ordering::Release);
                sh.agg_nominal
                    .store(u32::from(vr.nominal_nodes), Ordering::Release);
                sh.agg_degraded
                    .store(u32::from(vr.degraded_nodes), Ordering::Release);
                sh.agg_faulted
                    .store(u32::from(vr.faulted_nodes), Ordering::Release);
                sh.agg_stale
                    .store(u32::from(vr.stale_nodes), Ordering::Release);
                sh.agg_worst_node.store(vr.worst_node_id, Ordering::Release);
                sh.agg_worst_loop
                    .store(vr.worst_loop_max_us, Ordering::Release);
                sh.agg_worst_det
                    .store(vr.worst_det_max_us, Ordering::Release);
                sh.agg_crc_total
                    .store(vr.fleet_crc_err_total, Ordering::Release);
                sh.agg_flags.store(u32::from(vr.flags), Ordering::Release);
                sh.agg_bad_frames.store(st.bad_frames, Ordering::Release);
                sh.agg_stale_trans
                    .store(st.stale_transitions, Ordering::Release);
                sh.agg_pruned.store(st.nodes_pruned, Ordering::Release);
                sh.agg_recoveries.store(st.recoveries, Ordering::Release);
                sh.agg_frames_ok.store(st.frames_ok, Ordering::Release);
            }

            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        AggregatorReport {
            port: port.stats(),
            agg: agg.stats(),
            final_rollup: agg.rollup(),
            tag_pub: tpub.stats(),
            vh_delivery_us,
        }
    })
}

/// MCU 102 (USB-NCM/TCP): nominal 60 Hz `"VH"` (`Quad @ 80 MHz`) + `"VR"` observer + 60 Hz tags.
pub fn spawn_nominal_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "vh-ncm");
        let mut topics = Topics::<1>::new(&NODE_102_TOPICS);
        let mut subs = Subscriptions::<2>::new(&NODE_102_SUBS);
        let mut rep = VisionHealthReporter::new(NODE_IDS[0]);
        let mut tsub = DenseTagSubscriber::new();
        let mut pacer = TxPacer::new(4);

        let mut next_vh_us = 0_u64;
        let mut vr_delivery_us = Vec::with_capacity(128);
        let mut tag_lat_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = sh.now_us();
                    if s.topic == 0 {
                        if rep.ingest_rollup_bytes(s.payload).is_ok() {
                            if s.time_ns > 0 {
                                vr_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                            }
                            sh.n102_vr_ok
                                .store(rep.stats().rollups_ok, Ordering::Release);
                        }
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
                && all_subs_open(&subs)
            {
                sh.ready[1].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let sim_us = clk.now_us();
                if next_vh_us == 0 || sim_us >= next_vh_us {
                    let _ = rep.stage(nominal_sample(3_400, 8_200, 480));
                    next_vh_us = sim_us + VH_PERIOD_US;
                }
                let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(rep
                            .poll_publish(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                            .unwrap_or(false)),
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
            reporter: rep.stats(),
            vr_delivery_us,
            tag_sub: Some(tsub.stats()),
            tag_lat_us,
        }
    })
}

/// MCU 103 (Wi-Fi/TCP): injects `DIO @ 40 MHz` (`XipBusMode::Dual`, `xip_mhz = 40`) bus-mode
/// mismatch + loop-max ceiling breach (`28_500 us`), then clears back to `Quad @ 80 MHz`.
pub fn spawn_bus_fault_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "vh-wf1");
        let mut topics = Topics::<1>::new(&NODE_103_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_VR_SUB);
        let mut rep = VisionHealthReporter::new(NODE_IDS[1]);
        let mut pacer = TxPacer::new(4);

        let mut next_vh_us = 0_u64;
        let mut vr_delivery_us = Vec::with_capacity(128);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && rep.ingest_rollup_bytes(s.payload).is_ok()
                    && s.time_ns > 0
                {
                    vr_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[2].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[2].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let sim_us = clk.now_us();
                if next_vh_us == 0 || sim_us >= next_vh_us {
                    let sample = if sh.fault_103_dio40.load(Ordering::Acquire) {
                        VisionHealthSample {
                            xip_bus_mode: XipBusMode::Dual,
                            xip_mhz: 40,
                            det_avg_us: 3_600,
                            det_p99_us: 5_800,
                            det_max_us: 6_400,
                            loop_avg_us: 14_200,
                            loop_p99_us: 24_800,
                            loop_max_us: 28_500,
                            flags: VH_FLAG_BUS_MISMATCH,
                            ..nominal_sample(3_600, 8_600, 510)
                        }
                    } else {
                        nominal_sample(3_600, 8_600, 510)
                    };
                    let _ = rep.stage(sample);
                    next_vh_us = sim_us + VH_PERIOD_US;
                }
                let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(rep
                            .poll_publish(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                            .unwrap_or(false)),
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
            reporter: rep.stats(),
            vr_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}

/// MCU 104 (Wi-Fi/TCP): injects thermal spike (`88.5 C`) and intentionally CRC-corrupted `"VH"`
/// wire packets to prove fail-closed rejection and recovery.
pub fn spawn_thermal_crc_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "vh-wf2");
        let mut topics = Topics::<1>::new(&NODE_104_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_VR_SUB);
        let mut rep = VisionHealthReporter::new(NODE_IDS[2]);
        let mut pacer = TxPacer::new(4);

        let mut next_vh_us = 0_u64;
        let mut vr_delivery_us = Vec::with_capacity(128);
        let mut pending_bad: Option<[u8; VISION_HEALTH_LEN]> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && rep.ingest_rollup_bytes(s.payload).is_ok()
                    && s.time_ns > 0
                {
                    vr_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[3].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[3].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let sim_us = clk.now_us();
                let bad_rem = sh.bad_crc_104_budget.load(Ordering::Acquire);
                if pending_bad.is_none() && bad_rem > 0 {
                    sh.bad_crc_104_budget.store(bad_rem - 1, Ordering::Release);
                    let f = VisionHealthFrame {
                        node_id: NODE_IDS[2],
                        frame_seq: 99_000 + bad_rem,
                        fps_x10: 600,
                        det_avg_us: 2_000,
                        det_p99_us: 3_000,
                        det_max_us: 3_500,
                        loop_avg_us: 4_500,
                        loop_p99_us: 6_500,
                        loop_max_us: 8_500,
                        cpu_permille: 450,
                        temp_dc: 520,
                        xip_bus_mode: XipBusMode::Quad,
                        xip_mhz: 80,
                        crc_err_count: 0,
                        flags: 0,
                    };
                    let mut raw = [0_u8; VISION_HEALTH_LEN];
                    f.encode(&mut raw).expect("encode bad probe");
                    raw[18] ^= 0xAA;
                    pending_bad = Some(raw);
                }

                if next_vh_us == 0 || sim_us >= next_vh_us {
                    let sample = if sh.fault_104_thermal.load(Ordering::Acquire) {
                        VisionHealthSample {
                            temp_dc: 885, // 88.5 C thermal fault
                            flags: VH_FLAG_THERMAL_WARN,
                            ..nominal_sample(3_800, 9_100, 520)
                        }
                    } else {
                        nominal_sample(3_800, 9_100, 520)
                    };
                    let _ = rep.stage(sample);
                    next_vh_us = sim_us + VH_PERIOD_US;
                }

                let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let hns = sh.now_us() * 1_000;
                            if let Some(raw) = pending_bad
                                && link.is_free()
                                && topics.is_open(0)
                                && topics.subscribers(0) > 0
                                && topics.publish(link, 0, 0, hns, &raw).is_ok()
                            {
                                pending_bad = None;
                                return Ok(true);
                            }
                            Ok(rep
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
            reporter: rep.stats(),
            vr_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}

/// MCU 105 (USB-UART/PTY COBS): real PTY hot-unplug -> stale + prune -> atomic PTY symlink swap
/// reconnect -> clean rejoin & Nominal recovery.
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
            "vh-pty4",
        ));
        let mut topics = Topics::<1>::new(&NODE_105_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_VR_SUB);
        let mut rep = VisionHealthReporter::new(NODE_IDS[3]);
        let mut pacer = TxPacer::new(4);

        let mut last_port_stats = PortStats::default();
        let mut next_vh_us = 0_u64;
        let mut vr_delivery_us = Vec::with_capacity(128);
        let mut disconnected = false;
        let mut reconnected = false;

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
                sh.reconnected_105_t0_us
                    .store(sh.now_us() as u32, Ordering::Release);
                let (new_master, new_slave) = pty();
                swap_symlink(&pty_link, &new_slave);
                topics = Topics::<1>::new(&NODE_105_TOPICS);
                subs = Subscriptions::<1>::new(&NODE_VR_SUB);
                // Simulate reboot sequence reset (`frame_seq = 1`) on reconnect.
                rep = VisionHealthReporter::new(NODE_IDS[3]);
                port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
                    PollPty::new(new_master),
                    "vh-pty4",
                ));
                next_vh_us = 0;
            }

            if let Some(p) = port.as_mut() {
                let _ = p.pump_until_idle(|_, frame| {
                    let _ = topics.handle(frame);
                    if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                        && rep.ingest_rollup_bytes(s.payload).is_ok()
                    {
                        let rx_us = sh.now_us();
                        if s.time_ns > 0 {
                            vr_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                        }
                        if reconnected {
                            let prev = sh.reconnected_105_vr_ok.fetch_add(1, Ordering::AcqRel);
                            if prev == 0 {
                                let t0 =
                                    u64::from(sh.reconnected_105_t0_us.load(Ordering::Acquire));
                                sh.reconnected_105_lat_us
                                    .store(rx_us.saturating_sub(t0) as u32, Ordering::Release);
                            }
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
                    && all_subs_open(&subs)
                {
                    sh.ready[4].store(true, Ordering::Release);
                }

                if sh.start.load(Ordering::Acquire) {
                    let sim_us = clk.now_us();
                    if next_vh_us == 0 || sim_us >= next_vh_us {
                        let _ = rep.stage(nominal_sample(3_900, 9_400, 505));
                        next_vh_us = sim_us + VH_PERIOD_US;
                    }
                    let _ = p.pump_burst_n(6, |link| -> Result<bool, ()> {
                        pacer.schedule_one(link, |lane, link| match lane {
                            Lane::Urgent => Ok(rep
                                .poll_publish(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                                .unwrap_or(false)),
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
            reporter: rep.stats(),
            vr_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}
