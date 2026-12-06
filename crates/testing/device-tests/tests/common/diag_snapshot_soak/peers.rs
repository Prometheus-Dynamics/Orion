//! Router (MCU 101) and 4-node (MCUs 102–105) tasks for the 5-MCU mixed-transport
//! `FleetDiagRouter` (`"DQ"` / `"DR"` v1) diagnostic snapshot sweep soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    DENSE_TAG_FLAG_CLOCK_LOCKED, DIAG_REPLY_MAX_WIRE_LEN, DQ_FLAG_REQUIRE_FRESH, DQ_FLAG_URGENT,
    DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats, DenseTagPublisher, DenseTagSubStats,
    DenseTagSubscriber, DiagNodeResponder, DiagQueryOutcome, DiagReplyFrame,
    DiagReplyIngestOutcome, DiagReplyStatus, DiagResponderStats, DiagRouterConfig, DiagRouterStats,
    DiagSnapshotKind, DiagSweepSummary, FleetDiagRouter, SubscriptionHeard, SubscriptionState,
    Subscriptions, Topics, tag_family,
};

use super::{
    DEVICE_RX, DEVICE_TX, NODE_102_SUBS, NODE_102_TOPICS, NODE_103_TOPICS, NODE_104_TOPICS,
    NODE_105_TOPICS, NODE_DQ_SUB, NODE_IDS, ROUTER_ID, ROUTER_SUBS, ROUTER_TOPICS, Shared,
    TAG_PERIOD_US, make_receipt_bytes,
};
use crate::common::clock::{ClockHandle, swap_symlink};
use crate::common::{PollPty, PollTcp, pty};

pub struct RouterReport {
    pub port: PortStats,
    pub stats: DiagRouterStats,
    pub tag_pub: DenseTagPubStats,
    pub reply_rtt_us: Vec<u64>,
    pub sweep_full_us: Vec<u64>,
    pub receipt_verify_errors: u32,
}

pub struct NodeReport {
    pub node_id: u32,
    pub port: PortStats,
    pub responder: DiagResponderStats,
    pub dq_delivery_us: Vec<u64>,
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

fn populate_all_kinds(resp: &mut DiagNodeResponder, node_id: u32) {
    let all_kinds = [
        DiagSnapshotKind::Health,
        DiagSnapshotKind::Peers,
        DiagSnapshotKind::StackStats,
        DiagSnapshotKind::Lldp,
        DiagSnapshotKind::TimeSync,
        DiagSnapshotKind::Mdns,
        DiagSnapshotKind::Arp,
        DiagSnapshotKind::Igmp,
        DiagSnapshotKind::FullNode,
    ];
    for kind in all_kinds {
        let receipt = make_receipt_bytes(node_id, kind);
        resp.set_snapshot(kind, DiagReplyStatus::Ok, &receipt)
            .expect("set snapshot");
    }
}

fn record_completed_sweep(
    sh: &Shared,
    router: &FleetDiagRouter<8>,
    sum: &DiagSweepSummary<8>,
    seq: u32,
    sweep_full_us: &mut Vec<u64>,
    verify_errors: &mut u32,
) {
    for &nid in &NODE_IDS {
        if let Some(rec) = router.last_receipt(nid)
            && rec.status == DiagReplyStatus::Ok
        {
            let want = make_receipt_bytes(nid, sum.kind);
            if rec.payload_slice() != want {
                *verify_errors += 1;
            }
        }
    }
    if !sum.timed_out {
        sweep_full_us.push(u64::from(sum.worst_rtt_us));
    }
    sh.last_received
        .store(u32::from(sum.received_nodes), Ordering::Release);
    sh.last_missing
        .store(u32::from(sum.missing_nodes), Ordering::Release);
    sh.last_missing_first.store(
        sum.missing_ids().first().copied().unwrap_or(0),
        Ordering::Release,
    );
    sh.last_ok.store(u32::from(sum.ok_count), Ordering::Release);
    sh.last_unsupported
        .store(u32::from(sum.unsupported_count), Ordering::Release);
    sh.last_busy
        .store(u32::from(sum.busy_count), Ordering::Release);
    sh.last_timed_out.store(sum.timed_out, Ordering::Release);
    sh.sweep_done_seq.store(seq, Ordering::Release);
}

/// Router MCU 101 (Ethernet/TCP): broadcast + unicast `FleetDiagRouter<8>` + 60 Hz 16-tag stream.
pub fn spawn_router_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<RouterReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "dq-rtr");
        let mut topics = Topics::<2>::new(&ROUTER_TOPICS);
        let mut subs = Subscriptions::<4>::new(&ROUTER_SUBS);
        let mut router = FleetDiagRouter::<8>::with_config(
            ROUTER_ID,
            DiagRouterConfig {
                sweep_deadline_ms: 180,
                require_subscriber: true,
            },
        );
        for &nid in &NODE_IDS {
            assert!(router.register_node(nid));
        }
        let mut tpub = DenseTagPublisher::new(ROUTER_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut next_tag_us = 0_u64;
        let mut active_cmd_seq = 0_u32;
        let mut reply_rtt_us = Vec::with_capacity(256);
        let mut sweep_full_us = Vec::with_capacity(64);
        let mut verify_errors = 0_u32;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && sh.start.load(Ordering::Acquire)
                {
                    match router.ingest_reply_bytes(sh.now_us(), s.payload) {
                        Ok(DiagReplyIngestOutcome::Accepted { rtt_us, .. }) => {
                            reply_rtt_us.push(u64::from(rtt_us));
                        }
                        Ok(DiagReplyIngestOutcome::SweepCompleted {
                            rtt_us, summary, ..
                        }) => {
                            reply_rtt_us.push(u64::from(rtt_us));
                            record_completed_sweep(
                                &sh,
                                &router,
                                &summary,
                                active_cmd_seq,
                                &mut sweep_full_us,
                                &mut verify_errors,
                            );
                        }
                        _ => {}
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
                if let Some(partial) = router.poll_timeout(now_ms) {
                    record_completed_sweep(
                        &sh,
                        &router,
                        &partial,
                        active_cmd_seq,
                        &mut sweep_full_us,
                        &mut verify_errors,
                    );
                }

                let cmd = sh.sweep_cmd.load(Ordering::Acquire);
                let cmd_seq = cmd >> 16;
                if cmd_seq != 0 && cmd_seq != active_cmd_seq && !router.is_active() {
                    active_cmd_seq = cmd_seq;
                    let is_uni_105 = ((cmd >> 8) & 0xFF) != 0;
                    let kind = DiagSnapshotKind::from_u8((cmd & 0xFF) as u8)
                        .unwrap_or(DiagSnapshotKind::Health);
                    let flags = DQ_FLAG_URGENT | DQ_FLAG_REQUIRE_FRESH;
                    let tus = sh.now_us();
                    if is_uni_105 {
                        let _ = router.start_unicast_query(NODE_IDS[3], kind, flags, now_ms, tus);
                    } else {
                        let _ = router.start_broadcast_sweep(kind, flags, now_ms, tus);
                    }
                }

                let clk_us = clk.now_us();
                if pending_tags.is_none() && (next_tag_us == 0 || clk_us >= next_tag_us) {
                    pending_tags = Some((sh.now_us(), make_tags_16(tpub.next_seq())));
                    next_tag_us = clk_us + TAG_PERIOD_US;
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let tus = sh.now_us();
                            let tms = clk.now_ms();
                            Ok(router
                                .poll_query(&mut topics, link, (0, 0), tms, tus, tus * 1_000)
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

                let st = router.stats();
                sh.router_full
                    .store(st.sweeps_completed_full, Ordering::Release);
                sh.router_partial
                    .store(st.sweeps_completed_partial, Ordering::Release);
                sh.router_dups
                    .store(st.duplicate_replies, Ordering::Release);
                sh.router_bad_dr.store(st.replies_bad, Ordering::Release);
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        RouterReport {
            port: port.stats(),
            stats: router.stats(),
            tag_pub: tpub.stats(),
            reply_rtt_us,
            sweep_full_us,
            receipt_verify_errors: verify_errors,
        }
    })
}

/// MCU 102 (USB-NCM/TCP): nominal responder for all kinds + optional duplicate `"DR"` emission +
/// concurrent 60 Hz 16-tag subscriber.
pub fn spawn_nominal_dup_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "dq-ncm");
        let mut topics = Topics::<1>::new(&NODE_102_TOPICS);
        let mut subs = Subscriptions::<2>::new(&NODE_102_SUBS);
        let mut resp = DiagNodeResponder::new(NODE_IDS[0]);
        populate_all_kinds(&mut resp, NODE_IDS[0]);
        let mut tsub = DenseTagSubscriber::new();
        let mut pacer = TxPacer::new(4);

        let mut dq_delivery_us = Vec::with_capacity(64);
        let mut tag_lat_us = Vec::with_capacity(256);
        let mut dup_queue: Option<([u8; DIAG_REPLY_MAX_WIRE_LEN], usize)> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = sh.now_us();
                    if s.topic == 0 {
                        if let Ok(DiagQueryOutcome::Replied {
                            requester_id,
                            query_seq,
                            kind,
                            status,
                        }) = resp.handle_query_bytes(s.payload)
                        {
                            if s.time_ns > 0 {
                                dq_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                            }
                            if sh.n102_dup_next.swap(false, Ordering::AcqRel) {
                                let receipt = make_receipt_bytes(NODE_IDS[0], kind);
                                if let Ok(rep) = DiagReplyFrame::new(
                                    NODE_IDS[0],
                                    requester_id,
                                    query_seq,
                                    kind,
                                    status,
                                    &receipt,
                                ) {
                                    let mut raw = [0_u8; DIAG_REPLY_MAX_WIRE_LEN];
                                    if let Ok(n) = rep.encode(&mut raw) {
                                        dup_queue = Some((raw, n));
                                    }
                                }
                            }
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

            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        let hns = sh.now_us() * 1_000;
                        if resp
                            .poll_reply(&mut topics, link, (0, 0), hns)
                            .unwrap_or(false)
                        {
                            return Ok(true);
                        }
                        if let Some((ref raw, n)) = dup_queue
                            && link.is_free()
                            && topics.is_open(0)
                            && topics.subscribers(0) > 0
                            && topics.publish(link, 0, 0, hns, &raw[..n]).is_ok()
                        {
                            dup_queue = None;
                            return Ok(true);
                        }
                        Ok(false)
                    }
                    _ => Ok(false),
                })
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[0],
            port: port.stats(),
            responder: resp.stats(),
            dq_delivery_us,
            tag_sub: Some(tsub.stats()),
            tag_lat_us,
        }
    })
}

/// MCU 103 (Wi-Fi/TCP): answers `Igmp` with `Unsupported` and `FullNode` with `Busy` when toggled.
pub fn spawn_busy_unsupported_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "dq-wf1");
        let mut topics = Topics::<1>::new(&NODE_103_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_DQ_SUB);
        let mut resp = DiagNodeResponder::new(NODE_IDS[1]);
        populate_all_kinds(&mut resp, NODE_IDS[1]);
        resp.set_status(DiagSnapshotKind::Igmp, DiagReplyStatus::Unsupported);
        let mut pacer = TxPacer::new(4);
        let mut dq_delivery_us = Vec::with_capacity(64);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let busy = sh.n103_busy_fullnode.load(Ordering::Acquire);
            resp.set_status(
                DiagSnapshotKind::FullNode,
                if busy {
                    DiagReplyStatus::Busy
                } else {
                    DiagReplyStatus::Ok
                },
            );

            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok(DiagQueryOutcome::Replied { .. }) = resp.handle_query_bytes(s.payload)
                    && s.time_ns > 0
                {
                    dq_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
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

            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(resp
                        .poll_reply(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                        .unwrap_or(false)),
                    _ => Ok(false),
                })
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[1],
            port: port.stats(),
            responder: resp.stats(),
            dq_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}

/// MCU 104 (Wi-Fi/TCP): nominal responder + injects 4 corrupted-CRC `"DR"` packets on demand.
pub fn spawn_corrupt_dr_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "dq-wf2");
        let mut topics = Topics::<1>::new(&NODE_104_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_DQ_SUB);
        let mut resp = DiagNodeResponder::new(NODE_IDS[2]);
        populate_all_kinds(&mut resp, NODE_IDS[2]);
        let mut pacer = TxPacer::new(4);
        let mut dq_delivery_us = Vec::with_capacity(64);
        let mut pending_bad: Option<([u8; DIAG_REPLY_MAX_WIRE_LEN], usize)> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok(DiagQueryOutcome::Replied { .. }) = resp.handle_query_bytes(s.payload)
                    && s.time_ns > 0
                {
                    dq_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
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

            let bad_rem = sh.n104_bad_crc_budget.load(Ordering::Acquire);
            if pending_bad.is_none() && bad_rem > 0 {
                sh.n104_bad_crc_budget.store(bad_rem - 1, Ordering::Release);
                let receipt = make_receipt_bytes(NODE_IDS[2], DiagSnapshotKind::FullNode);
                let rep = DiagReplyFrame::new(
                    NODE_IDS[2],
                    ROUTER_ID,
                    90_000 + bad_rem,
                    DiagSnapshotKind::FullNode,
                    DiagReplyStatus::Ok,
                    &receipt,
                )
                .expect("bad dr");
                let mut raw = [0_u8; DIAG_REPLY_MAX_WIRE_LEN];
                let n = rep.encode(&mut raw).expect("encode bad dr");
                raw[28] ^= 0xFF;
                pending_bad = Some((raw, n));
            }

            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        let hns = sh.now_us() * 1_000;
                        if let Some((ref raw, n)) = pending_bad
                            && link.is_free()
                            && topics.is_open(0)
                            && topics.subscribers(0) > 0
                            && topics.publish(link, 0, 0, hns, &raw[..n]).is_ok()
                        {
                            pending_bad = None;
                            return Ok(true);
                        }
                        Ok(resp
                            .poll_reply(&mut topics, link, (0, 0), hns)
                            .unwrap_or(false))
                    }
                    _ => Ok(false),
                })
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[2],
            port: port.stats(),
            responder: resp.stats(),
            dq_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}

/// MCU 105 (USB-UART/PTY COBS): real PTY hot-unplug -> partial sweep timeout on router -> atomic
/// PTY symlink swap reconnect -> unicast & full broadcast sweep recovery.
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
            "dq-pty4",
        ));
        let mut topics = Topics::<1>::new(&NODE_105_TOPICS);
        let mut subs = Subscriptions::<1>::new(&NODE_DQ_SUB);
        let mut resp = DiagNodeResponder::new(NODE_IDS[3]);
        populate_all_kinds(&mut resp, NODE_IDS[3]);
        let mut pacer = TxPacer::new(4);

        let mut last_port_stats = PortStats::default();
        let mut dq_delivery_us = Vec::with_capacity(64);
        let mut disconnected = false;
        let mut reconnected = false;
        let mut recorded_rec = false;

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
                topics = Topics::<1>::new(&NODE_105_TOPICS);
                subs = Subscriptions::<1>::new(&NODE_DQ_SUB);
                port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
                    PollPty::new(new_master),
                    "dq-pty4",
                ));
            }

            if let Some(p) = port.as_mut() {
                let _ = p.pump_until_idle(|_, frame| {
                    let _ = topics.handle(frame);
                    if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                        && let Ok(DiagQueryOutcome::Replied { .. }) =
                            resp.handle_query_bytes(s.payload)
                        && s.time_ns > 0
                    {
                        dq_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
                    }
                });

                let _ = p.poll_and_write(now_ms, |link, t| {
                    topics.poll(link, t);
                    subs.poll(link, t);
                });

                let is_open_now =
                    topics.is_open(0) && topics.subscribers(0) >= 1 && all_subs_open(&subs);
                if !sh.ready[4].load(Ordering::Relaxed) && is_open_now {
                    sh.ready[4].store(true, Ordering::Release);
                }
                if reconnected && !recorded_rec && is_open_now {
                    recorded_rec = true;
                    let t0 = u64::from(sh.reconnect_105_t0_us.load(Ordering::Acquire));
                    sh.reconnect_105_lat_us
                        .store(sh.now_us().saturating_sub(t0) as u32, Ordering::Release);
                    sh.reconnected_105_ready.store(true, Ordering::Release);
                }

                let _ = p.pump_burst_n(6, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(resp
                            .poll_reply(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                            .unwrap_or(false)),
                        _ => Ok(false),
                    })
                });
                last_port_stats = p.stats();
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        NodeReport {
            node_id: NODE_IDS[3],
            port: last_port_stats,
            responder: resp.stats(),
            dq_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}
