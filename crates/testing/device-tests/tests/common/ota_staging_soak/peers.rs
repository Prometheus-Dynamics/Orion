//! Peer 4-node (MCUs 102–105) tasks for the 5-MCU mixed-transport
//! `FleetOtaStagingCoordinator` (`"OM"` / `"OC"` / `"OA"` v1) chunked OTA staging soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    DenseTagSubStats, DenseTagSubscriber, OTA_TARGET_BROADCAST, OtaAckFrame, OtaChunkIngestOutcome,
    OtaManifestIngestOutcome, OtaNodeStager, OtaStagerStats, OtaStagingStatus, SubscriptionHeard,
    SubscriptionState, Subscriptions, Topics, decode_ota_chunk,
};

use super::{
    DEVICE_RX, DEVICE_TX, IMAGE_BYTES, INITIAL_FW_VERSION, NODE_102_SUBS, NODE_102_TOPICS,
    NODE_103_TOPICS, NODE_104_TOPICS, NODE_105_TOPICS, NODE_IDS, NODE_OTA_SUBS, Shared,
    TOTAL_CHUNKS,
};
use crate::common::clock::{ClockHandle, swap_symlink};
use crate::common::{PollPty, PollTcp, pty};

pub struct NodeReport {
    pub node_id: u32,
    pub active_version: u32,
    pub port: PortStats,
    pub stager: OtaStagerStats,
    pub dropped_chunks: u32,
    pub om_delivery_us: Vec<u64>,
    pub oc_delivery_us: Vec<u64>,
    pub tag_sub: Option<DenseTagSubStats>,
    pub tag_lat_us: Vec<u64>,
}

fn all_subs_open<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

fn queue_ack(slot: &mut Option<OtaAckFrame>, next: OtaAckFrame) {
    let replace = match slot {
        None => true,
        Some(prev) => {
            let prev_critical = matches!(
                prev.status,
                OtaStagingStatus::VerifiedReady
                    | OtaStagingStatus::Committed
                    | OtaStagingStatus::RolledBack
                    | OtaStagingStatus::CrcMismatch
                    | OtaStagingStatus::Rejected
            );
            !prev_critical
                || next.rollout_id != prev.rollout_id
                || next.status != OtaStagingStatus::ChunkProgress
        }
    };
    if replace {
        *slot = Some(next);
    }
}

/// MCU 102 (USB-NCM/TCP): nominal clean OTA stager + concurrent 60 Hz 16-tag subscriber.
pub fn spawn_nominal_tag_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "ota-n102");
        let mut topics = Topics::<1>::new(&NODE_102_TOPICS);
        let mut subs = Subscriptions::<3>::new(&NODE_102_SUBS);
        let mut stager = OtaNodeStager::<64>::new(NODE_IDS[0], INITIAL_FW_VERSION, 0, 0);
        let mut staging_buf = [0_u8; IMAGE_BYTES];
        let mut tag_sub = DenseTagSubscriber::new();
        let mut pacer = TxPacer::new(4);

        let mut pending_ack: Option<OtaAckFrame> = None;
        let mut om_delivery_us = Vec::with_capacity(64);
        let mut oc_delivery_us = Vec::with_capacity(128);
        let mut tag_lat_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let lat = if s.time_ns > 0 {
                        Some(clk_us.saturating_sub(s.time_ns / 1_000))
                    } else {
                        None
                    };
                    match s.topic {
                        0 => {
                            if let OtaManifestIngestOutcome::Reply(ack) =
                                stager.ingest_manifest(s.payload, staging_buf.len())
                            {
                                if let Some(l) = lat {
                                    om_delivery_us.push(l);
                                }
                                queue_ack(&mut pending_ack, ack);
                            }
                        }
                        1 => match stager.ingest_chunk(s.payload, &mut staging_buf) {
                            OtaChunkIngestOutcome::Accepted(ack)
                            | OtaChunkIngestOutcome::VerifiedReady(ack)
                            | OtaChunkIngestOutcome::ImageCrcMismatch { ack, .. } => {
                                if let Some(l) = lat {
                                    oc_delivery_us.push(l);
                                }
                                queue_ack(&mut pending_ack, ack);
                            }
                            OtaChunkIngestOutcome::Duplicate(ack) => {
                                queue_ack(&mut pending_ack, ack);
                            }
                            _ => {}
                        },
                        2 => {
                            if let Ok(view) = tag_sub.decode(s.payload) {
                                tag_lat_us
                                    .push(sh.now_us().saturating_sub(view.header().capture_ts_us));
                                sh.tags_rx
                                    .store(tag_sub.stats().frames_ok, Ordering::Release);
                            }
                        }
                        _ => {}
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

            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        if let Some(ack) = pending_ack
                            && link.is_free()
                            && topics.is_open(0)
                            && topics.subscribers(0) >= 1
                            && stager
                                .publish_ack(&mut topics, link, sh.now_us() * 1_000, &ack)
                                .is_ok()
                        {
                            pending_ack = None;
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
            active_version: stager.active_version(),
            port: port.stats(),
            stager: stager.stats(),
            dropped_chunks: 0,
            om_delivery_us,
            oc_delivery_us,
            tag_sub: Some(tag_sub.stats()),
            tag_lat_us,
        }
    })
}

/// MCU 103 (Wi-Fi/TCP): drops selected initial broadcast chunks (triggering selective
/// `missing_window_mask` unicast retransmits) and rejects 4/4 corrupt-CRC `OC` chunks fail-closed.
pub fn spawn_drop_corrupt_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "ota-n103");
        let mut topics = Topics::<1>::new(&NODE_103_TOPICS);
        let mut subs = Subscriptions::<2>::new(&NODE_OTA_SUBS);
        let mut stager = OtaNodeStager::<64>::new(NODE_IDS[1], INITIAL_FW_VERSION, 0, 0);
        let mut staging_buf = [0_u8; IMAGE_BYTES];
        let mut pacer = TxPacer::new(4);

        let mut pending_ack: Option<OtaAckFrame> = None;
        let mut dropped_chunks = 0_u32;
        let mut om_delivery_us = Vec::with_capacity(64);
        let mut oc_delivery_us = Vec::with_capacity(128);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let lat = if s.time_ns > 0 {
                        Some(clk_us.saturating_sub(s.time_ns / 1_000))
                    } else {
                        None
                    };
                    match s.topic {
                        0 => {
                            if let OtaManifestIngestOutcome::Reply(ack) =
                                stager.ingest_manifest(s.payload, staging_buf.len())
                            {
                                if let Some(l) = lat {
                                    om_delivery_us.push(l);
                                }
                                queue_ack(&mut pending_ack, ack);
                            }
                        }
                        1 => {
                            // Deterministically drop configured initial broadcast chunks once so
                            // selective `missing_window_mask` unicast retransmission is proven.
                            if let Ok(view) = decode_ota_chunk(s.payload)
                                && view.header.target_node_id == OTA_TARGET_BROADCAST
                            {
                                let mask = sh.n103_drop_mask.load(Ordering::Acquire);
                                let bit = 1_u32.checked_shl(u32::from(view.header.chunk_idx));
                                if let Some(b) = bit
                                    && (mask & b) != 0
                                {
                                    sh.n103_drop_mask.store(mask & !b, Ordering::Release);
                                    dropped_chunks += 1;
                                    return;
                                }
                            }
                            match stager.ingest_chunk(s.payload, &mut staging_buf) {
                                OtaChunkIngestOutcome::Accepted(ack)
                                | OtaChunkIngestOutcome::VerifiedReady(ack)
                                | OtaChunkIngestOutcome::ImageCrcMismatch { ack, .. } => {
                                    if let Some(l) = lat {
                                        oc_delivery_us.push(l);
                                    }
                                    queue_ack(&mut pending_ack, ack);
                                }
                                OtaChunkIngestOutcome::Duplicate(ack) => {
                                    queue_ack(&mut pending_ack, ack);
                                }
                                _ => {}
                            }
                        }
                        _ => {}
                    }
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
                    Lane::Urgent => {
                        if let Some(ack) = pending_ack
                            && link.is_free()
                            && topics.is_open(0)
                            && topics.subscribers(0) >= 1
                            && stager
                                .publish_ack(&mut topics, link, sh.now_us() * 1_000, &ack)
                                .is_ok()
                        {
                            pending_ack = None;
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
            node_id: NODE_IDS[1],
            active_version: stager.active_version(),
            port: port.stats(),
            stager: stager.stats(),
            dropped_chunks,
            om_delivery_us,
            oc_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}

/// MCU 104 (Wi-Fi/TCP): injects a flash bit-flip during the configured rollback rollout to trigger
/// fail-closed `CrcMismatch` -> fleet `AbortRollback`, and drops 2 chunks during the commit rollout.
pub fn spawn_rollback_drop_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "ota-n104");
        let mut topics = Topics::<1>::new(&NODE_104_TOPICS);
        let mut subs = Subscriptions::<2>::new(&NODE_OTA_SUBS);
        let mut stager = OtaNodeStager::<64>::new(NODE_IDS[2], INITIAL_FW_VERSION, 0, 0);
        let mut staging_buf = [0_u8; IMAGE_BYTES];
        let mut pacer = TxPacer::new(4);

        let mut pending_ack: Option<OtaAckFrame> = None;
        let mut dropped_chunks = 0_u32;
        let mut corrupted_rollout = 0_u32;
        let mut om_delivery_us = Vec::with_capacity(64);
        let mut oc_delivery_us = Vec::with_capacity(128);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let lat = if s.time_ns > 0 {
                        Some(clk_us.saturating_sub(s.time_ns / 1_000))
                    } else {
                        None
                    };
                    match s.topic {
                        0 => {
                            if let OtaManifestIngestOutcome::Reply(ack) =
                                stager.ingest_manifest(s.payload, staging_buf.len())
                            {
                                if let Some(l) = lat {
                                    om_delivery_us.push(l);
                                }
                                queue_ack(&mut pending_ack, ack);
                            }
                        }
                        1 => {
                            if let Ok(view) = decode_ota_chunk(s.payload) {
                                if view.header.target_node_id == OTA_TARGET_BROADCAST {
                                    let mask = sh.n104_drop_mask.load(Ordering::Acquire);
                                    let bit = 1_u32.checked_shl(u32::from(view.header.chunk_idx));
                                    if let Some(b) = bit
                                        && (mask & b) != 0
                                    {
                                        sh.n104_drop_mask.store(mask & !b, Ordering::Release);
                                        dropped_chunks += 1;
                                        return;
                                    }
                                }
                                let target_bad =
                                    sh.n104_corrupt_flash_rollout.load(Ordering::Acquire);
                                if target_bad != 0
                                    && view.header.rollout_id == target_bad
                                    && corrupted_rollout != target_bad
                                    && stager.received_chunks() + 1 == TOTAL_CHUNKS
                                {
                                    corrupted_rollout = target_bad;
                                    staging_buf[77] ^= 0xFF; // flash bit-flip before final CRC check
                                }
                            }
                            match stager.ingest_chunk(s.payload, &mut staging_buf) {
                                OtaChunkIngestOutcome::Accepted(ack)
                                | OtaChunkIngestOutcome::VerifiedReady(ack)
                                | OtaChunkIngestOutcome::ImageCrcMismatch { ack, .. } => {
                                    if let Some(l) = lat {
                                        oc_delivery_us.push(l);
                                    }
                                    queue_ack(&mut pending_ack, ack);
                                }
                                OtaChunkIngestOutcome::Duplicate(ack) => {
                                    queue_ack(&mut pending_ack, ack);
                                }
                                _ => {}
                            }
                        }
                        _ => {}
                    }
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

            let _ = port.pump_burst_n(6, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => {
                        if let Some(ack) = pending_ack
                            && link.is_free()
                            && topics.is_open(0)
                            && topics.subscribers(0) >= 1
                            && stager
                                .publish_ack(&mut topics, link, sh.now_us() * 1_000, &ack)
                                .is_ok()
                        {
                            pending_ack = None;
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
            node_id: NODE_IDS[2],
            active_version: stager.active_version(),
            port: port.stats(),
            stager: stager.stats(),
            dropped_chunks,
            om_delivery_us,
            oc_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}

/// MCU 105 (USB-UART/PTY COBS): real PTY hot-unplug mid-transfer (after 5 chunks staged) ->
/// atomic PTY symlink swap reconnect -> preserves staged chunks -> resumes missing chunks via
/// selective `missing_window_mask` -> `VerifiedReady` -> fleet `Committed`!
pub fn spawn_pty_resume_mcu(
    master: File,
    pty_link: PathBuf,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<NodeReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            "ota-pty4",
        ));
        let mut topics = Topics::<1>::new(&NODE_105_TOPICS);
        let mut subs = Subscriptions::<2>::new(&NODE_OTA_SUBS);
        let mut stager = OtaNodeStager::<64>::new(NODE_IDS[3], INITIAL_FW_VERSION, 0, 0);
        let mut staging_buf = [0_u8; IMAGE_BYTES];
        let mut pacer = TxPacer::new(4);

        let mut pending_ack: Option<OtaAckFrame> = None;
        let mut last_port_stats = PortStats::default();
        let mut om_delivery_us = Vec::with_capacity(64);
        let mut oc_delivery_us = Vec::with_capacity(128);
        let mut unplugged_at_ms: Option<u32> = None;
        let mut reconnected = false;
        let mut reconnect_t0_us = 0_u64;
        let mut recorded_rec = false;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();

            // Trigger mid-transfer PTY hot-unplug once 5 chunks of the target rollout are staged.
            let unplug_rollout = sh.n105_unplug_on_rollout.load(Ordering::Acquire);
            if unplug_rollout != 0
                && unplugged_at_ms.is_none()
                && stager
                    .active_manifest()
                    .map(|m| m.rollout_id == unplug_rollout)
                    .unwrap_or(false)
                && stager.received_chunks() >= 5
            {
                if let Some(p) = port.take() {
                    last_port_stats = p.stats();
                }
                let _ = std::fs::remove_file(&pty_link);
                pending_ack = None;
                unplugged_at_ms = Some(now_ms);
                sh.n105_unplugged_mid.store(true, Ordering::Release);
            }

            // Replug fresh PTY after 60 ms logical time so initial broadcast finishes while offline.
            if let Some(t_unplug) = unplugged_at_ms
                && !reconnected
                && now_ms.wrapping_sub(t_unplug) >= 60
            {
                reconnected = true;
                reconnect_t0_us = sh.now_us();
                let (new_master, new_slave) = pty();
                swap_symlink(&pty_link, &new_slave);
                topics = Topics::<1>::new(&NODE_105_TOPICS);
                subs = Subscriptions::<2>::new(&NODE_OTA_SUBS);
                port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
                    PollPty::new(new_master),
                    "ota-pty4",
                ));
            }

            if let Some(p) = port.as_mut() {
                let _ = p.pump_until_idle(|_, frame| {
                    let _ = topics.handle(frame);
                    if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                        let lat = if s.time_ns > 0 {
                            Some(clk_us.saturating_sub(s.time_ns / 1_000))
                        } else {
                            None
                        };
                        match s.topic {
                            0 => {
                                if let OtaManifestIngestOutcome::Reply(ack) =
                                    stager.ingest_manifest(s.payload, staging_buf.len())
                                {
                                    if let Some(l) = lat {
                                        om_delivery_us.push(l);
                                    }
                                    queue_ack(&mut pending_ack, ack);
                                }
                            }
                            1 => match stager.ingest_chunk(s.payload, &mut staging_buf) {
                                OtaChunkIngestOutcome::Accepted(ack)
                                | OtaChunkIngestOutcome::VerifiedReady(ack)
                                | OtaChunkIngestOutcome::ImageCrcMismatch { ack, .. } => {
                                    if let Some(l) = lat {
                                        oc_delivery_us.push(l);
                                    }
                                    queue_ack(&mut pending_ack, ack);
                                }
                                OtaChunkIngestOutcome::Duplicate(ack) => {
                                    queue_ack(&mut pending_ack, ack);
                                }
                                _ => {}
                            },
                            _ => {}
                        }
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
                    sh.n105_reconnect_lat_us.store(
                        sh.now_us().saturating_sub(reconnect_t0_us) as u32,
                        Ordering::Release,
                    );
                    sh.n105_reconnected_ready.store(true, Ordering::Release);
                }

                let _ = p.pump_burst_n(6, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            if let Some(ack) = pending_ack
                                && link.is_free()
                                && topics.is_open(0)
                                && topics.subscribers(0) >= 1
                                && stager
                                    .publish_ack(&mut topics, link, sh.now_us() * 1_000, &ack)
                                    .is_ok()
                            {
                                pending_ack = None;
                                return Ok(true);
                            }
                            Ok(false)
                        }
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
            active_version: stager.active_version(),
            port: last_port_stats,
            stager: stager.stats(),
            dropped_chunks: 0,
            om_delivery_us,
            oc_delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
        }
    })
}
