//! Coordinator (MCU 101, Ethernet/TCP) task for the 5-MCU mixed-transport
//! `FleetOtaStagingCoordinator` (`"OM"` / `"OC"` / `"OA"` v1) chunked OTA staging soak test.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{Lane, PortStats, SocketPort, TxPacer};
use orion_device_topics::{
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, FleetOtaStagingCoordinator, OM_FLAG_REQUIRE_ALL_NODES, OM_FLAG_URGENT,
    OTA_STAGING_CHUNK_MAX_WIRE_LEN, OtaAckIngestOutcome, OtaChunkHeader, OtaCoordStats,
    OtaCoordinatorConfig, OtaManifestFrame, OtaRolloutState, SubscriptionHeard, SubscriptionState,
    Subscriptions, Topics, encode_ota_chunk, tag_family,
};

use super::{
    CHUNK_SIZE, COORD_ID, COORD_SUBS, COORD_TOPICS, DEVICE_RX, DEVICE_TX, IMAGE_BYTES, NODE_IDS,
    Shared, TAG_PERIOD_US, make_firmware_image,
};
use crate::common::PollTcp;
use crate::common::clock::ClockHandle;

pub struct CoordReport {
    pub port: PortStats,
    pub stats: OtaCoordStats,
    pub tag_pub: DenseTagPubStats,
    pub oa_delivery_us: Vec<u64>,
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

/// MCU 101 (Ethernet/TCP): `FleetOtaStagingCoordinator<8>` + concurrent 60 Hz 16-tag publisher.
pub fn spawn_coord_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<CoordReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(addr),
            "ota-coord",
        );
        let mut topics = Topics::<3>::new(&COORD_TOPICS);
        let mut subs = Subscriptions::<4>::new(&COORD_SUBS);
        let cfg = OtaCoordinatorConfig {
            stage_timeout_ns: 10_000_000_000,
            commit_timeout_ns: 4_000_000_000,
            retransmit_interval_ns: 25_000_000,
            ..OtaCoordinatorConfig::new(COORD_ID, 0, 0, 1, 0)
        };
        let mut coord = FleetOtaStagingCoordinator::<8>::new(cfg);
        for &nid in &NODE_IDS {
            coord.register_node(nid).expect("register node");
        }
        let mut tag_pub = DenseTagPublisher::new(COORD_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut oa_delivery_us = Vec::with_capacity(256);
        let mut active_cmd_seq = 0_u32;
        let mut active_image = [0_u8; IMAGE_BYTES];
        let mut pending_manifest: Option<OtaManifestFrame> = None;
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut manifest_sent_us = 0_u64;
        let mut next_chunk_us = 0_u64;
        let mut next_tag_us = 0_u64;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();
            let clk_ns = clk_us * 1_000;

            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    if s.time_ns > 0 {
                        oa_delivery_us.push(sh.now_us().saturating_sub(s.time_ns / 1_000));
                    }
                    match coord.ingest_ack(s.payload, clk_ns) {
                        OtaAckIngestOutcome::AllVerifiedReadyToCommit(cm) => {
                            pending_manifest = Some(cm);
                        }
                        OtaAckIngestOutcome::TriggeredRollback { abort_manifest, .. } => {
                            pending_manifest = Some(abort_manifest);
                        }
                        OtaAckIngestOutcome::FleetCommitted => {
                            sh.last_rollout_result.store(1, Ordering::Release);
                            sh.rollout_done_seq.store(active_cmd_seq, Ordering::Release);
                        }
                        OtaAckIngestOutcome::FleetRolledBack => {
                            sh.last_rollout_result.store(2, Ordering::Release);
                            sh.rollout_done_seq.store(active_cmd_seq, Ordering::Release);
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
                && topics.subscribers(1) >= 4
                && topics.is_open(2)
                && topics.subscribers(2) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let cmd = sh.rollout_cmd.load(Ordering::Acquire);
                let cmd_seq = cmd >> 16;
                if cmd_seq > active_cmd_seq {
                    let rollout_id = cmd & 0xFFFF;
                    let version = sh.rollout_version.load(Ordering::Acquire);
                    active_cmd_seq = cmd_seq;
                    active_image = make_firmware_image(rollout_id);
                    let m = coord
                        .begin_rollout(
                            rollout_id,
                            version,
                            &active_image,
                            CHUNK_SIZE,
                            OM_FLAG_REQUIRE_ALL_NODES | OM_FLAG_URGENT,
                            clk_ns,
                        )
                        .expect("begin_rollout");
                    pending_manifest = Some(m);
                    manifest_sent_us = 0;
                    next_chunk_us = clk_us + 8_000;
                }

                if pending_manifest.is_none() {
                    if let Some(abort_m) = coord.poll_deadlines(clk_ns) {
                        pending_manifest = Some(abort_m);
                    } else if let Some(nudge_m) = coord.poll_manifest_nudge(clk_ns) {
                        pending_manifest = Some(nudge_m);
                    }
                }

                if pending_tags.is_none() && (next_tag_us == 0 || clk_us >= next_tag_us) {
                    pending_tags = Some((sh.now_us(), make_tags_16(tag_pub.next_seq())));
                    next_tag_us = clk_us + TAG_PERIOD_US;
                }

                let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| {
                        let cur_us = clk.now_us();
                        let cur_ns = cur_us * 1_000;
                        match lane {
                            Lane::Urgent => {
                                if let Some(m) = pending_manifest
                                    && link.is_free()
                                    && topics.is_open(0)
                                    && topics.subscribers(0) >= 1
                                    && coord
                                        .publish_manifest(&mut topics, link, cur_ns, &m)
                                        .is_ok()
                                {
                                    pending_manifest = None;
                                    if manifest_sent_us == 0 {
                                        manifest_sent_us = cur_us;
                                        next_chunk_us = cur_us + 8_000;
                                    }
                                    return Ok(true);
                                }
                                Ok(false)
                            }
                            Lane::High => {
                                if let Some((cap_us, ref entries)) = pending_tags
                                    && tag_pub
                                        .publish_entries_wanted(
                                            &mut topics,
                                            link,
                                            (2, 0),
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
                            Lane::Bulk => {
                                if !link.is_free()
                                    || !topics.is_open(1)
                                    || topics.subscribers(1) == 0
                                    || coord.state() != OtaRolloutState::Staging
                                    || manifest_sent_us == 0
                                {
                                    return Ok(false);
                                }
                                // Optional corrupt-CRC OC injection to MCU 103 (fail-closed proof).
                                let bad_rem = sh.inject_bad_oc_to_103.load(Ordering::Acquire);
                                if bad_rem > 0
                                    && cur_us >= next_chunk_us
                                    && let Some(m) = coord.active_manifest()
                                {
                                    let mut raw = [0u8; OTA_STAGING_CHUNK_MAX_WIRE_LEN];
                                    let hdr = OtaChunkHeader {
                                        coordinator_id: COORD_ID,
                                        target_node_id: NODE_IDS[1],
                                        rollout_id: m.rollout_id,
                                        chunk_idx: 0,
                                        payload_len: 64,
                                    };
                                    let n = encode_ota_chunk(&hdr, &active_image[..64], &mut raw)
                                        .expect("encode bad oc");
                                    raw[24] ^= 0xA5; // corrupt payload byte -> BadCrc
                                    if topics.publish(link, 1, 0, cur_ns, &raw[..n]).is_ok() {
                                        sh.inject_bad_oc_to_103
                                            .store(bad_rem - 1, Ordering::Release);
                                        next_chunk_us = cur_us + 1_500;
                                        return Ok(true);
                                    }
                                }
                                // Initial broadcast chunks spaced gently so PTY unplug happens mid-stream.
                                if coord.has_initial_chunks_remaining() {
                                    if cur_us >= next_chunk_us
                                        && coord
                                            .pump_initial_chunk(
                                                &mut topics,
                                                link,
                                                cur_ns,
                                                &active_image,
                                            )
                                            .ok()
                                            .flatten()
                                            .is_some()
                                    {
                                        next_chunk_us = cur_us + 2_000;
                                        return Ok(true);
                                    }
                                    return Ok(false);
                                }
                                // Selective unicast retransmits driven by peer missing_window_mask.
                                if cur_us >= next_chunk_us
                                    && coord
                                        .pump_selective_retransmit(
                                            &mut topics,
                                            link,
                                            cur_ns,
                                            &active_image,
                                        )
                                        .ok()
                                        .flatten()
                                        .is_some()
                                {
                                    next_chunk_us = cur_us + 1_500;
                                    return Ok(true);
                                }
                                Ok(false)
                            }
                        }
                    })
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        CoordReport {
            port: port.stats(),
            stats: coord.stats(),
            tag_pub: tag_pub.stats(),
            oa_delivery_us,
        }
    })
}
