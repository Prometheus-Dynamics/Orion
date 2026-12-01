//! Functional and steady-state zero-allocation tests for [`FleetOtaStagingCoordinator`] and
//! [`OtaNodeStager`].

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FleetOtaStagingCoordinator, OM_FLAG_REQUIRE_ALL_NODES, OTA_MANIFEST_LEN,
    OTA_STAGING_ACK_LEN, OTA_STAGING_CHUNK_MAX_WIRE_LEN, OtaAckIngestOutcome,
    OtaChunkIngestOutcome, OtaCoordinatorConfig, OtaManifestIngestOutcome, OtaNodeStager,
    OtaRolloutState, OtaStagerState, OtaStagingError, OtaStagingPhase, OtaStagingStatus, TopicSpec,
    Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 768;
type TopicRig = Rig<Topics<3>, 768, TX>;

static SPECS: [TopicSpec; 3] = [
    TopicSpec {
        name: "ota.om",
        fields: &[Field::new("om", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: OTA_MANIFEST_LEN as u32,
    },
    TopicSpec {
        name: "ota.oc",
        fields: &[Field::new("oc", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: OTA_STAGING_CHUNK_MAX_WIRE_LEN as u32,
    },
    TopicSpec {
        name: "ota.oa",
        fields: &[Field::new("oa", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: OTA_STAGING_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<3>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<3>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 3);
    for (idx, dec) in declares.iter().enumerate() {
        let handle = 1100 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 2048,
            boot: 0,
        });
        rig.send(&Demand {
            handle,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn drain_sample_into(rig: &mut TopicRig, out: &mut [u8; TX]) -> Option<usize> {
    let mut wire = [0_u8; TX + 64];
    let mut dec = StreamDecoder::<TX>::new();
    let mut got = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_, _, _, _, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                let len = bytes.len();
                out[..len].copy_from_slice(bytes);
                got = Some(len);
            }
        }
    }
    got
}

fn make_image(seed: u8) -> [u8; 2_300] {
    let mut img = [0u8; 2_300];
    for (i, b) in img.iter_mut().enumerate() {
        *b = seed
            .wrapping_add((i as u8).wrapping_mul(31))
            .wrapping_add((i >> 8) as u8);
    }
    img
}

#[test]
fn selective_retransmit_crc_reject_atomic_commit_and_fail_closed_rollback() {
    let mut rig = open_rig();
    let cfg = OtaCoordinatorConfig {
        stage_timeout_ns: 500_000_000,
        commit_timeout_ns: 200_000_000,
        retransmit_interval_ns: 10_000_000,
        ..OtaCoordinatorConfig::new(100, 0, 0, 1, 0)
    };
    let mut coord = FleetOtaStagingCoordinator::<8>::new(cfg);
    coord.register_node(101).unwrap();
    coord.register_node(102).unwrap();

    let mut stager1 = OtaNodeStager::<64>::new(101, 0x0001_0000, 2, 0);
    let mut stager2 = OtaNodeStager::<64>::new(102, 0x0001_0000, 2, 0);
    let mut buf1 = [0u8; 4096];
    let mut buf2 = [0u8; 4096];
    let image = make_image(0x3A);
    let mut sample = [0u8; TX];

    // Rollout 1: Node 102 drops chunks 1 & 3 initially, receives corrupt CRC chunk, recovers via
    // selective unicast retransmit, then fleet commits atomically.
    let manifest = coord
        .begin_rollout(
            1,
            0x0002_0000,
            &image,
            512,
            OM_FLAG_REQUIRE_ALL_NODES,
            1_000,
        )
        .unwrap();
    assert_eq!(manifest.total_chunks, 5);
    coord
        .publish_manifest(&mut rig.layer, &mut rig.device.link, 1_000, &manifest)
        .unwrap();
    let mlen = drain_sample_into(&mut rig, &mut sample).unwrap();

    for stager in [&mut stager1, &mut stager2] {
        let OtaManifestIngestOutcome::Reply(ack) = stager.ingest_manifest(&sample[..mlen], 4096)
        else {
            panic!("expected ManifestAccepted ack");
        };
        assert_eq!(ack.status, OtaStagingStatus::ManifestAccepted);
        assert_eq!(ack.missing_window_mask, 0b11111);
        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        ack.encode(&mut abuf).unwrap();
        assert!(matches!(
            coord.ingest_ack(&abuf, 2_000),
            OtaAckIngestOutcome::Progress {
                status: OtaStagingStatus::ManifestAccepted,
                ..
            }
        ));
    }

    // Stream all 5 initial broadcast chunks; drop chunks 1 and 3 on stager2.
    let mut t = 3_000u64;
    while let Some(cidx) = coord
        .pump_initial_chunk(&mut rig.layer, &mut rig.device.link, t, &image)
        .unwrap()
    {
        t += 1_000;
        let clen = drain_sample_into(&mut rig, &mut sample).unwrap();

        // Corrupt-CRC injection on chunk 0 for stager2 must be rejected fail-closed.
        if cidx == 0 {
            let mut bad = [0u8; TX];
            bad[..clen].copy_from_slice(&sample[..clen]);
            bad[clen - 5] ^= 0x55;
            assert_eq!(
                stager2.ingest_chunk(&bad[..clen], &mut buf2),
                OtaChunkIngestOutcome::BadFrame(OtaStagingError::BadCrc)
            );
            assert_eq!(stager2.stats().chunks_bad_crc, 1);
        }

        // Stager 1 receives all chunks.
        let ack1 = match stager1.ingest_chunk(&sample[..clen], &mut buf1) {
            OtaChunkIngestOutcome::Accepted(a) | OtaChunkIngestOutcome::VerifiedReady(a) => a,
            other => panic!("unexpected stager1 chunk outcome: {other:?}"),
        };
        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        ack1.encode(&mut abuf).unwrap();
        let _ = coord.ingest_ack(&abuf, t);

        // Stager 2 drops chunks 1 and 3.
        if cidx != 1 && cidx != 3 {
            let OtaChunkIngestOutcome::Accepted(ack2) =
                stager2.ingest_chunk(&sample[..clen], &mut buf2)
            else {
                panic!("expected ChunkProgress on stager2");
            };
            ack2.encode(&mut abuf).unwrap();
            let _ = coord.ingest_ack(&abuf, t);
        }
    }

    assert_eq!(stager1.state(), OtaStagerState::VerifiedReady);
    assert_eq!(stager2.state(), OtaStagerState::Staging);
    assert_eq!(stager2.missing_window(), (1, (1u64 << 0) | (1u64 << 2)));

    // Unverified Commit on stager2 must fail closed!
    let premature_commit = coord
        .build_phase_manifest(OtaStagingPhase::Commit, 102)
        .unwrap();
    let mut cm_buf = [0u8; OTA_MANIFEST_LEN];
    premature_commit.encode(&mut cm_buf).unwrap();
    let OtaManifestIngestOutcome::Reply(rej) = stager2.ingest_manifest(&cm_buf, 4096) else {
        panic!("expected Rejected ack");
    };
    assert_eq!(rej.status, OtaStagingStatus::Rejected);
    assert_eq!(stager2.active_version(), 0x0001_0000);

    // Re-send Stage manifest (simulating reconnect resume) -> stager2 preserves its 3 chunks!
    let mut sm_buf = [0u8; OTA_MANIFEST_LEN];
    manifest.encode(&mut sm_buf).unwrap();
    let OtaManifestIngestOutcome::Reply(resume_ack) = stager2.ingest_manifest(&sm_buf, 4096) else {
        panic!("expected resume ChunkProgress ack");
    };
    assert_eq!(resume_ack.status, OtaStagingStatus::ChunkProgress);
    assert_eq!(resume_ack.received_chunks, 3);
    assert_eq!(resume_ack.first_missing_chunk, 1);
    assert_eq!(resume_ack.missing_window_mask, (1u64 << 0) | (1u64 << 2));

    // Pump selective unicast retransmits for chunks 1 and 3.
    let mut retransmitted = Vec::new();
    let mut commit_manifest = None;
    while let Some((nid, cidx)) = coord
        .pump_selective_retransmit(&mut rig.layer, &mut rig.device.link, t, &image)
        .unwrap()
    {
        t += 1_000;
        retransmitted.push((nid, cidx));
        let clen = drain_sample_into(&mut rig, &mut sample).unwrap();
        let ack2 = match stager2.ingest_chunk(&sample[..clen], &mut buf2) {
            OtaChunkIngestOutcome::Accepted(a) | OtaChunkIngestOutcome::VerifiedReady(a) => a,
            other => panic!("unexpected stager2 retransmit outcome: {other:?}"),
        };
        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        ack2.encode(&mut abuf).unwrap();
        if let OtaAckIngestOutcome::AllVerifiedReadyToCommit(cm) = coord.ingest_ack(&abuf, t) {
            commit_manifest = Some(cm);
        }
    }
    assert_eq!(retransmitted, vec![(102, 1), (102, 3)]);
    let cm = commit_manifest.expect("all nodes VerifiedReady should yield Commit manifest");
    assert_eq!(coord.state(), OtaRolloutState::Committing);

    // Broadcast Commit and confirm both nodes transition to Committed.
    cm.encode(&mut cm_buf).unwrap();
    let mut final_outcome = None;
    for stager in [&mut stager1, &mut stager2] {
        let OtaManifestIngestOutcome::Reply(ack) = stager.ingest_manifest(&cm_buf, 4096) else {
            panic!("expected Committed ack");
        };
        assert_eq!(ack.status, OtaStagingStatus::Committed);
        assert_eq!(stager.active_version(), 0x0002_0000);
        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        ack.encode(&mut abuf).unwrap();
        final_outcome = Some(coord.ingest_ack(&abuf, t + 1_000));
    }
    assert_eq!(final_outcome, Some(OtaAckIngestOutcome::FleetCommitted));
    assert_eq!(coord.state(), OtaRolloutState::CompletedCommitted);

    // Rollout 2: Corrupt a staged flash byte on stager2 -> CrcMismatch -> fail-closed AbortRollback!
    let image2 = make_image(0x7C);
    let m2 = coord
        .begin_rollout(
            2,
            0x0003_0000,
            &image2,
            512,
            OM_FLAG_REQUIRE_ALL_NODES,
            t + 5_000,
        )
        .unwrap();
    m2.encode(&mut sm_buf).unwrap();
    for stager in [&mut stager1, &mut stager2] {
        let OtaManifestIngestOutcome::Reply(ack) = stager.ingest_manifest(&sm_buf, 4096) else {
            panic!("expected ManifestAccepted");
        };
        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        ack.encode(&mut abuf).unwrap();
        let _ = coord.ingest_ack(&abuf, t + 6_000);
    }
    let mut abort_manifest = None;
    while let Some(cidx) = coord
        .pump_initial_chunk(&mut rig.layer, &mut rig.device.link, t + 7_000, &image2)
        .unwrap()
    {
        let clen = drain_sample_into(&mut rig, &mut sample).unwrap();
        let _ = stager1.ingest_chunk(&sample[..clen], &mut buf1);
        if cidx == 4 {
            // Simulate flash bit-flip before final chunk triggers full-image CRC check.
            buf2[42] ^= 0xFF;
        }
        match stager2.ingest_chunk(&sample[..clen], &mut buf2) {
            OtaChunkIngestOutcome::Accepted(a) => {
                let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
                a.encode(&mut abuf).unwrap();
                let _ = coord.ingest_ack(&abuf, t + 8_000);
            }
            OtaChunkIngestOutcome::ImageCrcMismatch { ack, .. } => {
                let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
                ack.encode(&mut abuf).unwrap();
                if let OtaAckIngestOutcome::TriggeredRollback {
                    abort_manifest: am, ..
                } = coord.ingest_ack(&abuf, t + 9_000)
                {
                    abort_manifest = Some(am);
                }
            }
            other => panic!("unexpected stager2 outcome: {other:?}"),
        }
    }
    let am = abort_manifest.expect("CrcMismatch must trigger fail-closed AbortRollback");
    assert_eq!(am.phase, OtaStagingPhase::AbortRollback);
    am.encode(&mut cm_buf).unwrap();
    for stager in [&mut stager1, &mut stager2] {
        let OtaManifestIngestOutcome::Reply(ack) = stager.ingest_manifest(&cm_buf, 4096) else {
            panic!("expected RolledBack ack");
        };
        assert_eq!(ack.status, OtaStagingStatus::RolledBack);
        // Active version MUST stay at 0x0002_0000 (never promoted to 0x0003_0000).
        assert_eq!(stager.active_version(), 0x0002_0000);
        let mut abuf = [0u8; OTA_STAGING_ACK_LEN];
        ack.encode(&mut abuf).unwrap();
        let _ = coord.ingest_ack(&abuf, t + 10_000);
    }
    assert_eq!(coord.state(), OtaRolloutState::CompletedRolledBack);

    // Rollout 3: Staging timeout triggers fail-closed AbortRollback.
    let _m3 = coord
        .begin_rollout(
            3,
            0x0004_0000,
            &image2,
            512,
            OM_FLAG_REQUIRE_ALL_NODES,
            1_000_000,
        )
        .unwrap();
    assert!(coord.poll_deadlines(1_100_000).is_none());
    let timed_out = coord
        .poll_deadlines(1_000_000 + cfg.stage_timeout_ns)
        .unwrap();
    assert_eq!(timed_out.phase, OtaStagingPhase::AbortRollback);
    assert_eq!(coord.stats().stage_timeouts, 1);
}

#[test]
fn ota_staging_coordinator_and_stager_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let cfg = OtaCoordinatorConfig::new(200, 0, 0, 1, 0);
    let mut coord = FleetOtaStagingCoordinator::<8>::new(cfg);
    coord.register_node(201).unwrap();
    let mut stager = OtaNodeStager::<64>::new(201, 1, 2, 0);
    let mut staging_buf = [0u8; 2048];
    let image = [0xABu8; 1024];
    let mut sample = [0u8; TX];
    let mut wire_ack = [0u8; OTA_STAGING_ACK_LEN];

    let mut rollout_id = 0u32;
    orion_measure::harness::assert_steady_no_allocs("ota staging steady state", 2, 16, || {
        rollout_id += 1;
        let now = (rollout_id as u64) * 100_000;
        let manifest = coord
            .begin_rollout(
                rollout_id,
                rollout_id + 1,
                &image,
                512,
                OM_FLAG_REQUIRE_ALL_NODES,
                now,
            )
            .unwrap();
        coord
            .publish_manifest(&mut rig.layer, &mut rig.device.link, now, &manifest)
            .unwrap();
        let mlen = drain_sample_into(&mut rig, &mut sample).unwrap();
        let OtaManifestIngestOutcome::Reply(ack) =
            stager.ingest_manifest(&sample[..mlen], staging_buf.len())
        else {
            panic!("manifest ack");
        };
        stager
            .publish_ack(&mut rig.layer, &mut rig.device.link, now, &ack)
            .unwrap();
        let alen = drain_sample_into(&mut rig, &mut sample).unwrap();
        wire_ack.copy_from_slice(&sample[..alen]);
        let _ = coord.ingest_ack(&wire_ack, now);

        let mut commit_m = None;
        while coord
            .pump_initial_chunk(&mut rig.layer, &mut rig.device.link, now, &image)
            .unwrap()
            .is_some()
        {
            let clen = drain_sample_into(&mut rig, &mut sample).unwrap();
            let cack = match stager.ingest_chunk(&sample[..clen], &mut staging_buf) {
                OtaChunkIngestOutcome::Accepted(a) | OtaChunkIngestOutcome::VerifiedReady(a) => a,
                other => panic!("unexpected chunk outcome: {other:?}"),
            };
            stager
                .publish_ack(&mut rig.layer, &mut rig.device.link, now, &cack)
                .unwrap();
            let alen = drain_sample_into(&mut rig, &mut sample).unwrap();
            wire_ack.copy_from_slice(&sample[..alen]);
            if let OtaAckIngestOutcome::AllVerifiedReadyToCommit(cm) =
                coord.ingest_ack(&wire_ack, now)
            {
                commit_m = Some(cm);
            }
        }
        let cm = commit_m.unwrap();
        coord
            .publish_manifest(&mut rig.layer, &mut rig.device.link, now, &cm)
            .unwrap();
        let cmlen = drain_sample_into(&mut rig, &mut sample).unwrap();
        let OtaManifestIngestOutcome::Reply(final_ack) =
            stager.ingest_manifest(&sample[..cmlen], staging_buf.len())
        else {
            panic!("commit ack");
        };
        stager
            .publish_ack(&mut rig.layer, &mut rig.device.link, now, &final_ack)
            .unwrap();
        let alen = drain_sample_into(&mut rig, &mut sample).unwrap();
        wire_ack.copy_from_slice(&sample[..alen]);
        assert_eq!(
            coord.ingest_ack(&wire_ack, now),
            OtaAckIngestOutcome::FleetCommitted
        );
    });
    assert_eq!(coord.stats().rollouts_committed, 18);
    assert_eq!(stager.stats().commits_ok, 18);
}
