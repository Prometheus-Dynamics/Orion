//! Tests for [`FleetVisionTracker`] and [`FleetVisionSync`] (worst-node `loop_max_us` &
//! `det_max_us` tracking, stale-node pruning, duplicate/out-of-order sequence rejection,
//! stale-epoch & CRC-tamper rejection, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FleetVisionSync, FleetVisionTracker, TopicSpec, Topics, VISION_SYNC_ACK_LEN,
    VISION_SYNC_LEN, VisionSyncAckFrame, VisionSyncAckOutcome, VisionSyncAckStatus,
    VisionSyncAnnounceFrame, VisionSyncError, VisionTelemetry,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "vsync.vs",
        fields: &[Field::new("vs", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: VISION_SYNC_LEN as u32,
    },
    TopicSpec {
        name: "vsync.va",
        fields: &[Field::new("va", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: VISION_SYNC_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (idx, dec) in declares.iter().enumerate() {
        let handle = 997 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 1024,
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
                out[..bytes.len()].copy_from_slice(bytes);
                got = Some(bytes.len());
            }
        }
    }
    got
}

#[test]
fn vision_sync_tracks_worst_nodes_rejects_dup_ooo_stale_tamper_and_prunes_stale() {
    let mut rig = open_rig();
    let mut tracker = FleetVisionTracker::<4>::new(101, 2, 500);
    let mut n1 = FleetVisionSync::new(102);
    let mut n2 = FleetVisionSync::new(103);
    n1.set_epoch_authority(2, Some(101));
    n2.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];

    // 1) Two nodes announce distinct det_max & loop_max -> tracker tracks worst-node accurately.
    let f1 = n1
        .announce(VisionTelemetry {
            uptime_ms: 10_000,
            fps_x10: 600,
            det_avg_us: 2_500,
            det_p99_us: 3_400,
            det_max_us: 4_200,
            loop_avg_us: 4_000,
            loop_p99_us: 5_100,
            loop_max_us: 6_300,
            detected_tag_mask: 0b0011,
            reproj_err_x100_px: 35,
            board_pose_valid: true,
        })
        .unwrap();
    let f2 = n2
        .announce(VisionTelemetry {
            uptime_ms: 10_100,
            fps_x10: 580,
            det_avg_us: 3_100,
            det_p99_us: 5_200,
            det_max_us: 7_800,
            loop_avg_us: 5_000,
            loop_p99_us: 8_200,
            loop_max_us: 11_500,
            detected_tag_mask: 0b1100,
            reproj_err_x100_px: 52,
            board_pose_valid: false,
        })
        .unwrap();

    for (cli, t_ms) in [(&mut n1, 1_000_u32), (&mut n2, 1_050_u32)] {
        assert!(
            cli.poll_announce_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 1_000)
                .unwrap()
        );
        let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (_, st, _) = tracker.ingest_announce(&scratch[..len], t_ms).unwrap();
        assert_eq!(st, VisionSyncAckStatus::Accepted);
    }

    let sum = tracker.summary();
    assert_eq!(sum.active_nodes, 2);
    assert_eq!(sum.pose_valid_nodes, 1);
    assert_eq!(sum.worst_loop_max_us, 11_500);
    assert_eq!(sum.worst_loop_node_id, 103);
    assert_eq!(sum.worst_det_max_us, 7_800);
    assert_eq!(sum.worst_det_node_id, 103);
    assert_eq!(sum.union_tag_mask, 0b1111);

    // Deliver ACKs back to peers.
    while tracker
        .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 2_000)
        .unwrap()
    {
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let _ = n1.ingest_ack(&scratch[..alen]).unwrap();
        let _ = n2.ingest_ack(&scratch[..alen]).unwrap();
    }
    assert_eq!(n2.fleet_worst_loop_max_us(), 11_500);
    assert_eq!(n2.fleet_worst_det_max_us(), 7_800);
    assert_eq!(n2.fleet_node_counts(), (2, 1));

    // 2) Duplicate sequence (seq == 1) and out-of-order sequence rejected cleanly!
    let mut raw = [0_u8; VISION_SYNC_LEN];
    f2.encode(&mut raw).unwrap();
    let (_, dup_st, _) = tracker.ingest_announce(&raw, 1_100).unwrap();
    assert_eq!(dup_st, VisionSyncAckStatus::DuplicateOrOutOfOrder);
    assert_eq!(tracker.stats().rejected_ooo_dup, 1);

    // Advance n2 to seq=2, then replay seq=1 (out-of-order).
    let f2_next = VisionSyncAnnounceFrame {
        seq: 5,
        loop_max_us: 9_000,
        ..f2
    };
    f2_next.encode(&mut raw).unwrap();
    let (_, ok_st, _) = tracker.ingest_announce(&raw, 1_120).unwrap();
    assert_eq!(ok_st, VisionSyncAckStatus::Accepted);
    let f2_ooo = VisionSyncAnnounceFrame {
        seq: 3,
        loop_avg_us: 800,
        loop_p99_us: 900,
        loop_max_us: 1_000,
        ..f2
    };
    f2_ooo.encode(&mut raw).unwrap();
    let (_, ooo_st, _) = tracker.ingest_announce(&raw, 1_130).unwrap();
    assert_eq!(ooo_st, VisionSyncAckStatus::DuplicateOrOutOfOrder);
    assert_eq!(tracker.summary().worst_loop_max_us, 9_000);

    // 3) Stale-epoch announce & CRC-tampered announce rejected fail-closed!
    let stale_vs = VisionSyncAnnounceFrame {
        epoch: 1,
        seq: 99,
        ..f1
    };
    stale_vs.encode(&mut raw).unwrap();
    let (_, stale_st, _) = tracker.ingest_announce(&raw, 1_140).unwrap();
    assert_eq!(stale_st, VisionSyncAckStatus::StaleEpochRejected);
    assert_eq!(tracker.stats().rejected_stale_epoch, 1);
    raw[25] ^= 0x10;
    assert_eq!(
        tracker.ingest_announce(&raw, 1_145),
        Err(VisionSyncError::BadCrc)
    );
    assert_eq!(tracker.stats().bad_frames, 1);

    // Stale-epoch VA ACK rejected by peer client fail-closed!
    let stale_va = VisionSyncAckFrame {
        coordinator_peer_id: 199,
        target_node_id: 102,
        epoch: 1,
        ack_seq: 1,
        status: VisionSyncAckStatus::Accepted,
        worst_loop_max_us: 1,
        worst_det_max_us: 1,
        active_nodes: 1,
        pose_valid_nodes: 1,
    };
    let mut araw = [0_u8; VISION_SYNC_ACK_LEN];
    stale_va.encode(&mut araw).unwrap();
    assert!(matches!(
        n1.ingest_ack(&araw).unwrap(),
        VisionSyncAckOutcome::StaleEpochRejected {
            claimed_epoch: 1,
            active_epoch: 2
        }
    ));

    // 4) Stale-node pruning: refresh n1 at 1_550 ms while n2 stays silent since 1_120 ms ->
    // at 1_650 ms (> 500 ms TTL), n2 is pruned and worst_loop_max_us drops to n1's 6_300 us!
    let f1_ref = VisionSyncAnnounceFrame { seq: 2, ..f1 };
    f1_ref.encode(&mut raw).unwrap();
    let (_, st_ref, _) = tracker.ingest_announce(&raw, 1_550).unwrap();
    assert_eq!(st_ref, VisionSyncAckStatus::Accepted);
    assert_eq!(tracker.prune_stale(1_650), 1);
    assert!(tracker.node(103).is_none());
    let after = tracker.summary();
    assert_eq!(after.active_nodes, 1);
    assert_eq!(after.pose_valid_nodes, 1);
    assert_eq!(after.worst_loop_max_us, 6_300);
    assert_eq!(after.worst_loop_node_id, 102);
    assert_eq!(after.worst_det_max_us, 4_200);
    assert_eq!(after.union_tag_mask, 0b0011);
}

#[test]
fn vision_sync_tracker_and_client_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut tracker = FleetVisionTracker::<4>::new(101, 2, 1_000);
    let mut cli = FleetVisionSync::new(102);
    cli.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("vision sync steady state", 2, 32, || {
        step += 1;
        let _ = cli
            .announce(VisionTelemetry {
                uptime_ms: u64::from(step) * 33,
                fps_x10: 600,
                det_avg_us: 2_000,
                det_p99_us: 3_200,
                det_max_us: 4_000 + step * 10,
                loop_avg_us: 3_500,
                loop_p99_us: 5_000,
                loop_max_us: 6_000 + step * 10,
                detected_tag_mask: 0x00FF,
                reproj_err_x100_px: 28,
                board_pose_valid: true,
            })
            .unwrap();
        assert!(
            cli.poll_announce_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                u64::from(step) * 1_000
            )
            .unwrap()
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (_, st, _) = tracker.ingest_announce(&scratch[..n], step * 33).unwrap();
        assert_eq!(st, VisionSyncAckStatus::Accepted);
        assert!(
            tracker
                .poll_ack_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    u64::from(step) * 1_000 + 500
                )
                .unwrap()
        );
        let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            cli.ingest_ack(&scratch[..an]).unwrap(),
            VisionSyncAckOutcome::Accepted(_)
        ));
    });
    assert_eq!(tracker.stats().bad_frames, 0);
    assert_eq!(cli.stats().acks_bad, 0);
    assert_eq!(tracker.stats().announces_ok, 34);
    assert_eq!(cli.stats().acks_ok, 34);
}
