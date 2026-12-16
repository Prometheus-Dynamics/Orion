//! Unit and steady-state zero-allocation tests for [`FleetDiagRouter`] and
//! [`DiagNodeResponder`].

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    DIAG_QUERY_LEN, DIAG_REPLY_MAX_WIRE_LEN, DQ_FLAG_REQUIRE_FRESH, DQ_FLAG_URGENT,
    DiagNodeResponder, DiagQueryOutcome, DiagReplyIngestOutcome, DiagReplyStatus, DiagRouterConfig,
    DiagSnapshotError, DiagSnapshotKind, Field, FieldType, FleetDiagRouter, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 512;
type TopicRig = Rig<Topics<2>, 512, TX>;

static SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "diag.dq",
        fields: &[Field::new("dq", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: DIAG_QUERY_LEN as u32,
    },
    TopicSpec {
        name: "diag.dr",
        fields: &[Field::new("dr", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: DIAG_REPLY_MAX_WIRE_LEN as u32,
    },
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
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
fn diag_router_broadcast_dedup_crc_reject_partial_timeout_and_unicast_recovery() {
    let mut router = FleetDiagRouter::<8>::with_config(
        101,
        DiagRouterConfig {
            sweep_deadline_ms: 150,
            require_subscriber: false,
        },
    );
    assert!(router.register_node(102));
    assert!(router.register_node(103));
    assert!(router.register_node(104));

    let mut n2 = DiagNodeResponder::new(102);
    let mut n3 = DiagNodeResponder::new(103);
    let mut n4 = DiagNodeResponder::new(104);

    let snap2 = [0x22_u8; 64];
    let snap4 = [0x44_u8; 96];
    n2.set_snapshot(DiagSnapshotKind::FullNode, DiagReplyStatus::Ok, &snap2)
        .unwrap();
    n3.set_snapshot(DiagSnapshotKind::FullNode, DiagReplyStatus::Busy, &[])
        .unwrap();
    n4.set_snapshot(DiagSnapshotKind::FullNode, DiagReplyStatus::Ok, &snap4)
        .unwrap();

    let mut qbuf = [0_u8; DIAG_QUERY_LEN];
    let mut rbuf = [0_u8; DIAG_REPLY_MAX_WIRE_LEN];

    // 1) Broadcast sweep across 3 nodes: 102 Ok (plus duplicate reply!), 103 Busy, 104 Ok (plus bad CRC!)
    let q1 = router
        .start_broadcast_sweep(DiagSnapshotKind::FullNode, DQ_FLAG_URGENT, 10, 10_000)
        .unwrap();
    let (_, qn) = router
        .next_query_into(10, 10_000, &mut qbuf)
        .unwrap()
        .unwrap();
    assert_eq!(qn, DIAG_QUERY_LEN);

    assert!(matches!(
        n2.handle_query_bytes(&qbuf).unwrap(),
        DiagQueryOutcome::Replied {
            status: DiagReplyStatus::Ok,
            ..
        }
    ));
    let r2 = n2.pop_reply().unwrap();
    let n_r2 = r2.encode(&mut rbuf).unwrap();
    assert!(matches!(
        router.ingest_reply_bytes(10_500, &rbuf[..n_r2]).unwrap(),
        DiagReplyIngestOutcome::Accepted {
            node_id: 102,
            received_nodes: 1,
            ..
        }
    ));

    // Duplicate reply from 102 -> deduplicated!
    assert_eq!(
        router.ingest_reply_bytes(10_600, &rbuf[..n_r2]).unwrap(),
        DiagReplyIngestOutcome::DuplicateReply {
            node_id: 102,
            query_seq: q1.query_seq
        }
    );
    assert_eq!(router.stats().duplicate_replies, 1);

    // Corrupted CRC reply -> rejected fail-closed!
    let mut bad = rbuf;
    bad[24] ^= 0xFF;
    assert_eq!(
        router.ingest_reply_bytes(10_700, &bad[..n_r2]),
        Err(DiagSnapshotError::BadCrc)
    );
    assert_eq!(router.stats().replies_bad, 1);

    // Node 103 Busy
    n3.handle_query_bytes(&qbuf).unwrap();
    let r3 = n3.pop_reply().unwrap();
    let n_r3 = r3.encode(&mut rbuf).unwrap();
    assert!(matches!(
        router.ingest_reply_bytes(10_800, &rbuf[..n_r3]).unwrap(),
        DiagReplyIngestOutcome::Accepted {
            node_id: 103,
            status: DiagReplyStatus::Busy,
            received_nodes: 2,
            ..
        }
    ));

    // Node 104 Ok -> completes full broadcast sweep (3/3)!
    n4.handle_query_bytes(&qbuf).unwrap();
    let r4 = n4.pop_reply().unwrap();
    let n_r4 = r4.encode(&mut rbuf).unwrap();
    let done = router.ingest_reply_bytes(11_100, &rbuf[..n_r4]).unwrap();
    let sum1 = match done {
        DiagReplyIngestOutcome::SweepCompleted { summary, .. } => summary,
        other => panic!("expected SweepCompleted, got {other:?}"),
    };
    assert_eq!(sum1.received_nodes, 3);
    assert_eq!(sum1.missing_nodes, 0);
    assert_eq!(sum1.ok_count, 2);
    assert_eq!(sum1.busy_count, 1);
    assert!(!sum1.timed_out);
    assert_eq!(router.last_receipt(102).unwrap().payload_slice(), &snap2);
    assert_eq!(router.last_receipt(104).unwrap().payload_slice(), &snap4);

    // 2) Broadcast sweep with offline Node 104 -> completes via partial deadline timeout!
    let _ = router
        .start_broadcast_sweep(DiagSnapshotKind::Igmp, DQ_FLAG_REQUIRE_FRESH, 100, 100_000)
        .unwrap();
    let _ = router
        .next_query_into(100, 100_000, &mut qbuf)
        .unwrap()
        .unwrap();
    n2.handle_query_bytes(&qbuf).unwrap(); // Unsupported (default)
    let r2_igmp = n2.pop_reply().unwrap();
    let n2_len = r2_igmp.encode(&mut rbuf).unwrap();
    router.ingest_reply_bytes(100_300, &rbuf[..n2_len]).unwrap();

    n3.handle_query_bytes(&qbuf).unwrap();
    let r3_igmp = n3.pop_reply().unwrap();
    let n3_len = r3_igmp.encode(&mut rbuf).unwrap();
    router.ingest_reply_bytes(100_400, &rbuf[..n3_len]).unwrap();

    // Node 104 is offline -> at 260 ms (160 ms >= 150 ms deadline), poll_timeout completes partially!
    assert!(router.poll_timeout(200).is_none());
    let partial = router.poll_timeout(260).unwrap();
    assert!(partial.timed_out);
    assert_eq!(partial.received_nodes, 2);
    assert_eq!(partial.missing_nodes, 1);
    assert_eq!(partial.missing_ids(), &[104]);
    assert_eq!(partial.unsupported_count, 2);
    assert!(!router.is_active());

    // 3) Unicast query to recovered Node 104 -> ignores other nodes, completes immediately!
    let _ = router
        .start_unicast_query(
            104,
            DiagSnapshotKind::FullNode,
            DQ_FLAG_URGENT,
            300,
            300_000,
        )
        .unwrap();
    let _ = router
        .next_query_into(300, 300_000, &mut qbuf)
        .unwrap()
        .unwrap();
    assert_eq!(
        n2.handle_query_bytes(&qbuf).unwrap(),
        DiagQueryOutcome::OtherTarget {
            target_node_id: 104
        }
    );
    n4.handle_query_bytes(&qbuf).unwrap();
    let r4_uni = n4.pop_reply().unwrap();
    let n4_len = r4_uni.encode(&mut rbuf).unwrap();
    assert!(matches!(
        router.ingest_reply_bytes(300_500, &rbuf[..n4_len]).unwrap(),
        DiagReplyIngestOutcome::SweepCompleted {
            node_id: 104,
            status: DiagReplyStatus::Ok,
            ..
        }
    ));
}

#[test]
fn diag_router_and_responder_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut router = FleetDiagRouter::<8>::new(101);
    assert!(router.register_node(102));
    let mut node = DiagNodeResponder::new(102);
    let snap = [0xAB_u8; 96];
    node.set_snapshot(DiagSnapshotKind::Health, DiagReplyStatus::Ok, &snap)
        .unwrap();
    let mut scratch = [0_u8; TX];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("diag snapshot steady state", 2, 32, || {
        step += 1;
        let now_ms = step * 20;
        let now_us = u64::from(now_ms) * 1_000;
        let _ = router
            .start_broadcast_sweep(DiagSnapshotKind::Health, DQ_FLAG_URGENT, now_ms, now_us)
            .unwrap();
        assert!(
            router
                .poll_query(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    now_ms,
                    now_us,
                    now_us * 1_000,
                )
                .unwrap()
                .is_some()
        );
        let qn = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            node.handle_query_bytes(&scratch[..qn]).unwrap(),
            DiagQueryOutcome::Replied {
                status: DiagReplyStatus::Ok,
                ..
            }
        ));
        assert!(
            node.poll_reply(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_us * 1_000 + 200_000,
            )
            .unwrap()
        );
        let rn = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            router
                .ingest_reply_bytes(now_us + 450, &scratch[..rn])
                .unwrap(),
            DiagReplyIngestOutcome::SweepCompleted { .. }
        ));
    });

    assert_eq!(router.stats().sweeps_completed_full, 34);
    assert_eq!(router.stats().replies_bad, 0);
    assert_eq!(node.stats().replies_sent, 34);
}
