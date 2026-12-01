//! Unit and steady-state zero-allocation tests for [`FleetVisionHealthAggregator`] and
//! [`VisionHealthReporter`].

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FleetVisionHealthAggregator, TopicSpec, Topics, VH_CAUSE_BUS_MISMATCH,
    VH_CAUSE_CRC_ERR, VH_CAUSE_LOOP_BREACH, VH_CAUSE_THERMAL_WARN, VH_FLAG_THERMAL_WARN,
    VISION_HEALTH_LEN, VISION_HEALTH_ROLLUP_LEN, VR_FLAG_ANY_BUS_MISMATCH, VR_FLAG_ANY_CRC_ERR,
    VR_FLAG_ANY_LOOP_BREACH, VR_FLAG_ANY_STALE, VR_FLAG_ANY_THERMAL_WARN, VisionHealthClass,
    VisionHealthError, VisionHealthFrame, VisionHealthIngestOutcome, VisionHealthPolicy,
    VisionHealthReporter, VisionHealthSample, XipBusMode,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "vhealth.vh",
        fields: &[Field::new("vh", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_LEN as u32,
    },
    TopicSpec {
        name: "vhealth.vr",
        fields: &[Field::new("vr", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: VISION_HEALTH_ROLLUP_LEN as u32,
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

fn nominal_frame(node_id: u32, seq: u32) -> VisionHealthFrame {
    VisionHealthFrame {
        node_id,
        frame_seq: seq,
        fps_x10: 600,
        det_avg_us: 2_100,
        det_p99_us: 3_100,
        det_max_us: 3_600,
        loop_avg_us: 4_800,
        loop_p99_us: 6_800,
        loop_max_us: 8_200,
        cpu_permille: 410,
        temp_dc: 490,
        xip_bus_mode: XipBusMode::Quad,
        xip_mhz: 80,
        crc_err_count: 0,
        flags: 0,
    }
}

#[test]
fn vision_health_aggregator_classifies_faults_tracks_worst_node_rejects_bad_crc_and_prunes_stale() {
    let mut agg = FleetVisionHealthAggregator::<8>::with_policy(
        101,
        VisionHealthPolicy {
            expected_xip_bus_mode: XipBusMode::Quad,
            required_xip_mhz: 80,
            thermal_warn_dc: 750,
            thermal_fault_dc: 850,
            loop_warn_us: 16_666,
            loop_fault_us: 25_000,
            stale_timeout_ms: 250,
            prune_after_stale_ms: 200,
            rollup_period_ms: 0,
            require_subscriber: false,
        },
    );
    let mut raw = [0_u8; VISION_HEALTH_LEN];

    // 1) Node 102: Nominal QIO @ 80 MHz
    nominal_frame(102, 1).encode(&mut raw).unwrap();
    let o1 = agg.ingest_bytes(100, &raw).unwrap();
    assert!(matches!(
        o1,
        VisionHealthIngestOutcome::Accepted {
            node_id: 102,
            class: VisionHealthClass::Nominal,
            cause_bits: 0,
            recovered: false,
            ..
        }
    ));

    // Duplicate sequence rejected without mutating state
    assert!(matches!(
        agg.ingest_bytes(110, &raw).unwrap(),
        VisionHealthIngestOutcome::DuplicateOrOutOfOrder {
            node_id: 102,
            seq: 1,
            last_seq: 1
        }
    ));

    // 2) Node 103: DIO @ 40 MHz bus-mode mismatch + loop-max ceiling breach (28_500 us) -> Faulted!
    let f103 = VisionHealthFrame {
        xip_bus_mode: XipBusMode::Dual,
        xip_mhz: 40,
        loop_max_us: 28_500,
        det_max_us: 6_400,
        ..nominal_frame(103, 1)
    };
    f103.encode(&mut raw).unwrap();
    let o2 = agg.ingest_bytes(100, &raw).unwrap();
    assert!(matches!(
        o2,
        VisionHealthIngestOutcome::Accepted {
            node_id: 103,
            class: VisionHealthClass::Faulted,
            cause_bits,
            ..
        } if (cause_bits & (VH_CAUSE_BUS_MISMATCH | VH_CAUSE_LOOP_BREACH))
            == (VH_CAUSE_BUS_MISMATCH | VH_CAUSE_LOOP_BREACH)
    ));

    // 3) Node 104: Thermal warning (78.0 C) + 2 CRC errors -> Degraded!
    let f104 = VisionHealthFrame {
        temp_dc: 780,
        crc_err_count: 2,
        flags: VH_FLAG_THERMAL_WARN,
        ..nominal_frame(104, 1)
    };
    f104.encode(&mut raw).unwrap();
    let o3 = agg.ingest_bytes(100, &raw).unwrap();
    assert!(matches!(
        o3,
        VisionHealthIngestOutcome::Accepted {
            node_id: 104,
            class: VisionHealthClass::Degraded,
            cause_bits,
            ..
        } if (cause_bits & (VH_CAUSE_THERMAL_WARN | VH_CAUSE_CRC_ERR))
            == (VH_CAUSE_THERMAL_WARN | VH_CAUSE_CRC_ERR)
    ));

    // 4) Corrupted CRC frame rejected fail-closed & counted in fleet_crc_err_total!
    raw[20] ^= 0xFF;
    assert_eq!(agg.ingest_bytes(110, &raw), Err(VisionHealthError::BadCrc));
    assert_eq!(agg.stats().bad_frames, 1);

    let r1 = agg.rollup();
    assert_eq!(r1.total_nodes, 3);
    assert_eq!(r1.nominal_nodes, 1);
    assert_eq!(r1.degraded_nodes, 1);
    assert_eq!(r1.faulted_nodes, 1);
    assert_eq!(r1.stale_nodes, 0);
    assert_eq!(r1.worst_node_id, 103);
    assert_eq!(r1.worst_loop_max_us, 28_500);
    assert_eq!(r1.worst_det_max_us, 6_400);
    assert_eq!(r1.fleet_crc_err_total, 3); // 2 reported by 104 + 1 bad wire frame
    assert_eq!(
        r1.flags
            & (VR_FLAG_ANY_BUS_MISMATCH
                | VR_FLAG_ANY_LOOP_BREACH
                | VR_FLAG_ANY_THERMAL_WARN
                | VR_FLAG_ANY_CRC_ERR),
        VR_FLAG_ANY_BUS_MISMATCH
            | VR_FLAG_ANY_LOOP_BREACH
            | VR_FLAG_ANY_THERMAL_WARN
            | VR_FLAG_ANY_CRC_ERR
    );

    // 5) Keep 102 & 104 fresh while 103 goes silent -> 103 transitions Stale, then gets pruned!
    nominal_frame(102, 2).encode(&mut raw).unwrap();
    agg.ingest_bytes(300, &raw).unwrap();
    VisionHealthFrame {
        temp_dc: 510,
        crc_err_count: 0,
        flags: 0,
        ..nominal_frame(104, 2)
    }
    .encode(&mut raw)
    .unwrap();
    agg.ingest_bytes(300, &raw).unwrap();

    // At 360 ms: 103 silent 260 ms >= 250 ms -> Stale (excluded from worst_loop_max_us!).
    assert_eq!(agg.poll_stale(360), (1, 0));
    let r2 = agg.rollup();
    assert_eq!(r2.total_nodes, 3);
    assert_eq!(r2.nominal_nodes, 2);
    assert_eq!(r2.stale_nodes, 1);
    assert_ne!(r2.flags & VR_FLAG_ANY_STALE, 0);
    assert_eq!(r2.worst_node_id, 102);
    assert_eq!(r2.worst_loop_max_us, 8_200);

    // Refresh 102 & 104 at 500 ms, then poll_stale(570): 103 stale for 210 ms >= 200 ms -> pruned!
    nominal_frame(102, 3).encode(&mut raw).unwrap();
    agg.ingest_bytes(500, &raw).unwrap();
    nominal_frame(104, 3).encode(&mut raw).unwrap();
    agg.ingest_bytes(500, &raw).unwrap();
    assert_eq!(agg.poll_stale(570), (0, 1));
    assert!(agg.node(103).is_none());
    assert_eq!(agg.rollup().total_nodes, 2);
    assert_eq!(agg.stats().nodes_pruned, 1);

    // 6) Node 103 reconnects/reboots with frame_seq=1 and QIO @ 80 MHz -> recovered = true, Nominal!
    nominal_frame(103, 1).encode(&mut raw).unwrap();
    let o_rec = agg.ingest_bytes(580, &raw).unwrap();
    assert!(matches!(
        o_rec,
        VisionHealthIngestOutcome::Accepted {
            node_id: 103,
            class: VisionHealthClass::Nominal,
            recovered: true,
            ..
        }
    ));
    assert_eq!(agg.rollup().nominal_nodes, 3);
    assert_eq!(agg.stats().recoveries, 1);
}

#[test]
fn vision_health_aggregator_and_reporter_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut agg = FleetVisionHealthAggregator::<8>::new(101);
    let mut rep = VisionHealthReporter::new(102);
    let mut scratch = [0_u8; TX];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("vision health steady state", 2, 32, || {
        step += 1;
        let now_ms = step * 16;
        let _ = rep
            .stage(VisionHealthSample {
                fps_x10: 600,
                det_avg_us: 2_000,
                det_p99_us: 3_100,
                det_max_us: 3_800,
                loop_avg_us: 4_500,
                loop_p99_us: 6_500,
                loop_max_us: 8_000 + (step & 15) * 10,
                cpu_permille: 430,
                temp_dc: 500,
                xip_bus_mode: XipBusMode::Quad,
                xip_mhz: 80,
                crc_err_count: 0,
                flags: 0,
            })
            .unwrap();
        assert!(
            rep.poll_publish(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                u64::from(now_ms) * 1_000_000,
            )
            .unwrap()
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            agg.ingest_bytes(now_ms, &scratch[..n]).unwrap(),
            VisionHealthIngestOutcome::Accepted {
                class: VisionHealthClass::Nominal,
                ..
            }
        ));
        assert!(
            agg.poll_rollup(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_ms,
                u64::from(now_ms) * 1_000_000 + 250_000,
            )
            .unwrap()
        );
        let rn = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let vr = rep.ingest_rollup_bytes(&scratch[..rn]).unwrap();
        assert_eq!(vr.nominal_nodes, 1);
    });

    assert_eq!(agg.stats().frames_ok, 34);
    assert_eq!(agg.stats().bad_frames, 0);
    assert_eq!(rep.stats().frames_sent, 34);
    assert_eq!(rep.stats().rollups_ok, 34);
}
