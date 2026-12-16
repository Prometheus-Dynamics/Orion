//! Tests for [`FleetAlertAggregator`] and [`AlertReporter`] (immediate `Critical`/`Fatal`
//! escalation, automatic peer isolation + `HaltOta` directive emission, NVRAM WDT crash breadcrumb
//! tracking, stale-epoch & CRC-tamper rejection, clean recovery, and zero steady-state heap
//! allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    AlertAckOutcome, AlertReporter, AlertSeverity, CrashKind, DIAG_ACTION_HALT_OTA,
    DIAG_ACTION_ISOLATE_PEER, DIAG_ACTION_NONE, DIAG_ACTION_SHED_LOAD, DIAG_ALERT_ACK_LEN,
    DIAG_ALERT_LEN, DiagAlertAckFrame, DiagAlertError, FaultSeverity, Field, FieldType,
    FleetAlertAggregator, McuFaultCode, McuFaultFrame, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "diag.al",
        fields: &[Field::new("al", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: DIAG_ALERT_LEN as u32,
    },
    TopicSpec {
        name: "diag.aa",
        fields: &[Field::new("aa", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: DIAG_ALERT_ACK_LEN as u32,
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
        let handle = 995 + idx as u32;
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
fn diag_alert_escalates_isolates_halts_ota_rejects_stale_and_tamper_and_recovers() {
    let mut rig = open_rig();
    let mut agg = FleetAlertAggregator::<4>::new(101, 2);
    assert!(agg.register_peer(102, 0));
    assert!(agg.register_peer(103, 1));
    let mut rep1 = AlertReporter::new(102, 500);
    let mut rep2 = AlertReporter::new(103, 500);
    rep1.set_epoch_authority(2, Some(101));
    rep2.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];

    // 1) Peer 102 hits Critical camera fault -> immediate escalation, isolation + HaltOta!
    let cam_fault = McuFaultFrame::new(
        102,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xDEAD_0102,
        1,
        10_000,
        1,
        "csi",
    );
    let f1 = rep1.observe_fault(&cam_fault, 1_000).unwrap();
    assert_eq!(f1.highest_severity, AlertSeverity::Critical);
    assert!(rep1.has_pending_report());
    assert!(
        rep1.poll_report_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 1_000)
            .unwrap()
    );
    let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    let (_, sum, accepted) = agg.ingest_report(&scratch[..len]).unwrap();
    assert!(accepted);
    assert_eq!(sum.fleet_worst_severity, AlertSeverity::Critical);
    assert_eq!(sum.degraded_peer_mask, 0b0001);
    assert_eq!(sum.isolated_peer_mask, 0b0001);
    assert!(sum.halt_ota);

    assert!(
        agg.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 2_000)
            .unwrap()
    );
    let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    let want_actions = DIAG_ACTION_SHED_LOAD | DIAG_ACTION_HALT_OTA | DIAG_ACTION_ISOLATE_PEER;
    assert!(matches!(
        rep1.ingest_ack(&scratch[..alen]).unwrap(),
        AlertAckOutcome::Accepted(a) if a.action_flags == want_actions
    ));

    // 2) Peer 103 latches WDT crash breadcrumb -> immediate Fatal escalation!
    let f2 = rep2.record_crash_breadcrumb(7, CrashKind::WatchdogReset, 0x04, 1_050);
    assert_eq!(f2.highest_severity, AlertSeverity::Fatal);
    assert!(
        rep2.poll_report_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 3_000)
            .unwrap()
    );
    let len2 = drain_sample_into(&mut rig, &mut scratch).unwrap();
    let (_, sum2, accepted2) = agg.ingest_report(&scratch[..len2]).unwrap();
    assert!(accepted2);
    assert_eq!(sum2.fleet_worst_severity, AlertSeverity::Fatal);
    assert_eq!(sum2.isolated_peer_mask, 0b0011);
    assert_eq!(
        agg.peer_crash_breadcrumb(103),
        Some((7, CrashKind::WatchdogReset as u8, 0x04))
    );
    let _ = agg.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 4_000);
    let _ = drain_sample_into(&mut rig, &mut scratch);

    // 3) Stale-epoch and CRC-tampered AA ACKs rejected fail-closed!
    let stale_ack = DiagAlertAckFrame {
        coordinator_peer_id: 199,
        target_peer_id: 102,
        epoch: 1,
        ack_seq: 99,
        fleet_worst_severity: AlertSeverity::None,
        degraded_peer_mask: 0,
        action_flags: DIAG_ACTION_NONE,
    };
    let mut raw = [0_u8; DIAG_ALERT_ACK_LEN];
    stale_ack.encode(&mut raw).unwrap();
    assert!(matches!(
        rep1.ingest_ack(&raw).unwrap(),
        AlertAckOutcome::StaleEpochRejected {
            claimed_epoch: 1,
            active_epoch: 2
        }
    ));
    assert_eq!(rep1.last_action_flags(), want_actions);
    raw[10] ^= 0x80;
    assert_eq!(rep1.ingest_ack(&raw), Err(DiagAlertError::BadCrc));

    // 4) Clean recovery on both peers restores fleet health to None & action_flags == 0!
    let _ = rep1.clear_all_alerts(2_000);
    let _ = rep2.clear_all_alerts(2_050);
    for r in [&mut rep1, &mut rep2] {
        assert!(
            r.poll_report_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 5_000)
                .unwrap()
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let _ = agg.ingest_report(&scratch[..n]).unwrap();
        assert!(
            agg.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 6_000)
                .unwrap()
        );
        let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let _ = r.ingest_ack(&scratch[..an]).unwrap();
    }
    assert_eq!(agg.summary().fleet_worst_severity, AlertSeverity::None);
    assert_eq!(agg.summary().degraded_peer_mask, 0);
    assert_eq!(agg.summary().isolated_peer_mask, 0);
    assert_eq!(rep2.last_action_flags(), DIAG_ACTION_NONE);
}

#[test]
fn diag_alert_aggregator_and_reporter_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut agg = FleetAlertAggregator::<4>::new(101, 2);
    assert!(agg.register_peer(102, 0));
    let mut rep = AlertReporter::new(102, 100);
    rep.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];
    let mut ms = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("diag alert steady state", 2, 32, || {
        ms += 100;
        let _ = rep.update_thermal(
            if (ms / 100).is_multiple_of(2) {
                920
            } else {
                550
            },
            ms,
        );
        if !rep.has_pending_report() {
            let _ = rep.tick(ms);
        }
        assert!(
            rep.poll_report_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                u64::from(ms) * 1_000
            )
            .unwrap()
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (_, _, ok) = agg.ingest_report(&scratch[..n]).unwrap();
        assert!(ok);
        assert!(
            agg.poll_ack_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                u64::from(ms) * 1_000 + 500
            )
            .unwrap()
        );
        let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            rep.ingest_ack(&scratch[..an]).unwrap(),
            AlertAckOutcome::Accepted(_)
        ));
    });
    assert_eq!(agg.stats().reports_bad, 0);
    assert_eq!(rep.stats().acks_bad, 0);
    assert_eq!(agg.stats().reports_ok, 34);
    assert_eq!(rep.stats().acks_ok, 34);
}
