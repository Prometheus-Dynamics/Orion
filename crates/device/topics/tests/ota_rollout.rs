//! Tests for [`FleetOtaRolloutCoordinator`] and [`OtaRolloutSubscriber`] (staged canary-then-fleet
//! commit, automatic fleet-wide `AbortRollback` on canary camera fault, stale-epoch/tamper
//! rejection, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    FaultSeverity, Field, FieldType, FleetOtaRolloutCoordinator, McuFaultCode, McuFaultFrame,
    OTA_ROLLOUT_ACK_LEN, OTA_ROLLOUT_LEN, OtaRolloutDirectiveFrame, OtaRolloutError,
    OtaRolloutPhase, OtaRolloutSubscriber, OtaSlotState, ROLLOUT_FAULT_CAMERA,
    ROLLOUT_FAULT_STALE_EPOCH, ROLLOUT_FAULT_WRONG_COORDINATOR, RolloutPhaseEvent, RolloutPlan,
    RolloutRxOutcome, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "ota.roll.or",
        fields: &[Field::new("or", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: OTA_ROLLOUT_LEN as u32,
    },
    TopicSpec {
        name: "ota.roll.oa",
        fields: &[Field::new("oa", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: OTA_ROLLOUT_ACK_LEN as u32,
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
        let handle = 990 + idx as u32;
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
fn ota_rollout_canary_to_fleet_commit_and_canary_camera_fault_auto_rollback() {
    let mut rig = open_rig();
    let mut coord = FleetOtaRolloutCoordinator::<4>::new(101, 2);
    assert!(coord.register_peer(102, 0)); // canary
    assert!(coord.register_peer(103, 1)); // fleet
    let mut canary = OtaRolloutSubscriber::new(102, 0, 0xAAAA_0001);
    let mut fleet_p = OtaRolloutSubscriber::new(103, 1, 0xAAAA_0001);
    canary.set_epoch_authority(2, Some(101));
    fleet_p.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];

    // 1) Clean staged rollout: Canary -> Fleet -> Commit!
    let plan1 = RolloutPlan {
        rollout_id: 1,
        target_release_hash_lo64: 0xBBBB_0002,
        canary_mask: 0b0001,
        fleet_mask: 0b0011,
        required_healthy_ticks: 3,
        deadline_ms: 5_000,
    };
    let _ = coord.start_rollout(plan1, 100).unwrap();
    assert!(
        coord
            .poll_directive_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 1_000)
            .unwrap()
    );
    let len = drain_sample_into(&mut rig, &mut scratch).unwrap();

    // Non-canary stays Idle during Canary phase!
    assert!(matches!(
        fleet_p.ingest(&scratch[..len]).unwrap(),
        RolloutRxOutcome::NotTargeted {
            phase: OtaRolloutPhase::Canary,
            ..
        }
    ));
    assert_eq!(fleet_p.slot_state(), OtaSlotState::Idle);
    assert!(matches!(
        canary.ingest(&scratch[..len]).unwrap(),
        RolloutRxOutcome::TrialStarted {
            rollout_id: 1,
            boot_attempt: 1,
            ..
        }
    ));

    // Canary accumulates 3 healthy ticks -> Confirmed -> coordinator advances Canary -> Fleet!
    assert!(canary.record_healthy_tick().is_none());
    assert!(canary.record_healthy_tick().is_none());
    assert!(canary.record_healthy_tick().is_some());
    let mut advanced_fleet = false;
    while canary
        .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 2_000)
        .unwrap()
    {
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        if let (_, Some(RolloutPhaseEvent::AdvancedToFleet { rollout_id: 1, .. })) =
            coord.ingest_ack(&scratch[..alen], 200).unwrap()
        {
            advanced_fleet = true;
        }
    }
    assert!(advanced_fleet);
    assert_eq!(coord.phase(), Some(OtaRolloutPhase::Fleet));

    // Fleet directive sent: canary re-emits Confirmed without rebooting; fleet_p starts trial!
    assert!(
        coord
            .poll_directive_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 3_000)
            .unwrap()
    );
    let flen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        canary.ingest(&scratch[..flen]).unwrap(),
        RolloutRxOutcome::AlreadyConfirmed { .. }
    ));
    assert!(matches!(
        fleet_p.ingest(&scratch[..flen]).unwrap(),
        RolloutRxOutcome::TrialStarted {
            rollout_id: 1,
            boot_attempt: 1,
            ..
        }
    ));
    for _ in 0..3 {
        let _ = fleet_p.record_healthy_tick();
    }
    let mut committed = false;
    for sub in [&mut canary, &mut fleet_p] {
        while sub
            .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 4_000)
            .unwrap()
        {
            let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
            if let (_, Some(RolloutPhaseEvent::Committed { rollout_id: 1, .. })) =
                coord.ingest_ack(&scratch[..alen], 300).unwrap()
            {
                committed = true;
            }
        }
    }
    assert!(committed);
    assert!(
        coord
            .poll_directive_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 5_000)
            .unwrap()
    );
    let clen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        canary.ingest(&scratch[..clen]).unwrap(),
        RolloutRxOutcome::Committed {
            release_hash_lo64: 0xBBBB_0002,
            ..
        }
    ));
    assert!(matches!(
        fleet_p.ingest(&scratch[..clen]).unwrap(),
        RolloutRxOutcome::Committed {
            release_hash_lo64: 0xBBBB_0002,
            ..
        }
    ));
    assert_eq!(canary.committed_release_hash(), 0xBBBB_0002);
    assert_eq!(fleet_p.committed_release_hash(), 0xBBBB_0002);

    // 2) Stale-epoch, wrong-coordinator, and CRC-tamper rejection fail-closed!
    let stale_dir = OtaRolloutDirectiveFrame {
        coordinator_peer_id: 101,
        epoch: 1,
        rollout_id: 99,
        target_release_hash_lo64: 0xCCCC_0099,
        phase: OtaRolloutPhase::Canary,
        target_peer_mask: 0b0011,
        required_healthy_ticks: 2,
        deadline_ms: 5_000,
    };
    let mut raw = [0_u8; OTA_ROLLOUT_LEN];
    stale_dir.encode(&mut raw).unwrap();
    assert_eq!(
        canary.ingest(&raw).unwrap(),
        RolloutRxOutcome::StaleEpochRejected {
            rollout_id: 99,
            active_epoch: 2,
            reason_mask: ROLLOUT_FAULT_STALE_EPOCH,
        }
    );
    let wrong_c = OtaRolloutDirectiveFrame {
        coordinator_peer_id: 199,
        epoch: 2,
        ..stale_dir
    };
    wrong_c.encode(&mut raw).unwrap();
    assert_eq!(
        canary.ingest(&raw).unwrap(),
        RolloutRxOutcome::StaleEpochRejected {
            rollout_id: 99,
            active_epoch: 2,
            reason_mask: ROLLOUT_FAULT_WRONG_COORDINATOR,
        }
    );
    raw[10] ^= 0x40;
    assert_eq!(canary.ingest(&raw), Err(OtaRolloutError::BadCrc));

    // 3) Canary camera fault during rollout #2 triggers immediate AbortRollback!
    let plan2 = RolloutPlan {
        rollout_id: 2,
        target_release_hash_lo64: 0xDEAD_0003,
        canary_mask: 0b0001,
        fleet_mask: 0b0011,
        required_healthy_ticks: 4,
        deadline_ms: 5_000,
    };
    let _ = coord.start_rollout(plan2, 1_000).unwrap();
    assert!(
        coord
            .poll_directive_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 6_000)
            .unwrap()
    );
    let r2_len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        canary.ingest(&scratch[..r2_len]).unwrap(),
        RolloutRxOutcome::TrialStarted { rollout_id: 2, .. }
    ));
    assert!(matches!(
        fleet_p.ingest(&scratch[..r2_len]).unwrap(),
        RolloutRxOutcome::NotTargeted { .. }
    ));

    // Inject Critical CsiTimeout on canary -> RollbackRequired -> coordinator broadcasts AbortRollback!
    let cam_fault = McuFaultFrame::new(
        102,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xBAD0,
        1,
        7_000,
        1,
        "csi",
    );
    assert!(canary.observe_fault(&cam_fault).is_some());
    let mut aborted = false;
    while canary
        .poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 8_000)
        .unwrap()
    {
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        if let (
            _,
            Some(RolloutPhaseEvent::AbortedRollback {
                rollout_id: 2,
                trigger_peer_id: 102,
                fault_mask,
            }),
        ) = coord.ingest_ack(&scratch[..alen], 1_100).unwrap()
        {
            assert_eq!(fault_mask, ROLLOUT_FAULT_CAMERA);
            aborted = true;
        }
    }
    assert!(aborted);
    assert_eq!(coord.phase(), Some(OtaRolloutPhase::AbortRollback));
    assert!(
        coord
            .poll_directive_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 9_000)
            .unwrap()
    );
    let ab_len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        canary.ingest(&scratch[..ab_len]).unwrap(),
        RolloutRxOutcome::RolledBack { rollout_id: 2 }
    ));
    assert!(matches!(
        fleet_p.ingest(&scratch[..ab_len]).unwrap(),
        RolloutRxOutcome::RolledBack { rollout_id: 2 }
    ));
    // Non-canary never even started a trial for rollout #2!
    assert_eq!(fleet_p.stats().trials_started, 1);
    assert_eq!(canary.committed_release_hash(), 0xBBBB_0002);
    assert_eq!(fleet_p.committed_release_hash(), 0xBBBB_0002);
}

#[test]
fn ota_rollout_coordinator_and_subscriber_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut coord = FleetOtaRolloutCoordinator::<4>::new(101, 2);
    assert!(coord.register_peer(102, 0));
    let mut sub = OtaRolloutSubscriber::new(102, 0, 0x1111);
    sub.set_epoch_authority(2, Some(101));
    let mut scratch = [0_u8; TX];
    let mut rid = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("ota rollout steady state", 2, 24, || {
        rid += 1;
        let plan = RolloutPlan {
            rollout_id: rid,
            target_release_hash_lo64: 0x2000 + u64::from(rid),
            canary_mask: 0b0001,
            fleet_mask: 0b0001,
            required_healthy_ticks: 2,
            deadline_ms: 5_000,
        };
        let _ = coord.start_rollout(plan, rid * 100).unwrap();
        // Canary -> Fleet -> Commit loop (3 directives + ACKs) with zero allocations.
        for step in 0..3_u32 {
            assert!(
                coord
                    .poll_directive_wanted(
                        &mut rig.layer,
                        &mut rig.device.link,
                        (0, 0),
                        u64::from(rid) * 10_000 + u64::from(step),
                    )
                    .unwrap()
            );
            let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
            let _ = sub.ingest(&scratch[..n]).unwrap();
            if step == 0 {
                let _ = sub.record_healthy_tick();
                let _ = sub.record_healthy_tick();
            }
            while sub
                .poll_ack_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    u64::from(rid) * 10_000 + 500 + u64::from(step),
                )
                .unwrap()
            {
                let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
                let _ = coord.ingest_ack(&scratch[..an], rid * 100 + 10).unwrap();
            }
        }
    });
    assert_eq!(coord.stats().acks_bad, 0);
    assert_eq!(coord.stats().rollouts_committed, 26);
    assert_eq!(sub.stats().commits_applied, 26);
}
