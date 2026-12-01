//! Tests for [`FleetTriggerScheduler`] and [`TriggerSyncSubscriber`] (synchronized future
//! trigger capture, exposure/gain lock, inter-camera skew tracking, `StaleTermRejected`,
//! `LateDropped`, `FaultedSkipped`, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::trigger_sync::{
    FLAG_LOCK_EXPOSURE, FLAG_STROBE, TRIGGER_ACK_LEN, TRIGGER_GAIN_Q8_ONE, TRIGGER_SYNC_LEN,
    TriggerAckStatus, TriggerSyncFrame,
};
use orion_device_topics::{
    FaultSeverity, Field, FieldType, FleetTriggerScheduler, McuFaultCode, McuFaultFrame, TopicSpec,
    Topics, TriggerRxOutcome, TriggerScheduleConfig, TriggerSyncSubscriber,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "trig.sync.ts",
        fields: &[Field::new("ts", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: TRIGGER_SYNC_LEN as u32,
    },
    TopicSpec {
        name: "trig.sync.ta",
        fields: &[Field::new("ta", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: TRIGGER_ACK_LEN as u32,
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
        let handle = 960 + idx as u32;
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
fn trigger_sync_arms_captures_in_sync_and_rejects_stale_late_and_faulted() {
    let mut rig = open_rig();
    let mut sched = FleetTriggerScheduler::<4>::new(101, 2, TriggerScheduleConfig::new());
    let mut sub1 = TriggerSyncSubscriber::new(102, 1_000);
    let mut sub2 = TriggerSyncSubscriber::new(103, 1_000);
    sub1.set_term_authority(2, Some(101));
    sub2.set_term_authority(2, Some(101));
    let mut scratch = [0_u8; TX];

    // 1) Synchronized future capture (scheduled 12 ms ahead, fired at +40 us & +110 us -> 70 us
    // inter-camera skew!).
    let trig = sched.schedule_next(100_000);
    assert_eq!(trig.target_capture_ts_us, 112_000);
    assert!(
        sched
            .poll_trigger_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 100_000_000)
            .unwrap()
    );
    let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        sub1.ingest(&scratch[..len], 101_000).unwrap(),
        TriggerRxOutcome::Armed { .. }
    ));
    assert!(matches!(
        sub2.ingest(&scratch[..len], 101_500).unwrap(),
        TriggerRxOutcome::Armed { .. }
    ));
    assert!(sub1.poll_capture(111_999).is_none());
    let ev1 = sub1.poll_capture(112_040).expect("sub1 capture");
    let ev2 = sub2.poll_capture(112_110).expect("sub2 capture");
    assert_eq!(ev1.skew_us, 40);
    assert_eq!(ev2.skew_us, 110);
    assert_eq!(
        sub1.applied_exposure_lock(),
        (
            1_200,
            TRIGGER_GAIN_Q8_ONE,
            FLAG_LOCK_EXPOSURE | FLAG_STROBE | orion_wire::trigger_sync::FLAG_LOCK_GAIN
        )
    );

    for sub in [&mut sub1, &mut sub2] {
        assert!(
            sub.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 112_200_000)
                .unwrap()
        );
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (ack, _) = sched.ingest_ack(&scratch[..alen]).unwrap();
        assert_eq!(ack.status, TriggerAckStatus::Captured);
    }
    let sum = sched.cycle_summary(trig.trigger_seq).unwrap();
    assert_eq!(sum.captured_peers, 2);
    assert_eq!(sum.inter_cam_skew_us, 70);
    assert_eq!(sched.stats().worst_inter_cam_skew_us, 70);

    // 2) Stale-term trigger (term=1 < active term=2) -> StaleTermRejected!
    let stale = TriggerSyncFrame {
        coordinator_peer_id: 199,
        term: 1,
        trigger_seq: 99,
        target_capture_ts_us: 200_000,
        exposure_us: 1_200,
        gain_q8: TRIGGER_GAIN_Q8_ONE,
        flags: FLAG_LOCK_EXPOSURE | FLAG_STROBE,
    };
    sched.schedule_raw(stale);
    assert!(
        sched
            .poll_trigger_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 150_000_000)
            .unwrap()
    );
    let slen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        sub1.ingest(&scratch[..slen], 150_000).unwrap(),
        TriggerRxOutcome::StaleTermRejected { active_term: 2, .. }
    ));
    assert!(
        sub1.poll_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 150_100_000)
            .unwrap()
    );
    let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert_eq!(
        sched.ingest_ack(&scratch[..alen]).unwrap().0.status,
        TriggerAckStatus::StaleTermRejected
    );

    // 3) Late/expired target timestamp (now=205_000 > target=200_000 + 1_000) -> LateDropped!
    let late = TriggerSyncFrame {
        coordinator_peer_id: 101,
        term: 2,
        trigger_seq: 100,
        target_capture_ts_us: 200_000,
        exposure_us: 1_200,
        gain_q8: TRIGGER_GAIN_Q8_ONE,
        flags: FLAG_LOCK_EXPOSURE,
    };
    sched.schedule_raw(late);
    assert!(
        sched
            .poll_trigger_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 205_000_000)
            .unwrap()
    );
    let llen = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert!(matches!(
        sub1.ingest(&scratch[..llen], 205_000).unwrap(),
        TriggerRxOutcome::LateDropped {
            late_by_us: 5_000,
            ..
        }
    ));

    // 4) Locally faulted peer via McuFaultFrame -> FaultedSkipped!
    let fault = McuFaultFrame::new(
        103,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xDEAD_0103,
        1,
        210_000,
        1,
        "csi",
    );
    sub2.observe_fault(&fault);
    let t3 = sched.schedule_next(220_000);
    assert!(
        sched
            .poll_trigger_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 220_000_000)
            .unwrap()
    );
    let t3_len = drain_sample_into(&mut rig, &mut scratch).unwrap();
    assert_eq!(
        sub2.ingest(&scratch[..t3_len], 221_000).unwrap(),
        TriggerRxOutcome::FaultedSkipped {
            trigger_seq: t3.trigger_seq
        }
    );
    assert_eq!(sub2.stats().faulted_skipped, 1);
}

#[test]
fn trigger_sync_scheduler_and_subscriber_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut sched = FleetTriggerScheduler::<4>::new(101, 2, TriggerScheduleConfig::new());
    let mut sub = TriggerSyncSubscriber::new(102, 1_000);
    sub.set_term_authority(2, Some(101));
    let mut scratch = [0_u8; TX];
    let mut now_us = 100_000_u64;

    orion_measure::harness::assert_steady_no_allocs("trigger sync steady state", 2, 24, || {
        now_us += 33_333;
        let trig = sched.schedule_next(now_us);
        assert!(
            sched
                .poll_trigger_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), now_us * 1_000)
                .unwrap()
        );
        let len = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            sub.ingest(&scratch[..len], now_us + 500).unwrap(),
            TriggerRxOutcome::Armed { .. }
        ));
        let ev = sub
            .poll_capture(trig.target_capture_ts_us + 60)
            .expect("capture");
        assert_eq!(ev.skew_us, 60);
        assert!(
            sub.poll_ack_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                (trig.target_capture_ts_us + 80) * 1_000
            )
            .unwrap()
        );
        let alen = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let (ack, _) = sched.ingest_ack(&scratch[..alen]).unwrap();
        assert_eq!(ack.status, TriggerAckStatus::Captured);
    });
    assert_eq!(sched.stats().acks_bad, 0);
    assert_eq!(sub.stats().bad_frames, 0);
    assert_eq!(sub.stats().captured, 26);
}
