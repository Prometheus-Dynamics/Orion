//! Tests for [`PowerPublisher`], [`PowerSubscriber`], [`PowerBudgetPublisher`],
//! [`PowerBudgetSubscriber`], and [`BrownoutGovernor`] (brief inrush spike rejection, sustained
//! sag & thermal escalation, hysteresis deadband hold, recovery, and zero steady-state heap
//! allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    BUDGET_FLAG_CLOCK_LOCKED, BUDGET_FLAG_DERATE_DRIVE, BUDGET_FLAG_SHED_PREVIEW,
    BUDGET_FLAG_THERMAL_LIMIT, BrownoutConfig, BrownoutGovernor, Field, FieldType,
    POWER_FLAG_CLOCK_LOCKED, POWER_FLAG_SOC_VALID, POWER_FLAG_VALID, PowerBudgetPublisher,
    PowerBudgetSubscriber, PowerPublisher, PowerStatusFrame, PowerSubscriber, PowerTier, TopicSpec,
    Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "power.status",
        fields: &[Field::new("pw", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 64,
    },
    TopicSpec {
        name: "power.budget",
        fields: &[Field::new("pb", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: 64,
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
    for (idx, h) in [95_u32, 96].into_iter().enumerate() {
        rig.send(&Opened {
            request_seq: declares[idx].seq(),
            handle: h,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
        rig.send(&Demand {
            handle: h,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn status(ts_us: u64, pack_mv: u16, soc: u16, temp_cdeg: i16) -> PowerStatusFrame {
    PowerStatusFrame {
        seq: 0,
        capture_ts_us: ts_us,
        node_id: 1,
        pack_mv,
        pack_ma: 4_200,
        soc_permille: soc,
        die_temp_cdeg: temp_cdeg,
        rail_mv: [5_010, 3_300, pack_mv],
        flags: POWER_FLAG_VALID | POWER_FLAG_CLOCK_LOCKED | POWER_FLAG_SOC_VALID,
    }
}

#[test]
fn brownout_governor_rejects_inrush_dips_escalates_on_sag_and_thermal_and_recovers_with_hysteresis()
{
    let mut rig = open_rig();
    let mut p_pub = PowerPublisher::new(1);
    let mut p_sub = PowerSubscriber::new();
    let mut b_pub = PowerBudgetPublisher::new();
    let mut b_sub = PowerBudgetSubscriber::new();
    let mut gov = BrownoutGovernor::with_config(BrownoutConfig {
        escalate_samples: 4,
        recover_samples: 5,
        ..BrownoutConfig::new()
    });

    let mut step = |rig: &mut TopicRig,
                    gov: &mut BrownoutGovernor,
                    t_us: u64,
                    mv: u16,
                    soc: u16,
                    temp: i16| {
        assert_eq!(
            p_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                t_us * 1_000,
                status(t_us, mv, soc, temp),
            ),
            Ok(true)
        );
        let f = rig.drain();
        let s: Sample<'_> = f[0].body();
        let dec = p_sub.decode(s.payload.0).unwrap();
        let pol = gov.observe(&dec);
        if let Some(p) = pol {
            assert_eq!(
                b_pub.publish_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    t_us * 1_000,
                    p
                ),
                Ok(true)
            );
            let f2 = rig.drain();
            let s2: Sample<'_> = f2[0].body();
            let pdec = b_sub.decode(s2.payload.0).unwrap();
            assert_eq!(pdec.tier, p.tier);
            assert_eq!(pdec.max_preview_hz, p.max_preview_hz);
            assert_eq!(pdec.max_drive_scale_q8, p.max_drive_scale_q8);
            Some(pdec)
        } else {
            None
        }
    };

    // 1. Brief motor-inrush dip (3 samples < 4) MUST NOT trip!
    let mut t = 10_000_u64;
    for _ in 0..3 {
        assert!(step(&mut rig, &mut gov, t, 10_100, 800, 4_000).is_none());
        t += 20_000;
    }
    assert!(step(&mut rig, &mut gov, t, 12_200, 800, 4_000).is_none());
    t += 20_000;
    assert_eq!(gov.tier(), PowerTier::Nominal);
    assert_eq!(
        (gov.stats().transient_dips_rejected, gov.stats().escalations),
        (1, 0)
    );

    // 2. Sustained sag to 10_900 mV (4 samples) -> Conserve.
    for i in 0..4 {
        let res = step(&mut rig, &mut gov, t, 10_900, 600, 4_200);
        t += 20_000;
        if i < 3 {
            assert!(res.is_none());
        } else {
            let p = res.unwrap();
            assert_eq!(p.power_tier(), Some(PowerTier::Conserve));
            assert_eq!((p.max_preview_hz, p.max_drive_scale_q8), (15, 160));
            assert_eq!(
                p.flags,
                BUDGET_FLAG_SHED_PREVIEW | BUDGET_FLAG_DERATE_DRIVE | BUDGET_FLAG_CLOCK_LOCKED
            );
        }
    }

    // 3. Deeper sustained sag to 10_200 mV (4 samples) -> Survival (preview 0 Hz!).
    for i in 0..4 {
        let res = step(&mut rig, &mut gov, t, 10_200, 500, 4_400);
        t += 20_000;
        if i < 3 {
            assert!(res.is_none());
        } else {
            let p = res.unwrap();
            assert_eq!(p.power_tier(), Some(PowerTier::Survival));
            assert_eq!((p.max_preview_hz, p.max_drive_scale_q8), (0, 96));
        }
    }

    // 4. Voltage bounces into hysteresis deadband (10_700 mV <= 10_850) -> MUST stay Survival!
    for _ in 0..6 {
        assert!(step(&mut rig, &mut gov, t, 10_700, 500, 4_400).is_none());
        t += 20_000;
    }
    assert_eq!(gov.tier(), PowerTier::Survival);

    // 5. Sustained voltage recovery (12_200 mV > 11_450) for 5 samples -> Nominal!
    for i in 0..5 {
        let res = step(&mut rig, &mut gov, t, 12_200, 750, 4_100);
        t += 20_000;
        if i < 4 {
            assert!(res.is_none());
        } else {
            let p = res.unwrap();
            assert_eq!(p.power_tier(), Some(PowerTier::Nominal));
            assert_eq!((p.max_preview_hz, p.max_drive_scale_q8), (60, 255));
        }
    }

    // 6. Sustained thermal overload (84.0 C) -> Survival with BUDGET_FLAG_THERMAL_LIMIT.
    for i in 0..4 {
        let res = step(&mut rig, &mut gov, t, 12_300, 800, 8_400);
        t += 20_000;
        if i < 3 {
            assert!(res.is_none());
        } else {
            let p = res.unwrap();
            assert_eq!(p.power_tier(), Some(PowerTier::Survival));
            assert_ne!(p.flags & BUDGET_FLAG_THERMAL_LIMIT, 0);
        }
    }
    // Cool below 70.0 - 5.0 = 65.0 C for 5 samples -> recover back to Nominal!
    for i in 0..5 {
        let res = step(&mut rig, &mut gov, t, 12_300, 800, 6_000);
        t += 20_000;
        if i < 4 {
            assert!(res.is_none());
        } else {
            let p = res.unwrap();
            assert_eq!(p.power_tier(), Some(PowerTier::Nominal));
            assert_eq!(p.flags & BUDGET_FLAG_THERMAL_LIMIT, 0);
        }
    }
    assert_eq!((gov.stats().escalations, gov.stats().recoveries), (3, 2));
}

#[test]
fn power_publishers_subscribers_and_governor_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut p_pub = PowerPublisher::new(1);
    let mut p_sub = PowerSubscriber::new();
    let mut b_pub = PowerBudgetPublisher::new();
    let mut b_sub = PowerBudgetSubscriber::new();
    let mut gov = BrownoutGovernor::new();
    let mut wire = [0_u8; TX + 32];
    let mut now_us = 10_000_u64;

    orion_measure::harness::assert_steady_no_allocs("power steady state", 6, 256, || {
        now_us += 20_000;
        assert_eq!(
            p_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now_us * 1_000,
                status(now_us, 12_200, 750, 4_200),
            ),
            Ok(true)
        );
        let n1 = rig.device.transmit(&mut wire);
        let mut dec = orion_wire::StreamDecoder::<TX>::new();
        for &b in &wire[..n1] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_h, _f, _t, _fl, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                let st = p_sub.decode(bytes).unwrap();
                let _ = gov.observe(&st);
            }
        }
        let pol = gov.current_policy(now_us, true);
        assert_eq!(
            b_pub.publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_us * 1_000,
                pol
            ),
            Ok(true)
        );
        let n2 = rig.device.transmit(&mut wire);
        let mut dec2 = orion_wire::StreamDecoder::<TX>::new();
        for &b in &wire[..n2] {
            if let Ok(Some(f)) = dec2.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_h, _f, _t, _fl, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                let pdec = b_sub.decode(bytes).unwrap();
                assert_eq!(pdec.power_tier(), Some(PowerTier::Nominal));
            }
        }
    });
    assert_eq!((p_sub.stats().malformed, b_sub.stats().malformed), (0, 0));
}
