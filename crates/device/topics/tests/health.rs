//! Tests for [`HealthReporter`] and [`PeerHealthMonitor`]: cadence scheduling, immediate beacon
//! on session open/reconnect, `Online` -> `Stale` -> `Dead` -> `Rebooted` transitions, zero
//! `busy_drops`, and steady-state zero heap allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon,
    HealthReportConfig, HealthReporter, PeerHealthConfig, PeerHealthEvent, PeerHealthMonitor,
    PeerHealthState, TopicSpec, Topics, health_reset,
};
use orion_msg_topics::{Opened, Sample};
use orion_wire::FrameView;

const TX: usize = 256;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec::latest(
    "mcu.health",
    &[Field::new("hb", FieldType::Bytes, "")],
)];

fn poll(topics: &mut Topics<1>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<1>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 1);
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 40,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig
}

#[test]
fn health_reporter_and_monitor_cadence_reconnect_and_reboot_detection() {
    let mut rig = open_rig();
    let mut rep = HealthReporter::with_config(HealthReportConfig {
        period_ms: 500,
        immediate_on_session: true,
    });
    let mut mon = PeerHealthMonitor::<2>::with_config(PeerHealthConfig {
        stale_ms: 1_000,
        dead_ms: 2_500,
    });

    // Immediate initial beacon on session open.
    let make = |uptime_ms: u32, boot_count: u16, reason: u8| HealthBeacon {
        uptime_ms,
        reset_reason: reason,
        boot_count,
        free_ram_kb: 256,
        cpu_permille: 420,
        temp_cdeg: 3_650,
        active_drops: 0,
        flags: HEALTH_FLAG_CLOCK_LOCKED | HEALTH_FLAG_STREAMING,
    };

    assert_eq!(
        rep.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            100,
            100_000,
            || make(100, 1, health_reset::POWER_ON)
        ),
        Ok(true)
    );
    // Not due again until 600 ms.
    let f = rig.drain();
    assert_eq!(f.len(), 1);
    let s: Sample<'_> = f[0].body();
    let ev = mon.observe_bytes(0, 100, s.payload.0).expect("observe");
    assert!(matches!(ev, PeerHealthEvent::Online { slot: 0, .. }));
    assert_eq!(
        rep.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            599,
            599_000,
            || make(599, 1, health_reset::POWER_ON)
        ),
        Ok(false)
    );

    // At 600 ms: link busy -> returns Ok(false) without losing schedule; once free -> sends!
    rig.layer
        .publish(&mut rig.device.link, 0, 0, 600, &[0_u8; 4])
        .expect("occupy");
    assert_eq!(
        rep.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            600,
            600_000,
            || make(600, 1, health_reset::POWER_ON)
        ),
        Ok(false)
    );
    let _ = rig.drain();
    assert_eq!(
        rep.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            600,
            600_000,
            || make(600, 1, health_reset::POWER_ON)
        ),
        Ok(true)
    );
    let f = rig.drain();
    let s: Sample<'_> = f[0].body();
    assert!(matches!(
        mon.observe_bytes(0, 600, s.payload.0),
        Ok(PeerHealthEvent::Heartbeat { slot: 0, .. })
    ));

    // Silence -> Stale at 1600 ms, Dead at 3100 ms.
    assert_eq!(
        mon.poll_slot(0, 1_600),
        Some(PeerHealthEvent::StateChanged {
            slot: 0,
            from: PeerHealthState::Online,
            to: PeerHealthState::Stale,
        })
    );
    assert_eq!(
        mon.poll_slot(0, 3_100),
        Some(PeerHealthEvent::StateChanged {
            slot: 0,
            from: PeerHealthState::Stale,
            to: PeerHealthState::Dead,
        })
    );

    // Simulate reconnect + reboot (boot_count 1 -> 2, uptime reset to 50 ms).
    rig.device.reset();
    rig.connect();
    let declares = rig.drain();
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 41,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    assert_eq!(
        rep.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            3_200,
            3_200_000,
            || make(50, 2, health_reset::WATCHDOG)
        ),
        Ok(true)
    );
    assert_eq!(rep.stats().session_resets, 1);
    let f = rig.drain();
    let s: Sample<'_> = f[0].body();
    assert!(matches!(
        mon.observe_bytes(0, 3_200, s.payload.0),
        Ok(PeerHealthEvent::Rebooted {
            slot: 0,
            prev_boot: 1,
            new_boot: 2,
            ..
        })
    ));
    assert_eq!(mon.state(0), Some(PeerHealthState::Online));
}

#[test]
fn health_reporter_steady_state_allocates_nothing() {
    let mut rig = open_rig();
    let mut rep = HealthReporter::with_config(HealthReportConfig {
        period_ms: 10,
        immediate_on_session: true,
    });
    let mut mon = PeerHealthMonitor::<1>::new();
    let mut wire = [0_u8; TX + 32];
    let mut now = 10_u32;

    orion_measure::harness::assert_steady_no_allocs("health reporter steady state", 4, 256, || {
        now = now.wrapping_add(10);
        let sent = rep
            .poll(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now,
                u64::from(now) * 1_000_000,
                || HealthBeacon {
                    uptime_ms: now,
                    reset_reason: health_reset::POWER_ON,
                    boot_count: 1,
                    free_ram_kb: 240,
                    cpu_permille: 300,
                    temp_cdeg: 3_500,
                    active_drops: 0,
                    flags: HEALTH_FLAG_CLOCK_LOCKED,
                },
            )
            .expect("poll");
        assert!(sent);
        let n = rig.device.transmit(&mut wire);
        assert!(n > 0);
        let mut dec = orion_wire::StreamDecoder::<TX>::new();
        for &byte in &wire[..n] {
            if let Ok(Some(frame)) = dec.push(byte) {
                let mut r = orion_device_core::codec::Reader::new(frame.payload());
                let (_h, _f, _t, _fl, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                let _ = mon.observe_bytes(0, now, bytes).expect("observe");
            }
        }
    });
    assert_eq!(mon.state(0), Some(PeerHealthState::Online));
}
