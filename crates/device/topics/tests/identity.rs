//! Tests for [`IdentityAnnouncer`] and [`FleetDirectory`]: automatic announce on session open and
//! reconnect, live firmware version updates, busy-link safety, and steady-state zero heap
//! allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_OTA, CAP_PARAMS, Field, FieldType, FleetDirectory, FleetEvent,
    IdentityAnnounceConfig, IdentityAnnouncer, NodeDescriptor, TopicSpec, Topics, chip_arch,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec::latest(
    "mcu.id",
    &[Field::new("desc", FieldType::Bytes, "")],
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
        handle: 50,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig
}

#[test]
fn identity_announcer_announces_on_session_reconnect_and_firmware_update() {
    let mut rig = open_rig();
    let mac = [0x10, 0x20, 0x30, 0x40, 0x50, 0x60];
    let desc = NodeDescriptor::from_serial(1, chip_arch::RV32IMAFC, &mac)
        .unwrap()
        .with_firmware(1, 0xAAAA_0001)
        .with_caps(CAP_CAMERA | CAP_OTA | CAP_PARAMS | CAP_CLOCKSYNC)
        .with_stream(320, 240, *b"BTC4");

    let mut ann = IdentityAnnouncer::with_config(desc, IdentityAnnounceConfig { reannounce_ms: 0 });
    let mut dir = FleetDirectory::<4>::new();

    // Announces automatically on initial session open.
    assert_eq!(
        ann.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 100, 100_000),
        Ok(true)
    );
    // Quiet once announced (reannounce_ms == 0).
    let f = rig.drain();
    assert_eq!(f.len(), 1);
    let s: Sample<'_> = f[0].body();
    assert!(matches!(
        dir.observe_descriptor_bytes(100, s.payload.0),
        Ok(FleetEvent::Joined { slot: 0, .. })
    ));
    assert_eq!(
        ann.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 500, 500_000),
        Ok(false)
    );

    // A late-joining subscriber (Demand { subscribers: 1 }) automatically triggers a re-announce!
    rig.send(&Demand {
        handle: 50,
        subscribers: 1,
        request: Bytes(b""),
    });
    assert_eq!(
        ann.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 550, 550_000),
        Ok(true)
    );
    let _ = rig.drain();
    assert_eq!(
        ann.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 560, 560_000),
        Ok(false)
    );

    // Live firmware update triggers immediate re-announce -> FleetEvent::VersionChanged!
    ann.set_firmware(2, 0xBBBB_0002);
    // Respects busy link cleanly.
    rig.layer
        .publish(&mut rig.device.link, 0, 0, 600, &[0_u8; 4])
        .expect("occupy");
    assert_eq!(
        ann.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 600, 600_000),
        Ok(false)
    );
    let _ = rig.drain();
    assert_eq!(
        ann.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 600, 600_000),
        Ok(true)
    );
    let f = rig.drain();
    let s: Sample<'_> = f[0].body();
    assert!(matches!(
        dir.observe_descriptor_bytes(600, s.payload.0),
        Ok(FleetEvent::VersionChanged {
            slot: 0,
            prev_version: 1,
            new_version: 2,
            ..
        })
    ));
    assert_eq!(dir.len(), 1);

    // Session reconnect automatically re-announces.
    rig.device.reset();
    rig.connect();
    let declares = rig.drain();
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 51,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    assert_eq!(
        ann.poll(
            &mut rig.layer,
            &mut rig.device.link,
            (0, 0),
            1_000,
            1_000_000
        ),
        Ok(true)
    );
    assert_eq!(ann.stats().session_resets, 1);
    assert_eq!(ann.stats().announces_sent, 4);
}

#[test]
fn identity_announcer_and_fleet_directory_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let desc = NodeDescriptor::from_serial(1, chip_arch::RV32IMC, &[1, 2, 3, 4, 5, 6])
        .unwrap()
        .with_firmware(1, 0x1234)
        .with_caps(CAP_OTA | CAP_CLOCKSYNC);
    let mut ann =
        IdentityAnnouncer::with_config(desc, IdentityAnnounceConfig { reannounce_ms: 10 });
    let mut dir = FleetDirectory::<4>::new();
    let mut wire = [0_u8; TX + 32];
    let mut now = 10_u32;

    orion_measure::harness::assert_steady_no_allocs("identity steady state", 4, 256, || {
        now = now.wrapping_add(10);
        let sent = ann
            .poll(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now,
                u64::from(now) * 1_000_000,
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
                let _ = dir.observe_descriptor_bytes(now, bytes).expect("observe");
            }
        }
    });
    assert_eq!(dir.len(), 1);
}
