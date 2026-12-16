//! Tests for [`MeshBeaconPublisher`], [`MeshBeaconSubscriber`], [`DenseTagPublisher`], and
//! [`DenseTagSubscriber`] (multi-MCU discovery, automatic lease expiry, primary camera-host
//! election & failover, full 64-tag + 64-pose dense batch transport, fail-closed tamper checks,
//! and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    DENSE_TAG_BATCH_MAX_LEN, DENSE_TAG_FLAG_CLOCK_LOCKED, DENSE_TAG_FLAG_EXPOSURE_VALID,
    DENSE_TAG_MAX_DETECTIONS, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPublisher,
    DenseTagSubscriber, Field, FieldType, MCU_PEER_BEACON_LEN, MESH_CAP_CAMERA, MESH_CAP_VISION,
    MESH_CAP_WEB_UI, MESH_FLAG_CLOCK_LOCKED, MESH_FLAG_STREAMING, McuPeerBeacon,
    McuPeerTableConfig, McuTransportKind, MeshBeaconConfig, MeshBeaconPublisher,
    MeshBeaconSubscriber, MeshError, PeerTableEvent, TopicSpec, Topics, dense_tag_batch_len,
    tag_family,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView, StreamDecoder, decode_body};

const TX: usize = 4_096;
type TopicRig = Rig<Topics<2>, 256, TX>;

fn drain_large_sample(rig: &mut TopicRig) -> Vec<u8> {
    let mut wire = [0_u8; TX + 128];
    let mut dec = StreamDecoder::<TX>::new();
    let mut out = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let sample: Sample<'_> = decode_body(&f).expect("valid Sample body");
                out = Some(sample.payload.0.to_vec());
            }
        }
    }
    out.expect("expected one Sample frame")
}

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "mesh.beacon",
        fields: &[Field::new("mb", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: MCU_PEER_BEACON_LEN as u32,
    },
    TopicSpec {
        name: "mesh.tags",
        fields: &[Field::new("dt", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: DENSE_TAG_BATCH_MAX_LEN as u32,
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
    for (idx, h) in [210_u32, 211].into_iter().enumerate() {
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

fn make_64_entries(with_all_poses: bool) -> [DenseTagEntry; DENSE_TAG_MAX_DETECTIONS] {
    core::array::from_fn(|i| DenseTagEntry {
        tag: DenseTag2d {
            tag_id: (i as u16) + 1,
            family_id: tag_family::TAG_36H11,
            hamming: (i & 1) as u8,
            decision_margin_q4: 480 + (i as u16) * 2,
            corners_q4: [160, 160, 320, 160, 320, 320, 160, 320],
        },
        pose: (with_all_poses || (i % 4 == 0)).then_some(DenseTagPose {
            translation_q12_mm: [
                ((i as i32) * 50) << 12,
                -120 << 12,
                (1_200 + (i as i32) * 15) << 12,
            ],
            quat_q14: [16_384, 0, 0, 0],
            reproj_err_q8: 32,
        }),
    })
}

#[test]
fn mesh_beacon_pub_sub_elects_primary_camera_host_and_fails_over_on_lease_expiry() {
    let mut rig = open_rig();
    let mut primary_pub = MeshBeaconPublisher::with_config(
        McuPeerBeacon::new(
            101,
            McuTransportKind::Ethernet,
            [192, 168, 50, 11],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION | MESH_CAP_WEB_UI,
            0,
            3,
        )
        .with_priority(200)
        .with_flags(MESH_FLAG_CLOCK_LOCKED | MESH_FLAG_STREAMING),
        MeshBeaconConfig {
            period_ms: 100,
            immediate_on_open: true,
        },
    );
    let mut backup_pub = MeshBeaconPublisher::with_config(
        McuPeerBeacon::new(
            102,
            McuTransportKind::UsbNcm,
            [10, 42, 0, 12],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            0,
            3,
        )
        .with_priority(150)
        .with_flags(MESH_FLAG_CLOCK_LOCKED),
        MeshBeaconConfig {
            period_ms: 100,
            immediate_on_open: true,
        },
    );
    let mut sub = MeshBeaconSubscriber::<16>::with_config(McuPeerTableConfig { lease_ms: 250 });

    assert!(
        primary_pub
            .poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                10,
                10,
                10_000_000
            )
            .unwrap()
    );
    let f1 = rig.drain();
    assert_eq!(f1.len(), 1);
    let s1: Sample<'_> = f1[0].body();
    sub.observe(s1.payload.0, 10, |_| {}).unwrap();
    assert_eq!(sub.primary_camera_node_id(), Some(101));

    assert!(
        backup_pub
            .poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                10,
                10,
                10_000_000
            )
            .unwrap()
    );
    let f2 = rig.drain();
    let s2: Sample<'_> = f2[0].body();
    sub.observe(s2.payload.0, 10, |_| {}).unwrap();
    assert_eq!(sub.primary_camera_node_id(), Some(101));
    assert_eq!(sub.table().len(), 2);

    // Not due yet at t=50 ms.
    assert!(
        !backup_pub
            .poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                50,
                10,
                50_000_000
            )
            .unwrap()
    );

    // Refresh only backup at t=150 ms; primary goes silent -> expires at t=260 ms -> failover!
    assert!(
        backup_pub
            .poll_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                150,
                11,
                150_000_000
            )
            .unwrap()
    );
    let f3 = rig.drain();
    let s3: Sample<'_> = f3[0].body();
    sub.observe(s3.payload.0, 150, |_| {}).unwrap();

    let mut failover = None;
    let expired = sub.poll(260, |ev| {
        if let PeerTableEvent::PrimaryChanged {
            prev_node_id: Some(101),
            new_node_id,
        } = ev
        {
            failover = new_node_id;
        }
    });
    assert_eq!(expired, 1);
    assert_eq!(failover, Some(102));
    assert!(sub.is_primary(102));

    // Tampered beacon rejected fail-closed.
    let mut bad = [0_u8; MCU_PEER_BEACON_LEN];
    bad.copy_from_slice(s3.payload.0);
    bad[10] ^= 0x80;
    assert_eq!(sub.observe(&bad, 270, |_| {}), Err(MeshError::BadCrc));
    assert_eq!(sub.stats().malformed, 1);
}

#[test]
fn dense_tag_pub_sub_handles_64_tags_and_primary_failover_with_zero_gaps() {
    let mut rig = open_rig();
    let mut pub_primary = DenseTagPublisher::new(101, 1, 1280, 800);
    let mut pub_backup = DenseTagPublisher::new(102, 2, 1280, 800);
    let mut sub = DenseTagSubscriber::new();

    let full_64 = make_64_entries(true);
    let sparse_64 = make_64_entries(false);

    // Primary streams two 64-tag + 64-pose frames (3,116 B each).
    for step in 0..2_u64 {
        assert!(
            pub_primary
                .publish_entries_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    (
                        10_000 + step * 10_000,
                        1_850,
                        DENSE_TAG_FLAG_CLOCK_LOCKED | DENSE_TAG_FLAG_EXPOSURE_VALID,
                    ),
                    (step + 1) * 10_000_000,
                    &full_64,
                )
                .unwrap()
        );
        let payload = drain_large_sample(&mut rig);
        assert_eq!(payload.len(), DENSE_TAG_BATCH_MAX_LEN);
        let view = sub
            .decode_from_primary(&payload, Some(101))
            .unwrap()
            .expect("accepted primary");
        assert_eq!(view.tag_count(), 64);
        assert_eq!(view.pose_count(), 64);
        assert_eq!(view.header().seq, (step as u32) + 1);
        assert_eq!(
            view.pose(63).unwrap().translation_q12_mm[0],
            (63 * 50) << 12
        );
    }

    // Non-primary frame ignored cleanly while 101 is still primary.
    assert!(
        pub_backup
            .publish_entries_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                (30_000, 1_900, DENSE_TAG_FLAG_CLOCK_LOCKED),
                30_000_000,
                &sparse_64,
            )
            .unwrap()
    );
    let ignored_payload = drain_large_sample(&mut rig);
    assert_eq!(ignored_payload.len(), dense_tag_batch_len(64, 16));
    assert!(
        sub.decode_from_primary(&ignored_payload, Some(101))
            .unwrap()
            .is_none()
    );
    assert_eq!(sub.stats().non_primary_ignored, 1);

    // Failover to primary 102 -> accepted cleanly with source_switches == 1 and seq_gaps == 0!
    let view_b = sub
        .decode_from_primary(&ignored_payload, Some(102))
        .unwrap()
        .expect("accepted failover primary");
    assert_eq!(view_b.header().source_node_id, 102);
    assert_eq!(view_b.tag_count(), 64);
    assert_eq!(view_b.pose_count(), 16);
    assert_eq!(sub.stats().source_switches, 1);
    assert_eq!(sub.stats().seq_gaps, 0);
    assert_eq!(sub.stats().malformed, 0);
    assert_eq!(sub.stats().frames_ok, 3);
    assert_eq!(sub.stats().tags_received, 192);
    assert_eq!(sub.stats().poses_received, 144);
}

#[test]
fn mesh_beacon_peer_table_and_64_tag_pub_sub_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut b_pub = MeshBeaconPublisher::with_config(
        McuPeerBeacon::new(
            101,
            McuTransportKind::UsbNcm,
            [10, 42, 0, 11],
            7447,
            MESH_CAP_CAMERA | MESH_CAP_VISION,
            12,
            1,
        ),
        MeshBeaconConfig {
            period_ms: 10,
            immediate_on_open: true,
        },
    );
    let mut b_sub = MeshBeaconSubscriber::<16>::with_config(McuPeerTableConfig { lease_ms: 500 });
    let mut t_pub = DenseTagPublisher::new(101, 0, 1280, 800);
    let mut t_sub = DenseTagSubscriber::new();
    let entries = make_64_entries(true);
    let mut wire = [0_u8; TX + 64];
    let mut now_ms = 100_u32;

    orion_measure::harness::assert_steady_no_allocs("mesh steady state", 4, 64, || {
        now_ms = now_ms.wrapping_add(10);
        assert!(
            b_pub
                .poll_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    now_ms,
                    now_ms / 1000,
                    u64::from(now_ms) * 1_000_000,
                )
                .unwrap()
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
                b_sub.observe(bytes, now_ms, |_| {}).unwrap();
                let _ = b_sub.poll(now_ms, |_| {});
            }
        }
        assert!(
            t_pub
                .publish_entries_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    (
                        u64::from(now_ms) * 1_000,
                        1_400,
                        DENSE_TAG_FLAG_CLOCK_LOCKED,
                    ),
                    u64::from(now_ms) * 1_000_000,
                    &entries,
                )
                .unwrap()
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
                let view = t_sub.decode(bytes).unwrap();
                assert_eq!(view.tag_count(), 64);
                assert_eq!(view.pose_count(), 64);
            }
        }
    });
    assert_eq!((b_sub.stats().malformed, t_sub.stats().malformed), (0, 0));
    assert_eq!(t_sub.stats().seq_gaps, 0);
}
