//! Tests for [`VisionPublisher`], [`VisionSubscriber`], and [`MultiCamFusionBuffer`]:
//! temporal window pairing, stale/out-of-order rejection, skew eviction, busy-link safety, and
//! steady-state zero heap allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FusionConfig, FusionReject, MultiCamFusionBuffer, QUAT_Q14_ONE,
    TagObservation, TopicSpec, Topics, VISION_FLAG_CLOCK_LOCKED, VisionPublisher, VisionSubscriber,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 512;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec {
    name: "cam.0.vision",
    fields: &[Field::new("frame", FieldType::Bytes, "")],
    history: 16,
    expiry_ms: 0,
    max_payload: 512,
}];

fn poll(topics: &mut Topics<1>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<1>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 70,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig.send(&Demand {
        handle: 70,
        subscribers: 1,
        request: Bytes(b""),
    });
    rig
}

fn sample_tag(id: u16) -> TagObservation {
    TagObservation::new_2d(id, 0, 180, [100, 100, 260, 100, 260, 260, 100, 260]).with_pose(
        [500 * 4096, 100 * 4096, 1_500 * 4096],
        [QUAT_Q14_ONE, 0, 0, 0],
    )
}

#[test]
fn multi_cam_fusion_pairs_within_skew_window_and_rejects_stale_and_out_of_order() {
    let mut rig = open_rig();
    let mut pubs = [
        VisionPublisher::new(0, 640, 480),
        VisionPublisher::new(1, 640, 480),
        VisionPublisher::new(2, 640, 480),
        VisionPublisher::new(3, 640, 480),
    ];
    let mut sub = VisionSubscriber::new();
    let mut fusion = MultiCamFusionBuffer::<4, 8>::with_config(FusionConfig {
        max_skew_us: 2_000,
        stale_after_us: 15_000,
        min_cams: 4,
    });

    // Helper: publish from cam `i` at `ts_us` and grab the wire sample bytes.
    let mut emit = |cam: usize, ts_us: u64, tag_id: u16| -> Vec<u8> {
        let tags = [sample_tag(tag_id)];
        assert_eq!(
            pubs[cam].publish_wanted(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                (ts_us, 850, VISION_FLAG_CLOCK_LOCKED),
                ts_us * 1_000,
                &tags,
            ),
            Ok(true)
        );
        let f = rig.drain();
        let s: Sample<'_> = f[0].body();
        s.payload.0.to_vec()
    };

    // 1. All 4 cameras arrive within 450 us (< 2_000 us window) -> synchronized FusedSnapshot!
    let b0 = emit(0, 100_000, 10);
    let b1 = emit(1, 100_200, 11);
    let b2 = emit(2, 100_450, 12);
    let b3 = emit(3, 100_100, 13);

    assert!(
        fusion
            .ingest(0, sub.decode(&b0).unwrap())
            .unwrap()
            .is_none()
    );
    assert!(
        fusion
            .ingest(1, sub.decode(&b1).unwrap())
            .unwrap()
            .is_none()
    );
    assert!(
        fusion
            .ingest(2, sub.decode(&b2).unwrap())
            .unwrap()
            .is_none()
    );
    let snap = fusion
        .ingest(3, sub.decode(&b3).unwrap())
        .unwrap()
        .expect("synchronized 4-cam snapshot");
    assert_eq!(snap.fusion_seq, 1);
    assert_eq!(snap.cam_count, 4);
    assert_eq!(snap.cam_mask, 0b1111);
    assert_eq!(snap.skew_us, 450);
    assert_eq!(snap.ref_ts_us, 100_225);
    assert_eq!(snap.total_tags, 4);
    assert_eq!(fusion.buffered_cams(), 0);

    // 2. Duplicate/out-of-order seq is rejected fail-closed!
    assert_eq!(
        fusion.ingest_bytes(0, &b0),
        Err(FusionReject::OutOfOrderSeq)
    );

    // 3. Stale lagging frame (cam 0 at 105_000, cams 1..3 at 120_000..120_300) triggers skew
    //    eviction of cam 0, then fresh cam 0 at 120_150 completes snapshot #2!
    let stale0 = emit(0, 105_000, 20);
    let f1 = emit(1, 120_000, 21);
    let f2 = emit(2, 120_300, 22);
    let f3 = emit(3, 120_100, 23);
    assert!(fusion.ingest_bytes(0, &stale0).unwrap().is_none());
    assert!(fusion.ingest_bytes(1, &f1).unwrap().is_none());
    assert!(fusion.ingest_bytes(2, &f2).unwrap().is_none());
    // Skew = 15_300 > 2_000 -> evicts cam 0's stale 105_000 slot!
    assert!(fusion.ingest_bytes(3, &f3).unwrap().is_none());
    assert_eq!(fusion.stats().stale_evicted, 1);

    // Globally stale frame (> 15_000 us behind 120_300) is rejected outright!
    let too_old = emit(0, 105_100, 24);
    assert_eq!(
        fusion.ingest_bytes(0, &too_old),
        Err(FusionReject::StaleFrame)
    );

    // Fresh cam 0 frame at 120_150 completes snapshot #2!
    let fresh0 = emit(0, 120_150, 25);
    let snap2 = fusion.ingest_bytes(0, &fresh0).unwrap().expect("snap2");
    assert_eq!(snap2.fusion_seq, 2);
    assert_eq!(snap2.skew_us, 300);
    assert_eq!(snap2.frames[0].unwrap().tags()[0].tag_id, 25);
    assert_eq!(fusion.stats().snapshots_emitted, 2);
}

#[test]
fn vision_publisher_and_fusion_buffer_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut p0 = VisionPublisher::new(0, 640, 480);
    let mut p1 = VisionPublisher::new(1, 640, 480);
    let mut fusion = MultiCamFusionBuffer::<2, 4>::new();
    let tags = [sample_tag(1), sample_tag(2)];
    let mut wire = [0_u8; TX + 32];
    let mut ts = 10_000_u64;

    orion_measure::harness::assert_steady_no_allocs("vision steady state", 4, 256, || {
        ts += 8_333;
        for (cam, pubr) in [&mut p0, &mut p1].into_iter().enumerate() {
            let sent = pubr
                .publish_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    (ts + (cam as u64) * 120, 900, VISION_FLAG_CLOCK_LOCKED),
                    ts * 1_000,
                    &tags,
                )
                .unwrap();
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
                    let snap = fusion.ingest_bytes(cam, bytes).unwrap();
                    if cam == 1 {
                        let s = snap.expect("2-cam fused");
                        assert_eq!(s.skew_us, 120);
                        assert_eq!(s.total_tags, 4);
                    }
                }
            }
        }
    });
    assert!(fusion.stats().snapshots_emitted >= 256);
}
