//! Tests for [`PreviewPublisher`] and [`PreviewSubscriber`] (4 KiB JPEG + 12 KiB BTC4 chunked
//! transport, latest-wins preemption, stale-frame drop & instant recovery under chunk loss,
//! tamper rejection, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, PREVIEW_CHUNK_MAX_WIRE_LEN, PreviewCodec, PreviewError, PreviewPublisher,
    PreviewSubscriber, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView, StreamDecoder, decode_body};

const TX: usize = 1_536;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec {
    name: "preview.cam0",
    fields: &[Field::new("pc", FieldType::Bytes, "")],
    history: 32,
    expiry_ms: 0,
    max_payload: PREVIEW_CHUNK_MAX_WIRE_LEN as u32,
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
    assert_eq!(declares.len(), 1);
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 510,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig.send(&Demand {
        handle: 510,
        subscribers: 1,
        request: Bytes(b""),
    });
    rig
}

fn drain_chunk_payload(rig: &mut TopicRig) -> Vec<u8> {
    let mut wire = [0_u8; TX + 64];
    let mut dec = StreamDecoder::<TX>::new();
    let mut out = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let sample: Sample<'_> = decode_body(&f).expect("valid Sample");
                out = Some(sample.payload.0.to_vec());
            }
        }
    }
    out.expect("expected one Sample chunk")
}

#[test]
fn preview_pub_sub_round_trips_4k_jpeg_and_12k_btc4_and_recovers_from_chunk_loss() {
    let mut rig = open_rig();
    let mut ppub = PreviewPublisher::<16_384>::new(101, 1_024);
    let mut psub = PreviewSubscriber::<16_384>::new();

    // 1) 12 KiB BTC4 frame (12 x 1024 B chunks).
    let btc4: [u8; 12_288] = core::array::from_fn(|i| ((i * 37 + 11) & 0xFF) as u8);
    let seq1 = ppub
        .submit(PreviewCodec::Btc4, 320, 240, 100_000, &btc4)
        .unwrap();
    assert_eq!(seq1, 1);
    let mut completed = 0_u32;
    while !ppub.is_idle() {
        assert!(
            ppub.poll_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 100_000_000)
                .unwrap()
        );
        let chunk = drain_chunk_payload(&mut rig);
        if let Some(frame) = psub.ingest(&chunk).unwrap() {
            assert_eq!(frame.frame_seq, 1);
            assert_eq!(frame.codec, PreviewCodec::Btc4);
            assert_eq!(frame.bytes, &btc4[..]);
            completed += 1;
        }
    }
    assert_eq!(completed, 1);
    assert_eq!(ppub.stats().chunks_sent, 12);

    // 2) 4 KiB JPEG frame #2 with simulated chunk 1 loss -> preempted/superseded cleanly by
    // frame #3 (zero head-of-line blocking!).
    let jpeg2 = [0x5A_u8; 4_096];
    let jpeg3: [u8; 4_096] = core::array::from_fn(|i| ((i * 13 + 7) & 0xFF) as u8);
    assert_eq!(
        ppub.submit(PreviewCodec::JpegGray, 320, 240, 133_333, &jpeg2)
            .unwrap(),
        2
    );
    while !ppub.is_idle() {
        if ppub.active_cursor() == Some((2, 1)) {
            assert!(ppub.skip_next_chunk());
            continue;
        }
        assert!(
            ppub.poll_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 133_333_000)
                .unwrap()
        );
        let chunk = drain_chunk_payload(&mut rig);
        assert!(psub.ingest(&chunk).unwrap().is_none());
    }

    // Now submit frame #3 -> stale frame #2 is dropped on chunk 0, frame #3 completes cleanly!
    assert_eq!(
        ppub.submit(PreviewCodec::JpegGray, 320, 240, 166_666, &jpeg3)
            .unwrap(),
        3
    );
    let mut got3 = false;
    while !ppub.is_idle() {
        assert!(
            ppub.poll_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 166_666_000)
                .unwrap()
        );
        let mut chunk = drain_chunk_payload(&mut rig);
        if !got3 && chunk.len() > 50 && ppub.active_cursor() == Some((3, 1)) {
            // Also verify tampered copy is rejected without harming the live frame!
            let mut bad = chunk.clone();
            bad[42] ^= 0x01;
            assert_eq!(psub.ingest(&bad), Err(PreviewError::BadChunkCrc));
        }
        if let Some(frame) = psub.ingest(&chunk).unwrap() {
            assert_eq!(frame.frame_seq, 3);
            assert_eq!(frame.codec, PreviewCodec::JpegGray);
            assert_eq!(frame.bytes, &jpeg3[..]);
            got3 = true;
        }
        chunk.clear();
    }
    assert!(got3);
    assert_eq!(psub.stats().stale_frames_dropped, 1);
    assert_eq!(psub.stats().frames_completed, 2);
    assert_eq!(psub.stats().malformed_chunks, 1);
    assert_eq!(psub.stats().bad_crc_frames, 0);
}

#[test]
fn preview_pub_sub_12k_btc4_and_4k_jpeg_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut ppub = PreviewPublisher::<16_384>::new(101, 1_024);
    let mut psub = PreviewSubscriber::<16_384>::new();
    let btc4 = [0x3C_u8; 12_288];
    let jpeg = [0xA5_u8; 4_096];
    let mut wire = [0_u8; TX + 64];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("preview steady state", 2, 16, || {
        step = step.wrapping_add(1);
        let ts = u64::from(step) * 33_333;
        let (codec, payload): (PreviewCodec, &[u8]) = if (step & 1) == 0 {
            (PreviewCodec::Btc4, &btc4)
        } else {
            (PreviewCodec::JpegGray, &jpeg)
        };
        ppub.submit(codec, 320, 240, ts, payload).unwrap();
        let mut done = false;
        while !ppub.is_idle() {
            assert!(
                ppub.poll_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), ts * 1_000)
                    .unwrap()
            );
            let n = rig.device.transmit(&mut wire);
            let mut dec = StreamDecoder::<TX>::new();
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
                    if let Some(frame) = psub.ingest(bytes).unwrap() {
                        assert_eq!(frame.bytes.len(), payload.len());
                        done = true;
                    }
                }
            }
        }
        assert!(done);
    });
    assert_eq!(psub.stats().malformed_chunks, 0);
    assert_eq!(psub.stats().bad_crc_frames, 0);
}
