//! Tests for [`FrameStreamTx`] and [`FrameStreamRx`]: chunked keyframe/delta round-trip,
//! `SampleFlags::OTHERS_DEPEND` tagging on keyframe chunk 0, latest-frame drop-stale preemption
//! on both TX and RX, automatic delta skipping until next keyframe after gaps, session reconnect
//! reset, demand-aware `poll_wanted`, zero `busy_drops`, and steady-state zero heap allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FrameStreamRx, FrameStreamTx, MediaDropReason, MediaFrameHeader,
    MediaRxEvent, SampleFlags, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 640;
const CHUNK_CAP: usize = 512;
type TopicRig = Rig<Topics<1>, 256, TX>;

static SPECS: [TopicSpec; 1] = [TopicSpec::latest(
    "media.feed",
    &[Field::new("chunk", FieldType::Bytes, "")],
)];

fn poll(topics: &mut Topics<1>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<1>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 1);
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 11,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig
}

fn fill_pattern(buf: &mut [u8], seed: u8) {
    for (i, b) in buf.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(17).wrapping_add(seed);
    }
}

#[test]
fn frame_stream_tx_rx_keyframe_delta_and_others_depend() {
    let mut rig = open_rig();
    let mut tx = FrameStreamTx::<4096>::new(CHUNK_CAP);
    let mut rx = FrameStreamRx::<4096>::new();
    rx.sync_session(rig.device.link.session());
    assert!(tx.is_idle());
    assert!(rx.need_keyframe());

    let mut kf = [0_u8; 2400];
    fill_pattern(&mut kf, 0x11);
    let kf_hdr = MediaFrameHeader::keyframe(1, 320, 240, *b"BTC4", 1_000_000, kf.len() as u32);
    tx.submit(kf_hdr, 1_000_000_000, &kf).expect("submit kf");
    assert!(!tx.is_idle());

    let mut delivered_kf = false;
    let mut chunk_idx = 0_usize;
    while tx
        .poll(&mut rig.layer, &mut rig.device.link, 0, 0)
        .expect("poll")
    {
        let frames = rig.drain();
        assert_eq!(frames.len(), 1);
        let sample: Sample<'_> = frames[0].body();
        if chunk_idx == 0 {
            assert_eq!(sample.flags, SampleFlags::OTHERS_DEPEND);
        } else {
            assert_eq!(sample.flags, SampleFlags::NONE);
        }
        chunk_idx += 1;
        match rx.push_chunk(sample.payload.0) {
            MediaRxEvent::Pending => {}
            MediaRxEvent::Frame { header, payload } => {
                assert_eq!(header, kf_hdr);
                assert_eq!(payload, kf.as_slice());
                delivered_kf = true;
            }
            MediaRxEvent::Dropped(why) => panic!("unexpected drop: {why:?}"),
        }
    }
    assert!(delivered_kf && tx.is_idle() && !rx.need_keyframe());
    assert_eq!(tx.stats().keyframes_sent, 1);
    assert_eq!(rx.stats().keyframes_delivered, 1);

    // Delta 2: no chunk carries OTHERS_DEPEND.
    let mut delta = [0_u8; 900];
    fill_pattern(&mut delta, 0x22);
    let d_hdr = MediaFrameHeader::delta(2, 1, 320, 240, *b"BTC4", 1_016_666, delta.len() as u32);
    tx.submit(d_hdr, 1_016_666_000, &delta)
        .expect("submit delta");
    let mut delivered_delta = false;
    while tx
        .poll(&mut rig.layer, &mut rig.device.link, 0, 0)
        .expect("poll")
    {
        let frames = rig.drain();
        assert_eq!(frames.len(), 1);
        let sample: Sample<'_> = frames[0].body();
        assert_eq!(sample.flags, SampleFlags::NONE);
        if let MediaRxEvent::Frame { header, payload } = rx.push_chunk(sample.payload.0) {
            assert_eq!(header, d_hdr);
            assert_eq!(payload, delta.as_slice());
            delivered_delta = true;
        }
    }
    assert!(delivered_delta);
    assert_eq!(tx.stats().deltas_sent, 1);
    assert_eq!(rx.stats().deltas_delivered, 1);
}

#[test]
fn frame_stream_preempts_stale_respects_busy_demand_and_reconnect() {
    let mut rig = open_rig();
    let mut tx = FrameStreamTx::<4096>::new(CHUNK_CAP);
    let mut rx = FrameStreamRx::<4096>::new();
    rx.sync_session(rig.device.link.session());

    // Seed RX with keyframe 10.
    let mut kf10 = [0_u8; 600];
    fill_pattern(&mut kf10, 10);
    let hdr10 = MediaFrameHeader::keyframe(10, 160, 120, *b"BTC4", 10_000, kf10.len() as u32);
    tx.submit(hdr10, 10_000_000, &kf10).expect("submit kf10");
    while tx
        .poll(&mut rig.layer, &mut rig.device.link, 0, 0)
        .expect("poll")
    {
        for f in rig.drain() {
            let s: Sample<'_> = f.body();
            let _ = rx.push_chunk(s.payload.0);
        }
    }
    assert!(!rx.need_keyframe());

    // Demand-aware poll drops when subscribers == 0.
    let mut d11 = [0_u8; 900];
    fill_pattern(&mut d11, 11);
    let hdr11 = MediaFrameHeader::delta(11, 10, 160, 120, *b"BTC4", 26_000, d11.len() as u32);
    tx.submit(hdr11, 26_000_000, &d11).expect("submit d11");
    assert_eq!(
        tx.poll_wanted(&mut rig.layer, &mut rig.device.link, 0, 0),
        Ok(false)
    );
    assert!(tx.is_idle());
    assert_eq!(tx.stats().dropped_no_subs, 1);

    // Subscriber arrives -> demand == 1.
    rig.send(&Demand {
        handle: 11,
        subscribers: 1,
        request: Bytes(&[]),
    });

    // Submit delta 11, emit only chunk 0 (keep link occupied to test busy-link check too!).
    tx.submit(hdr11, 26_000_000, &d11).expect("submit d11");
    assert_eq!(
        tx.poll_wanted(&mut rig.layer, &mut rig.device.link, 0, 0),
        Ok(true)
    );
    // Link is now busy (not drained yet): poll returns Ok(false) with 0 busy_drops!
    assert!(!rig.device.link.is_free());
    assert_eq!(
        tx.poll_wanted(&mut rig.layer, &mut rig.device.link, 0, 0),
        Ok(false)
    );
    assert!(!tx.is_idle());

    // Deliver chunk 0 of delta 11 to RX.
    let f0 = rig.drain();
    assert_eq!(f0.len(), 1);
    let s0: Sample<'_> = f0[0].body();
    assert_eq!(rx.push_chunk(s0.payload.0), MediaRxEvent::Pending);
    assert!(rx.is_in_progress());

    // Preempt in-flight delta 11 on TX with newer delta 12 -> stale_preempted == 1!
    let hdr12 = MediaFrameHeader::delta(12, 10, 160, 120, *b"BTC4", 42_000, d11.len() as u32);
    tx.submit(hdr12, 42_000_000, &d11).expect("submit d12");
    assert_eq!(tx.stats().stale_preempted, 1);

    // RX receives delta 12 chunks -> preempts partial delta 11, triggers resync, skips delta 12.
    while tx
        .poll_wanted(&mut rig.layer, &mut rig.device.link, 0, 0)
        .expect("poll")
    {
        for f in rig.drain() {
            let s: Sample<'_> = f.body();
            assert_eq!(
                rx.push_chunk(s.payload.0),
                MediaRxEvent::Dropped(MediaDropReason::AwaitingKeyframe)
            );
        }
    }
    assert!(rx.need_keyframe());
    assert_eq!(rx.stats().gap_resyncs, 1);
    assert_eq!(rx.stats().deltas_skipped_awaiting_keyframe, 1);

    // Keyframe 13 immediately resyncs RX!
    let mut kf13 = [0_u8; 1024];
    fill_pattern(&mut kf13, 13);
    let hdr13 = MediaFrameHeader::keyframe(13, 160, 120, *b"BTC4", 58_000, kf13.len() as u32);
    tx.submit(hdr13, 58_000_000, &kf13).expect("submit kf13");
    let mut resynced = false;
    while tx
        .poll_wanted(&mut rig.layer, &mut rig.device.link, 0, 0)
        .expect("poll")
    {
        for f in rig.drain() {
            let s: Sample<'_> = f.body();
            if let MediaRxEvent::Frame { header, payload } = rx.push_chunk(s.payload.0) {
                assert_eq!(header, hdr13);
                assert_eq!(payload, kf13.as_slice());
                resynced = true;
            }
        }
    }
    assert!(resynced && !rx.need_keyframe() && rx.last_keyframe_id() == Some(13));

    // Reconnect resets RX cleanly back to need_keyframe.
    rig.device.reset();
    rig.connect();
    rx.sync_session(rig.device.link.session());
    assert!(rx.need_keyframe());
}

#[test]
fn frame_stream_steady_state_allocates_nothing() {
    let mut rig = open_rig();
    let mut tx = FrameStreamTx::<2048>::new(CHUNK_CAP);
    let mut rx = FrameStreamRx::<2048>::new();
    rx.sync_session(rig.device.link.session());

    let mut payload = [0xAB_u8; 1200];
    fill_pattern(&mut payload, 0x33);
    let mut raw_frame = [0_u8; TX];
    let mut wire_frame = [0_u8; TX + 32];
    let mut fid = 1_u32;

    orion_measure::harness::assert_steady_no_allocs("frame stream steady state", 3, 40, || {
        let hdr =
            MediaFrameHeader::keyframe(fid, 160, 120, *b"BTC4", u64::from(fid) * 16_666, 1200);
        tx.submit_with(hdr, u64::from(fid) * 16_666_000, |dst| {
            for (to, from) in dst.iter_mut().zip(payload) {
                *to = from;
            }
            Some(())
        })
        .expect("submit_with");
        let mut got = false;
        while tx
            .poll(&mut rig.layer, &mut rig.device.link, 0, 0)
            .expect("poll")
        {
            let n = rig.device.transmit(&mut wire_frame);
            assert!(n > 0);
            let mut dec = orion_wire::StreamDecoder::<TX>::new();
            let mut seen = false;
            for &byte in &wire_frame[..n] {
                if let Ok(Some(frame)) = dec.push(byte) {
                    let mut r = orion_device_core::codec::Reader::new(frame.payload());
                    let (_h, _f, _t, _fl, bytes) = (
                        r.u32().unwrap(),
                        r.u16().unwrap(),
                        r.varint().unwrap(),
                        r.u8().unwrap(),
                        r.bytes().unwrap(),
                    );
                    raw_frame[..bytes.len()].copy_from_slice(bytes);
                    if let MediaRxEvent::Frame { header, .. } =
                        rx.push_chunk(&raw_frame[..bytes.len()])
                    {
                        assert_eq!(header.frame_id, fid);
                        got = true;
                    }
                    seen = true;
                }
            }
            assert!(seen);
        }
        assert!(got);
        fid = fid.wrapping_add(1);
    });
}
