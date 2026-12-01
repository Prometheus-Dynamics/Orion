//! Tests for [`SampleBatch`]: small-frame packing, flush-on-full, zero `busy_drops`,
//! demand-aware `flush_wanted`, zero-copy host [`BatchReader`] unpack, and zero steady-state
//! allocations.

use orion_device_core::{Link, SendError};
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    BatchError, BatchReader, BatchStats, Field, FieldType, PublishError, SampleBatch, SampleFlags,
    TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 384;
type TopicRig = Rig<Topics<2>, 256, TX>;

static SPECS: [TopicSpec; 2] = [
    TopicSpec::latest("telem.batch", &[Field::new("frames", FieldType::Bytes, "")]),
    TopicSpec::latest("telem.burst", &[Field::new("blob", FieldType::Bytes, "")]),
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn rig_open(count: usize) -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (i, d) in declares.iter().take(count).enumerate() {
        rig.send(&Opened {
            request_seq: d.seq(),
            handle: 20 + i as u32,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
    }
    rig
}

#[test]
fn sample_batch_packs_flushes_on_full_and_unpacks_zero_copy() {
    let mut rig = rig_open(2);
    let mut batch = SampleBatch::<256>::new();
    assert!(batch.is_empty());
    assert_eq!(batch.capacity(), 256);

    // Single record larger than capacity returns TooLarge even when empty (never loops).
    assert_eq!(batch.push(1, 0, &[0_u8; 255]), Err(BatchError::TooLarge));
    assert!(batch.is_empty());

    // Push 64-byte records until Full, flush, then continue: 256 B holds 3 × (3 hdr + 64 B) + 6 B = 207 B.
    let mut unpacked: Vec<(u16, u32, Vec<u8>)> = Vec::new();
    for i in 0_u16..10 {
        let mut payload = [0_u8; 64];
        for (k, b) in payload.iter_mut().enumerate() {
            *b = ((k as u16).wrapping_add(i * 7)) as u8;
        }
        let dt_us = u32::from(i) * 250;
        if batch.push(i, dt_us, &payload) == Err(BatchError::Full) {
            assert_eq!(
                batch.flush(
                    &mut rig.layer,
                    &mut rig.device.link,
                    0,
                    0,
                    u64::from(i) * 1_000
                ),
                Ok(true)
            );
            for frame in rig.drain() {
                let sample: Sample<'_> = frame.body();
                let wire = sample.payload.0;
                let base = wire.as_ptr() as usize;
                let end = base + wire.len();
                let reader = BatchReader::new(wire).expect("valid batch");
                assert_eq!(reader.declared(), 3);
                for rec in reader {
                    let rec = rec.expect("valid record");
                    let p = rec.payload.as_ptr() as usize;
                    assert!(p >= base && p + rec.payload.len() <= end);
                    unpacked.push((rec.tag, rec.dt_us, rec.payload.to_vec()));
                }
            }
            batch.push(i, dt_us, &payload).expect("push after flush");
        }
    }
    assert_eq!(batch.count(), 1);
    assert_eq!(
        batch.flush_flagged(
            &mut rig.layer,
            &mut rig.device.link,
            0,
            0,
            (99_000, SampleFlags(0x02))
        ),
        Ok(true)
    );
    let tail = rig.drain();
    let tail_sample: Sample<'_> = tail[0].body();
    assert_eq!(tail_sample.flags, SampleFlags(0x02));
    for rec in BatchReader::new(tail_sample.payload.0).expect("tail batch") {
        let rec = rec.expect("tail record");
        unpacked.push((rec.tag, rec.dt_us, rec.payload.to_vec()));
    }

    assert_eq!(unpacked.len(), 10);
    for (i, (tag, dt_us, data)) in unpacked.iter().enumerate() {
        assert_eq!(*tag, i as u16);
        assert_eq!(*dt_us, (i as u32) * 250);
        assert_eq!(data.len(), 64);
        assert_eq!(data[0], ((i as u16) * 7) as u8);
    }
    assert_eq!(
        batch.stats(),
        BatchStats {
            records: 10,
            batches_sent: 4,
            dropped: 0,
        }
    );
}

#[test]
fn sample_batch_respects_busy_link_declaring_topic_and_oversized_mtu() {
    // Only topic 1 is open; topic 0 is still Declaring? Open topic 0 only, keep topic 1 Declaring.
    let mut rig = rig_open(1);
    let mut batch = SampleBatch::<128>::new();
    batch.push(1, 0, b"hello").expect("push");

    // Declaring topic returns Ok(false) and preserves buffered records.
    assert_eq!(
        batch.flush(&mut rig.layer, &mut rig.device.link, 1, 0, 10),
        Ok(false)
    );
    assert_eq!(batch.count(), 1);

    // Unknown topic returns NoSuchTopic.
    assert_eq!(
        batch.flush(&mut rig.layer, &mut rig.device.link, 9, 0, 10),
        Err(PublishError::NoSuchTopic)
    );

    // Occupy link: flush returns Ok(false) with zero busy_drops and keeps records buffered.
    rig.layer
        .publish(&mut rig.device.link, 0, 0, 1, &[0xBB; 64])
        .expect("occupy link");
    assert_eq!(
        batch.flush(&mut rig.layer, &mut rig.device.link, 0, 0, 20),
        Ok(false)
    );
    assert_eq!(batch.count(), 1);
    let _ = rig.drain();

    // Link free again -> flushes cleanly.
    assert_eq!(
        batch.flush(&mut rig.layer, &mut rig.device.link, 0, 0, 20),
        Ok(true)
    );
    assert!(batch.is_empty());
    let _ = rig.drain();

    // Batch larger than TX MTU returns TooLarge and discards itself instead of wedging.
    let mut huge = SampleBatch::<512>::new();
    huge.push(1, 0, &[0xCC; 400]).expect("push");
    assert_eq!(
        huge.flush(&mut rig.layer, &mut rig.device.link, 0, 0, 30),
        Err(PublishError::Link(SendError::TooLarge))
    );
    assert!(huge.is_empty());
    assert_eq!(huge.stats().dropped, 1);
}

#[test]
fn sample_batch_flush_wanted_and_steady_state_zero_allocs() {
    let mut rig = rig_open(2);
    let mut batch = SampleBatch::<256>::new();

    // With 0 subscribers, flush_wanted discards buffered records without touching link.
    batch.push(1, 0, &[1_u8; 40]).expect("push");
    batch.push(2, 100, &[2_u8; 40]).expect("push");
    assert_eq!(
        batch.flush_wanted(&mut rig.layer, &mut rig.device.link, 0, 0, 100),
        Ok(false)
    );
    assert!(batch.is_empty());
    assert_eq!(batch.stats().dropped, 2);
    assert!(rig.drain().is_empty());

    // Subscribe to topic 0 (handle 20).
    rig.send(&Demand {
        handle: 20,
        subscribers: 1,
        request: Bytes(&[]),
    });

    let mut seq = 0_u32;
    let mut out = [0_u8; 512];
    let mut batches = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("sample batch steady state", 32, 2_048, || {
        seq = seq.wrapping_add(1);
        let rec = [seq as u8; 48];
        if batch.push(1, (seq & 0xFF) * 100, &rec) == Err(BatchError::Full) {
            if batch.flush_wanted(&mut rig.layer, &mut rig.device.link, 0, 0, u64::from(seq))
                == Ok(true)
            {
                batches += 1;
            }
            while rig.device.transmit(&mut out) != 0 {}
            let _ = batch.push(1, (seq & 0xFF) * 100, &rec);
        }
    });

    assert!(batches > 400);
    assert_eq!(batch.stats().batches_sent, batches);
}
