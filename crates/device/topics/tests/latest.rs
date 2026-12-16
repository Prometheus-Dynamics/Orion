//! Tests for [`LatestQueue`]: latest-wins coalescing, bounded drop-oldest eviction, fair FIFO
//! draining across multiple topics, demand-aware `flush_wanted`, zero `busy_drops`, and zero
//! steady-state heap allocations.

use orion_device_core::{Link, SendError};
use orion_device_host::{Drive, Rig, Sent};
use orion_device_topics::{
    Field, FieldType, LatestQueue, LatestStats, SampleFlags, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 320;
type TopicRig = Rig<Topics<3>, 256, TX>;

static SPECS: [TopicSpec; 3] = [
    TopicSpec::latest("telem.a", &[Field::new("v", FieldType::Bytes, "")]),
    TopicSpec::latest("telem.b", &[Field::new("v", FieldType::Bytes, "")]),
    TopicSpec::latest("telem.c", &[Field::new("v", FieldType::Bytes, "")]),
];

fn poll(topics: &mut Topics<3>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<3>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn rig_open(count: usize) -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 3);
    for (i, d) in declares.iter().take(count).enumerate() {
        rig.send(&Opened {
            request_seq: d.seq(),
            handle: 10 + i as u32,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
    }
    rig
}

#[test]
fn latest_queue_coalesces_in_place_preserves_fifo_order_and_never_causes_busy_drops() {
    let mut rig = rig_open(3);
    let mut q = LatestQueue::<3, 64>::new();
    assert!(q.is_empty());
    assert_eq!(q.capacity(), 3);
    assert_eq!(q.max_payload(), 64);

    // Oversized payload is rejected cleanly without mutating the queue.
    assert_eq!(q.push(0, 0, 1, &[0_u8; 65]), Err(SendError::TooLarge));
    assert!(q.is_empty());

    // Push topic 0, then topic 1, then overwrite topic 0 twice while link is occupied by a burst.
    assert_eq!(q.push(0, 0, 10, b"a1"), Ok(false));
    assert_eq!(q.push(1, 0, 20, b"b1"), Ok(false));
    assert_eq!(q.push(0, 0, 30, b"a2"), Ok(true));
    assert_eq!(q.push(0, 0, 40, b"a3"), Ok(true));
    assert_eq!(q.len(), 2);
    assert_eq!(q.stats().coalesced, 2);
    assert_eq!(q.stats().evicted, 0);

    // Occupy `link` with a large burst sample: `flush_one` must return Ok(false) with zero error.
    rig.layer
        .publish(&mut rig.device.link, 2, 0, 5, &[0xAA; 128])
        .expect("occupy link");
    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(false));
    let burst_frames = rig.drain();
    assert_eq!(burst_frames.len(), 1);
    assert_eq!(burst_frames[0].body::<Sample<'_>>().handle, 12);

    // Draining now emits topic 0 FIRST (kept its FIFO slot despite coalescing!) with its latest
    // payload `a3` at `time_ns = 40`, followed by topic 1 (`b1`).
    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(true));
    let first: Vec<Sent> = rig.drain();
    let s0: Sample<'_> = first[0].body();
    assert_eq!(
        (s0.handle, s0.time.as_nanos(), s0.payload),
        (10, 40, Bytes(b"a3"))
    );

    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(true));
    let second: Vec<Sent> = rig.drain();
    let s1: Sample<'_> = second[0].body();
    assert_eq!(
        (s1.handle, s1.time.as_nanos(), s1.payload),
        (11, 20, Bytes(b"b1"))
    );

    assert!(q.is_empty());
    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(false));
    assert_eq!(
        q.stats(),
        LatestStats {
            sent: 2,
            coalesced: 2,
            evicted: 0,
        }
    );
}

#[test]
fn latest_queue_evicts_oldest_distinct_slot_when_full_and_skips_unopened_topics() {
    // Only topics 0 and 1 are opened; topic 2 is still Declaring.
    let mut rig = rig_open(2);
    let mut q = LatestQueue::<2, 32>::new();

    // Push topic 2 (still Declaring) then topic 0 (Open): topic 0 must not be head-of-line blocked.
    assert_eq!(q.push(2, 0, 1, b"pending-c"), Ok(false));
    assert_eq!(q.push(0, 0, 2, b"ready-a"), Ok(false));
    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(true));
    let sent = rig.drain();
    assert_eq!(sent[0].body::<Sample<'_>>().handle, 10);
    assert_eq!(q.len(), 1);

    // Fill all 2 slots with distinct topics (2 and 0), then push topic 1 -> oldest (topic 2) evicted.
    assert_eq!(q.push(0, 0, 3, b"a"), Ok(false));
    assert_eq!(q.push_flagged(1, 0, (4, SampleFlags(0x01)), b"b"), Ok(true));
    assert_eq!(q.stats().evicted, 1);
    assert_eq!(q.len(), 2);

    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(true));
    let s0 = rig.drain();
    assert_eq!(s0[0].body::<Sample<'_>>().handle, 10);

    assert_eq!(q.flush_one(&mut rig.layer, &mut rig.device.link), Ok(true));
    let s1 = rig.drain();
    let sample1: Sample<'_> = s1[0].body();
    assert_eq!(sample1.handle, 11);
    assert_eq!(sample1.flags, SampleFlags(0x01));
    assert_eq!(sample1.payload, Bytes(b"b"));
}

#[test]
fn latest_queue_flush_wanted_drops_unsubscribed_samples_and_allocates_nothing() {
    let mut rig = rig_open(3);
    // Only topic 1 (handle 11) has a subscriber.
    rig.send(&Demand {
        handle: 11,
        subscribers: 1,
        request: Bytes(&[]),
    });

    let mut q = LatestQueue::<4, 64>::new();
    let mut seq = 0_u64;
    let mut sent_total = 0_u32;
    let mut out = [0_u8; 256];

    orion_measure::harness::assert_steady_no_allocs("latest queue steady state", 32, 2_048, || {
        seq += 1;
        let payload = seq.to_le_bytes();
        let _ = q.push(0, 0, seq, &payload); // unsubscribed -> dropped by flush_wanted
        let _ = q.push(1, 0, seq, &payload); // subscribed -> emitted
        if q.flush_wanted(&mut rig.layer, &mut rig.device.link) == Ok(true) {
            sent_total += 1;
        }
        while rig.device.transmit(&mut out) != 0 {}
    });

    assert!(sent_total > 2_000);
    assert_eq!(q.stats().sent, sent_total);
    assert_eq!(q.len(), 0);
}

#[test]
fn publish_or_push_sends_direct_when_free_and_stages_when_busy_or_unopened() {
    let mut rig = rig_open(1);
    assert!(rig.layer.is_open(0));
    assert!(!rig.layer.is_open(1));
    let mut q = LatestQueue::<2, 32>::new();

    // Free + open -> direct zero-copy send into link (returns Ok(true)).
    assert_eq!(
        q.publish_or_push(
            &mut rig.layer,
            &mut rig.device.link,
            0,
            0,
            (10, SampleFlags::NONE),
            b"direct"
        ),
        Ok(true)
    );
    assert!(q.is_empty());
    assert_eq!(q.stats().sent, 1);

    // Link now busy -> stages into queue without incrementing busy_drops (returns Ok(false)).
    assert_eq!(
        q.publish_or_push(
            &mut rig.layer,
            &mut rig.device.link,
            0,
            0,
            (20, SampleFlags::NONE),
            b"staged"
        ),
        Ok(false)
    );
    assert_eq!(q.len(), 1);

    // Drain direct frame -> link is free again.
    let direct = rig.drain();
    assert_eq!(direct[0].body::<Sample<'_>>().payload, Bytes(b"direct"));

    // Next publish_or_push sends direct AND coalesces the stale staged sample.
    assert_eq!(
        q.publish_or_push(
            &mut rig.layer,
            &mut rig.device.link,
            0,
            0,
            (30, SampleFlags::NONE),
            b"freshest"
        ),
        Ok(true)
    );
    assert!(q.is_empty());
    assert_eq!(q.stats().coalesced, 1);
    let freshest = rig.drain();
    assert_eq!(freshest[0].body::<Sample<'_>>().payload, Bytes(b"freshest"));

    // Unopened topic stages cleanly.
    assert_eq!(
        q.publish_or_push(
            &mut rig.layer,
            &mut rig.device.link,
            1,
            0,
            (40, SampleFlags::NONE),
            b"wait-open"
        ),
        Ok(false)
    );
    assert_eq!(q.len(), 1);
}
