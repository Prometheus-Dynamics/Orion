//! Tests for [`EventEmitter`]: offline disconnect buffering, bounded overflow tracking
//! (`dropped_when_full`), automatic multi-batch burst-flush on `Link::session()` reconnect,
//! busy-link safety, and steady-state zero heap allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    EventBatchReader, EventEmitConfig, EventEmitter, Field, FieldType, TopicSpec, Topics,
    event_severity, event_subsystem,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView};

const TX: usize = 256;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec {
    name: "mcu.events",
    fields: &[Field::new("batch", FieldType::Bytes, "")],
    history: 32,
    expiry_ms: 0,
    max_payload: 512,
}];

fn poll(topics: &mut Topics<1>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<1>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig(with_subscriber: bool) -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 1);
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 60,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    if with_subscriber {
        rig.send(&Demand {
            handle: 60,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

#[test]
fn event_emitter_buffers_across_disconnect_tracks_overflow_and_burst_flushes_on_reconnect() {
    let mut rig = open_rig(false);
    let mut em = EventEmitter::<6>::with_config(EventEmitConfig {
        max_batch_records: 4,
        min_flush_ms: 500,
        require_subscriber: true,
    });

    // Boot event stays buffered while subscribers == 0.
    assert_eq!(
        em.record(1_000, event_severity::INFO, event_subsystem::SYSTEM, 1, 0),
        Ok(1)
    );
    assert_eq!(
        em.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 10, 10_000),
        Ok(0)
    );
    assert_eq!(em.pending(), 1);

    // Subscriber attaches -> boot event flushes immediately.
    rig.send(&Demand {
        handle: 60,
        subscribers: 1,
        request: Bytes(b""),
    });
    assert_eq!(
        em.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 20, 20_000),
        Ok(1)
    );
    let f = rig.drain();
    assert_eq!(f.len(), 1);
    let s: Sample<'_> = f[0].body();
    let r = EventBatchReader::new(s.payload.0).unwrap();
    assert_eq!((r.total_count(), r.dropped_when_full()), (1, 0));
    let recs: Vec<_> = r.collect();
    assert_eq!(recs[0].seq, 1);

    // Simulate USB disconnect: link resets, 8 offline faults occur into a 6-slot ring -> 2 dropped!
    rig.device.reset();
    for i in 0..8_u32 {
        let sev = if i == 7 {
            event_severity::FATAL
        } else {
            event_severity::ERROR
        };
        let _ = em
            .record(
                10_000 + u64::from(i) * 100,
                sev,
                event_subsystem::OTA,
                (100 + i) as u16,
                i,
            )
            .unwrap();
    }
    assert_eq!(em.pending(), 6);
    assert_eq!(em.dropped_when_full(), 2);
    // Polling while disconnected keeps all 6 buffered.
    assert_eq!(
        em.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 50, 50_000),
        Ok(0)
    );
    assert_eq!(em.pending(), 6);

    // Reconnect session + re-open topic + subscriber attached.
    rig.connect();
    let declares = rig.drain();
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 61,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig.send(&Demand {
        handle: 61,
        subscribers: 1,
        request: Bytes(b""),
    });

    // Respects busy link without popping events or incrementing busy_drops.
    rig.layer
        .publish(&mut rig.device.link, 0, 0, 100, &[0_u8; 4])
        .expect("occupy");
    assert_eq!(
        em.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 100, 100_000),
        Ok(0)
    );
    assert_eq!(em.pending(), 6);
    let _ = rig.drain();

    // Burst-flush bypasses `min_flush_ms = 500` and drains all 6 events in 2 batches (4 + 2)
    // in exact ascending `seq` order [4, 5, 6, 7, 8, 9] with dropped_when_full == 2!
    let mut got_seqs = Vec::new();
    let n1 = em
        .poll(&mut rig.layer, &mut rig.device.link, (0, 0), 100, 100_000)
        .unwrap();
    assert_eq!(n1, 4);
    let f1 = rig.drain();
    let s1: Sample<'_> = f1[0].body();
    let r1 = EventBatchReader::new(s1.payload.0).unwrap();
    assert_eq!(r1.dropped_when_full(), 2);
    got_seqs.extend(r1.map(|e| e.seq));

    let n2 = em
        .poll(&mut rig.layer, &mut rig.device.link, (0, 0), 100, 100_000)
        .unwrap();
    assert_eq!(n2, 2);
    let f2 = rig.drain();
    let s2: Sample<'_> = f2[0].body();
    let r2 = EventBatchReader::new(s2.payload.0).unwrap();
    assert_eq!(r2.dropped_when_full(), 2);
    got_seqs.extend(r2.map(|e| e.seq));

    assert_eq!(got_seqs, vec![4, 5, 6, 7, 8, 9]);
    assert!(em.is_empty());
    let st = em.stats();
    assert_eq!(st.events_recorded, 9);
    assert_eq!(st.events_flushed, 7);
    assert_eq!(st.dropped_when_full, 2);
    assert_eq!(st.session_resets, 1);
    assert_eq!(st.reconnect_flushes, 2);
}

#[test]
fn event_emitter_steady_state_zero_allocs() {
    let mut rig = open_rig(true);
    let mut em = EventEmitter::<16>::with_config(EventEmitConfig {
        max_batch_records: 4,
        min_flush_ms: 0,
        require_subscriber: true,
    });
    let mut wire = [0_u8; TX + 32];
    let mut now = 10_u32;

    orion_measure::harness::assert_steady_no_allocs("events steady state", 4, 256, || {
        now = now.wrapping_add(5);
        let _ = em
            .record(
                u64::from(now) * 1_000,
                event_severity::WARN,
                event_subsystem::POWER,
                12,
                now,
            )
            .unwrap();
        let flushed = em
            .poll(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now,
                u64::from(now) * 1_000_000,
            )
            .unwrap();
        assert_eq!(flushed, 1);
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
                let mut br = EventBatchReader::new(bytes).unwrap();
                assert!(br.next().is_some());
            }
        }
    });
    assert!(em.is_empty());
}
