//! Device subscriptions against a host played by the test, which reads and writes every body
//! with the general codec: so what the device writes and reads by hand matches any host.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig, Sent};
use orion_device_topics::{
    Field, FieldType, Heard, RETRY_MS, Request, Sample as ReceivedSample, SampleFlags,
    SubscribeSpec, SubscriptionHeard, SubscriptionState, Subscriptions, TopicSpec, TopicStatus,
    Topics,
};
use orion_msg_session::Refusal;
use orion_msg_topics::{
    Declare, Opened, Sample, Subscribe, TopicState as WireTopicState, TopicStatus as WireStatus,
};
use orion_wire::types::SampleTime;
use orion_wire::{Bytes, FrameView, List};

const TX: usize = 320;
type SubRig = Rig<Subscriptions<2>, 256, TX>;

static SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("control.gain"),
    SubscribeSpec::on("vision", "targets").with_request(b"rate=30"),
];

fn poll(subs: &mut Subscriptions<2>, link: &mut Link<TX>, now: u32) {
    subs.poll(link, now);
}

fn handle(subs: &mut Subscriptions<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", subs.handle(frame))
}

fn rig() -> SubRig {
    Rig::new(Subscriptions::new(&SUBS), Drive { poll, handle })
}

fn opened(rig: &mut SubRig, req: &Sent, handle: u32) {
    rig.send(&Opened {
        request_seq: req.seq(),
        handle,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
}

fn open() -> SubRig {
    let mut rig = rig();
    let reqs = rig.drain();
    assert_eq!(reqs.len(), 2);
    opened(&mut rig, &reqs[0], 20);
    opened(&mut rig, &reqs[1], 21);
    rig
}

#[test]
fn a_session_subscribes_to_every_topic_as_the_host_reads_it() {
    let mut rig = rig();
    let sent = rig.drain();
    assert_eq!(sent.len(), 2);

    let first: Subscribe<'_> = sent[0].body();
    assert_eq!(first.topic.node, None);
    assert_eq!(first.topic.topic.as_str(), "control.gain");
    assert_eq!(first.request, Bytes(b""));
    assert_eq!((first.max_held, first.max_hold_ms), (0, 0));

    let second: Subscribe<'_> = sent[1].body();
    assert_eq!(
        second.topic.node.as_ref().map(|n| n.as_str()),
        Some("vision")
    );
    assert_eq!(second.topic.topic.as_str(), "targets");
    assert_eq!(second.request, Bytes(b"rate=30"));
    assert_eq!((second.max_held, second.max_hold_ms), (0, 0));

    assert_eq!(
        rig.layer.state(0),
        Some(SubscriptionState::Subscribing(Request::Asked {
            seq: sent[0].seq(),
            at_ms: 1,
        }))
    );
    assert_eq!(rig.layer.status(0), None);
}

#[test]
fn samples_arrive_with_typed_helpers_after_declare_and_open() {
    let mut rig = rig();
    let reqs = rig.drain();

    // The broker sends `TOPIC_DECLARE` ahead of `TOPIC_OPENED`; subscriptions ignore it.
    rig.send(&Declare {
        topic: "control.gain".parse().expect("name"),
        fields: List::new(&[]),
        history: 2,
        expiry_ms: 0,
        max_payload: 64,
        on_subscribe: orion_msg_topics::OnSubscribe::Latest,
    });
    assert_eq!(rig.last_heard(), Some("Other"));

    opened(&mut rig, &reqs[0], 20);
    assert_eq!(rig.last_heard(), Some("Open { topic: 0 }"));
    assert_eq!(
        rig.layer.state(0),
        Some(SubscriptionState::Subscribed {
            handle: 20,
            status: TopicStatus::Live,
        })
    );
    assert_eq!(rig.layer.status(0), Some(TopicStatus::Live));

    let cases: [(&[u8], u16, SampleFlags); 4] = [
        (&12.5_f64.to_le_bytes(), 0, SampleFlags::NONE),
        (&(-42_i64).to_le_bytes(), 1, SampleFlags::NONE),
        (&[1], 2, SampleFlags::OTHERS_DEPEND),
        (b"hello", 3, SampleFlags::NONE),
    ];
    for (i, &(payload, field, flags)) in cases.iter().enumerate() {
        let time_ns = 1_000 + i as u64;
        rig.send(&Sample {
            handle: 20,
            field,
            time: SampleTime::from_nanos(time_ns),
            flags,
            payload: Bytes(payload),
        });
        let want = SubscriptionHeard::Sample(ReceivedSample {
            topic: 0,
            field,
            time_ns,
            flags,
            payload,
        });
        assert_eq!(rig.last_heard(), Some(format!("{want:?}").as_str()));
    }

    // Typed decoders on `Sample`.
    fn make(payload: &[u8]) -> ReceivedSample<'_> {
        ReceivedSample {
            topic: 0,
            field: 0,
            time_ns: 0,
            flags: SampleFlags::NONE,
            payload,
        }
    }
    assert_eq!(make(&12.5_f64.to_le_bytes()).as_f64(), Some(12.5));
    assert_eq!(make(&[1, 2]).as_f64(), None);
    assert_eq!(make(&(-42_i64).to_le_bytes()).as_i64(), Some(-42));
    assert_eq!(make(&[0]).as_bool(), Some(false));
    assert_eq!(make(&[1]).as_bool(), Some(true));
    assert_eq!(make(&[2]).as_bool(), None);
    assert_eq!(make(b"ok").as_str(), Some("ok"));
    assert_eq!(make(&[0xFF]).as_str(), None);

    // A sample for an unknown handle is left for another layer.
    rig.send(&Sample {
        handle: 999,
        field: 0,
        time: SampleTime::from_nanos(1),
        flags: SampleFlags::NONE,
        payload: Bytes(b"x"),
    });
    assert_eq!(rig.last_heard(), Some("Other"));
}

#[test]
fn waiting_then_open_then_publisher_gone_and_resumed() {
    let mut rig = rig();
    let reqs = rig.drain();

    // Nobody declared the topic yet: broker answers with `TOPIC_STATE(Waiting)`.
    rig.send(&WireTopicState {
        request_seq: reqs[0].seq(),
        handle: 30,
        status: WireStatus::Waiting,
    });
    assert_eq!(
        rig.last_heard(),
        Some("State { topic: 0, status: Waiting }")
    );
    assert_eq!(
        rig.layer.state(0),
        Some(SubscriptionState::Subscribed {
            handle: 30,
            status: TopicStatus::Waiting,
        })
    );
    // Settled: not retried while waiting for a publisher.
    opened(&mut rig, &reqs[1], 31);
    assert!(rig.run(5 * RETRY_MS).is_empty());

    // A publisher declares it: broker sends `TOPIC_OPENED` with the original `request_seq`.
    opened(&mut rig, &reqs[0], 30);
    assert_eq!(rig.last_heard(), Some("Open { topic: 0 }"));
    assert_eq!(rig.layer.status(0), Some(TopicStatus::Live));

    // Publisher leaves (`request_seq = 0`), then resumes (`request_seq = 0`).
    rig.send(&WireTopicState {
        request_seq: 0,
        handle: 30,
        status: WireStatus::PublisherGone,
    });
    assert_eq!(
        rig.last_heard(),
        Some("State { topic: 0, status: PublisherGone }")
    );
    assert_eq!(rig.layer.status(0), Some(TopicStatus::PublisherGone));

    rig.send(&WireTopicState {
        request_seq: 0,
        handle: 30,
        status: WireStatus::Live,
    });
    assert_eq!(rig.last_heard(), Some("State { topic: 0, status: Live }"));
    assert_eq!(rig.layer.status(0), Some(TopicStatus::Live));
}

#[test]
fn unanswered_subscription_retries_and_refusal_waits_for_next_session() {
    let mut rig = rig();
    let first = rig.drain();
    assert_eq!(first.len(), 2);

    rig.send(&Refusal {
        request_seq: first[1].seq(),
        code: 5,
        detail: "denied",
    });
    assert_eq!(rig.last_heard(), Some("Refused { topic: 1, code: 5 }"));
    assert_eq!(
        rig.layer.state(1),
        Some(SubscriptionState::Refused { code: 5 })
    );

    // Unanswered slot 0 retries after `RETRY_MS`; refused slot 1 does not.
    assert!(rig.run(RETRY_MS - 1).is_empty());
    let again = rig.run(1);
    assert_eq!(again.len(), 1);
    assert_eq!(
        again[0].body::<Subscribe<'_>>().topic.topic.as_str(),
        "control.gain"
    );

    // Stale answer to first seq is ignored; answer to retried seq opens it.
    opened(&mut rig, &first[0], 20);
    assert_eq!(rig.last_heard(), Some("Other"));
    opened(&mut rig, &again[0], 20);
    assert_eq!(rig.last_heard(), Some("Open { topic: 0 }"));

    // Next session clears everything and subscribes again.
    rig.quiet = true;
    rig.run(400);
    rig.quiet = false;
    rig.connect();
    assert_eq!(
        rig.layer.state(0),
        Some(SubscriptionState::Subscribing(Request::Unsent))
    );
    assert_eq!(
        rig.layer.state(1),
        Some(SubscriptionState::Subscribing(Request::Unsent))
    );
    assert_eq!(rig.drain().len(), 2);
}

#[test]
fn topics_and_subscriptions_share_one_link_without_collision() {
    static PUBS: [TopicSpec; 1] = [TopicSpec::latest(
        "control.gain",
        &[Field::new("kp", FieldType::Float, "")],
    )];
    static SUB: [SubscribeSpec; 1] = [SubscribeSpec::new("control.gain")];

    struct Both {
        pubs: Topics<1>,
        subs: Subscriptions<1>,
    }

    let mut rig: Rig<Both, 256, TX> = Rig::new(
        Both {
            pubs: Topics::new(&PUBS),
            subs: Subscriptions::new(&SUB),
        },
        Drive {
            poll: |both, link, now| {
                both.pubs.poll(link, now);
                both.subs.poll(link, now);
            },
            handle: |both, _, frame| match both.pubs.handle(frame) {
                Heard::Other => format!("sub:{:?}", both.subs.handle(frame)),
                pub_heard => format!("pub:{pub_heard:?}"),
            },
        },
    );

    let reqs = rig.drain();
    assert_eq!(reqs.len(), 2);
    // Same handle (42) for both published and subscribed topic, distinguished by `request_seq`.
    rig.send(&Opened {
        request_seq: reqs[0].seq(),
        handle: 42,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    assert_eq!(rig.last_heard(), Some("pub:Open { topic: 0 }"));

    rig.send(&Opened {
        request_seq: reqs[1].seq(),
        handle: 42,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    assert_eq!(rig.last_heard(), Some("sub:Open { topic: 0 }"));

    rig.send(&Sample {
        handle: 42,
        field: 0,
        time: SampleTime::from_nanos(77),
        flags: SampleFlags::NONE,
        payload: Bytes(&2.5_f64.to_le_bytes()),
    });
    assert!(
        rig.last_heard()
            .is_some_and(|line| line.starts_with("sub:Sample("))
    );
}

#[test]
fn receiving_samples_allocates_nothing() {
    let mut rig = open();
    // Pre-encode one wire frame carrying a sample.
    let mut frame_buf = [0_u8; 128];
    let frame_len = orion_wire::encode_body(
        &Sample {
            handle: 20,
            field: 0,
            time: SampleTime::from_nanos(1234),
            flags: SampleFlags::NONE,
            payload: Bytes(&3.25_f64.to_le_bytes()),
        },
        1,
        &mut frame_buf,
    )
    .expect("encode");
    let mut wire = [0_u8; 160];
    let wire_len = orion_wire::encode_frame(&frame_buf[..frame_len], &mut wire).expect("cobs");
    let wire = &wire[..wire_len];

    let before = orion_measure::thread_counts().allocs;
    let mut sum = 0.0_f64;
    for _ in 0..100 {
        rig.device.receive(wire, |_, frame| {
            if let SubscriptionHeard::Sample(sample) = rig.layer.handle(frame)
                && let Some(val) = sample.as_f64()
            {
                sum += val;
            }
        });
        rig.layer.poll(&mut rig.device.link, rig.now);
    }
    assert_eq!(orion_measure::thread_counts().allocs, before);
    assert!((sum - 325.0).abs() < 1e-9);
}
