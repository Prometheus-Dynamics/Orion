//! History for a subscriber without a ring: a cursor that ends among samples of the same time
//! carries on exactly, another boot's cursor is served as none and marked, and what is
//! missing (no longer kept, or left out for room) is marked on the first sample sent.

use std::time::Duration;

use orion_msg_topics::{Opened, Sample, SampleFlags, Subscribe};
use orion_types::{SampleTime, TopicRef};
use orion_wire::{Bytes, Decode, kind};

use super::outbound::{Client, LIMIT, board, run};

/// One sample as a subscriber got it: field, number, time, from history, truncated.
type Got = (u16, u32, u64, bool, bool);

/// What a subscriber asks of history.
#[derive(Clone, Copy, Default)]
struct Ask {
    back_ms: u32,
    count: u32,
    after: u64,
    after_n: u32,
    boot: u64,
}

async fn publish(
    client: &mut Client,
    handle: u32,
    field: u16,
    number: u32,
    time: u64,
    size: usize,
) {
    let mut payload = vec![0_u8; size.max(4)];
    payload[..4].copy_from_slice(&number.to_le_bytes());
    client
        .send(&Sample {
            handle,
            field,
            time: SampleTime::from_nanos(time),
            flags: SampleFlags::NONE,
            payload: Bytes(&payload),
        })
        .await;
}

async fn subscribe(client: &mut Client, ask: Ask) -> u32 {
    client
        .send(&Subscribe {
            topic: TopicRef {
                node: None,
                topic: "counter".parse().expect("name"),
            },
            request: Bytes(&[]),
            max_held: 0,
            max_hold_ms: 0,
            back_ms: ask.back_ms,
            count: ask.count,
            after: SampleTime::from_nanos(ask.after),
            after_n: ask.after_n,
            boot: ask.boot,
        })
        .await;
    loop {
        let (kind, payload) = client.next().await;
        if kind == kind::TOPIC_OPENED {
            let opened = Opened::decode(&payload).expect("opened");
            assert!(!opened.shared_memory);
            assert_eq!(opened.boot, orion_broker::boot_id());
            return opened.handle;
        }
    }
}

/// The next sample, or `None` if none comes for a while.
async fn next(client: &mut Client, handle: u32) -> Option<Got> {
    let wait = Duration::from_millis(300);
    tokio::time::timeout(wait, async {
        loop {
            let (kind, payload) = client.next().await;
            if kind == kind::TOPIC_SAMPLE {
                let sample = Sample::decode(&payload).expect("sample");
                assert_eq!(sample.handle, handle);
                let number = u32::from_le_bytes(sample.payload.0[..4].try_into().expect("four"));
                return (
                    sample.field,
                    number,
                    sample.time.as_nanos(),
                    sample.flags.has(SampleFlags::HISTORY),
                    sample.flags.has(SampleFlags::TRUNCATED),
                );
            }
        }
    })
    .await
    .ok()
}

/// Every sample sent until none comes for a while.
async fn all(client: &mut Client, handle: u32) -> Vec<Got> {
    let mut got = Vec::new();
    while let Some(sample) = next(client, handle).await {
        got.push(sample);
    }
    got
}

/// Lets what was sent reach the ring.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(60)).await;
}

fn here() -> u64 {
    orion_broker::boot_id()
}

#[test]
fn a_cursor_among_samples_of_one_time_carries_on_with_none_twice_and_none_missing() {
    run(async {
        let (board, _outbound) = board();
        let mut publisher = Client::open(&board).await;
        let handle = publisher.declare().await;
        // Three at time 100, across both fields, then two at 200.
        for (field, number, time) in [
            (0, 1, 100),
            (1, 2, 100),
            (0, 3, 100),
            (1, 4, 200),
            (0, 5, 200),
        ] {
            publish(&mut publisher, handle, field, number, time, 8).await;
        }
        settle().await;

        // It has the first two at 100: it is sent the third, then those at 200.
        let mut reader = Client::open(&board).await;
        let ask = Ask {
            after: 100,
            after_n: 2,
            boot: here(),
            ..Ask::default()
        };
        let theirs = subscribe(&mut reader, ask).await;
        assert_eq!(
            all(&mut reader, theirs).await,
            [
                (0, 3, 100, true, false),
                (1, 4, 200, true, false),
                (0, 5, 200, true, false)
            ]
        );
        // Then live, unmarked.
        publish(&mut publisher, handle, 1, 6, 300, 8).await;
        assert_eq!(
            next(&mut reader, theirs).await,
            Some((1, 6, 300, false, false))
        );

        // One that has everything at 200 is sent nothing from history.
        let mut caught_up = Client::open(&board).await;
        let ask = Ask {
            after: 300,
            after_n: 1,
            boot: here(),
            ..Ask::default()
        };
        let theirs = subscribe(&mut caught_up, ask).await;
        assert_eq!(next(&mut caught_up, theirs).await, None);
    });
}

#[test]
fn a_cursor_from_another_boot_is_served_as_none_and_marked_truncated() {
    run(async {
        let (board, _outbound) = board();
        let mut publisher = Client::open(&board).await;
        let handle = publisher.declare().await;
        for number in 1..=4 {
            publish(
                &mut publisher,
                handle,
                0,
                number,
                u64::from(number) * 100,
                8,
            )
            .await;
        }
        settle().await;
        let mut reader = Client::open(&board).await;
        let ask = Ask {
            after: 300,
            after_n: 1,
            boot: 9,
            ..Ask::default()
        };
        let theirs = subscribe(&mut reader, ask).await;
        assert_eq!(
            all(&mut reader, theirs).await,
            [
                (0, 1, 100, true, true),
                (0, 2, 200, true, false),
                (0, 3, 300, true, false),
                (0, 4, 400, true, false)
            ]
        );
    });
}

#[test]
fn a_window_past_what_the_ring_keeps_is_marked_truncated() {
    run(async {
        let (board, _outbound) = board();
        let mut publisher = Client::open(&board).await;
        let handle = publisher.declare().await;
        // 200 of one field: the ring keeps the newest of them.
        for number in 1..=200 {
            publish(&mut publisher, handle, 0, number, u64::from(number), 8).await;
        }
        settle().await;

        // After 10: what came after it is no longer all there.
        let mut reader = Client::open(&board).await;
        let ask = Ask {
            after: 10,
            after_n: 1,
            boot: here(),
            ..Ask::default()
        };
        let theirs = subscribe(&mut reader, ask).await;
        let got = all(&mut reader, theirs).await;
        let first = got.first().expect("some of it").1;
        assert!(first > 11, "the ring kept from {first}");
        let numbers: Vec<u32> = got.iter().map(|got| got.1).collect();
        assert_eq!(numbers, (first..=200).collect::<Vec<_>>());
        assert!(got[0].4, "the first is marked");
        assert!(got.iter().all(|got| got.3) && got[1..].iter().all(|got| !got.4));

        // After one the ring still has: nothing missing, nothing marked.
        let mut reader = Client::open(&board).await;
        let ask = Ask {
            after: 190,
            after_n: 1,
            boot: here(),
            ..Ask::default()
        };
        let theirs = subscribe(&mut reader, ask).await;
        let got = all(&mut reader, theirs).await;
        let numbers: Vec<u32> = got.iter().map(|got| got.1).collect();
        assert_eq!(numbers, (191..=200).collect::<Vec<_>>());
        assert!(got.iter().all(|got| got.3 && !got.4));

        // A count past what the ring keeps of the field.
        let mut reader = Client::open(&board).await;
        let ask = Ask {
            count: 1000,
            ..Ask::default()
        };
        let theirs = subscribe(&mut reader, ask).await;
        let got = all(&mut reader, theirs).await;
        assert_eq!(got.last().map(|got| got.1), Some(200));
        assert!(got[0].4 && got[1..].iter().all(|got| !got.4));
    });
}

#[test]
fn history_past_what_may_wait_keeps_the_newest_and_is_marked_truncated() {
    run(async {
        let (board, outbound) = board();
        let mut publisher = Client::open(&board).await;
        let handle = publisher.declare().await;
        for number in 1..=60 {
            publish(&mut publisher, handle, 0, number, u64::from(number), 1024).await;
        }
        settle().await;
        let sent_before = outbound.counters().sent;
        let mut reader = Client::open(&board).await;
        let ask = Ask {
            count: 60,
            ..Ask::default()
        };
        let theirs = subscribe(&mut reader, ask).await;
        let got = all(&mut reader, theirs).await;
        // As many of the newest as fit, in order, the first marked.
        let fit = LIMIT / (1024 + 32);
        assert!(
            got.len() <= fit && got.len() + 4 >= fit,
            "{} sent",
            got.len()
        );
        let first = got[0].1;
        let numbers: Vec<u32> = got.iter().map(|got| got.1).collect();
        assert_eq!(numbers, (first..=60).collect::<Vec<_>>());
        assert!(got[0].4 && got[1..].iter().all(|got| !got.4));
        assert_eq!(outbound.counters().sent - sent_before, got.len() as u64);
        // And then live.
        publish(&mut publisher, handle, 0, 61, 61, 1024).await;
        assert_eq!(
            next(&mut reader, theirs).await,
            Some((0, 61, 61, false, false))
        );
    });
}
