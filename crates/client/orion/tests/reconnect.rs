//! Desktop network reconnect stability tests:
//! - multiple subscribers to the same topic on one network session recover across board restart
//! - `TopicsUnder` prefix watches reconcile vanished topics (`Under::Gone`) and receive post-reconnect topics
//! - abrupt publisher disconnect allows immediate re-declare without `AlreadyExists`

#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use orion::topics::{FieldId, Next, OnSubscribe, SampleTime, Status, TopicDecl, Under};
use orion::{Address, Orion, fields};
use orion_scratch::Scratch;
use orion_stubs::{Board, Security};

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn declare_float(orion: &Orion, name: &str) -> orion::topics::Publisher {
    orion
        .declare(&TopicDecl {
            name,
            fields: &fields![val: Float],
            history: 16,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare")
}

#[test]
fn network_multiple_subscribers_and_watch_recover_after_restart() {
    let dir = Scratch::new("orion-net-reconnect");
    let mut board = Board::start_in(dir.path(), Security::Off, None);
    let port = board.network().port();
    let on_board = Address::Local(board.socket().to_owned());
    let network: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("network address");

    let producer = Orion::connect(&on_board, "producer").expect("producer");
    let mut kept_pub = declare_float(&producer, "bench.kept");
    let _gone_pub = declare_float(&producer, "bench.gone");

    // One desktop TCP client opens TWO subscribers to the SAME topic AND a prefix watch.
    let desktop = Orion::connect(&network, "desktop").expect("desktop");
    let mut sub_a = desktop.subscribe("bench.kept").expect("sub_a");
    let mut sub_b = desktop.subscribe("bench.kept").expect("sub_b");
    let mut watch = desktop.watch("bench.").expect("watch");

    until("both subscribers live before restart", || {
        let _ = desktop.pump(Duration::from_millis(10));
        sub_a.status() == Status::Live && sub_b.status() == Status::Live
    });
    let mut initial_appeared = Vec::new();
    until("watch saw both initial topics", || {
        match watch.next() {
            Under::Appeared(name) => initial_appeared.push(name.to_owned()),
            Under::Empty => {
                let _ = watch.wait(Duration::from_millis(10));
            }
            _ => {}
        }
        initial_appeared.iter().any(|n| n == "bench.kept")
            && initial_appeared.iter().any(|n| n == "bench.gone")
    });

    // Wait for broker to know of subscriber before publishing.
    until("publisher sees subscriber", || {
        kept_pub.poll().expect("poll");
        kept_pub.subscribers() >= 1
    });
    kept_pub
        .publish(
            FieldId(0),
            SampleTime::from_nanos(1),
            &1.5_f64.to_le_bytes(),
        )
        .expect("publish before restart");

    let mut got_a = None;
    let mut got_b = None;
    until("both subscribers read pre-restart sample", || {
        let _ = desktop.pump(Duration::from_millis(10));
        while let Next::Sample(s) = sub_a.next() {
            got_a = Some(f64::from_le_bytes(s.payload.try_into().expect("f64")));
        }
        while let Next::Sample(s) = sub_b.next() {
            got_b = Some(f64::from_le_bytes(s.payload.try_into().expect("f64")));
        }
        got_a == Some(1.5) && got_b == Some(1.5)
    });

    // Restart the board on the same TCP port; only `bench.kept` returns (not `bench.gone`).
    drop(_gone_pub);
    drop(kept_pub);
    drop(producer);
    board.stop();

    let board = Board::start_in(dir.path(), Security::Off, Some(port));
    let on_board = Address::Local(board.socket().to_owned());
    let producer = Orion::connect(&on_board, "producer-2").expect("producer-2");
    let mut kept_pub = declare_float(&producer, "bench.kept");

    // Reconnect the desktop client: both subscribers and the prefix watch must recover cleanly.
    desktop.reconnect(|_| true).expect("reconnect desktop");

    until("both subscribers live after reconnect", || {
        let _ = desktop.pump(Duration::from_millis(10));
        sub_a.status() == Status::Live && sub_b.status() == Status::Live
    });
    until("new publisher sees reconnected subscriber", || {
        kept_pub.poll().expect("poll");
        kept_pub.subscribers() >= 1
    });

    // Publish post-reconnect sample and declare a brand-new topic under `bench.`.
    kept_pub
        .publish(
            FieldId(0),
            SampleTime::from_nanos(2),
            &9.25_f64.to_le_bytes(),
        )
        .expect("publish after restart");
    let _added_pub = declare_float(&producer, "bench.added");

    let mut after_a = None;
    let mut after_b = None;
    until("both subscribers read post-reconnect sample", || {
        let _ = desktop.pump(Duration::from_millis(10));
        while let Next::Sample(s) = sub_a.next() {
            after_a = Some(f64::from_le_bytes(s.payload.try_into().expect("f64")));
        }
        while let Next::Sample(s) = sub_b.next() {
            after_b = Some(f64::from_le_bytes(s.payload.try_into().expect("f64")));
        }
        after_a == Some(9.25) && after_b == Some(9.25)
    });

    let mut saw_gone = false;
    let mut saw_added = false;
    until(
        "watch reconciles vanished topic and announces new topic",
        || {
            match watch.next() {
                Under::Gone("bench.gone") => saw_gone = true,
                Under::Appeared("bench.added") => saw_added = true,
                Under::Empty => {
                    let _ = watch.wait(Duration::from_millis(10));
                }
                _ => {}
            }
            saw_gone && saw_added
        },
    );
}

#[test]
fn abrupt_tcp_publisher_drop_allows_immediate_redeclare() {
    let board = Board::start("orion-fast-redeclare");
    let network: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("network address");

    for round in 0..5 {
        let client = Orion::connect(&network, "flaky-pub").expect("connect");
        let mut pub_handle = declare_float(&client, "bench.flaky");
        pub_handle
            .publish(
                FieldId(0),
                SampleTime::from_nanos(round + 1),
                &(round as f64).to_le_bytes(),
            )
            .expect("publish");
        // Drop abruptly without withdrawing; server must clean up promptly.
        drop(pub_handle);
        drop(client);
    }
}
