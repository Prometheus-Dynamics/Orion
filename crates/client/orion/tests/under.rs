//! Every topic under a prefix, on the board and across the network: each named as it is
//! declared, before or after the watch, and as its publisher goes and comes back; and the
//! samples of all of them, each with its topic's name, through one wait.

#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use orion::topics::{FieldId, Publisher, SampleTime, TopicDecl, TopicsUnder, Under};
use orion::{Address, Orion, fields};
use orion_stubs::Board;

/// What a watch said, owned.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    Appeared(String),
    Gone(String),
    Sample(String, f64),
}

fn appeared(name: &str) -> Seen {
    Seen::Appeared(name.to_owned())
}

fn sample(name: &str, value: f64) -> Seen {
    Seen::Sample(name.to_owned(), value)
}

/// Reads `under` until `done` says what was seen is enough, for up to ten seconds.
#[track_caller]
fn read_until(under: &mut TopicsUnder, done: impl Fn(&[Seen]) -> bool) -> Vec<Seen> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen = Vec::new();
    while !done(&seen) {
        assert!(Instant::now() < deadline, "only saw {seen:?}");
        match under.next() {
            Under::Appeared(name) => seen.push(appeared(name)),
            Under::Gone(name) => seen.push(Seen::Gone(name.to_owned())),
            Under::Sample(name, got) => {
                let value = f64::from_le_bytes(got.payload.try_into().expect("eight bytes"));
                seen.push(sample(name, value));
            }
            Under::Lost(name, lost) => panic!("lost {lost} of {name}"),
            Under::Empty => {
                under.wait(Duration::from_millis(50)).expect("wait");
            }
        }
    }
    seen
}

fn declare(orion: &Orion, name: &str) -> Publisher {
    orion
        .declare(&TopicDecl {
            name,
            fields: &fields![angle: Float "rad"],
            history: 16,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare")
}

fn publish(publisher: &mut Publisher, value: f64) {
    publisher
        .publish(FieldId(0), SampleTime::from_nanos(1), &value.to_le_bytes())
        .expect("publish");
}

/// Waits until `publisher` has a subscriber, then takes in what the comm core sent with it:
/// what carries samples across the network is rung by the publisher, which is told its bell
/// in the same turn as the count changes.
fn until_subscribed(publisher: &mut Publisher) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while publisher.subscribers() == 0 {
        assert!(Instant::now() < deadline, "never heard of the subscriber");
        publisher.poll().expect("poll");
        std::thread::sleep(Duration::from_millis(1));
    }
    let settle = Instant::now() + Duration::from_millis(300);
    while Instant::now() < settle {
        publisher.poll().expect("poll");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The test, wherever the watching program is.
fn watch_from(board: &Board, watches: &Address) {
    let on_board = Address::Local(board.socket().to_owned());
    let arm = Orion::connect(&on_board, "arm").expect("connect");
    // One topic before the watch, one between, and one after the names that are not under it.
    let mut left = declare(&arm, "arm.left");
    let dashboard = Orion::connect(watches, "dashboard").expect("connect");
    let mut under = dashboard.watch("arm.").expect("watch");
    let mut right = declare(&arm, "arm.right");
    let mut armour = declare(&arm, "armour.x");
    let mut pump = declare(&arm, "pump.y");
    let mut wrist = declare(&arm, "arm.wrist");
    let seen = read_until(&mut under, |seen| seen.len() >= 3);
    for name in ["arm.left", "arm.right", "arm.wrist"] {
        assert!(seen.contains(&appeared(name)), "{name} in {seen:?}");
    }
    for publisher in [&mut left, &mut right, &mut wrist] {
        until_subscribed(publisher);
    }

    // Samples of each, with the topic they are of.
    publish(&mut armour, 9.0);
    publish(&mut pump, 9.0);
    publish(&mut left, 1.0);
    publish(&mut right, 2.0);
    publish(&mut wrist, 3.0);
    let seen = read_until(&mut under, |seen| seen.len() >= 3);
    for (name, value) in [("arm.left", 1.0), ("arm.right", 2.0), ("arm.wrist", 3.0)] {
        assert!(seen.contains(&sample(name, value)), "{name} in {seen:?}");
    }
    assert_eq!(under.names().count(), 3);
    assert!(!under.truncated());

    // A publisher that goes is named gone; one declared again is named again, and read.
    right.withdraw().expect("withdraw");
    let seen = read_until(&mut under, |seen| !seen.is_empty());
    assert_eq!(seen, [Seen::Gone("arm.right".to_owned())]);
    let again = Orion::connect(&on_board, "arm-again").expect("connect");
    let mut right = declare(&again, "arm.right");
    let seen = read_until(&mut under, |seen| !seen.is_empty());
    assert_eq!(seen, [appeared("arm.right")]);
    until_subscribed(&mut right);
    publish(&mut right, 4.0);
    let seen = read_until(&mut under, |seen| !seen.is_empty());
    assert_eq!(seen, [sample("arm.right", 4.0)]);

    // Nothing was ever said of `armour.x` or `pump.y`.
    assert!(!under.wait(Duration::from_millis(200)).expect("wait"));
    assert!(matches!(under.next(), Under::Empty));
}

#[test]
fn a_watch_on_the_board_names_and_reads_every_topic_under_a_prefix() {
    let board = Board::start("under-board");
    let on_board = Address::Local(board.socket().to_owned());
    watch_from(&board, &on_board);
}

#[test]
fn a_watch_across_the_network_names_and_reads_every_topic_under_a_prefix() {
    let board = Board::start("under-network");
    let network: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");
    watch_from(&board, &network);
}
