//! Every topic under a prefix, as one session's other subscribers and its reconnects see it.
//! Naming and reading across the network is the facade's test (`tests/under.rs` there): its
//! board carries samples over.

#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use orion_connect::{Client, Options, Session};
use orion_topics::{Publisher, Topics, TopicsUnder, Under};
use shm_ring::SampleTime;

use crate::topics::{ANGLE, Board, angle, decl, topics};

/// What a watch said, owned.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    Appeared(String),
    Gone(String),
    Sample(String, f64),
}

/// Reads `under` until `done` says what was seen is enough, for up to five seconds.
#[track_caller]
fn read_until(under: &mut TopicsUnder, done: impl Fn(&[Seen]) -> bool) -> Vec<Seen> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen = Vec::new();
    while !done(&seen) {
        assert!(Instant::now() < deadline, "only saw {seen:?}");
        match under.next() {
            Under::Appeared(name) => seen.push(Seen::Appeared(name.to_owned())),
            Under::Gone(name) => seen.push(Seen::Gone(name.to_owned())),
            Under::Sample(name, sample) => {
                seen.push(Seen::Sample(name.to_owned(), angle(sample).0))
            }
            Under::Lost(name, lost) => panic!("lost {lost} of {name}"),
            Under::Empty => {
                under.wait(Duration::from_millis(50)).expect("wait");
            }
        }
    }
    seen
}

fn has(seen: &[Seen], what: &Seen) -> bool {
    seen.contains(what)
}

fn appeared(name: &str) -> Seen {
    Seen::Appeared(name.to_owned())
}

fn sample(name: &str, value: f64) -> Seen {
    Seen::Sample(name.to_owned(), value)
}

fn publish(publisher: &mut Publisher, value: f64) {
    publisher
        .publish(ANGLE, SampleTime::from_nanos(1), &value.to_le_bytes())
        .expect("publish");
}

/// Waits until `publisher` has `count` subscribers.
fn until_subscribers(publisher: &mut Publisher, count: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while publisher.subscribers() != count {
        assert!(
            Instant::now() < deadline,
            "{} subscribers, not {count}",
            publisher.subscribers()
        );
        publisher.poll().expect("poll");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Says whether `left` still has its one subscriber once the comm core has taken in all that
/// `program` sent: an answer to a subscribe on the same session comes after it. On the board a
/// subscriber reads its ring whatever the comm core thinks, so reading alone would not show it.
fn still_subscribed(program: &Topics, left: &mut Publisher) {
    let _after = program.subscribe("sync.point", &[]).expect("subscribe");
    left.poll().expect("poll");
    assert_eq!(
        left.subscribers(),
        1,
        "the comm core ended the subscription"
    );
}

/// One session subscribed to a topic directly and through a watch: the comm core keeps one
/// subscription a session, so ending either leaves the other, and ending both ends it.
#[test]
fn a_direct_subscriber_and_a_watch_on_one_topic_each_outlive_the_other() {
    let board = Board::start("under-both");
    let arm = topics(&board.local(), "arm");
    let mut left = arm.declare(&decl("arm.left")).expect("declare");
    let program = topics(&board.local(), "program");

    // The direct subscriber ends first: the watch still reads.
    let direct = program.subscribe("arm.left", &[]).expect("subscribe");
    let mut under = program.watch("arm.").expect("watch");
    read_until(&mut under, |seen| has(seen, &appeared("arm.left")));
    until_subscribers(&mut left, 1);
    drop(direct);
    publish(&mut left, 1.0);
    let seen = read_until(&mut under, |seen| !seen.is_empty());
    assert_eq!(seen, [sample("arm.left", 1.0)]);
    still_subscribed(&program, &mut left);

    // The watch ends first: the direct subscriber still reads.
    let mut direct = program.subscribe("arm.left", &[]).expect("subscribe");
    drop(under);
    publish(&mut left, 2.0);
    assert!(direct.wait(Duration::from_secs(5)).expect("wait"));
    let mut values = Vec::new();
    while let shm_ring::Next::Sample(sample) = direct.next() {
        values.push(angle(sample).0);
    }
    assert_eq!(values.last(), Some(&2.0), "{values:?}");
    still_subscribed(&program, &mut left);

    // The last one ends the subscription.
    drop(direct);
    until_subscribers(&mut left, 0);
}

/// A comm core with no memory of the session, after a reconnect: the watch is asked for
/// again, and its topics are read as before, with nothing named twice.
#[test]
fn a_watch_is_asked_for_again_after_a_reconnect() {
    let board = Board::start("under-reconnect");
    let arm = topics(&board.local(), "arm");
    let mut left = arm.declare(&decl("arm.left")).expect("declare");
    let client = Client::new(
        Session::connect(&board.local(), "dashboard", Options::default()).expect("connect"),
    );
    let watcher = Topics::new(&client);
    let mut under = watcher.watch("arm.").expect("watch");
    read_until(&mut under, |seen| has(seen, &appeared("arm.left")));

    client
        .session(|session| session.reconnect(|_| true))
        .expect("reconnect");
    watcher.restore().expect("restore");
    until_subscribers(&mut left, 1);
    let mut right = arm.declare(&decl("arm.right")).expect("declare");
    let named = read_until(&mut under, |seen| has(seen, &appeared("arm.right")));
    until_subscribers(&mut right, 1);
    publish(&mut left, 1.0);
    publish(&mut right, 2.0);
    let seen = read_until(&mut under, |seen| {
        has(seen, &sample("arm.left", 1.0)) && has(seen, &sample("arm.right", 2.0))
    });
    assert!(
        !has(&named, &appeared("arm.left")) && !has(&seen, &appeared("arm.left")),
        "named twice: {named:?} {seen:?}"
    );
}
