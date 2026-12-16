//! A subscriber dropped ends its subscription at the comm core, unless another subscriber of
//! the same session holds the same topic: the comm core keeps one subscription a session.

#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use orion_connect::{Client, Options, Session};
use orion_topics::{Publisher, Topics};
use shm_ring::{Next, SampleTime};

use crate::topics::{ANGLE, Board, angle, decl, topics};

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

/// Says whether `left` has `count` subscribers once the comm core has taken in all that
/// `program` sent: the answer to a subscribe on the same session comes after it. On the board a
/// subscriber reads its ring whatever the comm core thinks, so reading alone would not show it.
fn after_all_sent(program: &Topics, left: &mut Publisher, count: u32) {
    let _after = program.subscribe("sync.point", &[]).expect("subscribe");
    left.poll().expect("poll");
    assert_eq!(left.subscribers(), count, "subscribers of arm.left");
}

#[test]
fn two_subscribers_of_one_session_each_outlive_the_other_and_the_last_ends_it() {
    let board = Board::start("dropped-two");
    let arm = topics(&board.local(), "arm");
    let mut left = arm.declare(&decl("arm.left")).expect("declare");
    let program = topics(&board.local(), "program");

    let first = program.subscribe("arm.left", &[]).expect("subscribe");
    let mut second = program.subscribe("arm.left", &[]).expect("subscribe");
    until_subscribers(&mut left, 1);
    drop(first);
    after_all_sent(&program, &mut left, 1);
    left.publish(ANGLE, SampleTime::from_nanos(1), &2.0_f64.to_le_bytes())
        .expect("publish");
    assert!(second.wait(Duration::from_secs(5)).expect("wait"));
    let mut values = Vec::new();
    while let Next::Sample(sample) = second.next() {
        values.push(angle(sample).0);
    }
    assert_eq!(values.last(), Some(&2.0), "{values:?}");

    // The last one ends the subscription.
    drop(second);
    until_subscribers(&mut left, 0);
}

/// A subscriber dropped is not subscribed again by `restore` after a reconnect.
#[test]
fn a_dropped_subscriber_is_not_restored_after_a_reconnect() {
    let board = Board::start("dropped-restore");
    let arm = topics(&board.local(), "arm");
    let mut left = arm.declare(&decl("arm.left")).expect("declare");
    let client = Client::new(
        Session::connect(&board.local(), "program", Options::default()).expect("connect"),
    );
    let program = Topics::new(&client);
    let dropped = program.subscribe("arm.left", &[]).expect("subscribe");
    until_subscribers(&mut left, 1);
    drop(dropped);
    until_subscribers(&mut left, 0);

    client
        .session(|session| session.reconnect(|_| true))
        .expect("reconnect");
    program.restore().expect("restore");
    after_all_sent(&program, &mut left, 0);
}
