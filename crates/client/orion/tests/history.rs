//! History for a subscriber: what was published before it subscribed, sent first and marked,
//! then what is published from then on, with nothing lost or sent twice at the seam; and,
//! after a reconnect, what it missed while it was away, from its cursor.

#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use orion::topics::{Back, FieldId, HISTORY, Next, SampleTime, Status, TRUNCATED, TopicDecl};
use orion::{Address, Orion, fields};
use orion_stubs::Board;

const WAIT: Duration = Duration::from_secs(10);

fn level(sensor: &Orion) -> orion::topics::Publisher {
    sensor
        .declare(&TopicDecl {
            name: "tank.level",
            fields: &fields![litres: Float "l"],
            history: 64,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare")
}

/// Publishes `value`, now.
fn publish(level: &mut orion::topics::Publisher, value: u32) {
    level
        .publish(
            FieldId(0),
            SampleTime::now(),
            &f64::from(value).to_le_bytes(),
        )
        .expect("publish");
}

/// Reads `n` samples, waiting for them: each value, and whether it came from history and
/// whether it was marked truncated.
fn read(reading: &mut orion::topics::Subscriber, n: usize) -> Vec<(u32, bool, bool)> {
    let deadline = Instant::now() + WAIT;
    let mut got = Vec::new();
    while got.len() < n {
        assert!(Instant::now() < deadline, "only {got:?}");
        match reading.next() {
            Next::Sample(sample) => {
                let value = f64::from_le_bytes(sample.payload.try_into().expect("float"));
                got.push((
                    value as u32,
                    sample.flags.has(HISTORY),
                    sample.flags.has(TRUNCATED),
                ));
            }
            Next::Empty => {
                reading.wait(Duration::from_millis(50)).expect("wait");
            }
            Next::Skipped(lost) => panic!("lost {lost}"),
        }
    }
    got
}

/// Nothing more arrives for a while.
fn quiet(reading: &mut orion::topics::Subscriber) {
    reading.wait(Duration::from_millis(200)).expect("wait");
    assert!(matches!(reading.next(), Next::Empty), "more arrived");
}

fn values(got: &[(u32, bool, bool)]) -> Vec<u32> {
    got.iter().map(|(value, _, _)| *value).collect()
}

#[test]
fn a_subscriber_across_the_network_is_sent_history_then_live_and_carries_on_after_a_reconnect() {
    let board = Board::start("history-network");
    let on_board = Address::Local(board.socket().to_owned());
    let network: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");
    let sensor = Orion::connect(&on_board, "sensor").expect("connect");
    let mut level = level(&sensor);
    for value in 1..=10 {
        publish(&mut level, value);
    }

    // What was published in the last ten seconds, marked as history, oldest first; then
    // what is published from now on, unmarked. Nothing twice, nothing missing.
    let dashboard = Orion::connect(&network, "dashboard").expect("connect");
    let back = Back {
        within: Duration::from_secs(10),
        ..Back::default()
    };
    let mut reading = dashboard
        .subscribe_back("tank.level", &back)
        .expect("subscribe");
    assert_eq!(reading.status(), Status::Live);
    let history = read(&mut reading, 10);
    assert_eq!(values(&history), (1..=10).collect::<Vec<_>>());
    assert!(
        history
            .iter()
            .all(|&(_, history, truncated)| history && !truncated)
    );
    for value in 11..=12 {
        publish(&mut level, value);
    }
    assert_eq!(
        read(&mut reading, 2),
        [(11, false, false), (12, false, false)]
    );
    quiet(&mut reading);

    // It reads no further for a while, and loses its connection. Coming back it is sent what
    // it had not read, from where it was: from history, then live, once each.
    for value in 13..=15 {
        publish(&mut level, value);
    }
    std::thread::sleep(Duration::from_millis(100));
    let cursor = reading.cursor().expect("a cursor");
    dashboard.reconnect(|_| true).expect("reconnect");
    let missed = read(&mut reading, 3);
    assert_eq!(values(&missed), [13, 14, 15]);
    assert!(
        missed
            .iter()
            .all(|&(_, history, truncated)| history && !truncated)
    );
    publish(&mut level, 16);
    assert_eq!(read(&mut reading, 1), [(16, false, false)]);
    quiet(&mut reading);
    assert!(reading.cursor().expect("a cursor").time > cursor.time);

    // A subscriber that asks for nothing from history is sent nothing from it.
    let plain = Orion::connect(&network, "plain").expect("connect");
    let mut now_on = plain.subscribe("tank.level").expect("subscribe");
    publish(&mut level, 17);
    assert_eq!(read(&mut now_on, 1), [(17, false, false)]);
    quiet(&mut now_on);

    // A count: the newest of the field, as many as asked.
    let counted = Orion::connect(&network, "counted").expect("connect");
    let back = Back {
        count: 3,
        ..Back::default()
    };
    let mut newest = counted
        .subscribe_back("tank.level", &back)
        .expect("subscribe");
    assert_eq!(
        read(&mut newest, 3),
        [(15, true, false), (16, true, false), (17, true, false)]
    );
    quiet(&mut newest);
}

#[test]
fn a_subscriber_on_the_board_starts_at_what_it_asked_for_in_the_ring() {
    let board = Board::start("history-board");
    let on_board = Address::Local(board.socket().to_owned());
    let sensor = Orion::connect(&on_board, "sensor").expect("connect");
    let mut level = level(&sensor);
    let old = SampleTime::from_nanos(SampleTime::now().as_nanos() - 60_000_000_000);
    level
        .publish(FieldId(0), old, &0.0_f64.to_le_bytes())
        .expect("publish");
    for value in 1..=4 {
        publish(&mut level, value);
    }
    let dashboard = Orion::connect(&on_board, "dashboard").expect("connect");
    let back = Back {
        within: Duration::from_secs(10),
        ..Back::default()
    };
    let mut reading = dashboard
        .subscribe_back("tank.level", &back)
        .expect("subscribe");
    // The ring's own samples, as they are: the one a minute old passed over.
    assert_eq!(values(&read(&mut reading, 4)), [1, 2, 3, 4]);
    publish(&mut level, 5);
    assert_eq!(values(&read(&mut reading, 1)), [5]);
    quiet(&mut reading);
}

/// Everything `ask` gets from `topic` until nothing more comes: each value and its flags.
/// What one subscriber got: each sample's value and flags, in order.
type Got = Vec<(u32, u8)>;

fn asked(at: &Address, name: &str, topic: &str, ask: &Back) -> Got {
    let orion = Orion::connect(at, name).expect("connect");
    let mut reading = orion.subscribe_back(topic, ask).expect("subscribe");
    let deadline = Instant::now() + WAIT;
    let mut got = Vec::new();
    let mut quiet_since = Instant::now();
    while quiet_since.elapsed() < Duration::from_millis(300) {
        assert!(
            Instant::now() < deadline,
            "{topic} {ask:?}: still coming, {got:?}"
        );
        match reading.next() {
            Next::Sample(sample) => {
                let value = f64::from_le_bytes(sample.payload.try_into().expect("float"));
                got.push((value as u32, sample.flags.0 & (HISTORY.0 | TRUNCATED.0)));
                quiet_since = Instant::now();
            }
            Next::Empty => {
                reading.wait(Duration::from_millis(50)).expect("wait");
            }
            Next::Skipped(lost) => panic!("lost {lost}"),
        }
    }
    got
}

/// The same asks on the board's socket and across the network get the same samples with the
/// same marks: one rule picks them (`orion-backfill`), whichever way the subscriber came in.
#[test]
fn the_same_ask_gets_the_same_history_on_the_board_and_across_the_network() {
    let board = Board::start("history-both");
    let on_board = Address::Local(board.socket().to_owned());
    let network: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");
    let sensor = Orion::connect(&on_board, "sensor").expect("connect");
    let mut level = level(&sensor);
    let now = SampleTime::now().as_nanos();
    let at = |value: u32, time: u64| {
        let bytes = f64::from(value).to_le_bytes();
        (value, SampleTime::from_nanos(time), bytes)
    };
    // A minute old; five now; three at one time and one after it.
    let mut samples = vec![at(0, now - 60_000_000_000)];
    samples.extend((1..=5).map(|value| at(value, now + u64::from(value))));
    let tie = now + 1_000;
    samples.extend((6..=8).map(|value| at(value, tie)));
    samples.push(at(9, tie + 1));
    for (_, time, bytes) in &samples {
        level.publish(FieldId(0), *time, bytes).expect("publish");
    }
    // A short ring that went round: it keeps the newest four of ten.
    let short = sensor
        .declare(&TopicDecl {
            name: "tank.short",
            fields: &fields![litres: Float "l"],
            history: 4,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare");
    let mut short = short;
    for value in 1..=10 {
        publish(&mut short, value);
    }

    // The board's boot, as a subscriber's cursor carries it.
    let boot = {
        let orion = Orion::connect(&on_board, "boot").expect("connect");
        let ask = Back {
            count: 1,
            ..Back::default()
        };
        let mut one = orion.subscribe_back("tank.level", &ask).expect("subscribe");
        read(&mut one, 1);
        one.cursor().expect("a cursor").boot
    };
    let cursor = |boot| {
        Some(orion::topics::Cursor {
            time: SampleTime::from_nanos(tie),
            n: 2,
            boot,
        })
    };
    let (h, t) = (HISTORY.0, HISTORY.0 | TRUNCATED.0);
    let history =
        |values: std::ops::RangeInclusive<u32>| values.map(|v| (v, h)).collect::<Vec<_>>();
    let asks: [(&str, Back, Got); 6] = [
        (
            "tank.level",
            Back {
                within: Duration::from_secs(10),
                ..Back::default()
            },
            history(1..=9),
        ),
        (
            "tank.level",
            Back {
                count: 3,
                ..Back::default()
            },
            history(7..=9),
        ),
        (
            "tank.level",
            Back {
                after: cursor(boot),
                ..Back::default()
            },
            history(8..=9),
        ),
        (
            "tank.level",
            Back {
                after: cursor(boot ^ 1),
                ..Back::default()
            },
            [(0, t)].into_iter().chain(history(1..=9)).collect(),
        ),
        (
            "tank.short",
            Back {
                count: 6,
                ..Back::default()
            },
            [(7, t)].into_iter().chain(history(8..=10)).collect(),
        ),
        (
            "tank.short",
            Back {
                within: Duration::from_secs(10),
                ..Back::default()
            },
            [(7, t)].into_iter().chain(history(8..=10)).collect(),
        ),
    ];
    for (n, (topic, ask, expected)) in asks.iter().enumerate() {
        let here = asked(&on_board, &format!("board-{n}"), topic, ask);
        let there = asked(&network, &format!("network-{n}"), topic, ask);
        assert_eq!(
            here, there,
            "{topic} {ask:?}: the board's socket, then the network"
        );
        assert_eq!(&here, expected, "{topic} {ask:?}");
    }
}
