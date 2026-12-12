//! Two boards' clocks are compared in a burst of probes each second, and the probe that took
//! the least time on the way is kept: answers held up on their way back do not move the times
//! of samples from the other board, and each comparison says how sure it is.

use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use orion::topics::{Next, Status};
use orion_topic_peers::CLOCK_TOPIC;

use crate::across::{Map, Node, level, monotonic_ns, publish, read, subscribers, until};

/// How long the clock answers held up on their way back are held: what a busy path does.
const HELD: Duration = Duration::from_millis(4);

/// The left board's clock is this far ahead of the right's.
const AHEAD: u64 = 1_000_000_000;

/// A proxy to `to`. Everything passes as it is, but of the clock answers coming back, all
/// but one in eight are held [`HELD`] first.
fn holding_proxy(to: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    let answers = Arc::new(AtomicU64::new(0));
    std::thread::spawn(move || {
        for near in listener.incoming() {
            let (Ok(near), Ok(far)) = (near, TcpStream::connect(to)) else {
                continue;
            };
            let (_, _) = (near.set_nodelay(true), far.set_nodelay(true));
            let (mut from_near, mut to_far) = (
                near.try_clone().expect("clone"),
                far.try_clone().expect("clone"),
            );
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut from_near, &mut to_far);
            });
            let answers = answers.clone();
            let (mut from_far, mut to_near) = (far, near);
            std::thread::spawn(move || {
                // A plain connection: the node's one status byte, then frames, each after
                // its length.
                let mut status = [0_u8; 1];
                if from_far.read_exact(&mut status).is_err() || to_near.write_all(&status).is_err()
                {
                    return;
                }
                let mut length = [0_u8; 4];
                let mut frame = vec![0_u8; 256 * 1024];
                loop {
                    if from_far.read_exact(&mut length).is_err() {
                        return;
                    }
                    let Some(frame) = frame.get_mut(..u32::from_le_bytes(length) as usize) else {
                        return;
                    };
                    if from_far.read_exact(frame).is_err() {
                        return;
                    }
                    let answer = orion_wire::frame::decode(frame)
                        .is_ok_and(|view| view.kind() == orion_wire::kind::TIME_REPLY);
                    if answer && answers.fetch_add(1, Ordering::Relaxed) % 8 != 3 {
                        std::thread::sleep(HELD);
                    }
                    if to_near.write_all(&length).is_err() || to_near.write_all(frame).is_err() {
                        return;
                    }
                }
            });
        }
    });
    address
}

/// One comparison as the clock topic tells it.
#[derive(Debug, Default)]
struct Compared {
    node: String,
    offset_ns: i64,
    delay_ns: i64,
    spread_ns: i64,
    probes: i64,
}

#[test]
fn answers_held_up_on_their_way_back_do_not_move_sample_times() {
    let map = Map::default();
    let left = Node::start("burst", "left", &map, AHEAD, None);
    let right = Node::start("burst", "right", &map, 0, None);
    // The left board reaches the right through the proxy.
    let proxy = holding_proxy(right.network);
    map.0
        .lock()
        .expect("lock")
        .insert("right".parse().expect("name"), proxy);
    let sensor = right.connect("sensor");
    let mut level = level(&sensor, "tank.level");
    let far = left.connect("dashboard");
    let mut reading = far.subscribe("right/tank.level").expect("subscribe");
    until("the far subscriber has the topic", || {
        reading.wait(Duration::from_millis(10)).expect("wait");
        reading.status() == Status::Live
    });
    until("the publisher knows of it", || subscribers(&mut level) == 1);
    let mut clock = far
        .subscribe(CLOCK_TOPIC)
        .expect("subscribe to the clock topic");

    // A second for the first comparisons, then two seconds of samples stamped on the right
    // board and read on the left, moved by what the comparison found. A comparison that took
    // a held-up answer would be wrong by half the hold.
    std::thread::sleep(Duration::from_secs(1));
    let until_then = Instant::now() + Duration::from_secs(2);
    let mut worst = 0_i128;
    while Instant::now() < until_then {
        let stamped = monotonic_ns();
        publish(&mut level, stamped, 1.0);
        let (arrived, _) = read(&mut reading, 1)[0];
        let off_by = i128::from(arrived) - i128::from(stamped) - i128::from(AHEAD);
        if off_by.abs() > worst.abs() {
            worst = off_by;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        worst.abs() < (HELD / 4).as_nanos() as i128,
        "a sample time was moved {worst} ns away from the difference between the clocks: an \
         answer held up {HELD:?} was taken"
    );

    // Each comparison is on the clock topic, a second apart, with how sure it is.
    let mut seen: BTreeMap<u64, Compared> = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while seen.values().filter(|compared| compared.probes > 0).count() < 3 {
        assert!(
            Instant::now() < deadline,
            "only {} comparisons: {seen:?}",
            seen.len()
        );
        clock.wait(Duration::from_millis(50)).expect("wait");
        while let Next::Sample(sample) = clock.next() {
            let compared = seen.entry(sample.time.as_nanos()).or_default();
            let int = || i64::from_le_bytes(sample.payload.try_into().expect("an int"));
            match sample.field.0 {
                0 => compared.node = String::from_utf8_lossy(sample.payload).into_owned(),
                1 => compared.offset_ns = int(),
                2 => compared.delay_ns = int(),
                3 => compared.spread_ns = int(),
                4 => compared.probes = int(),
                other => panic!("field {other}"),
            }
        }
    }
    let times: Vec<u64> = seen.keys().copied().collect();
    for pair in times.windows(2) {
        let apart = Duration::from_nanos(pair[1] - pair[0]);
        assert!(
            apart > Duration::from_millis(500) && apart < Duration::from_secs(3),
            "comparisons {apart:?} apart"
        );
    }
    for compared in seen.values().filter(|compared| compared.probes > 0) {
        assert_eq!(compared.node, "right");
        assert_eq!(compared.probes, 8, "{compared:?}");
        // The quick probe was kept, and its offset is within half its delay of the truth.
        assert!(compared.delay_ns < HELD.as_nanos() as i64, "{compared:?}");
        let off_by = (compared.offset_ns - AHEAD as i64).abs();
        assert!(
            off_by <= compared.delay_ns / 2 + 1,
            "off by {off_by} ns: {compared:?}"
        );
        // The held-up probes were half the hold away from it: the spread tells it.
        assert!(
            compared.spread_ns > (HELD / 4).as_nanos() as i64,
            "{compared:?}"
        );
    }
}
