//! `topic publish --rate`: a steady source, each sample stamped as it goes.

#![cfg(target_os = "linux")]

use std::time::Duration;

use orion::Roles;
use orion_stubs::Board;

use crate::verbs::{connect, ctl, run};

#[test]
fn topic_publish_at_a_rate_publishes_again_for_as_long_as_it_holds() {
    let board = Board::start("ctl-rate");
    let reader = connect(board.socket(), "reader", Roles::CLIENT);
    let socket = board.socket().display().to_string();
    let publishing = std::thread::spawn(move || {
        run(&format!(
            "--address {socket} topic publish bench.paced v:float=1.5 --rate 200 --hold 1000"
        )
        .split_whitespace()
        .map(str::to_owned)
        .collect::<Vec<_>>())
    });
    let mut paced = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while paced.is_none() {
        assert!(std::time::Instant::now() < deadline, "the topic never came");
        paced = reader.subscribe("bench.paced").ok();
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut paced = paced.expect("subscribed");
    // Each sample its own time, one after another.
    let mut times = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while times.len() < 20 {
        assert!(
            std::time::Instant::now() < deadline,
            "{} samples",
            times.len()
        );
        let _ = paced.wait(Duration::from_millis(50)).expect("wait");
        while let orion::topics::Next::Sample(sample) = paced.next() {
            times.push(sample.time);
        }
    }
    assert!(times.windows(2).all(|w| w[0] < w[1]), "{times:?}");
    let (code, out, err) = publishing.join().expect("published");
    assert_eq!((code, err.as_str()), (0, ""));
    let count: u64 = out
        .lines()
        .nth(1)
        .and_then(|line| line.strip_prefix("published "))
        .and_then(|rest| rest.split(' ').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("{out}"));
    assert!((150..=201).contains(&count), "{out}");
    let (code, _, err) = ctl(&board, "topic publish bench.paced v:float=1 --rate 0");
    assert_eq!(
        (code, err.lines().next()),
        (2, Some("orion: --rate needs a number above 0"))
    );
}
