//! A session to another node, and the security switch turned while it is up.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use orion_dial::{Dialer, MustBePinned};
use orion_peer_links::{Heard, PeerLinks};
use orion_scratch::Scratch;
use orion_stubs::Board;
use orion_types::NodeName;

/// The next thing heard.
fn heard(links: &mut PeerLinks) -> Heard {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(heard) = links.take().into_iter().next() {
            return heard;
        }
        assert!(Instant::now() < deadline, "nothing heard");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_session_made_with_security_off_ends_when_it_is_on_and_comes_back_when_it_is_off() {
    let board = Board::start("peer");
    let node: NodeName = "board".parse().expect("name");
    let dir = Scratch::new("peer-links");
    let check = MustBePinned::new(false);
    let dialer = Dialer {
        me: "me".parse().expect("name"),
        keys_dir: dir.to_path_buf(),
        check: check.clone(),
        timeout: Duration::from_secs(5),
    };
    let mut links = PeerLinks::new(dialer, &[]).expect("links");
    let address = format!("127.0.0.1:{}", board.network().port());
    links.want(&BTreeMap::from([(node.clone(), address)]));
    assert_eq!(heard(&mut links), Heard::Up(node.clone()));

    // On: no file pins that node, so the session ends and none is made in its place.
    check.turn(true);
    assert_eq!(heard(&mut links), Heard::Down(node.clone()));
    std::thread::sleep(Duration::from_secs(2));
    assert!(links.take().is_empty());
    assert!(!links.up(&node));

    check.turn(false);
    assert_eq!(heard(&mut links), Heard::Up(node));
}
