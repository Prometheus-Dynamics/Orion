//! One session, the same calls, wherever the comm core is: the same test on the board's
//! socket, on the network plain and signed, and over a link.

#![cfg(target_os = "linux")]

use crate::common;

use common::*;
use orion_connect::{Address, ClientError, Roles};
use orion_measure::thread_counts;
use orion_msg_session::RejectReason;
use orion_scratch::Scratch;

// The counting allocator is the binary's, set once in tests/all.rs.

/// The test every kind of address runs.
pub(crate) fn exercise(mut session: Session, descriptors: bool) {
    let welcomed = session.welcomed().clone();
    assert_eq!(
        (welcomed.node.as_str(), welcomed.heartbeat),
        ("board", HEARTBEAT)
    );
    assert!(welcomed.max_frame >= 512 && welcomed.session > 0);
    assert_eq!(session.passes_descriptors(), descriptors);

    // A request and its answer.
    assert_eq!(who(&mut session, &[1, 2, 3]), "board");

    // Nothing to read is nothing, after the wait and not before.
    let before = Instant::now();
    assert!(
        session
            .next(Duration::from_millis(30))
            .expect("next")
            .is_none()
    );
    assert!(before.elapsed() >= Duration::from_millis(30));

    // The session outlives many heartbeats with nothing said by the program: `next` keeps it.
    let quiet = HEARTBEAT * 8;
    let before = Instant::now();
    while before.elapsed() < quiet {
        assert!(
            session
                .next(Duration::from_millis(50))
                .expect("the session is kept")
                .is_none()
        );
    }
    assert_eq!(who(&mut session, &[4]), "board");

    // Requests and answers allocate nothing once the session is up.
    for round in 0..50_u8 {
        who(&mut session, &[round]);
    }
    let before = thread_counts();
    for round in 0..500_u32 {
        let seq = session
            .send(&Identify {
                nonce: Bytes(&round.to_le_bytes()),
            })
            .expect("send");
        let answer = session.answer(seq, kind::IDENTITY).expect("an answer");
        assert_eq!(answer.kind(), kind::IDENTITY);
    }
    let allocated = thread_counts().since(before);
    assert_eq!(allocated.allocs, 0, "{allocated:?} in 500 requests");

    // A frame of the limit is sent; one byte more is refused here, not sent, saying its size
    // and the limit.
    let limit = session.frame_limit();
    assert_eq!(limit, welcomed.max_frame as usize);
    let mut big = vec![0_u8; limit];
    while orion_wire::body_frame_len(&Identify { nonce: Bytes(&big) }) > limit {
        big.pop();
    }
    assert_eq!(
        orion_wire::body_frame_len(&Identify { nonce: Bytes(&big) }),
        limit
    );
    session
        .send(&Identify { nonce: Bytes(&big) })
        .expect("a frame of the limit");
    big.push(0);
    let refused = session
        .send(&Identify { nonce: Bytes(&big) })
        .expect_err("one byte over");
    assert!(
        matches!(refused, ClientError::TooLarge { size, limit: said } if size == limit + 1 && said == limit),
        "{refused:?}"
    );
    assert_eq!(
        refused.to_string(),
        format!(
            "too large: {} bytes against a limit of {limit}, the largest frame both sides agreed to",
            limit + 1
        )
    );
    assert_eq!(who(&mut session, &[5]), "board");
}

#[test]
fn the_same_calls_work_on_the_boards_socket_the_network_and_a_link() {
    let mut board = Board::start("same", Security::Off);
    let local = Address::Local(board.socket.clone());
    // A plain session is not signed and has no key at hello. Asked, the node proves its key
    // over a fresh nonce, and it is kept.
    let mut session = Session::connect(&local, "tool", options(None)).expect("local");
    assert!(!session.welcomed().signed);
    assert_eq!(session.welcomed().node_key, None);
    assert_eq!(session.node_key().expect("the key"), board.key);
    assert_eq!(session.welcomed().node_key, Some(board.key));
    exercise(session, true);

    let network: Address = format!("orion+tcp://{}", board.network)
        .parse()
        .expect("address");
    exercise(
        Session::connect(&network, "tool", options(None)).expect("network"),
        false,
    );

    let link = board.link.take().expect("link");
    exercise(
        Session::over_link(link, "tool", options(None)).expect("link"),
        false,
    );
}

#[test]
fn a_signed_network_session_is_the_same_again_and_checks_who_is_there() {
    let board = Board::start("signed", Security::On);
    let me = Identity::generate();
    board
        .keys
        .lock()
        .approve_operator(me.public(), "me")
        .expect("enroll");
    let copy = || Some(Identity::from_secret(&me.secret()));
    let pinned = Address::Network {
        host: board.network.to_string(),
        key: Some(board.key),
    };
    // Signed: the key the node proved at connect is there, with no question asked.
    let session = Session::connect(&pinned, "tool", options(copy())).expect("signed");
    assert!(session.welcomed().signed);
    assert_eq!(session.welcomed().node_key, Some(board.key));
    exercise(session, false);
    // With no pin, the key proved is how a tool learns which to pin.
    let unpinned = Address::Network {
        host: board.network.to_string(),
        key: None,
    };
    let session = Session::connect(&unpinned, "tool", options(copy())).expect("unpinned");
    assert_eq!(session.welcomed().node_key, Some(board.key));
    drop(session);

    // A node that is not the one that was meant.
    let wrong = Address::Network {
        host: board.network.to_string(),
        key: Some([9; 32]),
    };
    let error = Session::connect(&wrong, "tool", options(copy())).expect_err("another node");
    // Both keys, for a tool to show: the one asked for and the one the node proved.
    match &error {
        ClientError::OtherKey { asked, answered } => {
            assert_eq!(*asked, [9; 32]);
            assert_eq!(*answered, board.key);
        }
        other => panic!("{other}"),
    }
    assert!(error.to_string().contains(&"09".repeat(32)), "{error}");
    // No key, to a node with security on.
    let open = Address::Network {
        host: board.network.to_string(),
        key: None,
    };
    let error = Session::connect(&open, "tool", options(None)).expect_err("needs a key");
    assert!(
        matches!(error, ClientError::Denied(why) if why.contains("signed session")),
        "{error}"
    );
    assert!(!error.is_lost(), "asking again does not change the answer");
    // A key the node has revoked.
    let revoked = Identity::generate();
    board.keys.lock().revoke(revoked.public()).expect("revoke");
    let error = Session::connect(&open, "tool", options(Some(revoked))).expect_err("revoked");
    assert!(matches!(error, ClientError::Denied(_)), "{error}");
    // A role this way in does not offer.
    let node_role = Options {
        roles: Roles::NODE,
        identity: copy(),
        ..Options::default()
    };
    let error = Session::connect(&open, "tool", node_role).expect_err("role");
    assert!(
        matches!(error, ClientError::Rejected(RejectReason::RoleNotOffered)),
        "{error}"
    );
}

#[test]
fn a_tool_with_a_key_signs_its_session_on_a_link() {
    let mut board = Board::start("signed-link", Security::On);
    let me = Identity::generate();
    board
        .keys
        .lock()
        .approve_operator(me.public(), "me")
        .expect("enroll");
    let copy = || Some(Identity::from_secret(&me.secret()));
    let link = board.link.take().expect("link");
    let end = || link.try_clone().expect("the link again");
    // The board's last session on the link has to be over before the next one is heard: it
    // ends when the board finds it quiet, which takes longer the busier the machine is.
    let live = board.live.clone();
    let gone = || {
        let began = std::time::Instant::now();
        while live.load(std::sync::atomic::Ordering::Relaxed) > 0 {
            assert!(
                began.elapsed() < Duration::from_secs(20),
                "the session never ended"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    };

    // Signed: the same calls, sealed, in a frame a little shorter than a plain link's.
    let session = Session::over_link(end(), "tool", options(copy())).expect("signed");
    assert!(session.welcomed().max_frame <= 8192 - 32);
    assert!(session.welcomed().signed);
    assert_eq!(session.welcomed().node_key, Some(board.key));
    exercise(session, false);
    gone();

    // A key the board revoked is told so, and the link stays the board's for the next.
    let revoked = Identity::generate();
    board.keys.lock().revoke(revoked.public()).expect("revoke");
    let error = Session::over_link(end(), "tool", options(Some(revoked))).expect_err("revoked");
    assert!(
        matches!(error, ClientError::Denied(why) if why.contains("refused this client's key")),
        "{error}"
    );

    // No key, with security on: the link's device, as before, and not signed.
    let session = Session::over_link(end(), "device", options(None)).expect("plain");
    assert!(!session.welcomed().signed);
    assert_eq!(session.welcomed().node_key, None);
    exercise(session, false);
    gone();
    // And signed again after it.
    exercise(
        Session::over_link(end(), "tool", options(copy())).expect("signed again"),
        false,
    );
}

#[test]
fn a_serial_address_names_the_key_its_board_must_prove() {
    let key = "ab".repeat(32);
    let address: Address = format!("serial:/dev/ttyACM0@921600#{key}")
        .parse()
        .expect("address");
    assert_eq!(
        address,
        Address::Serial {
            path: "/dev/ttyACM0".into(),
            baud: 921_600,
            key: Some([0xab; 32]),
        }
    );
    assert_eq!(
        address.to_string(),
        format!("serial:/dev/ttyACM0@921600#{key}")
    );
    // A key needs a signed session, and this client has none: said before any port is opened.
    let nowhere: Address = format!("serial:/nonexistent/tty#{key}")
        .parse()
        .expect("address");
    let error = Session::connect(&nowhere, "tool", options(None)).expect_err("no key");
    assert!(
        matches!(error, ClientError::Denied(why) if why.contains("signed session")),
        "{error}"
    );
}

#[test]
fn there_is_one_way_back_and_it_never_gives_up() {
    // The test owns the directory, so dropping a board before the one started in it again
    // leaves it in place.
    let scratch = Scratch::new("connect-back");
    let mut board = Board::start_in(scratch.to_path_buf(), Security::Off, None);
    let (dir, port) = (board.dir.clone(), board.network.port());
    for address in [
        Address::Local(board.socket.clone()),
        format!("orion+tcp://{}", board.network)
            .parse()
            .expect("address"),
    ] {
        let mut session = Session::connect(&address, "tool", options(None)).expect("connect");
        assert_eq!(who(&mut session, &[1]), "board");

        // The comm core goes away: the session finds out, as an error that says "lost".
        board.stop();
        let lost = loop {
            match session.next(Duration::from_millis(50)) {
                Ok(_) => {}
                Err(error) => break error,
            }
        };
        assert!(lost.is_lost(), "{lost}");

        // Nothing is there: every try fails, a short fixed time apart, for as long as asked.
        let mut tries = Vec::new();
        let gave_up = session.reconnect(|status| {
            tries.push((Instant::now(), status.failures));
            tries.len() < 5
        });
        assert!(gave_up.expect_err("nothing is there").is_lost());
        assert_eq!(
            tries
                .iter()
                .map(|(_, failures)| *failures)
                .collect::<Vec<_>>(),
            [1, 2, 3, 4, 5]
        );
        for pair in tries.windows(2) {
            let apart = pair[1].0 - pair[0].0;
            assert!(
                apart >= Duration::from_millis(240) && apart < Duration::from_millis(600),
                "{apart:?}"
            );
        }

        // It comes back at the same address: the same session is whole again.
        board = Board::start_in(dir.clone(), Security::Off, Some(port));
        session.reconnect(|_| true).expect("back");
        assert_eq!(session.reconnects(), 1);
        assert_eq!(who(&mut session, &[2]), "board");
    }

    // Nothing was ever there.
    let nowhere = Address::Local(dir.join("no-such.sock"));
    // One try says so; the obvious connect would wait for it to come.
    let error = Session::connect_once(&nowhere, "tool", options(None)).expect_err("nothing");
    assert!(error.is_lost(), "{error}");
    drop(board);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(feature = "tokio")]
#[test]
fn a_session_waits_inside_a_runtime_without_blocking_it() {
    let board = Board::start("async", Security::Off);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        for address in [
            Address::Local(board.socket.clone()),
            format!("orion+tcp://{}", board.network)
                .parse()
                .expect("address"),
        ] {
            let mut session = Session::connect(&address, "tool", options(None)).expect("connect");
            // Another task keeps turning while the session waits.
            let turning = tokio::spawn(async {
                let mut turns = 0_u32;
                let until = Instant::now() + Duration::from_millis(400);
                while Instant::now() < until {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    turns += 1;
                }
                turns
            });
            let before = Instant::now();
            assert!(
                session
                    .next_async(HEARTBEAT * 4)
                    .await
                    .expect("kept")
                    .is_none()
            );
            assert!(before.elapsed() >= HEARTBEAT * 4);
            assert!(
                turning.await.expect("task") >= 20,
                "the runtime was held up"
            );
            let seq = session
                .send(&Identify { nonce: Bytes(&[1]) })
                .expect("send");
            let answer = loop {
                if let Some(incoming) = session
                    .next_async(Duration::from_secs(2))
                    .await
                    .expect("next")
                {
                    break incoming.kind();
                }
            };
            assert_eq!(answer, kind::IDENTITY);
            let _ = seq;
        }
    });
}

/// A half of a link the program opened itself, as a blocking file.
struct Half(std::fs::File);

impl orion_connect::LinkRead for Half {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(&mut self.0, into)
    }
}

impl orion_connect::LinkWrite for Half {
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        std::io::Write::write_all(&mut self.0, bytes)
    }
}

/// The board's link, in two halves. Its reading thread is never ended here, so each board's
/// link is opened this way once.
fn halves(board: &mut Board) -> (Half, Half) {
    let link = board.link.take().expect("link");
    let write = Half(std::fs::File::from(
        link.try_clone().expect("the link again"),
    ));
    (Half(std::fs::File::from(link)), write)
}

#[test]
fn a_link_the_program_opened_in_two_halves_carries_the_same_calls() {
    // Plain.
    let mut board = Board::start("halves", Security::Off);
    let (read, write) = halves(&mut board);
    exercise(
        Session::over(read, write, None, "tool", options(None)).expect("halves"),
        false,
    );

    // Signed, and the board proves the key it was expected to have.
    let mut board = Board::start("halves-signed", Security::On);
    let me = Identity::generate();
    board
        .keys
        .lock()
        .approve_operator(me.public(), "me")
        .expect("enroll");
    let copy = || Some(Identity::from_secret(&me.secret()));
    let (read, write) = halves(&mut board);
    let session =
        Session::over(read, write, Some(board.key), "tool", options(copy())).expect("signed");
    assert!(session.welcomed().max_frame <= 8192 - 32);
    exercise(session, false);

    // Another key than the one expected: refused, with both keys.
    let mut board = Board::start("halves-other", Security::On);
    board
        .keys
        .lock()
        .approve_operator(me.public(), "me")
        .expect("enroll");
    let (read, write) = halves(&mut board);
    match Session::over(read, write, Some([9; 32]), "tool", options(copy())) {
        Err(ClientError::OtherKey { asked, answered }) => {
            assert_eq!((asked, answered), ([9; 32], board.key));
        }
        other => panic!("expected another key, got {:?}", other.err()),
    }
    // A key expected with none to sign with.
    let mut board2 = Board::start("halves-nokey", Security::On);
    let (read, write) = halves(&mut board2);
    assert!(matches!(
        Session::over(read, write, Some(board2.key), "tool", options(None)),
        Err(ClientError::Denied(_))
    ));
    let _ = std::fs::remove_dir_all(&board2.dir);
}
