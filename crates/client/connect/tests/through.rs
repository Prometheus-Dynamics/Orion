//! A session with a board through a node that hears it, as a computer plugged into a
//! controller reaches a board plugged into the same controller: the session is the board's,
//! end to end, and the node in between proves nothing for it.

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::mpsc;

use orion_connect::{Address, ClientError};
use orion_keys::{Keys, KeysConfig, SharedKeys};
use orion_server::{Comm, Limits};
use orion_tcp::{PassTo, TcpCarrier, TcpOptions};

use crate::common::*;
use crate::connect::exercise;

/// A node with security off that passes connections on to the boards `boards` names, for as
/// long as the test runs. Where it listens.
fn relay(boards: Vec<(&'static str, SocketAddr)>) -> SocketAddr {
    let (ready, at) = mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        tokio::task::LocalSet::new().block_on(&runtime, async move {
            let keys = SharedKeys::new(
                Keys::open(KeysConfig::in_memory("lab"), Security::Off).expect("keys"),
            );
            let options = TcpOptions {
                security: Security::Off,
                keys: keys.clone(),
                max_frame: 64 * 1024,
                handshake: Duration::from_secs(5),
            };
            let comm = Comm::new(
                "controller".parse().expect("name"),
                Security::Off,
                Some(Rc::new(keys)),
                Limits::default(),
            );
            let to: PassTo = Rc::new(move |name: &str| {
                boards
                    .iter()
                    .filter(|(board, _)| *board == name)
                    .map(|(_, at)| *at)
                    .collect()
            });
            let carrier = TcpCarrier::bind("127.0.0.1:0".parse().expect("addr"), options)
                .await
                .expect("bind")
                .pass_through(to);
            ready
                .send(carrier.local_addr().expect("addr"))
                .expect("ready");
            comm.serve(carrier).await;
        });
    });
    at.recv().expect("relay")
}

#[test]
fn a_board_behind_a_node_is_reached_through_it_and_proves_its_own_key() {
    let board = Board::start("behind", Security::On);
    let me = Identity::generate();
    board
        .keys
        .lock()
        .approve_operator(me.public(), "me")
        .expect("enroll");
    let copy = || Some(Identity::from_secret(&me.secret()));
    let controller = relay(vec![("sensor", board.network)]);

    // Written as a tool writes it: the node's address, then the board's name and key.
    let hex: String = board.key.iter().map(|byte| format!("{byte:02x}")).collect();
    let pinned: Address = format!("orion+tcp://{controller}/sensor#{hex}")
        .parse()
        .expect("address");
    let session = Session::connect_once(&pinned, "tool", options(copy())).expect("through");
    assert!(session.welcomed().signed);
    assert_eq!(session.welcomed().node_key, Some(board.key));
    exercise(session, false);

    // Another key asked for: the node in between cannot answer for the board.
    let wrong = Address::Through {
        host: controller.to_string(),
        board: "sensor".into(),
        key: Some([9; 32]),
    };
    let error = Session::connect_once(&wrong, "tool", options(copy())).expect_err("another key");
    assert!(
        matches!(error, ClientError::OtherKey { answered, .. } if answered == board.key),
        "{error}"
    );

    // A board the node does not hear: said in the node's words.
    let unheard = Address::Through {
        host: controller.to_string(),
        board: "elsewhere".into(),
        key: None,
    };
    let error = Session::connect_once(&unheard, "tool", options(copy())).expect_err("not heard");
    assert!(
        error
            .to_string()
            .contains("no board named elsewhere is heard here"),
        "{error}"
    );

    // A node that passes nothing through: the board itself, asked to pass, says so.
    let not_a_relay = Address::Through {
        host: board.network.to_string(),
        board: "sensor".into(),
        key: None,
    };
    let error = Session::connect_once(&not_a_relay, "tool", options(copy())).expect_err("no relay");
    assert!(error.to_string().contains("security is on"), "{error}");
}

#[test]
fn with_security_off_an_unenrolled_board_behind_a_node_is_reached_as_it_is_heard() {
    let board = Board::start("open-behind", Security::Off);
    let controller = relay(vec![("sensor", board.network)]);
    let address = Address::Through {
        host: controller.to_string(),
        board: "sensor".into(),
        key: None,
    };
    let session = Session::connect_once(&address, "tool", options(None)).expect("through");
    assert!(!session.welcomed().signed);
    exercise(session, false);
}
