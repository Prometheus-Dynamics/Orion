//! A connection passed through a node to a board it can name, as a computer on one of a
//! board's links reaches a board on another: the session is the far board's, end to end.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use orion_keys::{Keys, KeysConfig, SharedKeys};
use orion_server::{Comm, Limits, Principal, Roles, Security};
use orion_tcp::{MOST_PASSED, PassTo, TcpCarrier, TcpOptions, connect_via};
use orion_types::NodeName;
use orion_wire::kind;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::tcp::{Node, Probe, Session, run};

/// A node that passes connections on to the boards `boards` names, with its own security.
async fn relay(security: Security, boards: Vec<(&'static str, SocketAddr)>) -> SocketAddr {
    let keys = SharedKeys::new(Keys::open(KeysConfig::in_memory("lab"), security).expect("keys"));
    let options = TcpOptions {
        security,
        keys: keys.clone(),
        max_frame: 64 * 1024,
        handshake: Duration::from_secs(5),
    };
    let name: NodeName = "relay".parse().expect("name");
    let comm = Comm::new(name, security, Some(Rc::new(keys)), Limits::default());
    comm.add_service(Probe(Rc::new(RefCell::new(Vec::new()))));
    let to: PassTo = Rc::new(move |name: &str| {
        boards
            .iter()
            .filter(|(board, _)| *board == name)
            .map(|(_, addr)| *addr)
            .collect()
    });
    let carrier = TcpCarrier::bind("127.0.0.1:0".parse().expect("addr"), options)
        .await
        .expect("bind")
        .pass_through(to);
    let addr = carrier.local_addr().expect("addr");
    tokio::task::spawn_local(async move { comm.serve(carrier).await });
    addr
}

#[test]
fn a_session_passed_through_is_the_far_boards_and_proves_its_key_end_to_end() {
    run(async {
        let far = Node::start("far", Security::On).await;
        let client = Node::start("client", Security::On).await;
        let relay = relay(Security::Off, vec![("far", far.addr)]).await;
        // The far board's keys decide what the client may do; the node in between has no say.
        far.keys
            .lock()
            .approve_operator(client.public(), "client")
            .expect("approve");

        // Signed with the far board itself, its key the one asked for.
        let connection = connect_via(relay, "far", &client.options, Some(far.public()))
            .await
            .expect("passed through");
        assert_eq!(connection.peer_key(), Some(&far.public()));
        let (mut session, welcome) = Session::open(connection, Roles::CLIENT).await;
        assert_eq!(welcome.node, far.name);
        assert_eq!(session.round_trip(kind::GET, 5).await, Ok(5));
        assert_eq!(
            far.seen.borrow()[0],
            Principal::Operator(orion_types::KeyId(client.public()))
        );

        // Another key asked for: the far board cannot prove it, whoever passes it on.
        let refused = connect_via(relay, "far", &client.options, Some([7; 32]))
            .await
            .expect_err("not the key asked for");
        assert!(refused.to_string().contains("expected"), "{refused}");
    });
}

#[test]
fn a_node_passes_only_to_a_board_it_names_and_only_with_security_off() {
    run(async {
        let far = Node::start("far", Security::Off).await;
        let client = Node::start("client", Security::Off).await;
        let open = relay(Security::Off, vec![("far", far.addr)]).await;

        let unknown = connect_via(open, "elsewhere", &client.options, None)
            .await
            .expect_err("not heard");
        assert!(
            unknown
                .to_string()
                .contains("no board named elsewhere is heard here"),
            "{unknown}"
        );

        let secure = relay(Security::On, vec![("far", far.addr)]).await;
        let refused = connect_via(secure, "far", &client.options, None)
            .await
            .expect_err("security on");
        assert!(refused.to_string().contains("security is on"), "{refused}");

        // A node that was given nothing to pass to says so.
        let plain = Node::start("plain", Security::Off).await;
        let none = connect_via(plain.addr, "far", &client.options, None)
            .await
            .expect_err("passes nothing");
        assert!(
            none.to_string().contains("passes nothing through"),
            "{none}"
        );

        // A board that is named but not there: said, with its address.
        let gone = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
            listener.local_addr().expect("addr")
        };
        let away = relay(Security::Off, vec![("away", gone)]).await;
        let silent = connect_via(away, "away", &client.options, None)
            .await
            .expect_err("nobody there");
        assert!(silent.to_string().contains("did not answer"), "{silent}");

        // And the one that is there still works through the first.
        let connection = connect_via(open, "far", &client.options, None)
            .await
            .expect("passed");
        let (_, welcome) = Session::open(connection, Roles::CLIENT).await;
        assert_eq!(welcome.node, far.name);
    });
}

/// Asks `relay` to pass a raw connection to `board`, and keeps it open saying nothing more.
async fn held(relay: SocketAddr, board: &str) -> (tokio::net::TcpStream, u8) {
    let mut stream = tokio::net::TcpStream::connect(relay)
        .await
        .expect("connect");
    stream
        .write_all(&orion_net_handshake::preamble(
            orion_net_handshake::MODE_VIA,
        ))
        .await
        .expect("preamble");
    let mut status = [0_u8; 1];
    stream.read_exact(&mut status).await.expect("status");
    if status[0] == 0 {
        let mut asked = vec![board.len() as u8];
        asked.extend_from_slice(board.as_bytes());
        stream.write_all(&asked).await.expect("name");
        stream.read_exact(&mut status).await.expect("status");
    }
    (stream, status[0])
}

#[test]
fn a_node_passes_at_most_its_bound_at_once() {
    run(async {
        // A board that takes connections and says nothing: each passed one stays.
        let quiet = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let at = quiet.local_addr().expect("addr");
        tokio::task::spawn_local(async move {
            let mut kept = Vec::new();
            while let Ok((stream, _)) = quiet.accept().await {
                kept.push(stream);
            }
        });
        let relay = relay(Security::Off, vec![("quiet", at)]).await;
        let mut passed = Vec::new();
        for _ in 0..MOST_PASSED {
            let (stream, status) = held(relay, "quiet").await;
            assert_eq!(status, 0);
            passed.push(stream);
        }
        let (_, status) = held(relay, "quiet").await;
        assert_eq!(status, 2, "one past the bound is refused");
        // One ends: there is room again.
        drop(passed.pop());
        let mut room = false;
        for _ in 0..200 {
            let (stream, status) = held(relay, "quiet").await;
            if status == 0 {
                passed.push(stream);
                room = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(room, "a pass-through that ended made room");
    });
}
