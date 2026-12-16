//! What a dashboard in a browser asks of a robot's NT4 server beyond what ntcore's own client
//! does, as AdvantageScope's client asks it (`crates/testing/nt4-reference`, `dashboard`):
//! a plain request first, to see that the server is up, and a second connection for clock
//! pings alone beside its own, since a page cannot see WebSocket pings.

#![cfg(feature = "server")]

use std::io::{Read as _, Write as _};
use std::time::Duration;

use orion_nt4::{SUBPROTOCOL_RTT, Server, ServerConfig, Value, decode_frame, encode_frame};
use orion_ws::Heard;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);

async fn server() -> Server {
    Server::start(ServerConfig {
        bind: "127.0.0.1:0".parse().expect("addr"),
        ..ServerConfig::default()
    })
    .await
    .expect("server")
}

#[tokio::test]
async fn a_plain_request_is_told_the_server_is_up_and_any_page_may_read_it() {
    let server = server().await;
    let addr = server.local_addr();
    let said = tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(addr).expect("connect");
        stream.set_read_timeout(Some(WAIT)).expect("timeout");
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: robot\r\nOrigin: file://\r\n\r\n")
            .expect("ask");
        let mut said = String::new();
        stream.read_to_string(&mut said).expect("answer");
        said
    })
    .await
    .expect("asked");
    assert!(said.starts_with("HTTP/1.1 200 OK\r\n"), "{said}");
    assert!(
        said.contains("Access-Control-Allow-Origin: *\r\n"),
        "{said}"
    );
    assert_eq!(server.handle().clients().len(), 0);
}

#[tokio::test]
async fn a_connection_for_clock_pings_is_answered_and_is_no_client() {
    let server = server().await;
    let mut socket = orion_ws::connect(server.local_addr(), "/nt/dashboard", SUBPROTOCOL_RTT, None)
        .await
        .expect("connect");
    assert_eq!(socket.protocol, SUBPROTOCOL_RTT);
    let ping = encode_frame(-1, 0, &Value::Int(1_234_567)).expect("ping");
    socket.write.send_binary(&ping).await.expect("send");
    let answer = timeout(WAIT, async {
        loop {
            match socket.read.next(1 << 16).await.expect("read") {
                Some(Heard::Binary) => return decode_frame(socket.read.message()).expect("frame"),
                Some(_) => {}
                None => panic!("closed"),
            }
        }
    })
    .await
    .expect("no answer");
    // The client's own time back, stamped with the server's.
    assert_eq!(answer.id, -1);
    assert_eq!(answer.value, Value::Int(1_234_567));
    assert!(answer.timestamp_us >= 0);
    assert_eq!(server.handle().clients().len(), 0);
}
