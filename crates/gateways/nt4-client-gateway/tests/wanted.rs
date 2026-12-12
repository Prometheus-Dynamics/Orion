//! The server's subscribers count on the board: while a client of the server subscribes to
//! an NT4 topic the board sends, for its values, the program publishing the topic here sees
//! one more subscriber. The server here says who subscribes as ntcore does, by
//! `$sub$<topic>`, written by the test with the bytes ntcore 2027 sends; the reference check
//! (`crates/testing/nt4-reference`) does the same against ntcore itself.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use orion::topics::TopicDecl;
use orion::{Address, Orion, fields};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_nt4::{Properties, ServerHandle, Value};
use orion_scratch::Scratch;

use crate::client_gateway::{server, until};

const SUB: &str = "$sub$/Cam/json";

/// `[]`: nobody.
const NOBODY: &[u8] = &[0x90];

/// `[{client: "robot@2", subuid: 1, options: {}}]`.
fn robot() -> Vec<u8> {
    let mut list = vec![0x91, 0x83, 0xa6];
    list.extend_from_slice(b"client");
    list.push(0xa7);
    list.extend_from_slice(b"robot@2");
    list.push(0xa6);
    list.extend_from_slice(b"subuid");
    list.extend_from_slice(&[0x01, 0xa7]);
    list.extend_from_slice(b"options");
    list.push(0x80);
    list
}

/// `[{client: "robot@2", subuid: 2, options: {topicsonly: true}}]`.
fn topics_only() -> Vec<u8> {
    let mut list = robot();
    list.pop();
    list.extend_from_slice(&[0x81, 0xaa]);
    list.extend_from_slice(b"topicsonly");
    list.push(0xc3);
    list
}

/// A board in client form sending `cam.json:s` as `/Cam/json`, a program publishing
/// `cam.json` that never writes, and an NT4 server: `check` sets the server's `$sub$` and
/// reads the program's count.
fn with_board(check: impl AsyncFnOnce(&ServerHandle, &AtomicU32)) {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port")
        .port();
    let dir = Scratch::new("nt4-cgw-wanted");
    let text = format!(
        "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n\
         nt4.server = 127.0.0.1:{port}\nnt4.name = coprocessor\nnt4.period_ms = 20\n\
         nt4.publish = cam.json:s=string@/Cam/json\n",
        dir.display()
    );
    let settings =
        CommSettings::from_source(&mut Source::parse(&text, Vec::new()).expect("source"))
            .expect("settings");
    let (ready, started) = mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let board = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        tokio::task::LocalSet::new().block_on(&runtime, async move {
            let core = CommCore::start(settings)
                .await
                .expect("the comm core starts");
            ready.send(core.socket().to_owned()).expect("ready");
            let _ = stopped.await;
        });
    });
    let socket = started.recv().expect("the board starts");
    let count = Arc::new(AtomicU32::new(u32::MAX));
    let done = Arc::new(AtomicBool::new(false));
    let program = {
        let (count, done) = (count.clone(), done.clone());
        std::thread::spawn(move || {
            let orion = Orion::connect(&Address::Local(socket), "camera").expect("connect");
            let json = orion
                .declare(&TopicDecl {
                    name: "cam.json",
                    fields: &fields![s: Text],
                    history: 2,
                    expiry_ms: 0,
                    max_payload: 64,
                    on_subscribe: Default::default(),
                })
                .expect("declare");
            while !done.load(Ordering::Relaxed) {
                let _ = orion.pump(Duration::from_millis(2));
                count.store(json.subscribers(), Ordering::Relaxed);
            }
        })
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let server = server(port).await;
        let host = server.handle();
        until("the board joins", || !host.clients().is_empty()).await;
        check(&host, &count).await;
    });
    done.store(true, Ordering::Relaxed);
    let _ = program.join();
    drop(stop);
    let _ = board.join();
}

/// The program's count is `wanted` within a second.
async fn counts(count: &AtomicU32, wanted: u32, what: &str) {
    let seen = || count.load(Ordering::Relaxed);
    let within = tokio::time::timeout(Duration::from_secs(1), async {
        while seen() != wanted {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert!(
        within.is_ok(),
        "{what}: the program counts {} subscribers, not {wanted}, after a second",
        seen()
    );
}

/// The program's count stays `wanted` for a while.
async fn stays(count: &AtomicU32, wanted: u32, what: &str) {
    for _ in 0..100 {
        assert_eq!(count.load(Ordering::Relaxed), wanted, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn says(host: &ServerHandle, list: &[u8]) {
    host.set_value(SUB, Value::Raw(list.to_vec()))
        .expect("the server says who subscribes");
}

#[test]
fn a_subscription_on_the_server_is_one_subscriber_on_the_board() {
    with_board(async |host, count| {
        // Announced before any value: ntcore says who subscribes only to a topic that is.
        until("/Cam/json announced, with no value", || {
            host.topics().iter().any(|topic| topic.name == "/Cam/json")
        })
        .await;
        assert_eq!(host.value("/Cam/json"), None);
        host.publish(SUB, "msgpack", Properties::new())
            .expect("the server's own topic");
        says(host, NOBODY);
        counts(count, 0, "nobody subscribes").await;

        says(host, &robot());
        counts(count, 1, "a robot program subscribes").await;
        says(host, NOBODY);
        counts(count, 0, "it unsubscribes").await;

        says(host, &topics_only());
        stays(count, 0, "a subscription to announcements only is none").await;

        says(host, &robot());
        counts(count, 1, "subscribed again").await;
        // The topic of subscriptions goes: nobody is known to want it.
        host.unpublish(SUB).expect("unpublish");
        counts(count, 0, "the server says no more who subscribes").await;
    });
}
