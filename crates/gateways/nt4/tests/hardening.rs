//! Behaviour under slow readers, json topics, and persistence timing. Real server, real clients.

#![cfg(all(feature = "client", feature = "server"))]

use std::time::{Duration, Instant};

use orion_nt4::{
    Client, ClientConfig, ClientEvent, Properties, Server, ServerConfig, SubscribeOptions,
    Subscription, TopicEvent, Value,
};
use orion_scratch::Scratch;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

async fn start_server() -> Server {
    let config = ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        persist_path: None,
        ..ServerConfig::default()
    };
    Server::start(config).await.unwrap()
}

async fn connect(server: &Server, name: &str) -> Client {
    let mut config = ClientConfig::new("127.0.0.1", name);
    config.port = server.local_addr().port();
    let mut client = Client::start(config);
    loop {
        match timeout(WAIT, client.next_event()).await.unwrap().unwrap() {
            ClientEvent::Connected => return client,
            ClientEvent::Disconnected { reason } => panic!("connect failed: {reason}"),
            _ => {}
        }
    }
}

async fn wait_for_value(server: &Server, name: &str, expected: Value) {
    timeout(WAIT, async {
        while server.handle().value(name).as_ref() != Some(&expected) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("server never saw the value");
}

async fn next_match(sub: &mut Subscription, pred: impl Fn(&TopicEvent) -> bool) -> TopicEvent {
    loop {
        let event = timeout(WAIT, sub.next())
            .await
            .expect("timed out")
            .expect("stream ended");
        if pred(&event) {
            return event;
        }
    }
}

fn prefix() -> SubscribeOptions {
    SubscribeOptions {
        prefix: true,
        ..Default::default()
    }
}

fn value_of(event: &TopicEvent) -> Option<(&str, Value)> {
    match event {
        TopicEvent::Value { name, value, .. } => Some((name.as_str(), value.clone())),
        _ => None,
    }
}

fn persistent() -> Properties {
    let mut props = Properties::new();
    props.insert("persistent".into(), serde_json::Value::Bool(true));
    props
}

/// A directory for one test's persistence file; it is removed when the test ends.
fn scratch(tag: &str) -> Scratch {
    Scratch::new(&format!("nt4-{tag}"))
}

#[tokio::test]
async fn json_topics_announce_as_strings_and_carry_text_values() {
    let server = start_server().await;
    let publisher = connect(&server, "pub").await;
    let result = publisher.handle().publish("/app/result", "json").unwrap();
    let text = r#"{"ok":true,"detections":3}"#;
    result.set(Value::String(text.into())).unwrap();
    wait_for_value(&server, "/app/result", Value::String(text.into())).await;
    assert_eq!(
        server.handle().topic("/app/result").unwrap().type_name,
        "json"
    );

    let subscriber = connect(&server, "sub").await;
    let mut sub = subscriber.handle().subscribe(&["/app/"], prefix()).unwrap();
    match next_match(&mut sub, |e| matches!(e, TopicEvent::Announced(_))).await {
        TopicEvent::Announced(info) => assert_eq!(info.type_name, "json"),
        other => panic!("expected an announce, got {other:?}"),
    }
    let event = next_match(&mut sub, |e| matches!(e, TopicEvent::Value { .. })).await;
    assert_eq!(
        value_of(&event),
        Some(("/app/result", Value::String(text.into())))
    );

    // The host can edit a json topic with a string too.
    server
        .handle()
        .set_value("/app/result", Value::String("{}".into()))
        .unwrap();
    let event = next_match(&mut sub, |e| matches!(e, TopicEvent::Value { .. })).await;
    assert_eq!(
        value_of(&event),
        Some(("/app/result", Value::String("{}".into())))
    );
}

#[tokio::test]
async fn persisted_json_topics_reload_with_their_type() {
    let dir = scratch("json");
    let path = dir.join("persist.json");
    let config = ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        persist_path: Some(path.clone()),
        ..ServerConfig::default()
    };
    {
        let server = Server::start(config.clone()).await.unwrap();
        server
            .handle()
            .publish("/cfg/state", "json", persistent())
            .unwrap();
        server
            .handle()
            .set_value("/cfg/state", Value::String("{\"mode\":\"run\"}".into()))
            .unwrap();
    }
    let server = Server::start(config).await.unwrap();
    let topic = server.handle().topic("/cfg/state").expect("restored");
    assert_eq!(topic.type_name, "json");
    assert_eq!(
        topic.value,
        Some(Value::String("{\"mode\":\"run\"}".into()))
    );
}

#[tokio::test]
async fn persistence_is_compact_and_written_after_a_debounce() {
    let dir = scratch("debounce");
    let path = dir.join("persist.json");
    let config = ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        persist_path: Some(path.clone()),
        ..ServerConfig::default()
    };
    let server = Server::start(config).await.unwrap();
    server
        .handle()
        .publish("/cfg/gain", "double", persistent())
        .unwrap();
    server
        .handle()
        .set_value("/cfg/gain", Value::Double(1.25))
        .unwrap();
    // Not written inline: the file appears on the writer's next tick.
    let deadline = Instant::now() + WAIT;
    let text = loop {
        if let Ok(text) = std::fs::read_to_string(&path)
            && !text.is_empty()
        {
            break text;
        }
        assert!(Instant::now() < deadline, "file never written");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(!text.contains('\n'), "file is not compact: {text}");
    assert!(text.contains("1.25"), "{text}");
    drop(server);
}

#[tokio::test]
async fn slow_subscriber_gets_the_latest_value_not_every_value() {
    let server = start_server().await;
    let publisher = connect(&server, "pub").await;
    let speed = publisher.handle().publish("/slow/speed", "int").unwrap();
    let subscriber = connect(&server, "sub").await;
    let mut sub = subscriber
        .handle()
        .subscribe(&["/slow/"], prefix())
        .unwrap();
    next_match(&mut sub, |e| matches!(e, TopicEvent::Announced(_))).await;

    // Flood while the subscriber does not read.
    for i in 0..2000 {
        speed.set(Value::Int(i)).unwrap();
    }
    wait_for_value(&server, "/slow/speed", Value::Int(1999)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut values = Vec::new();
    while let Ok(Some(event)) = timeout(Duration::from_millis(200), sub.next()).await {
        if let Some((_, value)) = value_of(&event) {
            values.push(value);
        }
    }
    assert_eq!(values.last(), Some(&Value::Int(1999)));
    assert!(
        values.len() < 100,
        "{} values queued for a slow reader",
        values.len()
    );
}

/// A raw connection subscribed to `topic`, once the server holds the subscription: what it
/// reads is what the server sent, with nothing coalesced on the way.
async fn raw_subscriber(server: &Server, topic: &str) -> orion_ws::WsSocket {
    let mut raw = orion_ws::connect(
        server.local_addr(),
        "/nt/raw",
        orion_nt4::SUBPROTOCOL_V4_1,
        None,
    )
    .await
    .unwrap();
    let subscribe = format!(
        r#"[{{"method":"subscribe","params":{{"topics":["{topic}"],"subuid":1,"options":{{}}}}}}]"#
    );
    raw.write.send_text(&subscribe).await.unwrap();
    timeout(WAIT, async {
        while !server
            .handle()
            .clients()
            .iter()
            .any(|c| c.subscriptions == 1)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("subscription never arrived");
    raw
}

/// The int values (and their times) the raw connection reads until it reads `last`.
async fn read_until(raw: &mut orion_ws::WsSocket, last: i64) -> Vec<(i64, i64)> {
    let mut buf = vec![0_u8; 1 << 20];
    let mut values = Vec::new();
    timeout(WAIT, async {
        while values.last().map(|v: &(i64, i64)| v.0) != Some(last) {
            let message = raw.read.recv(&mut buf).await.unwrap().expect("closed");
            if let orion_ws::Message::Binary(len) = message {
                let (frames, error) = orion_nt4::decode_frames(&buf[..len]);
                assert!(error.is_none(), "{error:?}");
                for frame in frames {
                    if let Value::Int(n) = frame.value {
                        values.push((n, frame.timestamp_us));
                    }
                }
            }
        }
    })
    .await
    .expect("the last value never came");
    values
}

#[tokio::test]
async fn a_slow_subscriber_gets_every_kept_value_in_order_with_its_time() {
    let server = start_server().await;
    let host = server.handle();
    host.publish("/kept/n", "int", Properties::new()).unwrap();
    let mut raw = raw_subscriber(&server, "/kept/n").await;

    // This loop never yields, so nothing is sent until it ends: every value waits queued,
    // each stamped with its own time.
    let base = host.now_us() - 1_000_000;
    for i in 0..1000 {
        host.set_value_at("/kept/n", Value::Int(i), base + i, true)
            .unwrap();
    }
    let want: Vec<(i64, i64)> = (0..1000).map(|i| (i, base + i)).collect();
    assert_eq!(read_until(&mut raw, 999).await, want);
}

#[tokio::test]
async fn kept_values_past_half_the_backlog_fall_back_to_the_newest() {
    let server = start_server().await;
    let host = server.handle();
    host.publish("/kept/m", "int", Properties::new()).unwrap();
    let mut raw = raw_subscriber(&server, "/kept/m").await;

    // More than the control backlog, unsent: the subscriber stays connected, gets the
    // newest last, and never a value out of order.
    let now = host.now_us();
    for i in 0..6000 {
        host.set_value_at("/kept/m", Value::Int(i), now, true)
            .unwrap();
    }
    assert_eq!(host.clients().len(), 1, "the subscriber was dropped");
    let values: Vec<i64> = read_until(&mut raw, 5999)
        .await
        .iter()
        .map(|v| v.0)
        .collect();
    assert!(values.windows(2).all(|w| w[0] < w[1]), "out of order");
    assert!(values.len() < 6000, "{} values kept", values.len());
    assert!(values.len() >= 2048, "only {} values kept", values.len());
}

#[tokio::test]
async fn kept_client_values_all_reach_the_server() {
    let server = start_server().await;
    let mut events = server.handle().events();
    let publisher = connect(&server, "pub").await;
    let count = publisher.handle().publish("/kept/c", "int").unwrap();
    // Before the clocks agree a client holds only its newest value: wait for them.
    timeout(WAIT, async {
        while publisher.handle().time_offset_us().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the clocks never agreed");
    // Fewer than the server's event channel holds, so the test sees every one.
    for i in 0..200 {
        count.set_at_kept(Value::Int(i), None).unwrap();
    }
    let mut values = Vec::new();
    timeout(WAIT, async {
        while values.last() != Some(&199) {
            match events.recv().await.expect("events") {
                orion_nt4::ServerEvent::ValueChanged {
                    name,
                    value: Value::Int(n),
                    ..
                } if name == "/kept/c" => values.push(n),
                _ => {}
            }
        }
    })
    .await
    .expect("the last value never came");
    assert_eq!(values, (0..200).collect::<Vec<_>>());
}

#[tokio::test]
async fn client_that_never_reads_its_control_messages_is_disconnected() {
    let server = start_server().await;
    let mut raw = orion_ws::connect(
        server.local_addr(),
        "/nt/stuck",
        orion_nt4::SUBPROTOCOL_V4_1,
        None,
    )
    .await
    .unwrap();
    raw.write
        .send_text(
            r#"[{"method":"subscribe","params":{"topics":["/churn"],"subuid":1,"options":{}}}]"#,
        )
        .await
        .unwrap();
    timeout(WAIT, async {
        while !server
            .handle()
            .clients()
            .iter()
            .any(|c| c.subscriptions == 1)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("subscription never arrived");

    // This loop never yields, so the connection task cannot drain its outbox: announces and
    // unannounces pile up until the control backlog overflows.
    let host = server.handle();
    for _ in 0..100_000 {
        host.publish("/churn", "int", Properties::new()).unwrap();
        host.delete("/churn").unwrap();
    }
    assert!(
        server.handle().clients().is_empty(),
        "a client that cannot keep up must be disconnected, not buffered forever"
    );
}

#[tokio::test]
async fn messages_larger_than_one_read_chunk_arrive_whole() {
    // Both sides read 4 KiB at a time (`net::ws_config`); a 200 KiB value takes many reads each
    // way: publisher to server, then server to subscriber.
    let server = start_server().await;
    let publisher = connect(&server, "pub").await;
    let topic = publisher.handle().publish("/big/blob", "string").unwrap();
    let text: String = (0..200 * 1024)
        .map(|i| char::from(b'a' + (i % 26) as u8))
        .collect();
    topic.set(Value::String(text.clone())).unwrap();
    wait_for_value(&server, "/big/blob", Value::String(text.clone())).await;

    let subscriber = connect(&server, "sub").await;
    let mut sub = subscriber.handle().subscribe(&["/big/"], prefix()).unwrap();
    let event = next_match(&mut sub, |e| matches!(e, TopicEvent::Value { .. })).await;
    assert_eq!(value_of(&event), Some(("/big/blob", Value::String(text))));
}
