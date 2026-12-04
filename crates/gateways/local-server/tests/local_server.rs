//! Integration tests for [`orion_local_server::LocalServer`]:
//! - embeddable cross-platform Orion peer + NT4 server lifecycle (start, stop, live NT4 toggle)
//! - live client & topic observability (`orion_clients`, `nt4_clients`, `orion_topics`, `nt4_topics`, `status`)
//! - signed controller identity metadata (`family`, `serial`, `model`, `display_name`) and live `hello.*` override
//! - bidirectional Orion <-> NT4 bridge, hot-reload (`reconfigure_nt4`), and remote wire `set_nt4_config` / `reset_nt4_config`
//! - multiple subscribers to the same topic, `TopicsUnder` watches, and `Back` history backfill

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use orion::node::Nt4ConfigUpdate;
use orion::topics::{Back, FieldId, Next, OnSubscribe, SampleTime, Status, TopicDecl, Under};
use orion::{Address, Options, Orion, fields};
use orion_local_server::{
    LocalServer, LocalServerConfig, Nt4Mapping, Nt4RuleEntry, Nt4ServerSettings, Nt4Value,
};
use orion_nt4::{Client, ClientConfig, ClientEvent, SubscribeOptions, TopicEvent};
use orion_types::NodeName;

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn connect_tcp(addr: SocketAddr, name: &str) -> Orion {
    Orion::connect_once(
        &Address::Network {
            host: addr.to_string(),
            key: None,
        },
        name,
        Options::default(),
    )
    .expect("connect to local server")
}

#[test]
fn local_server_clients_topics_identity_and_nt4_bridge() {
    let publish_rule: Nt4RuleEntry = "sensor.temp:celsius=double@/Bench/Temp"
        .parse()
        .expect("parse publish rule");
    let accept_rule: Nt4RuleEntry = "cmd.drive:speed=double@/Bench/Speed"
        .parse()
        .expect("parse accept rule");

    let config = LocalServerConfig {
        node_name: NodeName::new("bench-host").expect("valid node name"),
        cluster: "bench-cluster".to_owned(),
        peer_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
        ws_listen: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
        mdns: false,
        nt4: Some(Nt4ServerSettings {
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            persist_path: None,
            mapping: Nt4Mapping {
                period: Duration::from_millis(15),
                publish: vec![publish_rule],
                accept: vec![accept_rule],
                max_payload: 512,
            },
        }),
        family: Some("bench".to_owned()),
        serial: Some("SIM-001".to_owned()),
        model: Some("workstation".to_owned()),
        display_name: Some("Bench Host".to_owned()),
        ..LocalServerConfig::default()
    };

    let server = LocalServer::start(config).expect("start local server");
    assert!(server.is_running());
    assert!(server.ws_addr().is_some());
    let nt4_addr = server.nt4_addr().expect("nt4 listening");
    assert_eq!(server.node_name().as_str(), "bench-host");
    assert!(server.fingerprint().starts_with("sha256:"));

    // Connect two Orion TCP clients.
    let publisher = connect_tcp(server.peer_addr(), "sensor-app");
    let observer = connect_tcp(server.peer_addr(), "desktop-ui");

    // Verify signed identity metadata (static facts).
    let node = observer.node().expect("signed node identity");
    assert_eq!(node.name.as_str(), "bench-host");
    assert_eq!(node.cluster, "bench-cluster");
    assert_eq!(node.public_key, server.public_key());
    assert_eq!(node.family(), Some("bench"));
    assert_eq!(node.serial(), Some("SIM-001"));
    assert_eq!(node.model(), Some("workstation"));
    assert_eq!(node.display_name(), "Bench Host");

    // Verify live `hello.family` topic overrides static `family` fact.
    let mut live_family = publisher
        .declare(&TopicDecl {
            name: "hello.family",
            fields: &fields![value: Text],
            history: 4,
            expiry_ms: 0,
            max_payload: 64,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare hello.family");
    live_family
        .publish(FieldId(0), SampleTime::now(), b"bench-override")
        .expect("publish hello.family");
    let updated_node = observer.node().expect("updated node identity");
    assert_eq!(updated_node.family(), Some("bench-override"));
    assert_eq!(updated_node.serial(), Some("SIM-001"));

    // Declare an Orion topic bridged to NT4 and subscribe to the NT4-accepted Orion topic.
    let mut temp = publisher
        .declare(&TopicDecl {
            name: "sensor.temp",
            fields: &fields![celsius: Float "C"],
            history: 16,
            expiry_ms: 0,
            max_payload: 16,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare sensor.temp");
    let mut drive_sub = observer
        .subscribe("cmd.drive")
        .expect("subscribe cmd.drive");
    until("cmd.drive subscription live", || {
        let _ = drive_sub.wait(Duration::from_millis(10));
        drive_sub.status() == Status::Live
    });

    // Verify live Orion clients & topics observability.
    until("both Orion clients visible", || {
        server.orion_clients().len() >= 2
    });
    let client_names: Vec<String> = server.orion_clients().into_iter().map(|c| c.name).collect();
    assert!(client_names.contains(&"sensor-app".to_owned()));
    assert!(client_names.contains(&"desktop-ui".to_owned()));

    let topics = server.orion_topics();
    assert!(
        topics
            .iter()
            .any(|t| t.name == "sensor.temp" && !t.internal && t.fields.len() == 1)
    );
    assert!(
        topics
            .iter()
            .any(|t| t.name == "cmd.drive" && t.internal && t.subscribers == 1)
    );

    // Connect a real NT4 client and verify bidirectional bridging + NT4 observability.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    rt.block_on(async {
        let mut nt_cfg = ClientConfig::new("127.0.0.1", "bench-dashboard");
        nt_cfg.port = nt4_addr.port();
        let mut client = Client::start(nt_cfg);
        loop {
            match tokio::time::timeout(Duration::from_secs(5), client.next_event())
                .await
                .expect("NT4 connect timeout")
                .expect("NT4 client stream")
            {
                ClientEvent::Connected => break,
                ClientEvent::Disconnected { reason } => panic!("NT4 connect failed: {reason}"),
                _ => {}
            }
        }
        let handle = client.handle();
        let mut sub = handle
            .subscribe(
                &["/Bench/"],
                SubscribeOptions {
                    prefix: true,
                    ..Default::default()
                },
            )
            .expect("subscribe /Bench/");

        until("NT4 client visible in local server", || {
            server
                .nt4_clients()
                .iter()
                .any(|c| c.name.starts_with("bench-dashboard"))
        });

        // Orion -> NT4: publish temperature sample and verify NT4 client receives it.
        temp.publish(FieldId(0), SampleTime::now(), &42.5_f64.to_le_bytes())
            .expect("publish celsius");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut got_temp = false;
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(TopicEvent::Value { name, value, .. })) =
                tokio::time::timeout(Duration::from_millis(50), sub.next()).await
                && name == "/Bench/Temp"
                && value == Nt4Value::Double(42.5)
            {
                got_temp = true;
                break;
            }
        }
        assert!(got_temp, "NT4 client should receive /Bench/Temp = 42.5");

        // Verify combined status snapshot shows both Orion and NT4 state.
        let snap = server.status();
        assert!(snap.running);
        assert!(snap.nt4.running);
        assert!(snap.nt4.counters.sent >= 1);
        assert!(snap.nt4_topics.iter().any(|t| t.name == "/Bench/Temp"));
        assert!(!snap.nt4_clients.is_empty());

        // NT4 -> Orion: publish /Bench/Speed from NT4 client and verify Orion subscriber receives it.
        let nt_pub = handle
            .publish("/Bench/Speed", "double")
            .expect("publish /Bench/Speed");
        nt_pub
            .set(Nt4Value::Double(0.75))
            .expect("set /Bench/Speed");

        let mut got_speed = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline && got_speed != Some(0.75) {
            let _ = drive_sub.wait(Duration::from_millis(1));
            while let Next::Sample(s) = drive_sub.next() {
                if s.payload.len() == 8 {
                    got_speed = Some(f64::from_le_bytes(
                        s.payload.try_into().expect("8-byte f64"),
                    ));
                }
            }
            if got_speed != Some(0.75) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        assert_eq!(got_speed, Some(0.75), "Orion subscriber receives NT4 speed");
        assert!(server.nt4_status().counters.taken >= 1);

        // Hot-reload mapping via `reconfigure_nt4` while NT4 client stays connected.
        let next_publish: Nt4RuleEntry = "sensor.temp:celsius=double@/Bench/TempV2"
            .parse()
            .expect("parse v2 rule");
        server
            .reconfigure_nt4(Nt4Mapping {
                period: Duration::from_millis(15),
                publish: vec![next_publish],
                accept: Vec::new(),
                max_payload: 512,
            })
            .expect("reconfigure_nt4");
        assert!(server.nt4_status().overridden);
        // Old accepted topic withdrawn; old NT4 published topic deleted.
        until("cmd.drive withdrawn after reconfigure", || {
            !server.orion_topics().iter().any(|t| t.name == "cmd.drive")
        });
        assert!(
            !server.nt4_topics().iter().any(|t| t.name == "/Bench/Temp"),
            "removed outgoing NT4 topic should be deleted"
        );
        // New rule publishes on /Bench/TempV2.
        temp.publish(FieldId(0), SampleTime::now(), &43.0_f64.to_le_bytes())
            .expect("publish celsius v2");
        until("/Bench/TempV2 published after hot-reload", || {
            server
                .nt4_topics()
                .iter()
                .any(|t| t.name == "/Bench/TempV2" && t.value == Some(Nt4Value::Double(43.0)))
        });
        // NT4 client remained attached across hot-reload.
        assert!(
            server
                .nt4_clients()
                .iter()
                .any(|c| c.name.starts_with("bench-dashboard"))
        );

        // Remote wire NT4 config query, set, and reset over Orion session.
        let cfg = observer.nt4_config().expect("wire nt4_config");
        assert_eq!(cfg.mode, "server");
        assert!(cfg.connected);
        assert!(cfg.overridden);
        assert_eq!(
            cfg.publish,
            vec!["sensor.temp:celsius=double@/Bench/TempV2"]
        );

        let set_res = observer
            .set_nt4_config(&Nt4ConfigUpdate {
                server: None,
                name: None,
                period_ms: Some(25),
                max_payload: Some(256),
                publish: &["sensor.temp:celsius=double@/Bench/WireTemp"],
                accept: &[],
            })
            .expect("wire set_nt4_config");
        assert!(set_res.overridden);
        assert_eq!(set_res.period_ms, 25);
        assert_eq!(
            set_res.publish,
            vec!["sensor.temp:celsius=double@/Bench/WireTemp"]
        );

        let reset_res = observer.reset_nt4_config().expect("wire reset_nt4_config");
        assert!(!reset_res.overridden);
        assert_eq!(
            reset_res.publish,
            vec!["sensor.temp:celsius=double@/Bench/Temp"]
        );

        drop(nt_pub);
        drop(client);
    });

    // Runtime stop_nt4 and start_nt4 without dropping Orion sessions.
    server.stop_nt4().expect("stop_nt4");
    assert!(!server.nt4_status().running);
    assert!(server.nt4_addr().is_none());
    assert!(server.nt4_clients().is_empty());
    assert!(
        observer.node().is_ok(),
        "Orion session stays alive when NT4 stops"
    );

    let rebound = server
        .start_nt4(Nt4ServerSettings {
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            persist_path: None,
            mapping: Nt4Mapping::default(),
        })
        .expect("start_nt4");
    assert_eq!(server.nt4_addr(), Some(rebound));
    assert!(server.nt4_status().running);

    server.stop();
}

#[test]
fn multiple_subscribers_watches_and_history_on_local_server() {
    let config = LocalServerConfig {
        node_name: NodeName::new("bench-topics").expect("node name"),
        peer_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
        mdns: false,
        nt4: None,
        ..LocalServerConfig::default()
    };
    let server = LocalServer::start(config).expect("start local server");

    let desktop = connect_tcp(server.peer_addr(), "desktop-multi");
    let pub_client = connect_tcp(server.peer_addr(), "publisher");

    // Two subscribers on the SAME Orion session wait for a topic before it is declared,
    // plus a prefix watch on "bench.".
    let mut sub_a = desktop.subscribe("bench.metrics").expect("sub_a");
    let mut sub_b = desktop.subscribe("bench.metrics").expect("sub_b");
    assert_eq!(sub_a.status(), Status::Waiting);
    assert_eq!(sub_b.status(), Status::Waiting);

    let mut watch = desktop.watch("bench.").expect("watch");
    assert!(matches!(watch.next(), Under::Empty));

    // Now declare and publish samples.
    let mut metrics = pub_client
        .declare(&TopicDecl {
            name: "bench.metrics",
            fields: &fields![count: Int],
            history: 16,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare bench.metrics");

    until("both subscribers become live", || {
        let _ = desktop.pump(Duration::from_millis(10));
        sub_a.status() == Status::Live && sub_b.status() == Status::Live
    });
    let mut saw_appeared = false;
    until("watch announces bench.metrics", || {
        match watch.next() {
            Under::Appeared("bench.metrics") => {
                saw_appeared = true;
            }
            Under::Empty => {
                let _ = watch.wait(Duration::from_millis(10));
            }
            _ => {}
        }
        saw_appeared
    });

    for v in 1_i64..=4 {
        metrics
            .publish(
                FieldId(0),
                SampleTime::from_nanos(v as u64 * 1000),
                &v.to_le_bytes(),
            )
            .expect("publish");
    }

    let mut seen_a = Vec::new();
    let mut seen_b = Vec::new();
    until("both subscribers receive all 4 samples", || {
        let _ = desktop.pump(Duration::from_millis(10));
        while let Next::Sample(s) = sub_a.next() {
            seen_a.push(i64::from_le_bytes(s.payload.try_into().expect("i64")));
        }
        while let Next::Sample(s) = sub_b.next() {
            seen_b.push(i64::from_le_bytes(s.payload.try_into().expect("i64")));
        }
        seen_a == vec![1, 2, 3, 4] && seen_b == vec![1, 2, 3, 4]
    });

    // A late subscriber asking for history (`Back { count: 2, .. }`) gets the last 2 samples.
    let late = connect_tcp(server.peer_addr(), "late-reader");
    let mut hist_sub = late
        .subscribe_back(
            "bench.metrics",
            &Back {
                count: 2,
                ..Back::default()
            },
        )
        .expect("subscribe_back");
    let mut hist = Vec::new();
    until("late subscriber gets last 2 history samples", || {
        let _ = hist_sub.wait(Duration::from_millis(10));
        while let Next::Sample(s) = hist_sub.next() {
            hist.push(i64::from_le_bytes(s.payload.try_into().expect("i64")));
        }
        hist == vec![3, 4]
    });

    server.stop();
}
