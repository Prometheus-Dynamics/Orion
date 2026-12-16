//! The NT4 benches: the codec, the server's fanout to several clients, and the gateway's take.

use std::hint::black_box;
use std::time::{Duration, Instant};

use orion_broker::{BrokerConfig, Topics};
use orion_measure::thread_counts;
use orion_types::NodeName;

use super::Spread;

pub(super) fn bench_nt4_codec(iters: usize) {
    use orion_nt4::{Value, encode_frame_into, for_each_frame};

    let pose = Value::DoubleArray(vec![
        1.25, -2.5, 0.75, 0.0, 0.0, 1.0, 3.25, 2.75, 0.5, -0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0,
    ]);
    let samples: Vec<(i32, Value)> = (0..32)
        .map(|i| match i % 4 {
            0 => (i, pose.clone()),
            1 => (i, Value::Double(i as f64 * 0.125)),
            2 => (i, Value::Int(i64::from(i) * 1000)),
            _ => (i, Value::String("vision/front/pose".to_owned())),
        })
        .collect();

    let mut buf = Vec::new();
    for _ in 0..32 {
        buf.clear();
        for (id, v) in &samples {
            encode_frame_into(&mut buf, *id, 123_456, v).unwrap();
        }
        let mut count = 0usize;
        let err = for_each_frame(&buf, |f| {
            black_box(f.id);
            count += 1;
        });
        assert!(err.is_none() && count == 32);
    }

    let mut lats = Vec::with_capacity(iters);
    let mut total_bytes = 0u64;
    let before = thread_counts();
    let t0 = Instant::now();
    for step in 0..iters {
        let f0 = Instant::now();
        let mut frame_buf = Vec::new();
        for (id, v) in &samples {
            encode_frame_into(&mut frame_buf, *id, (step as i64) * 1000, v).unwrap();
        }
        total_bytes += frame_buf.len() as u64;
        let mut count = 0usize;
        let err = for_each_frame(&frame_buf, |f| {
            black_box(f.id);
            count += 1;
        });
        assert!(err.is_none() && count == 32);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print("nt4_codec_batch_32", total_bytes, elapsed, allocs);
}

pub(super) async fn bench_nt4_server_fanout(topics: usize, ticks: usize, clients: usize) {
    use orion_nt4::{
        Client as NtClient, ClientConfig, Properties, Server as NtServer, ServerConfig,
        SubscribeOptions, TopicEvent, Value,
    };

    let server = NtServer::start(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        listen: true,
        emit_local_values: false,
        ..ServerConfig::default()
    })
    .await
    .unwrap();
    let addr = server.local_addr();
    let handle = server.handle();

    let names: Vec<String> = (0..topics)
        .map(|i| format!("/orion/telemetry/t{i}"))
        .collect();
    for name in &names {
        handle.publish(name, "double", Properties::new()).unwrap();
    }

    let mut nt_clients = Vec::with_capacity(clients);
    let mut subs = Vec::with_capacity(clients);
    for c in 0..clients {
        let mut cfg = ClientConfig::new(addr.ip().to_string(), format!("sub{c}"));
        cfg.port = addr.port();
        let cli = NtClient::start(cfg);
        let sub = cli
            .handle()
            .subscribe(
                &["/orion/telemetry/"],
                SubscribeOptions {
                    prefix: true,
                    ..SubscribeOptions::default()
                },
            )
            .unwrap();
        nt_clients.push(cli);
        subs.push(sub);
    }

    // Wait for all clients to receive announces for all topics.
    for sub in &mut subs {
        let mut announced = 0usize;
        while announced < topics {
            match tokio::time::timeout(Duration::from_secs(5), sub.next())
                .await
                .expect("nt4 announce timeout")
            {
                Some(TopicEvent::Announced(_)) => announced += 1,
                Some(_) => {}
                None => panic!("nt4 sub closed early"),
            }
        }
    }

    let received = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let wake = std::rc::Rc::new(tokio::sync::Notify::new());
    let mut drain_tasks = Vec::with_capacity(clients);
    for mut sub in subs {
        let received = std::rc::Rc::clone(&received);
        let wake = std::rc::Rc::clone(&wake);
        drain_tasks.push(tokio::task::spawn_local(async move {
            while let Some(ev) = sub.next().await {
                if matches!(ev, TopicEvent::Value { .. }) {
                    received.set(received.get() + 1);
                    wake.notify_one();
                }
            }
        }));
    }

    // Warmup
    let mut expected = 0usize;
    for step in 0..8_usize {
        for (i, name) in names.iter().enumerate() {
            handle
                .set_value(name, Value::Double((step * topics + i) as f64))
                .unwrap();
        }
        expected += topics * clients;
        while received.get() < expected {
            tokio::time::timeout(Duration::from_secs(2), wake.notified())
                .await
                .expect("nt4 warmup timeout");
        }
    }

    let mut lats = Vec::with_capacity(ticks);
    let before = thread_counts();
    let t0 = Instant::now();
    for step in 100..(100 + ticks) {
        let f0 = Instant::now();
        for (i, name) in names.iter().enumerate() {
            handle
                .set_value(name, Value::Double((step * topics + i) as f64))
                .unwrap();
        }
        expected += topics * clients;
        while received.get() < expected {
            tokio::time::timeout(Duration::from_secs(2), wake.notified())
                .await
                .expect("nt4 fanout timeout");
        }
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(
        "nt4_srv_20t_3sub",
        (topics * ticks * clients * 16) as u64,
        elapsed,
        allocs,
    );

    for t in drain_tasks {
        t.abort();
    }
    drop(nt_clients);
    drop(server);
}

pub(super) fn bench_nt4_gw_take(count: usize, iters: usize) {
    use orion_nt4::Value;
    use orion_nt4_gateway::{Entry, Mapped};

    let node: NodeName = "board".parse().unwrap();
    let topics = std::rc::Rc::new(std::cell::RefCell::new(Topics::new(
        node,
        BrokerConfig {
            max_bytes: 32 << 20,
            ..BrokerConfig::default()
        },
    )));
    let accepted: Vec<Entry> = (0..count)
        .map(|i| {
            format!("nt4.in.t{i}:val=double[]@/robot/in/t{i}")
                .parse()
                .unwrap()
        })
        .collect();
    let mut mapped = Mapped::new(&topics, Vec::new(), &accepted, 1024).unwrap();
    let target = format!("/robot/in/t{}", count - 1);
    let val = Value::DoubleArray(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]);

    for _ in 0..64 {
        mapped.take(&target, &val, shm_ring::SampleTime::now());
    }
    let mut lats = Vec::with_capacity(iters);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..iters {
        let f0 = Instant::now();
        mapped.take(&target, &val, shm_ring::SampleTime::now());
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print("nt4_gw_take_64", (iters * 64) as u64, elapsed, allocs);
}

/// Only the server form's take of a client's value, `iters` times, as the gateway does it:
/// the value's time on the server's clock turned into one here, then published. For counting
/// instructions.
pub(super) fn bench_nt4_gw_take_only(iters: usize) {
    use orion_nt4::Value;
    use orion_nt4_gateway::{Entry, Mapped};

    let topics = std::rc::Rc::new(std::cell::RefCell::new(Topics::new(
        "board".parse().unwrap(),
        BrokerConfig::default(),
    )));
    let accepted: Vec<Entry> = vec!["nt4.in:val=double@/robot/in".parse().unwrap()];
    let mut mapped = Mapped::new(&topics, Vec::new(), &accepted, 1024).unwrap();
    let val = Value::Double(1.5);
    let base_us = 7_000_000;
    let stamp = (shm_ring::SampleTime::now().as_nanos() / 1_000) as i64 + base_us - 1_000;
    for _ in 0..iters {
        let at = orion_nt4_gateway::taken_at(stamp, base_us);
        mapped.take("/robot/in", &val, at);
    }
}

/// The gateway's turn over `count` mapped topics, each with a new sample every turn: the
/// newest of each (`prefix` empty), or every sample (`prefix` `*`).
pub(super) fn bench_nt4_gw_turn(count: usize, iters: usize, prefix: &str) {
    use orion_broker::LocalPublisher;
    use orion_msg_topics::FieldType;
    use orion_nt4_gateway::{Entry, Far, Mapped};
    use shm_ring::{FieldId, SampleTime};

    let node: NodeName = "board".parse().unwrap();
    let topics = std::rc::Rc::new(std::cell::RefCell::new(Topics::new(
        node,
        BrokerConfig {
            max_bytes: 32 << 20,
            ..BrokerConfig::default()
        },
    )));
    let mut publishers: Vec<LocalPublisher> = (0..count)
        .map(|i| {
            let name = format!("out.t{i}");
            LocalPublisher::declare(&topics, &name, &[("v", FieldType::Float, "")], 64, 8).unwrap()
        })
        .collect();
    let Ok(rules) = (0..count)
        .map(|i| format!("{prefix}out.t{i}:v=double@/robot/out/t{i}").parse())
        .collect::<Result<Vec<Entry>, String>>()
    else {
        println!("nt4_gw_turn_{count}{prefix}: rule not understood here");
        return;
    };
    /// Takes every value, as an NT4 side does, and keeps none.
    struct Sink;
    impl Far for Sink {
        fn set(
            &mut self,
            _at: usize,
            _entry: &Entry,
            value: orion_nt4::Value,
            at_ns: u64,
            _first: bool,
        ) -> bool {
            black_box((value, at_ns));
            true
        }

        fn withdraw(&mut self, _at: usize, _entry: &Entry) {}
    }
    /// The other NT4 side: a board's binary has both gateway forms, so the turn is built for
    /// two, as there.
    struct Other(u64);
    impl Far for Other {
        fn set(
            &mut self,
            _at: usize,
            _entry: &Entry,
            value: orion_nt4::Value,
            at_ns: u64,
            _first: bool,
        ) -> bool {
            self.0 += at_ns;
            black_box(value);
            true
        }

        fn withdraw(&mut self, _at: usize, _entry: &Entry) {}
    }

    let mut mapped = Mapped::new(&topics, rules, &[], 1024).unwrap();
    let mut n = 0_u64;
    let mut round = |publishers: &mut Vec<LocalPublisher>| {
        n += 1;
        let bytes = (n as f64).to_le_bytes();
        for publisher in publishers.iter_mut() {
            publisher
                .publish(SampleTime::now(), &[(FieldId(0), &bytes)])
                .unwrap();
        }
    };
    for _ in 0..64 {
        round(&mut publishers);
        mapped.turn(&mut Sink);
    }
    let mut other = Other(0);
    round(&mut publishers);
    mapped.turn(&mut other);
    black_box(other.0);
    let mut lats = Vec::with_capacity(iters);
    let before = thread_counts();
    let mut busy = Duration::ZERO;
    for _ in 0..iters {
        round(&mut publishers);
        let f0 = Instant::now();
        mapped.turn(&mut Sink);
        let took = f0.elapsed();
        busy += took;
        lats.push(took.as_nanos() as u64);
    }
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    let label = format!(
        "nt4_gw_turn_{count}{}",
        if prefix.is_empty() { "" } else { "_every" }
    );
    println!(
        "{label} avg {:.0} ns a turn, {:.1} ns a topic",
        mean_ns(&lats),
        mean_ns(&lats) / count as f64
    );
    Spread::of(lats).print(&label, (iters * count) as u64, busy, allocs);
}

/// The server form's set of one value: as it was (`set_value`, stamped when set) and as it
/// is (stamped when measured, from the sample's time).
pub(super) async fn bench_nt4_server_set(iters: usize) {
    use orion_nt4::{Properties, Server, ServerConfig, Value};
    use shm_ring::SampleTime;

    let server = Server::start(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        persist_path: None,
        emit_local_values: false,
        ..ServerConfig::default()
    })
    .await
    .unwrap();
    let host = server.handle();
    host.publish("/set/v", "double", Properties::new()).unwrap();
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for i in 0..iters {
        let f0 = Instant::now();
        host.set_value("/set/v", Value::Double(i as f64)).unwrap();
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    println!("nt4_server_set_value avg {:.0} ns", mean_ns(&lats));
    Spread::of(lats).print("nt4_server_set_value", iters as u64, t0.elapsed(), 0);
    if std::env::var("ORION_NT4_SET_PLAIN").is_ok_and(|v| v == "1") {
        return;
    }
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for i in 0..iters {
        let at_ns = SampleTime::now().as_nanos();
        let f0 = Instant::now();
        // As the server form's set does it.
        let now_us = host.now_us();
        let now_ns = SampleTime::now().as_nanos();
        let age_us = i64::try_from(now_ns.saturating_sub(at_ns) / 1_000).unwrap_or(i64::MAX);
        let stamp = if at_ns <= now_ns && age_us < 60_000_000 {
            now_us - age_us
        } else {
            now_us
        };
        host.set_value_at("/set/v", Value::Double(i as f64), black_box(stamp), false)
            .unwrap();
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    println!("nt4_server_set_value_at avg {:.0} ns", mean_ns(&lats));
    Spread::of(lats).print("nt4_server_set_value_at", iters as u64, t0.elapsed(), 0);
}

fn mean_ns(lats: &[u64]) -> f64 {
    lats.iter().sum::<u64>() as f64 / lats.len().max(1) as f64
}
