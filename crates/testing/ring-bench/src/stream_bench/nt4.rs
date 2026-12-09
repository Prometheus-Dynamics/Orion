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
        .map(|i| Entry {
            topic: format!("nt4.in.t{i}").parse().unwrap(),
            field: "val".to_owned(),
            nt_type: "double[]".to_owned(),
            nt_name: format!("/robot/in/t{i}"),
        })
        .collect();
    let mut mapped = Mapped::new(&topics, Vec::new(), &accepted, 1024).unwrap();
    let target = format!("/robot/in/t{}", count - 1);
    let val = Value::DoubleArray(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]);

    for _ in 0..64 {
        mapped.take(&target, &val);
    }
    let mut lats = Vec::with_capacity(iters);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..iters {
        let f0 = Instant::now();
        mapped.take(&target, &val);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print("nt4_gw_take_64", (iters * 64) as u64, elapsed, allocs);
}
