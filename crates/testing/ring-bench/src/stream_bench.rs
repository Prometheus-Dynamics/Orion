//! End-to-end streaming benchmarks for Orion's transport, codec, fanout, and gateway hot paths.
//!
//! Measures throughput, P50/P90/P99/MAX frame latency, and heap allocations per frame via
//! [`orion_measure::CountingAlloc`].

use std::hint::black_box;
use std::time::{Duration, Instant};

use orion_broker::{Broker, BrokerConfig, LocalPublisher, Topics};
use orion_broker_buffers::BrokerBuffers;
use orion_buffers::{Buffers, HoldLimits, NextBatch, Pool};
use orion_connect::{Address, Client, Handler, Options, Session};
use orion_keys::{Keys, KeysConfig, SharedKeys};
use orion_measure::{CountingAlloc, thread_counts};
use orion_msg_topics::{FieldType, Opened, Sample, SampleFlags, Subscribe};
use orion_outbound::{Outbound, OutboundLimits};
use orion_scratch::Scratch;
use orion_server::{
    Admits, Carrier, Comm, Connection, Delivery, FdSet, FrameRead, FrameWrite, Limits, Policy,
    Principal, Roles, Security, mem,
};
use orion_tcp::{TcpCarrier, TcpOptions};
use orion_topics::Topics as ClientTopics;
use orion_types::{NodeName, TopicName, TopicRef};
use orion_unix::{UnixCarrier, UnixConnection};
use orion_wire::{Bytes, Decode, FrameHeader, encode_body, frame, kind};
use orion_ws::{Heard, WsListener, WsOptions};
use shm_ring::{FieldId, SampleTime};

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc::system();

struct Spread(Vec<u64>);

impl Spread {
    fn of(mut nanos: Vec<u64>) -> Self {
        nanos.sort_unstable();
        Self(nanos)
    }

    fn at_us(&self, percent: usize) -> f64 {
        if self.0.is_empty() {
            return f64::NAN;
        }
        let idx = (self.0.len() * percent / 100).min(self.0.len() - 1);
        self.0[idx] as f64 / 1000.0
    }

    fn avg_us(&self) -> f64 {
        if self.0.is_empty() {
            return f64::NAN;
        }
        let sum: u128 = self.0.iter().map(|&n| u128::from(n)).sum();
        (sum as f64 / self.0.len() as f64) / 1000.0
    }

    fn print(&self, name: &str, total_bytes: u64, elapsed: Duration, allocs: u64) {
        let mb_s = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        let fps = self.0.len() as f64 / elapsed.as_secs_f64();
        let allocs_per_frame = allocs as f64 / self.0.len().max(1) as f64;
        println!(
            "{name:<24} | {mb_s:7.1} MB/s | {fps:8.0} fps | AVG {:7.1} us | P50 {:7.1} us | P90 {:7.1} us | P99 {:7.1} us | MAX {:7.1} us | allocs/f {allocs_per_frame:.2}",
            self.avg_us(),
            self.at_us(50),
            self.at_us(90),
            self.at_us(99),
            self.at_us(100),
        );
    }
}

async fn bench_tcp(name: &str, security: Security, frame_size: usize, frames: usize) {
    let server_keys = SharedKeys::new(Keys::open(KeysConfig::in_memory("srv"), security).unwrap());
    let client_keys = SharedKeys::new(Keys::open(KeysConfig::in_memory("cli"), security).unwrap());
    if security == Security::On {
        let cli_pub = client_keys.lock().identity().public();
        let srv_pub = server_keys.lock().identity().public();
        let cli_name: NodeName = "cli".parse().unwrap();
        let srv_name: NodeName = "srv".parse().unwrap();
        server_keys.lock().trust_peer(&cli_name, cli_pub).unwrap();
        client_keys.lock().trust_peer(&srv_name, srv_pub).unwrap();
    }
    let srv_opts = TcpOptions {
        security,
        keys: server_keys,
        max_frame: (frame_size + 1024) as u32,
        handshake: Duration::from_secs(5),
    };
    let cli_opts = TcpOptions {
        security,
        keys: client_keys,
        max_frame: (frame_size + 1024) as u32,
        handshake: Duration::from_secs(5),
    };
    let mut carrier = TcpCarrier::bind("127.0.0.1:0".parse().unwrap(), srv_opts)
        .await
        .unwrap();
    let addr = carrier.local_addr().unwrap();

    let (srv_res, cli_res) =
        tokio::join!(carrier.accept(), orion_tcp::connect(addr, &cli_opts, None));
    let (mut srv_read, mut srv_write) = srv_res.unwrap().split();
    let (mut cli_read, mut cli_write) = cli_res.unwrap().split();

    let payload = vec![0xA5_u8; frame_size];
    let mut rx_buf = vec![0_u8; frame_size + 64];
    let mut fds = FdSet::default();

    // Warmup
    let warmup = 16;
    let total = warmup + frames;
    let sender = tokio::task::spawn_local(async move {
        for _ in 0..total {
            srv_write.send(&payload, &[]).await.unwrap();
        }
        // Keep write half alive until receiver acks done.
        let mut done = [0_u8; 8];
        let _ = srv_read.recv(&mut done, &mut FdSet::default()).await;
    });

    for _ in 0..warmup {
        let got = cli_read.recv(&mut rx_buf, &mut fds).await.unwrap().unwrap();
        assert_eq!(got, frame_size);
    }

    let mut lats = Vec::with_capacity(frames);
    let before_allocs = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        let got = cli_read.recv(&mut rx_buf, &mut fds).await.unwrap().unwrap();
        assert_eq!(got, frame_size);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before_allocs.allocs);
    let _ = cli_write.send(&[1_u8; 4], &[]).await;
    sender.await.unwrap();

    Spread::of(lats).print(name, (frame_size * frames) as u64, elapsed, allocs);
}

async fn bench_ws(name: &str, client_to_server: bool, frame_size: usize, frames: usize) {
    let mut listener = WsListener::bind("127.0.0.1:0".parse().unwrap(), WsOptions::default())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let mut incoming = listener.protocol("bench");
    let listen_task = tokio::task::spawn_local(listener.run());

    let (srv_sock, cli_sock) = tokio::join!(
        incoming.next(),
        orion_ws::connect(addr, "/bench", "bench", None)
    );
    let srv_sock = srv_sock.unwrap();
    let cli_sock = cli_sock.unwrap();
    listen_task.abort();

    let (mut writer, mut reader) = if client_to_server {
        (cli_sock.write, srv_sock.read)
    } else {
        (srv_sock.write, cli_sock.read)
    };

    let payload = vec![0x5A_u8; frame_size];
    let warmup = 16;
    let total = warmup + frames;
    let sender = tokio::task::spawn_local(async move {
        for _ in 0..total {
            writer.send_binary(&payload).await.unwrap();
        }
        writer
    });

    let max_msg = frame_size + 1024;
    for _ in 0..warmup {
        let heard = reader.next(max_msg).await.unwrap().unwrap();
        assert_eq!(heard, Heard::Binary);
        assert_eq!(reader.message().len(), frame_size);
    }

    let mut lats = Vec::with_capacity(frames);
    let before_allocs = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        let heard = reader.next(max_msg).await.unwrap().unwrap();
        assert_eq!(heard, Heard::Binary);
        assert_eq!(reader.message().len(), frame_size);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before_allocs.allocs);
    let _writer = sender.await.unwrap();

    Spread::of(lats).print(name, (frame_size * frames) as u64, elapsed, allocs);
}

fn bench_wire_codec(frame_size: usize, frames: usize) {
    let payload = vec![0xCD_u8; frame_size];
    let mut out = vec![0_u8; frame_size + 64];

    for _ in 0..16 {
        let len =
            frame::encode(FrameHeader::new(kind::TOPIC_SAMPLE, 1), &payload, &mut out).unwrap();
        black_box(len);
    }
    let mut lats = Vec::with_capacity(frames);
    let before = thread_counts();
    let t0 = Instant::now();
    for seq in 0..frames {
        let f0 = Instant::now();
        let len = frame::encode(
            FrameHeader::new(kind::TOPIC_SAMPLE, seq as u16),
            &payload,
            &mut out,
        )
        .unwrap();
        let view = frame::decode(&out[..len]).unwrap();
        black_box(view.payload().len());
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(
        "wire_enc_dec_64k",
        (frame_size * frames) as u64,
        elapsed,
        allocs,
    );

    let sample = Sample {
        handle: 7,
        field: 0,
        time: SampleTime::from_nanos(123_456_789),
        flags: SampleFlags(0),
        payload: Bytes(&payload),
    };
    let mut lats = Vec::with_capacity(frames);
    let before = thread_counts();
    let t0 = Instant::now();
    for seq in 0..frames {
        let f0 = Instant::now();
        let len = encode_body(&sample, seq as u16, &mut out).unwrap();
        let view = frame::decode(&out[..len]).unwrap();
        let decoded = Sample::decode(view.payload()).unwrap();
        black_box(decoded.payload.0.len());
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(
        "wire_sample_64k",
        (frame_size * frames) as u64,
        elapsed,
        allocs,
    );
}

fn bench_broker_lookup(topic_count: usize, lookups: usize) {
    let mut topics = Topics::new("board".parse().unwrap(), BrokerConfig::default());
    let spec = shm_ring::Spec {
        fields: 1,
        history: 4,
        max_payload: 64,
        expiry_ms: 0,
    };
    let mut names = Vec::with_capacity(topic_count);
    for i in 0..topic_count {
        let name: TopicName = format!("sensor.ch{i:03}").parse().unwrap();
        topics.declare_internal(&name, &[], &spec).unwrap();
        names.push(name);
    }
    let target = &names[topic_count - 1];
    let mut lats = Vec::with_capacity(lookups);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..lookups {
        let f0 = Instant::now();
        black_box(topics.find(target));
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print("broker_find_256", lookups as u64, elapsed, allocs);
}

async fn bench_server_fanout(frame_size: usize, frames: usize, subs: usize) {
    let limits = Limits {
        max_frame: (frame_size + 1024) as u32,
        outbox_bytes: (frame_size * 8) as u32,
        ..Limits::default()
    };
    let comm = Comm::new("board".parse().unwrap(), Security::Off, None, limits);
    let (carrier, factory) = mem::carrier(Roles::CLIENT, frame_size * 4);
    let srv_task = tokio::task::spawn_local({
        let comm = comm.clone();
        async move { comm.serve(carrier).await }
    });
    let mut clients = Vec::with_capacity(subs);
    let hello = {
        let mut buf = vec![0_u8; 256];
        let body = orion_msg_session::Hello {
            name: "sub",
            roles: Roles::CLIENT,
            max_frame: (frame_size + 1024) as u32,
            revision: orion_wire::INTERFACE_REVISION,
            level: orion_wire::INTERFACE_LEVEL,
        };
        let len = encode_body(&body, 1, &mut buf).unwrap();
        buf.truncate(len);
        buf
    };
    let mut welcome_buf = vec![0_u8; 256];
    for _ in 0..subs {
        let mut conn = factory.connect(Principal::Anonymous);
        conn.send(&hello, &[]).await.unwrap();
        let _ = conn
            .recv(&mut welcome_buf, &mut FdSet::default())
            .await
            .unwrap();
        clients.push(conn);
    }
    let session_ids: Vec<_> = comm.with_sessions(|s| s.iter().map(|i| i.id).collect());
    assert_eq!(session_ids.len(), subs);

    // Spawn drains so outboxes never fill, and notify when each frame arrives.
    let delivered = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let wake_bench = std::rc::Rc::new(tokio::sync::Notify::new());
    let mut drain_tasks = Vec::with_capacity(subs);
    for mut conn in clients {
        let delivered = std::rc::Rc::clone(&delivered);
        let wake_bench = std::rc::Rc::clone(&wake_bench);
        drain_tasks.push(tokio::task::spawn_local(async move {
            let mut buf = vec![0_u8; frame_size + 4096];
            let mut fds = FdSet::default();
            loop {
                match conn.recv(&mut buf, &mut fds).await {
                    Ok(Some(_)) => {
                        delivered.set(delivered.get() + 1);
                        wake_bench.notify_one();
                    }
                    Ok(None) => break,
                    Err(e) => panic!("bench_server_fanout recv error: {e}"),
                }
            }
        }));
    }

    let payload = vec![0x3C_u8; frame_size];
    let mut encoded_sample = vec![0_u8; frame_size + 64];
    let sample_len = orion_wire::body::encode_fields(
        &Sample {
            handle: 1,
            field: 0,
            time: SampleTime::from_nanos(42),
            flags: SampleFlags(0),
            payload: Bytes(&payload),
        },
        &mut encoded_sample,
    )
    .unwrap();
    let encoded_sample = &encoded_sample[..sample_len];

    // Warmup
    let mut expected = 0usize;
    for _ in 0..8 {
        comm.with_sessions(|s| {
            for &id in &session_ids {
                s.send_frame(id, kind::TOPIC_SAMPLE, encoded_sample, [], Delivery::Must)
                    .unwrap();
            }
        });
        expected += subs;
        while delivered.get() < expected {
            tokio::time::timeout(Duration::from_secs(2), wake_bench.notified())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "warmup fanout timed out: delivered={} expected={}",
                        delivered.get(),
                        expected
                    )
                });
        }
    }

    let mut lats = Vec::with_capacity(frames);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        comm.with_sessions(|s| {
            for &id in &session_ids {
                s.send_frame(id, kind::TOPIC_SAMPLE, encoded_sample, [], Delivery::Must)
                    .unwrap();
            }
        });
        expected += subs;
        while delivered.get() < expected {
            tokio::time::timeout(Duration::from_secs(2), wake_bench.notified())
                .await
                .expect("fanout timed out");
        }
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(
        "srv_fanout_4x64k",
        (frame_size * frames * subs) as u64,
        elapsed,
        allocs,
    );

    srv_task.abort();
    for t in drain_tasks {
        t.abort();
    }
}

async fn bench_outbound_fanout(
    name: &str,
    frame_size: usize,
    frames: usize,
    fast_subs: usize,
    slow_subs: usize,
) {
    let node: NodeName = "board".parse().unwrap();
    let limits = Limits {
        max_frame: (frame_size + 1024) as u32,
        outbox_bytes: (frame_size * 4).max(128 * 1024) as u32,
        ..Limits::default()
    };
    let comm = Comm::new(node.clone(), Security::Off, None, limits);
    let anyone = Policy::new(Admits::ANYONE).without_grant();
    let broker = Broker::new(
        node,
        BrokerConfig {
            max_bytes: 32 << 20,
            declare: anyone,
            subscribe: anyone,
            ..BrokerConfig::default()
        },
    );
    let outbound = Outbound::start(
        &comm,
        &broker,
        OutboundLimits {
            max_bytes: (frame_size * 3).max(64 * 1024),
            ..OutboundLimits::default()
        },
    )
    .unwrap();
    let topics = broker.topics();
    comm.add_service(broker);
    let (carrier, factory) = mem::carrier(Roles::CLIENT, frame_size * 4);
    let srv_task = tokio::task::spawn_local({
        let comm = comm.clone();
        async move { comm.serve(carrier).await }
    });

    let mut publisher = LocalPublisher::declare(
        &topics,
        "cam.video",
        &[("frame", FieldType::Bytes, "")],
        8,
        frame_size as u32,
    )
    .unwrap();

    let hello = {
        let mut buf = vec![0_u8; 256];
        let body = orion_msg_session::Hello {
            name: "sub",
            roles: Roles::CLIENT,
            max_frame: (frame_size + 1024) as u32,
            revision: orion_wire::INTERFACE_REVISION,
            level: orion_wire::INTERFACE_LEVEL,
        };
        let len = encode_body(&body, 1, &mut buf).unwrap();
        buf.truncate(len);
        buf
    };
    let sub_req = {
        let mut buf = vec![0_u8; 256];
        let body = Subscribe {
            topic: TopicRef {
                node: None,
                topic: "cam.video".parse().unwrap(),
            },
            request: Bytes(&[]),
            max_held: 0,
            max_hold_ms: 0,
            back_ms: 0,
            count: 0,
            after: SampleTime::ZERO,
            after_n: 0,
            boot: 0,
        };
        let len = encode_body(&body, 2, &mut buf).unwrap();
        buf.truncate(len);
        buf
    };

    let open_sub = || async {
        let mut conn = factory.connect_without_descriptors(Principal::Anonymous);
        conn.send(&hello, &[]).await.unwrap();
        let mut buf = vec![0_u8; 4096];
        let mut fds = FdSet::default();
        let _ = conn.recv(&mut buf, &mut fds).await.unwrap(); // Welcome
        conn.send(&sub_req, &[]).await.unwrap();
        loop {
            let n = conn.recv(&mut buf, &mut fds).await.unwrap().unwrap();
            let view = frame::decode(&buf[..n]).unwrap();
            if view.kind() == kind::TOPIC_OPENED {
                let opened = Opened::decode(view.payload()).unwrap();
                assert!(!opened.shared_memory);
                break;
            }
        }
        conn
    };

    // Put slow subscribers BEFORE fast subscribers to stress head-of-line isolation.
    let mut slow_conns = Vec::with_capacity(slow_subs);
    for _ in 0..slow_subs {
        slow_conns.push(open_sub().await);
    }
    let mut fast_conns = Vec::with_capacity(fast_subs);
    for _ in 0..fast_subs {
        fast_conns.push(open_sub().await);
    }

    let delivered = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let wake_bench = std::rc::Rc::new(tokio::sync::Notify::new());
    let mut drain_tasks = Vec::with_capacity(fast_subs);
    for mut conn in fast_conns {
        let delivered = std::rc::Rc::clone(&delivered);
        let wake_bench = std::rc::Rc::clone(&wake_bench);
        drain_tasks.push(tokio::task::spawn_local(async move {
            let mut buf = vec![0_u8; frame_size + 4096];
            let mut fds = FdSet::default();
            while let Ok(Some(n)) = conn.recv(&mut buf, &mut fds).await {
                let view = frame::decode(&buf[..n]).unwrap();
                if view.kind() == kind::TOPIC_SAMPLE {
                    delivered.set(delivered.get() + 1);
                    wake_bench.notify_one();
                }
            }
        }));
    }

    let payload = vec![0x7E_u8; frame_size];
    let mut expected = 0usize;
    let mut seq = 1_u64;
    for _ in 0..12 {
        publisher
            .publish(SampleTime::from_nanos(seq), &[(FieldId(0), &payload)])
            .unwrap();
        seq += 1;
        expected += fast_subs;
        while delivered.get() < expected {
            tokio::time::timeout(Duration::from_secs(2), wake_bench.notified())
                .await
                .expect("outbound warmup timed out");
        }
    }

    let mut lats = Vec::with_capacity(frames);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        publisher
            .publish(SampleTime::from_nanos(seq), &[(FieldId(0), &payload)])
            .unwrap();
        seq += 1;
        expected += fast_subs;
        while delivered.get() < expected {
            tokio::time::timeout(Duration::from_secs(2), wake_bench.notified())
                .await
                .expect("outbound fanout timed out");
        }
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(
        name,
        (frame_size * frames * fast_subs) as u64,
        elapsed,
        allocs,
    );

    drop(slow_conns);
    drop(outbound);
    srv_task.abort();
    for t in drain_tasks {
        t.abort();
    }
}

async fn bench_unix(name: &str, frame_size: usize, frames: usize) {
    let dir = Scratch::new("bench-unix");
    let sock = dir.join("orion.sock");
    let mut carrier = UnixCarrier::bind(&sock, None, &[]).unwrap();
    let (srv_res, cli_res) = tokio::join!(carrier.accept(), UnixConnection::connect(&sock));
    let (mut srv_read, mut srv_write) = srv_res.unwrap().split();
    let (mut cli_read, cli_write) = cli_res.unwrap().split();

    let payload = vec![0x5C_u8; frame_size];
    let mut rx_buf = vec![0_u8; frame_size + 64];
    let mut fds = FdSet::default();

    let warmup = 16;
    let total = warmup + frames;
    let sender = tokio::task::spawn_local(async move {
        for _ in 0..total {
            srv_write.send(&payload, &[]).await.unwrap();
        }
        // Keep write half alive until receiver finishes.
        let mut hold = [0_u8; 16];
        let mut fds = FdSet::default();
        let _ = srv_read.recv(&mut hold, &mut fds).await;
    });

    for _ in 0..warmup {
        let n = cli_read.recv(&mut rx_buf, &mut fds).await.unwrap().unwrap();
        black_box(n);
    }

    let mut lats = Vec::with_capacity(frames);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        let n = cli_read.recv(&mut rx_buf, &mut fds).await.unwrap().unwrap();
        black_box(n);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(name, (frame_size * frames) as u64, elapsed, allocs);

    drop(cli_write);
    drop(cli_read);
    sender.abort();
}

struct DummyHandler(&'static [u8]);
impl Handler for DummyHandler {
    fn kinds(&self) -> &'static [u8] {
        self.0
    }
    fn handle(
        &mut self,
        _frame: &orion_connect::Incoming<'_>,
        _cx: &mut orion_connect::Cx<'_>,
    ) -> Result<(), orion_connect::ClientError> {
        Ok(())
    }
}

struct CountingHandler(std::rc::Rc<std::cell::Cell<usize>>);
impl Handler for CountingHandler {
    fn kinds(&self) -> &'static [u8] {
        &[kind::TOPIC_SAMPLE]
    }
    fn handle(
        &mut self,
        frame: &orion_connect::Incoming<'_>,
        _cx: &mut orion_connect::Cx<'_>,
    ) -> Result<(), orion_connect::ClientError> {
        black_box(frame.payload().len());
        self.0.set(self.0.get() + 1);
        Ok(())
    }
}

fn bench_connect_tcp_drain(iters: usize) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_thread = std::thread::spawn(move || {
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let node: NodeName = "board".parse().unwrap();
            let comm = Comm::new(node, Security::Off, None, Limits::default());
            let keys =
                SharedKeys::new(Keys::open(KeysConfig::in_memory("srv"), Security::Off).unwrap());
            let opts = TcpOptions {
                security: Security::Off,
                keys,
                max_frame: 64 * 1024,
                handshake: Duration::from_secs(5),
            };
            let carrier = TcpCarrier::bind("127.0.0.1:0".parse().unwrap(), opts)
                .await
                .unwrap();
            let addr = carrier.local_addr().unwrap();
            addr_tx.send(addr).unwrap();
            let task = tokio::task::spawn_local(async move { comm.serve(carrier).await });
            let _ = stop_rx.await;
            task.abort();
        });
    });
    let addr = addr_rx.recv().unwrap();
    let session = Session::connect(
        &Address::Network {
            host: addr.to_string(),
            key: None,
        },
        "bench",
        Options::default(),
    )
    .unwrap();
    let client = Client::new(session);
    // Register several handlers to stress dispatch table lookup.
    client.add(std::rc::Rc::new(std::cell::RefCell::new(DummyHandler(&[
        kind::FILE_STATUS,
        kind::FILE_BEGIN,
    ]))));
    client.add(std::rc::Rc::new(std::cell::RefCell::new(DummyHandler(&[
        kind::PUT,
        kind::GET,
    ]))));
    let count = std::rc::Rc::new(std::cell::Cell::new(0usize));
    client.add(std::rc::Rc::new(std::cell::RefCell::new(CountingHandler(
        count,
    ))));

    for _ in 0..32 {
        client.drain().unwrap();
    }
    let mut lats = Vec::with_capacity(iters);
    let before = thread_counts();
    let t0 = Instant::now();
    for _ in 0..iters {
        let f0 = Instant::now();
        client.drain().unwrap();
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print("connect_tcp_idle_drain", 0, elapsed, allocs);

    drop(client);
    let _ = stop_tx.send(());
    let _ = srv_thread.join();
}

fn bench_shm_buffers(frames: usize) {
    let dir = Scratch::new("bench-shm-buf");
    let sock = dir.join("orion.sock");
    let sock_srv = sock.clone();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let node: NodeName = "board".parse().unwrap();
            let comm = Comm::new(node.clone(), Security::Off, None, Limits::default());
            let anyone = Policy::new(Admits::ANYONE).without_grant();
            let broker = Broker::new(
                node,
                BrokerConfig {
                    declare: anyone,
                    subscribe: anyone,
                    ..BrokerConfig::default()
                },
            );
            let broker_bufs = BrokerBuffers::new(&broker, anyone);
            comm.add_service(broker_bufs);
            comm.add_service(broker);
            let carrier = UnixCarrier::bind(&sock_srv, None, &[]).unwrap();
            ready_tx.send(()).unwrap();
            let task = tokio::task::spawn_local(async move { comm.serve(carrier).await });
            let _ = stop_rx.await;
            task.abort();
        });
    });
    ready_rx.recv().unwrap();

    let pub_sess = Session::connect(
        &Address::Local(sock.clone()),
        "cam",
        Options {
            roles: Roles::CLIENT.and(Roles::PROVIDER),
            ..Options::default()
        },
    )
    .unwrap();
    let pub_cli = Client::new(pub_sess);
    let pub_topics = ClientTopics::new(&pub_cli);
    let pub_bufs = Buffers::new(&pub_cli, &pub_topics);
    let pool = Pool::in_memory(1, 8, 64 * 1024).unwrap();
    let mut producer = pub_bufs.declare("cam.frames", 16, 64, pool).unwrap();

    let sub_sess = Session::connect(&Address::Local(sock), "vision", Options::default()).unwrap();
    let sub_cli = Client::new(sub_sess);
    let sub_topics = ClientTopics::new(&sub_cli);
    let sub_bufs = Buffers::new(&sub_cli, &sub_topics);
    let mut consumer = sub_bufs
        .subscribe(
            "cam.frames",
            &[],
            HoldLimits {
                max_held: 4,
                max_hold_ms: 0,
            },
        )
        .unwrap();

    // Handshake pool + marks.
    for _ in 0..100 {
        producer.poll().unwrap();
        sub_cli.drain().unwrap();
        if consumer.pool().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(consumer.pool().is_some(), "pool should attach");

    let meta = [0x42_u8; 32];
    for seq in 1..=16_u64 {
        let buf = producer.take().unwrap();
        producer
            .publish(&[buf], SampleTime::from_nanos(seq), &meta)
            .unwrap();
        match consumer.next() {
            NextBatch::Frame(batch) => {
                black_box(batch.meta.len());
                drop(batch.held);
            }
            other => panic!("unexpected warmup batch: {other:?}"),
        }
    }

    let mut lats = Vec::with_capacity(frames);
    let before = thread_counts();
    let t0 = Instant::now();
    for seq in 100..(100 + frames as u64) {
        let f0 = Instant::now();
        let buf = producer.take().unwrap();
        producer
            .publish(&[buf], SampleTime::from_nanos(seq), &meta)
            .unwrap();
        match consumer.next() {
            NextBatch::Frame(batch) => {
                black_box(batch.meta.len());
                drop(batch.held);
            }
            other => panic!("unexpected batch: {other:?}"),
        }
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before.allocs);
    Spread::of(lats).print(
        "shm_buf_64k_zero_copy",
        (64 * 1024 * frames) as u64,
        elapsed,
        allocs,
    );

    drop(consumer);
    drop(producer);
    let _ = stop_tx.send(());
    let _ = srv_thread.join();
}

fn bench_nt4_codec(iters: usize) {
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

async fn bench_nt4_server_fanout(topics: usize, ticks: usize, clients: usize) {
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

fn bench_nt4_gw_take(count: usize, iters: usize) {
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

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let run_all = args.is_empty();
    let has = |flag: &str| run_all || args.iter().any(|a| a == flag);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    println!("# Orion Stream Bench");
    local.block_on(&runtime, async {
        if has("--round1") {
            bench_tcp("tcp_plain_64k", Security::Off, 64 * 1024, 500).await;
            bench_tcp("tcp_signed_64k", Security::On, 64 * 1024, 500).await;
            bench_tcp("tcp_signed_160k", Security::On, 160 * 1024, 300).await;
            bench_ws("ws_srv_160k", false, 160 * 1024, 300).await;
            bench_ws("ws_cli_masked_160k", true, 160 * 1024, 300).await;
            bench_ws("ws_cli_masked_4k", true, 4 * 1024, 1000).await;
        }
        if has("--round2") {
            bench_wire_codec(64 * 1024, 2000);
            bench_broker_lookup(256, 50_000);
            bench_server_fanout(64 * 1024, 300, 4).await;
        }
        if has("--round3") {
            bench_outbound_fanout("outbound_4sub_64k", 64 * 1024, 300, 4, 0).await;
            bench_outbound_fanout("outbound_fast_vs_2slow", 16 * 1024, 500, 1, 2).await;
        }
        if has("--round4") {
            bench_unix("unix_64k", 64 * 1024, 500).await;
            bench_unix("unix_4k", 4 * 1024, 2000).await;
            bench_connect_tcp_drain(20_000);
            bench_shm_buffers(50_000);
        }
        if has("--round5") {
            bench_nt4_codec(5_000);
            bench_nt4_server_fanout(20, 200, 3).await;
            bench_nt4_gw_take(64, 50_000);
        }
    });
}
