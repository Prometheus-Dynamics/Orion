//! The benches of a client's idle drain over TCP and of the shared-memory buffer pool.

use std::hint::black_box;
use std::time::{Duration, Instant};

use orion_broker::{Broker, BrokerConfig};
use orion_broker_buffers::BrokerBuffers;
use orion_buffers::{Buffers, HoldLimits, NextBatch, Pool};
use orion_connect::{Address, Client, Handler, Options, Session};
use orion_keys::{Keys, KeysConfig, SharedKeys};
use orion_measure::thread_counts;
use orion_scratch::Scratch;
use orion_server::{Admits, Comm, Limits, Policy, Roles, Security};
use orion_tcp::{TcpCarrier, TcpOptions};
use orion_topics::Topics as ClientTopics;
use orion_types::NodeName;
use orion_unix::UnixCarrier;
use orion_wire::kind;
use shm_ring::SampleTime;

use super::Spread;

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

pub(super) fn bench_connect_tcp_drain(iters: usize) {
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

pub(super) fn bench_shm_buffers(frames: usize) {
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
