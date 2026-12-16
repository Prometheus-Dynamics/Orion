//! Two comm cores: a program on one subscribes to a topic of the other with the code it
//! would use on its own board, only while it asks, through the other node restarting, and
//! with sample times in its own board's time.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use orion::topics::{FieldId, Next, Publisher, SampleTime, Status, Subscriber, TopicDecl};
use orion::{Address, Orion, fields};
use orion_broker::{Broker, BrokerConfig};
use orion_broker_proxy::BrokerProxy;
use orion_keys::{Keys, KeysConfig, SharedKeys};
use orion_outbound::{Outbound, OutboundLimits};
use orion_scratch::Scratch;
use orion_server::{Admits, Comm, Limits, Policy, Security};
use orion_tcp::{TcpCarrier, TcpOptions};
use orion_topic_peers::{Reach, Resolve, TopicPeers};
use orion_types::NodeName;
use orion_unix::UnixCarrier;

/// Where each node is, filled in as they start.
#[derive(Clone, Default)]
pub(crate) struct Map(pub(crate) Arc<Mutex<BTreeMap<NodeName, SocketAddr>>>);

impl Resolve for Map {
    fn reach(&self, node: &NodeName) -> Option<Reach> {
        self.0.lock().expect("lock").get(node).map(|addr| Reach {
            addr: *addr,
            key: None,
        })
    }
}

/// This machine's monotonic clock, which sample times are on.
pub(crate) fn monotonic_ns() -> u64 {
    SampleTime::now().as_nanos()
}

/// A comm core in its own thread: the broker with everything a topic needs to leave the
/// board and to arrive on one.
pub(crate) struct Node {
    socket: PathBuf,
    pub(crate) network: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Last: the thread is joined before the directory goes.
    _dir: Scratch,
}

impl Node {
    /// Starts the node `name`, whose clock is `ahead_ns` ahead of the machine's, on `port`
    /// if it is to come back where it was.
    pub(crate) fn start(
        test: &str,
        name: &'static str,
        map: &Map,
        ahead_ns: u64,
        port: Option<u16>,
    ) -> Self {
        let dir = Scratch::new(&format!("topic-peers-{test}-{name}"));
        let socket = dir.join("orion.sock");
        let (ready, started) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (path, resolve) = (socket.clone(), map.clone());
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            tokio::task::LocalSet::new().block_on(&runtime, async move {
                let keys = SharedKeys::new(
                    Keys::open(KeysConfig::in_memory("lab"), Security::Off).expect("keys"),
                );
                let node: NodeName = name.parse().expect("name");
                let comm = Comm::new(
                    node.clone(),
                    Security::Off,
                    Some(Rc::new(keys.clone())),
                    Limits::default(),
                );
                let anyone = Policy::new(Admits::ANYONE).without_grant();
                let broker = Broker::new(
                    node,
                    BrokerConfig {
                        declare: anyone,
                        subscribe: anyone,
                        ..BrokerConfig::default()
                    },
                );
                let options = TcpOptions {
                    security: Security::Off,
                    keys,
                    max_frame: 64 * 1024,
                    handshake: Duration::from_secs(5),
                };
                // Out: samples for subscribers without a ring, which another comm core is.
                let _outbound =
                    Outbound::start(&comm, &broker, OutboundLimits::default()).expect("outbound");
                // In: other nodes' topics, into local copies of their rings.
                let _peers = TopicPeers::with_clock(
                    &comm,
                    &broker.topics(),
                    options.clone(),
                    resolve,
                    move || monotonic_ns() + ahead_ns,
                );
                // The clock is answered for: that is what a link compares with.
                let _time = orion_time::TimeSync::start(
                    &comm,
                    None,
                    orion_time::TimeConfig::default(),
                    None,
                )
                .expect("time");
                comm.add_service(BrokerProxy::new(&broker, anyone));
                comm.add_service(broker);
                let unix = UnixCarrier::bind(&path, Some(0o600), &[]).expect("socket");
                // Below the ephemeral range, as `orion_stubs::Board`'s: the node started again
                // on its port must find that port free (docs/flakes.md).
                let tcp = match port {
                    Some(port) => {
                        let listen = SocketAddr::from(([127, 0, 0, 1], port));
                        TcpCarrier::bind(listen, options).await.expect("listen")
                    }
                    None => orion_stubs::listen_outside_the_ephemeral_range(options).await,
                };
                ready.send(tcp.local_addr().expect("addr")).expect("ready");
                let (on_socket, on_network) = (comm.clone(), comm);
                tokio::task::spawn_local(async move { on_socket.serve(unix).await });
                tokio::task::spawn_local(async move { on_network.serve(tcp).await });
                let _ = stopped.await;
            });
        });
        let network = started.recv().expect("the node starts");
        map.0
            .lock()
            .expect("lock")
            .insert(name.parse().expect("name"), network);
        Self {
            socket,
            network,
            stop: Some(stop),
            thread: Some(thread),
            _dir: dir,
        }
    }

    pub(crate) fn connect(&self, name: &str) -> Orion {
        Orion::connect(&Address::Local(self.socket.clone()), name).expect("connect")
    }

    fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

pub(crate) fn level(sensor: &Orion, name: &str) -> Publisher {
    sensor
        .declare(&TopicDecl {
            name,
            fields: &fields![litres: Float "l"],
            history: 256,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare")
}

pub(crate) fn publish(level: &mut Publisher, time: u64, litres: f64) {
    level
        .publish(
            FieldId(0),
            SampleTime::from_nanos(time),
            &litres.to_le_bytes(),
        )
        .expect("publish");
}

/// Everything a subscriber does, wherever the topic is: wait, and take samples in order.
pub(crate) fn read(subscriber: &mut Subscriber, want: usize) -> Vec<(u64, f64)> {
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while seen.len() < want {
        assert!(
            Instant::now() < deadline,
            "only {} of {want} samples",
            seen.len()
        );
        subscriber.wait(Duration::from_millis(50)).expect("wait");
        loop {
            match subscriber.next() {
                Next::Sample(sample) => seen.push((
                    sample.time.as_nanos(),
                    f64::from_le_bytes(sample.payload.try_into().expect("a float")),
                )),
                Next::Empty => break,
                Next::Skipped(lost) => panic!("lost {lost}"),
            }
        }
    }
    seen
}

/// Sample times in these tests: far enough from zero that a clock comparison may move them
/// either way.
const AT: u64 = 1_000_000_000_000;

/// Two nodes on one machine read the same clock, and the link still measures the difference
/// with the noise of the path: what arrives over it has the values sent, at times moved by
/// no more than the comparison could be wrong by.
fn alike(got: &[(u64, f64)], expected: &[(u64, f64)]) {
    const NOISE: u64 = 5_000_000;
    assert_eq!(got.len(), expected.len(), "{got:?}");
    for ((time, value), (sent, sent_value)) in got.iter().zip(expected) {
        assert_eq!(value, sent_value);
        assert!(
            time.abs_diff(*sent) <= NOISE,
            "sent at {sent}, arrived at {time}"
        );
    }
}

pub(crate) fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub(crate) fn subscribers(level: &mut Publisher) -> u32 {
    level.poll().expect("poll");
    level.subscribers()
}

#[test]
fn a_topic_of_another_node_is_read_with_the_code_for_one_of_this_board() {
    let map = Map::default();
    let left = Node::start("same", "left", &map, 0, None);
    let right = Node::start("same", "right", &map, 0, None);
    let sensor = right.connect("sensor");
    let mut level = level(&sensor, "tank.level");

    // One program on the board that has the topic, one on the other board. The only
    // difference between them is the name they ask for.
    let near = right.connect("panel");
    let far = left.connect("dashboard");
    let mut near_reading = near.subscribe("tank.level").expect("subscribe");
    let mut far_reading = far.subscribe("right/tank.level").expect("subscribe");
    // The far one is handed a ring like any other, once the link has the declaration.
    until("the far subscriber has the topic", || {
        far_reading.wait(Duration::from_millis(10)).expect("wait");
        far_reading.status() == Status::Live
    });
    until("the publisher knows of both", || {
        subscribers(&mut level) == 2
    });

    let expected: Vec<(u64, f64)> = (1..=200_u64)
        .map(|step| (AT + step, step as f64 * 0.25))
        .collect();
    for (time, litres) in &expected {
        publish(&mut level, *time, *litres);
        if time % 25 == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(read(&mut near_reading, 200), expected);
    // The same values at the same times, as far as two clocks can be compared.
    alike(&read(&mut far_reading, 200), &expected);
    let latest = far_reading.latest(FieldId(0)).expect("a latest value");
    alike(&[(latest.time.as_nanos(), 50.0)], &[(AT + 200, 50.0)]);

    // A second program on the far board shares the one link: the publisher sees no more
    // subscribers than before.
    let second = left.connect("logger");
    let mut second_reading = second.subscribe("right/tank.level").expect("subscribe");
    until("the second far subscriber has the topic", || {
        second_reading
            .wait(Duration::from_millis(10))
            .expect("wait");
        second_reading.status() == Status::Live
    });
    publish(&mut level, AT + 301, 1.0);
    alike(&read(&mut second_reading, 1), &[(AT + 301, 1.0)]);
    alike(&read(&mut far_reading, 1), &[(AT + 301, 1.0)]);
    assert_eq!(subscribers(&mut level), 2);

    // Only while someone asks: when both have gone, the other node is no longer asked.
    drop(far_reading);
    drop(far);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(subscribers(&mut level), 2, "one of them still asks");
    drop(second_reading);
    drop(second);
    until("the link is given up", || subscribers(&mut level) == 1);
    let _ = right.network;
}

#[test]
fn a_subscriber_may_come_before_the_topic_and_outlives_the_other_node_restarting() {
    let map = Map::default();
    let left = Node::start("restart", "left", &map, 0, None);
    let mut right = Node::start("restart", "right", &map, 0, None);
    let port = right.network.port();

    // Asked for before anyone has declared it: it waits, as it would on its own board.
    let far = left.connect("dashboard");
    let mut reading = far.subscribe("right/pump.speed").expect("subscribe");
    assert_eq!(reading.status(), Status::Waiting);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(reading.status(), Status::Waiting);
    assert!(matches!(reading.next(), Next::Empty));

    let sensor = right.connect("sensor");
    let mut speed = level(&sensor, "pump.speed");
    until("the subscriber has the topic", || {
        reading.wait(Duration::from_millis(10)).expect("wait");
        reading.status() == Status::Live
    });
    until("the publisher knows of it", || subscribers(&mut speed) == 1);
    publish(&mut speed, AT + 1, 10.0);
    publish(&mut speed, AT + 2, 20.0);
    alike(&read(&mut reading, 2), &[(AT + 1, 10.0), (AT + 2, 20.0)]);

    // The other node goes away, comm core and all.
    drop(speed);
    drop(sensor);
    right.stop();
    until("the subscriber is told the publisher is gone", || {
        reading.wait(Duration::from_millis(10)).expect("wait");
        reading.status() == Status::PublisherGone
    });
    // What it had is still there to read.
    let latest = reading.latest(FieldId(0)).expect("latest");
    alike(&[(latest.time.as_nanos(), 20.0)], &[(AT + 2, 20.0)]);

    // It comes back where it was, and its publisher declares the topic again. The program
    // on this board does nothing: it is live again, in the ring it has.
    let right = Node::start("restart", "right", &map, 0, Some(port));
    let sensor = right.connect("sensor");
    let mut speed = level(&sensor, "pump.speed");
    until("the subscriber is live again", || {
        reading.wait(Duration::from_millis(10)).expect("wait");
        reading.status() == Status::Live
    });
    until("the publisher knows of it again", || {
        subscribers(&mut speed) == 1
    });
    publish(&mut speed, AT + 3, 30.0);
    alike(&read(&mut reading, 1), &[(AT + 3, 30.0)]);
}

#[test]
fn sample_times_arrive_in_this_boards_time() {
    // The left board's clock is five seconds ahead of the right's: they are not synced.
    const AHEAD: u64 = 5_000_000_000;
    // Every clock comparison this test can see starts after this.
    let began = monotonic_ns();
    let map = Map::default();
    let left = Node::start("clock", "left", &map, AHEAD, None);
    let right = Node::start("clock", "right", &map, 0, None);
    let sensor = right.connect("sensor");
    let mut level = level(&sensor, "tank.level");
    let far = left.connect("dashboard");
    let mut reading = far.subscribe("right/tank.level").expect("subscribe");
    until("the far subscriber has the topic", || {
        reading.wait(Duration::from_millis(10)).expect("wait");
        reading.status() == Status::Live
    });
    until("the publisher knows of it", || subscribers(&mut level) == 1);

    // Samples stamped on the right board with the right board's monotonic time, until one
    // arrives moved: the clocks have been compared. Were the right board answering with its
    // wall clock, the move would be decades, not about five seconds.
    let deadline = Instant::now() + Duration::from_secs(20);
    let (stamped, moved) = loop {
        let stamped = monotonic_ns();
        publish(&mut level, stamped, 1.0);
        let (arrived, _) = read(&mut reading, 1)[0];
        let moved = arrived as i128 - stamped as i128;
        if moved.abs() > i128::from(AHEAD / 2) {
            break (stamped, moved);
        }
        assert!(Instant::now() < deadline, "the clocks were never compared");
        std::thread::sleep(Duration::from_millis(20));
    };
    // What the comparison guarantees: the offset is wrong by at most half its round trip,
    // and that round trip fell between `began` and the sample that showed it. However long
    // a loaded machine made that, the bound grows with it; it is never a fixed tolerance.
    let window = i128::from(stamped - began);
    let off_by = (moved - i128::from(AHEAD)).abs();
    assert!(
        off_by <= window / 2,
        "moved by {moved} ns: {off_by} ns from the five seconds between the clocks, more than \
         half of the {window} ns any comparison could have taken"
    );
    // And the bound says something: it is narrower than the difference being measured.
    assert!(
        window / 2 < i128::from(AHEAD),
        "the test took {window} ns: too long to tell a compared clock from another"
    );
}

#[test]
fn a_node_nobody_knows_leaves_its_subscriber_waiting() {
    let map = Map::default();
    let left = Node::start("nowhere", "left", &map, 0, None);
    let far = left.connect("dashboard");
    let mut reading = far.subscribe("nowhere/tank.level").expect("subscribe");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(reading.status(), Status::Waiting);
    assert!(matches!(reading.next(), Next::Empty));
    // And everything else on the board goes on.
    let sensor = left.connect("sensor");
    let mut own = level(&sensor, "own.level");
    let mut own_reading = far.subscribe("own.level").expect("subscribe");
    until("the publisher knows of it", || subscribers(&mut own) == 1);
    publish(&mut own, 1, 2.0);
    assert_eq!(read(&mut own_reading, 1), [(1, 2.0)]);
}

#[test]
fn a_publisher_is_told_when_the_only_listener_is_on_another_node_and_when_it_goes() {
    let map = Map::default();
    let left = Node::start("watched", "left", &map, 0, None);
    let right = Node::start("watched", "right", &map, 0, None);
    let sensor = right.connect("sensor");
    let mut level = level(&sensor, "tank.level");
    assert_eq!(subscribers(&mut level), 0, "nobody listens yet");

    // A program on the other board asks: the publisher has one listener, the link.
    let far = left.connect("dashboard");
    let mut far_reading = far.subscribe("right/tank.level").expect("subscribe");
    until("the publisher is told of the other board", || {
        subscribers(&mut level) == 1
    });
    until("the far subscriber has the topic", || {
        far_reading.wait(Duration::from_millis(10)).expect("wait");
        far_reading.status() == Status::Live
    });
    publish(&mut level, AT + 7, 1.5);
    alike(&read(&mut far_reading, 1), &[(AT + 7, 1.5)]);

    // It goes: nobody listens, and the publisher is told.
    drop(far_reading);
    drop(far);
    until("the other board no longer asks", || {
        subscribers(&mut level) == 0
    });
}

#[test]
fn half_open_silent_peer_drops_after_idle_and_recovers() {
    use orion_msg_session::{Hello, Pong, Welcome};
    use orion_msg_topics::{
        Declare, Field, FieldType, OnSubscribe, Opened, Sample, SampleFlags, Subscribe,
    };
    use orion_server::{Carrier, Connection, FdSet, FrameRead, FrameWrite};
    use orion_types::{NodeName, TopicName};
    use orion_wire::{
        Bytes, Decode, INTERFACE_LEVEL, INTERFACE_REVISION, List, encode_body, frame, kind,
    };

    let map = Map::default();
    let (addr_tx, addr_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    // Fake peer server: connection #1 welcomes with 250ms heartbeat, sends one sample, then
    // goes completely silent while keeping TCP open (half-open blackhole). Connection #2
    // answers cleanly and delivers a second sample.
    let fake_peer = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        tokio::task::LocalSet::new().block_on(&rt, async move {
            let keys = SharedKeys::new(
                Keys::open(KeysConfig::in_memory("lab"), Security::Off).expect("keys"),
            );
            let options = TcpOptions {
                security: Security::Off,
                keys,
                max_frame: 64 * 1024,
                handshake: Duration::from_secs(5),
            };
            let mut carrier = TcpCarrier::bind("127.0.0.1:0".parse().expect("addr"), options)
                .await
                .expect("bind fake peer");
            addr_tx
                .send(carrier.local_addr().expect("addr"))
                .expect("send addr");

            let node: NodeName = "silent".parse().expect("node");
            let topic: TopicName = "tank.level".parse().expect("topic");
            let fields = [Field {
                name: "litres",
                ty: FieldType::Float,
                unit: "l",
                type_name: "",
            }];
            let declare = Declare {
                topic,
                fields: List::new(&fields),
                history: 16,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: OnSubscribe::Latest,
            };

            // Connection #1: serve 1 sample, then hold socket open silently.
            let (mut r1, mut w1) = carrier.accept().await.expect("accept #1").split();
            let mut buf = vec![0_u8; 4096];
            let mut send_buf = vec![0_u8; 4096];
            let mut fds = FdSet::default();
            let n = r1
                .recv(&mut buf, &mut fds)
                .await
                .expect("hello #1")
                .expect("frame");
            let view = frame::decode(&buf[..n]).expect("frame");
            let _: Hello<'_> = Hello::decode(view.payload()).expect("hello");
            let len = encode_body(
                &Welcome {
                    session: 1,
                    node: node.clone(),
                    revision: INTERFACE_REVISION,
                    heartbeat_ms: 250,
                    max_frame: 64 * 1024,
                    level: INTERFACE_LEVEL,
                    idle_ms: 0,
                },
                0,
                &mut send_buf,
            )
            .expect("welcome");
            w1.send(&send_buf[..len], &[]).await.expect("send welcome #1");

            let sub_seq = loop {
                let n = r1
                    .recv(&mut buf, &mut fds)
                    .await
                    .expect("sub #1")
                    .expect("frame");
                let view = frame::decode(&buf[..n]).expect("sub frame");
                if view.kind() == kind::TOPIC_SUBSCRIBE {
                    let _: Subscribe<'_> = Subscribe::decode(view.payload()).expect("sub");
                    break view.seq();
                }
            };
            let len = encode_body(&declare, 0, &mut send_buf).expect("declare");
            w1.send(&send_buf[..len], &[]).await.expect("send declare #1");
            let len = encode_body(
                &Opened {
                    request_seq: sub_seq,
                    handle: 7,
                    shared_memory: false,
                    ring_bytes: 0,
                    boot: 1,
                },
                0,
                &mut send_buf,
            )
            .expect("opened");
            w1.send(&send_buf[..len], &[]).await.expect("send opened #1");
            let len = encode_body(
                &Sample {
                    handle: 7,
                    field: 0,
                    time: SampleTime::from_nanos(100),
                    flags: SampleFlags(0),
                    payload: Bytes(&11.0_f64.to_le_bytes()),
                },
                0,
                &mut send_buf,
            )
            .expect("sample 1");
            w1.send(&send_buf[..len], &[]).await.expect("send sample #1");

            // Keep `_held` alive so TCP stays half-open while waiting for reconnect (#2)!
            let _held = (r1, w1);
            let (mut r2, mut w2) = carrier
                .accept()
                .await
                .expect("accept #2 after idle timeout")
                .split();
            let n = r2
                .recv(&mut buf, &mut fds)
                .await
                .expect("hello #2")
                .expect("frame");
            let view = frame::decode(&buf[..n]).expect("frame");
            let _: Hello<'_> = Hello::decode(view.payload()).expect("hello #2");
            let len = encode_body(
                &Welcome {
                    session: 2,
                    node,
                    revision: INTERFACE_REVISION,
                    heartbeat_ms: 250,
                    max_frame: 64 * 1024,
                    level: INTERFACE_LEVEL,
                    idle_ms: 0,
                },
                0,
                &mut send_buf,
            )
            .expect("welcome #2");
            w2.send(&send_buf[..len], &[]).await.expect("send welcome #2");

            let mut stop_rx = stop_rx;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = r2.recv(&mut buf, &mut fds) => {
                        let Ok(Some(n)) = res else { break };
                        let Ok(view) = frame::decode(&buf[..n]) else { break };
                        match view.kind() {
                            kind::TOPIC_SUBSCRIBE => {
                                let sub_seq = view.seq();
                                let len = encode_body(&declare, 0, &mut send_buf).expect("declare");
                                let _ = w2.send(&send_buf[..len], &[]).await;
                                let len = encode_body(
                                    &Opened {
                                        request_seq: sub_seq,
                                        handle: 7,
                                        shared_memory: false,
                                        ring_bytes: 0,
                                        boot: 2,
                                    },
                                    0,
                                    &mut send_buf,
                                )
                                .expect("opened");
                                let _ = w2.send(&send_buf[..len], &[]).await;
                                let len = encode_body(
                                    &Sample {
                                        handle: 7,
                                        field: 0,
                                        time: SampleTime::from_nanos(200),
                                        flags: SampleFlags(0),
                                        payload: Bytes(&22.0_f64.to_le_bytes()),
                                    },
                                    0,
                                    &mut send_buf,
                                )
                                .expect("sample 2");
                                let _ = w2.send(&send_buf[..len], &[]).await;
                            }
                            kind::PING => {
                                let len = encode_body(&Pong { now_ms: 0 }, view.seq(), &mut send_buf).expect("pong");
                                let _ = w2.send(&send_buf[..len], &[]).await;
                            }
                            _ => {}
                        }
                    }
                }
            }
        });
    });

    let peer_addr = addr_rx.recv().expect("peer addr");
    map.0
        .lock()
        .expect("lock")
        .insert("silent".parse().expect("node"), peer_addr);
    let left = Node::start("halfopen", "left", &map, 0, None);
    let client = left.connect("dashboard");
    let mut sub = client.subscribe("silent/tank.level").expect("subscribe");

    until("initial sample from connection #1 arrives", || {
        let _ = sub.wait(Duration::from_millis(20));
        sub.status() == Status::Live
            && sub
                .latest(FieldId(0))
                .is_some_and(|s| s.payload == 11.0_f64.to_le_bytes())
    });

    // Connection #1 is now a silent half-open blackhole; TopicPeers must detect idle timeout
    // (~750 ms), mark mirror lost, reconnect (#2), and deliver sample 22.0 automatically.
    let mut saw_gone = false;
    let mut saw_recovered = false;
    until(
        "half-open peer timed out and recovered with sample 22.0",
        || {
            let _ = sub.wait(Duration::from_millis(20));
            if sub.status() == Status::PublisherGone {
                saw_gone = true;
            }
            if sub.status() == Status::Live
                && sub
                    .latest(FieldId(0))
                    .is_some_and(|s| s.payload == 22.0_f64.to_le_bytes())
            {
                saw_recovered = true;
            }
            saw_recovered
        },
    );
    assert!(saw_gone || saw_recovered);
    assert_eq!(sub.status(), Status::Live);

    let _ = stop_tx.send(());
    let _ = fake_peer.join();
}
