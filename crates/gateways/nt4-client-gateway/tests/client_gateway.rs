//! The client form in a comm core, against an NT4 server that runs somewhere else: the
//! board's mapped fields appear on the server, the server's accepted topics are published
//! on the board, a value that expires is withdrawn, and a server that goes away and comes
//! back is joined again with everything in place.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_nt4::{Properties, Server, ServerConfig, ServerHandle, Value};
use orion_scratch::Scratch;

pub(crate) const WAIT: Duration = Duration::from_secs(15);

/// A comm core that joins the NT4 server on `port`, in a thread of its own, until dropped.
pub(crate) struct Board {
    pub(crate) socket: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Last: the thread is joined before it goes, so nothing uses the directory after.
    _dir: Scratch,
}

impl Board {
    pub(crate) fn start(name: &str, port: u16) -> Self {
        Self::start_with(name, port, "")
    }

    /// The same, with `more` settings.
    fn start_with(name: &str, port: u16, more: &str) -> Self {
        let dir = Scratch::new(&format!("nt4-cgw-{name}"));
        let text = format!(
            "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n\
             nt4.server = 127.0.0.1:{port}\nnt4.name = coprocessor\nnt4.period_ms = 10\n\
             nt4.publish = tank.level:litres=double@/Tank/level, tank.alarm:text=string@/Tank/alarm\n\
             nt4.accept = robot.state:enabled=boolean@/Robot/enabled, robot.state:mode=string@/Robot/mode\n{more}",
            dir.display()
        );
        let mut source = Source::parse(&text, Vec::new()).expect("source");
        let settings = CommSettings::from_source(&mut source).expect("settings");
        assert!(source.warnings().is_empty(), "{:?}", source.warnings());
        let (ready, started) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            tokio::task::LocalSet::new().block_on(&runtime, async move {
                let core = CommCore::start(settings)
                    .await
                    .expect("the comm core starts");
                assert!(core.nt4_client().is_some() && core.nt4().is_none());
                ready.send(core.socket().to_owned()).expect("ready");
                let _ = stopped.await;
            });
        });
        Self {
            socket: started.recv().expect("the board starts"),
            stop: Some(stop),
            thread: Some(thread),
            _dir: dir,
        }
    }
}

impl Drop for Board {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(Default)]
pub(crate) struct Told {
    pub(crate) stop: AtomicBool,
    alarms: AtomicU32,
}

/// The programs on the board: a tank that publishes its level all the time and an alarm
/// when told, and a reader of `robot.state` that reports what it reads.
pub(crate) fn programs(socket: &Path, told: &Told, read: &mpsc::Sender<(u16, Vec<u8>)>) {
    let orion = Orion::connect(&Address::Local(socket.to_owned()), "tank").expect("connect");
    let mut level = orion
        .declare(&TopicDecl {
            name: "tank.level",
            fields: &fields![litres: Float "l"],
            history: 8,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare");
    let mut alarm = orion
        .declare(&TopicDecl {
            name: "tank.alarm",
            fields: &fields![text: Text],
            history: 2,
            expiry_ms: 300,
            max_payload: 32,
            on_subscribe: Default::default(),
        })
        .expect("declare");
    let mut robot = orion.subscribe("robot.state").expect("subscribe");
    let (mut step, mut alarms) = (0_u64, 0);
    let mut last: [Option<Vec<u8>>; 2] = [None, None];
    while !told.stop.load(Ordering::Relaxed) {
        step += 1;
        let time = SampleTime::from_nanos(step);
        level
            .publish(FieldId(0), time, &(step as f64 * 0.5).to_le_bytes())
            .expect("publish");
        if told.alarms.load(Ordering::Relaxed) != alarms {
            alarms += 1;
            alarm
                .publish(FieldId(0), time, b"level high")
                .expect("publish");
        }
        // The state as it is now, whenever it was published: it may have been before this
        // program subscribed.
        for field in 0..2_u16 {
            if let Some(sample) = robot.latest(FieldId(field))
                && last[usize::from(field)].as_deref() != Some(sample.payload)
            {
                last[usize::from(field)] = Some(sample.payload.to_vec());
                let _ = read.send((field, sample.payload.to_vec()));
            }
        }
        orion.pump(Duration::from_millis(5)).expect("pump");
    }
}

pub(crate) async fn server(port: u16) -> Server {
    let config = ServerConfig {
        bind: format!("127.0.0.1:{port}").parse().expect("addr"),
        ..ServerConfig::default()
    };
    // The port may still be closing from the server before.
    let tried = Instant::now();
    loop {
        match Server::start(config.clone()).await {
            Ok(server) => return server,
            Err(error) if tried.elapsed() < WAIT => {
                let _ = error;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => panic!("the server cannot start: {error}"),
        }
    }
}

pub(crate) async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let tried = Instant::now();
    while !done() {
        assert!(tried.elapsed() < WAIT, "{what} never happened");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The level the server holds, once it holds one above `above`.
async fn level_above(host: &ServerHandle, above: f64) -> f64 {
    let mut found = 0.0;
    until("the level on the server", || {
        match host.value("/Tank/level") {
            Some(Value::Double(litres)) if litres > above => {
                found = litres;
                true
            }
            _ => false,
        }
    })
    .await;
    found
}

/// Everything the board has read as `robot.state`.
struct OnBoard {
    read: mpsc::Receiver<(u16, Vec<u8>)>,
    all: Vec<(u16, Vec<u8>)>,
}

impl OnBoard {
    /// Waits until the board has read `wanted`, now or before.
    async fn has(&mut self, wanted: (u16, &[u8])) {
        until("the sample on the board", || {
            self.all.extend(self.read.try_iter());
            self.all
                .iter()
                .any(|(field, payload)| (*field, payload.as_slice()) == wanted)
        })
        .await;
    }
}

#[test]
fn a_board_joins_a_server_and_the_mapping_works_both_ways() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        // The server somewhere else, with two topics its own programs hold.
        let first = server(0).await;
        let port = first.local_addr().port();
        let host = first.handle();
        host.publish("/Robot/enabled", "boolean", Properties::new())
            .expect("publish");
        host.set_value("/Robot/enabled", Value::Boolean(false))
            .expect("set");
        host.publish("/Robot/mode", "string", Properties::new())
            .expect("publish");
        host.set_value("/Robot/mode", Value::String("disabled".into()))
            .expect("set");
        // One the mapping does not name.
        host.set_value("/Robot/secret", Value::Int(7)).expect("set");

        let board = Board::start("joins", port);
        let told = Arc::new(Told::default());
        let (read, on_board) = mpsc::channel();
        let mut on_board = OnBoard {
            read: on_board,
            all: Vec::new(),
        };
        let (socket, telling) = (board.socket.clone(), told.clone());
        let running = std::thread::spawn(move || programs(&socket, &telling, &read));

        // The board is a client there, under its name, and its field is a topic there
        // with the type the mapping gives and values that follow.
        until("the board joins", || {
            host.clients()
                .iter()
                .any(|client| client.name == "coprocessor")
        })
        .await;
        let litres = level_above(&host, 0.0).await;
        assert_eq!(
            host.topic("/Tank/level").expect("the topic").type_name,
            "double"
        );
        assert!(level_above(&host, litres + 2.0).await % 0.5 == 0.0);
        // The tank counts its own sample times, which are not on the board's clock: its
        // values are stamped as they are sent on.
        let stamped = host
            .topic("/Tank/level")
            .and_then(|topic| topic.timestamp_us)
            .expect("stamped");
        assert!(
            (orion_nt4::now_micros() - stamped).abs() < 5_000_000,
            "{stamped}"
        );

        // The server's topics are published on the board, as they are and as they change.
        on_board.has((0, &[0])).await;
        on_board.has((1, b"disabled")).await;
        host.set_value("/Robot/enabled", Value::Boolean(true))
            .expect("set");
        host.set_value("/Robot/mode", Value::String("teleop".into()))
            .expect("set");
        on_board.has((0, &[1])).await;
        on_board.has((1, b"teleop")).await;

        // A value that expires: on the server while it stands, gone when it has stood
        // longer than its expiry, back with the next sample. The topic stays announced,
        // with no value: the server says who subscribes only to a topic that is.
        for round in 0..2 {
            told.alarms.fetch_add(1, Ordering::Relaxed);
            until("the alarm on the server", || {
                host.value("/Tank/alarm") == Some(Value::String("level high".into()))
            })
            .await;
            let raised = Instant::now();
            until("the alarm withdrawn", || {
                host.topic("/Tank/alarm")
                    .is_some_and(|topic| topic.value.is_none())
            })
            .await;
            let stood = raised.elapsed();
            assert!(
                stood >= Duration::from_millis(250) && stood < Duration::from_secs(3),
                "round {round}: the alarm stood for {stood:?}"
            );
        }

        // The server goes away and another comes up in its place, with other values.
        // The board joins it: its field is there again, and the new values reach it.
        drop(first);
        let second = server(port).await;
        let host = second.handle();
        host.set_value("/Robot/mode", Value::String("autonomous".into()))
            .expect("set");
        until("the board joins again", || {
            host.clients()
                .iter()
                .any(|client| client.name == "coprocessor")
        })
        .await;
        level_above(&host, litres).await;
        on_board.has((1, b"autonomous")).await;
        assert!(host.topic("/Robot/secret").is_none());

        told.stop.store(true, Ordering::Relaxed);
        running.join().expect("the programs end");
    });
}

/// The server's clock less this board's sample clock, in microseconds, as this process
/// reads both: the server here is in this process.
fn true_offset_us() -> i64 {
    orion_nt4::now_micros() - (SampleTime::now().as_nanos() / 1_000) as i64
}

#[test]
fn the_servers_clock_is_a_shared_base_said_in_orion_time_and_values_carry_their_own_time() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let first = server(0).await;
        let port = first.local_addr().port();
        let host = first.handle();
        let board = Board::start_with(
            "clock",
            port,
            "time.sync = report\ntime.servers = operator\ntime.synced_file = off\n",
        );
        let orion = Orion::connect(&Address::Local(board.socket.clone()), "tank").expect("connect");
        let mut time = orion.subscribe("orion.time").expect("subscribe");
        let mut said = |orion: &Orion| -> (Option<Vec<u8>>, Option<Vec<u8>>) {
            orion.pump(Duration::from_millis(5)).expect("pump");
            let field = |time: &mut orion::topics::Subscriber, at: u16| {
                time.latest(FieldId(at))
                    .map(|sample| sample.payload.to_vec())
            };
            (field(&mut time, 9), field(&mut time, 10))
        };
        let number = |bytes: &[u8]| i64::from_le_bytes(bytes.try_into().expect("eight bytes"));

        // Joined: the offset to the server's clock, and the round trip it was measured with.
        let tried = Instant::now();
        let (offset, rtt) = loop {
            if let (Some(offset), Some(rtt)) = said(&orion)
                && offset.len() == 8
            {
                break (number(&offset), number(&rtt));
            }
            assert!(
                tried.elapsed() < WAIT,
                "orion.time never said the offset: {:?}, clients {:?}",
                said(&orion),
                host.clients()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!((offset - true_offset_us()).abs() < 20_000, "{offset}");
        assert!((0..1_000_000).contains(&rtt), "{rtt}");

        // A value measured a while before it is published is stamped, on the server's
        // clock, with when it was measured: not with when the gateway sent it on.
        let mut level = orion
            .declare(&TopicDecl {
                name: "tank.level",
                fields: &fields![litres: Float "l"],
                history: 8,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare");
        // Measured 300 ms ago, which the server's clock, started with the server, must reach
        // back to.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let measured = SampleTime::now().as_nanos() - 300_000_000;
        level
            .publish(
                FieldId(0),
                SampleTime::from_nanos(measured),
                &4.5_f64.to_le_bytes(),
            )
            .expect("publish");
        let tried = Instant::now();
        let stamped = loop {
            orion.pump(Duration::from_millis(5)).expect("pump");
            if let Some(topic) = host.topic("/Tank/level")
                && topic.value == Some(Value::Double(4.5))
            {
                break topic.timestamp_us.expect("stamped");
            }
            assert!(tried.elapsed() < WAIT, "the level never reached the server");
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let expected = (measured / 1_000) as i64 + true_offset_us();
        assert!(
            (stamped - expected).abs() < 20_000,
            "stamped {stamped}, measured at {expected} on the server's clock"
        );

        // The server lost: the two fields are said with nothing in them.
        drop(first);
        let tried = Instant::now();
        loop {
            if let (Some(offset), Some(rtt)) = said(&orion)
                && offset.is_empty()
                && rtt.is_empty()
            {
                break;
            }
            assert!(
                tried.elapsed() < WAIT,
                "orion.time never cleared the offset"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // And said again when another comes up in its place.
        let _second = server(port).await;
        let tried = Instant::now();
        loop {
            if said(&orion).0.is_some_and(|offset| offset.len() == 8) {
                break;
            }
            assert!(
                tried.elapsed() < WAIT,
                "orion.time never said the offset again"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
}

#[test]
fn a_board_is_a_server_or_a_client_of_one() {
    let parse = |text: &str| {
        let mut source = Source::parse(text, Vec::new()).expect("source");
        orion_nt4_client_gateway::Nt4ClientConfig::from_source(&mut source)
            .map_err(|error| error.to_string())
    };
    let config = parse("nt4.server = controller.local\nnt4.publish = a.b:c=double@/A/b")
        .expect("good")
        .expect("some");
    assert_eq!(
        (config.host.as_str(), config.port, config.name.as_str()),
        ("controller.local", 5810, "orion")
    );
    assert_eq!(config.mapping.publish.len(), 1);
    assert_eq!(parse("nt4.publish = a.b:c=double@/A/b"), Ok(None));
    let both = parse("nt4.server = 10.0.0.2\nnt4.listen = 0.0.0.0:5810").expect_err("both");
    assert!(both.contains("one form or the other"), "{both}");
    assert!(parse("nt4.server = host:port").is_err());
    assert!(parse("nt4.server = 10.0.0.2\nnt4.publish = nonsense").is_err());
}

/// Starts a comm core in `dir` with custom extra settings (no `nt4.server` by default).
struct LiveBoard {
    socket: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl LiveBoard {
    fn start(dir: &Path, more: &str) -> Self {
        let text = format!(
            "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n{more}",
            dir.display()
        );
        let mut source = Source::parse(&text, Vec::new()).expect("source");
        let settings = CommSettings::from_source(&mut source).expect("settings");
        assert!(source.warnings().is_empty(), "{:?}", source.warnings());
        let (ready, started) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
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
        Self {
            socket: started.recv().expect("the board starts"),
            stop: Some(stop),
            thread: Some(thread),
        }
    }
}

impl Drop for LiveBoard {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn wait_nt4_value(host: &ServerHandle, name: &str, want: Value) {
    let tried = Instant::now();
    loop {
        if host.value(name) == Some(want.clone()) {
            return;
        }
        assert!(
            tried.elapsed() < WAIT,
            "NT4 topic {name} never became {want:?} (got {:?})",
            host.value(name)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_nt4_absent(host: &ServerHandle, name: &str) {
    let tried = Instant::now();
    loop {
        if host.topic(name).is_none() {
            return;
        }
        assert!(
            tried.elapsed() < WAIT,
            "NT4 topic {name} was never unpublished"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn client_gateway_reconfigures_server_and_mappings_live_and_persists() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let server_a = server(0).await;
        let port_a = server_a.local_addr().port();
        let host_a = server_a.handle();
        let server_b = server(0).await;
        let port_b = server_b.local_addr().port();
        let host_b = server_b.handle();

        let dir = Scratch::new("nt4-cgw-live");
        let board = LiveBoard::start(dir.path(), "");
        let orion = Orion::connect(&Address::Local(board.socket.clone()), "ctl").expect("connect");

        // Starts off when nt4.server is absent from boot config.
        let initial = orion.nt4_config().expect("ask initial");
        assert_eq!(initial.mode, "off");
        assert!(!initial.overridden);
        assert!(!initial.connected);
        assert!(initial.connected_server.is_empty());

        let mut tank = orion
            .declare(&TopicDecl {
                name: "tank.level",
                fields: &fields![litres: Float "l"],
                history: 4,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare tank");
        let mut alarm = orion
            .declare(&TopicDecl {
                name: "tank.alarm",
                fields: &fields![text: Text],
                history: 4,
                expiry_ms: 0,
                max_payload: 32,
                on_subscribe: Default::default(),
            })
            .expect("declare alarm");

        // 1. Activate live against Server A.
        let addr_a = format!("127.0.0.1:{port_a}");
        let state = orion
            .set_nt4_config(&orion::node::Nt4ConfigUpdate {
                server: Some(&addr_a),
                name: Some("coproc"),
                period_ms: Some(10),
                max_payload: Some(256),
                publish: &["tank.level:litres=double@/Tank/level"],
                accept: &["robot.state:enabled=boolean@/Robot/enabled"],
            })
            .expect("set server A");
        assert_eq!(state.mode, "client");
        assert_eq!(state.server, addr_a);
        assert_eq!(state.name, "coproc");
        assert!(state.overridden);

        tank.publish(FieldId(0), SampleTime::now(), &3.5_f64.to_le_bytes())
            .expect("pub tank");
        wait_nt4_value(&host_a, "/Tank/level", Value::Double(3.5)).await;
        assert_eq!(orion.nt4_config().expect("A").connected_server, addr_a);

        let mut sub_state = orion.subscribe("robot.state").expect("sub robot.state");
        host_a
            .publish("/Robot/enabled", "boolean", Properties::new())
            .expect("pub enabled");
        host_a
            .set_value("/Robot/enabled", Value::Boolean(true))
            .expect("set enabled");
        let tried = Instant::now();
        loop {
            orion.pump(Duration::from_millis(5)).expect("pump");
            if let Some(s) = sub_state.latest(FieldId(0))
                && s.payload == [1]
            {
                break;
            }
            assert!(tried.elapsed() < WAIT, "robot.state never arrived from A");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // 2. Hot-reload mappings on Server A (same host/port/name): drop tank.level, add
        // tank.alarm, keep robot.state (reusing its SHM ring!) and add robot.mode.
        orion
            .set_nt4_config(&orion::node::Nt4ConfigUpdate {
                server: Some(&addr_a),
                name: Some("coproc"),
                period_ms: Some(10),
                max_payload: Some(256),
                publish: &["tank.alarm:text=string@/Tank/alarm"],
                accept: &[
                    "robot.state:enabled=boolean@/Robot/enabled",
                    "robot.mode:mode=string@/Robot/mode",
                ],
            })
            .expect("hot reload A");
        wait_nt4_absent(&host_a, "/Tank/level").await;
        alarm
            .publish(FieldId(0), SampleTime::now(), b"warm")
            .expect("pub alarm");
        wait_nt4_value(&host_a, "/Tank/alarm", Value::String("warm".into())).await;

        // Existing subscriber on unchanged robot.state keeps receiving without re-subscribing.
        host_a
            .set_value("/Robot/enabled", Value::Boolean(false))
            .expect("set enabled false");
        let mut sub_mode = orion.subscribe("robot.mode").expect("sub robot.mode");
        host_a
            .publish("/Robot/mode", "string", Properties::new())
            .expect("pub mode");
        host_a
            .set_value("/Robot/mode", Value::String("teleop".into()))
            .expect("set mode");
        let tried = Instant::now();
        let (mut got_state, mut got_mode) = (false, false);
        while !(got_state && got_mode) {
            orion.pump(Duration::from_millis(5)).expect("pump");
            if let Some(s) = sub_state.latest(FieldId(0))
                && s.payload == [0]
            {
                got_state = true;
            }
            if let Some(s) = sub_mode.latest(FieldId(0))
                && s.payload == b"teleop"
            {
                got_mode = true;
            }
            assert!(tried.elapsed() < WAIT, "hot-reloaded accepts did not flow");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // 3. Switch live to Server B (e.g. team number / IP changed).
        let addr_b = format!("127.0.0.1:{port_b}");
        let switched = orion
            .set_nt4_config(&orion::node::Nt4ConfigUpdate {
                server: Some(&addr_b),
                name: Some("coproc-b"),
                period_ms: Some(10),
                max_payload: Some(256),
                publish: &["tank.level:litres=double@/Tank/level"],
                accept: &["robot.state:enabled=boolean@/Robot/enabled"],
            })
            .expect("switch to server B");
        assert_eq!(switched.server, addr_b);
        tank.publish(FieldId(0), SampleTime::now(), &7.25_f64.to_le_bytes())
            .expect("pub tank B");
        wait_nt4_value(&host_b, "/Tank/level", Value::Double(7.25)).await;
        assert_eq!(orion.nt4_config().expect("B").connected_server, addr_b);
        assert!(
            host_a.topic("/Tank/level").is_none(),
            "old server A must not receive Server B's topic"
        );

        // 4. Invalid / colliding update is refused atomically without breaking Server B.
        assert!(
            orion
                .set_nt4_config(&orion::node::Nt4ConfigUpdate {
                    server: Some(&addr_b),
                    accept: &["tank.level:litres=double@/Clash"],
                    ..Default::default()
                })
                .is_err()
        );
        tank.publish(FieldId(0), SampleTime::now(), &8.0_f64.to_le_bytes())
            .expect("pub tank B after error");
        wait_nt4_value(&host_b, "/Tank/level", Value::Double(8.0)).await;

        // 5. Persisted override survives a full CommCore restart.
        drop((sub_state, sub_mode, tank, alarm, orion, board));
        let board2 = LiveBoard::start(dir.path(), "");
        let orion2 =
            Orion::connect(&Address::Local(board2.socket.clone()), "ctl2").expect("connect 2");
        let after_restart = orion2.nt4_config().expect("ask after restart");
        assert_eq!(after_restart.mode, "client");
        assert_eq!(after_restart.server, addr_b);
        assert_eq!(after_restart.name, "coproc-b");
        assert!(after_restart.overridden);
        let mut tank2 = orion2
            .declare(&TopicDecl {
                name: "tank.level",
                fields: &fields![litres: Float "l"],
                history: 4,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare tank 2");
        tank2
            .publish(FieldId(0), SampleTime::now(), &11.5_f64.to_le_bytes())
            .expect("pub tank 2");
        wait_nt4_value(&host_b, "/Tank/level", Value::Double(11.5)).await;

        // 6. Turn off live, then reset to boot settings (removes state.dir/nt4.conf).
        let off = orion2
            .set_nt4_config(&orion::node::Nt4ConfigUpdate::default())
            .expect("turn off");
        assert_eq!(off.mode, "off");
        assert!(off.overridden);
        assert!(dir.path().join("state/nt4.conf").exists());

        let reset = orion2.reset_nt4_config().expect("reset");
        assert_eq!(reset.mode, "off");
        assert!(!reset.overridden);
        assert!(!dir.path().join("state/nt4.conf").exists());
    });
}

#[tokio::test(flavor = "current_thread")]
async fn string_arrays_flow_both_ways_through_the_client_gateway() {
    let srv = server(0).await;
    let (host, port) = (srv.handle(), srv.local_addr().port());
    let dir = Scratch::new("nt4-cgw-strarr");
    let cfg = format!(
        "nt4.server = 127.0.0.1:{port}\nnt4.name = coproc\nnt4.period_ms = 10\n\
         nt4.max_payload = 512\n\
         nt4.publish = cam.front:streams=string[]@/CameraPublisher/front/streams\n\
         nt4.accept = panel.list:items=string[]@/Panel/items\n"
    );
    let board = LiveBoard::start(dir.path(), &cfg);
    let orion = Orion::connect(&Address::Local(board.socket.clone()), "ctl").expect("connect");
    let mut cam = orion
        .declare(&TopicDecl {
            name: "cam.front",
            fields: &fields![streams: Text],
            history: 2,
            expiry_ms: 0,
            max_payload: 512,
            on_subscribe: Default::default(),
        })
        .expect("declare cam");
    let url = "mjpg:http://10.0.0.2:1181/?action=stream";
    let payload = format!(r#"["{url}"]"#);
    cam.publish(FieldId(0), SampleTime::now(), payload.as_bytes())
        .expect("pub streams");
    let nt_path = "/CameraPublisher/front/streams";
    wait_nt4_value(&host, nt_path, Value::StringArray(vec![url.into()])).await;
    assert_eq!(host.topic(nt_path).expect("topic").type_name, "string[]");

    host.publish("/Panel/items", "string[]", Properties::new())
        .expect("pub items");
    let want = Value::StringArray(vec!["one".into(), "two".into()]);
    host.set_value("/Panel/items", want).expect("set items");
    let mut sub = orion.subscribe("panel.list").expect("sub panel.list");
    let started = Instant::now();
    while !sub
        .latest(FieldId(0))
        .is_some_and(|s| s.payload == br#"["one","two"]"#)
    {
        assert!(started.elapsed() < WAIT, "string[] did not reach Orion");
        orion.pump(Duration::from_millis(5)).expect("pump");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
