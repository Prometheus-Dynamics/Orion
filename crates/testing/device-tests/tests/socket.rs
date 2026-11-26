//! A networked microcontroller (`SocketDevice::orion_tcp`) end to end against a real comm
//! core (`TcpCarrier`, `Broker`, `BrokerProxy`, `Outbound`): bidirectional publish and
//! subscribe over plain `orion+tcp` using `Roles::CLIENT`, with zero host-side changes.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use orion::topics::{Field as ClientField, FieldId, Next, OnSubscribe, SampleTime, TopicDecl};
use orion::{Address, Orion};
use orion_device_core::{DeviceConfig, SocketDevice};
use orion_device_topics::{
    Field, FieldType, SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, TopicStatus,
    Topics,
};
use orion_stubs::Board;

use crate::common::until;

static MCU_TOPICS: [TopicSpec; 1] = [TopicSpec::latest(
    "mcu.telemetry",
    &[
        Field::new("echo_gain", FieldType::Float, ""),
        Field::new("seq", FieldType::Int, ""),
    ],
)];

static MCU_SUBS: [SubscribeSpec; 2] = [SubscribeSpec::new("pc.cmd"), SubscribeSpec::new("pc.late")];

#[derive(Default)]
struct Observed {
    gains: Vec<f64>,
    late_texts: Vec<String>,
    late_waited: bool,
    late_opened: bool,
    reconnects: u32,
}

struct NetDevice {
    stop: Arc<AtomicBool>,
    reconnect: Arc<AtomicBool>,
    observed: Arc<Mutex<Observed>>,
    thread: Option<JoinHandle<()>>,
}

impl NetDevice {
    fn start(addr: SocketAddr) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let reconnect = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(Mutex::new(Observed::default()));
        let (s, r, o) = (stop.clone(), reconnect.clone(), observed.clone());
        let thread = std::thread::spawn(move || run(addr, &s, &r, &o));
        Self {
            stop,
            reconnect,
            observed,
            thread: Some(thread),
        }
    }
}

impl Drop for NetDevice {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn dial(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).expect("tcp connect");
    stream.set_nodelay(true).expect("nodelay");
    stream.set_nonblocking(true).expect("nonblocking");
    stream
}

fn run(addr: SocketAddr, stop: &AtomicBool, reconnect: &AtomicBool, observed: &Mutex<Observed>) {
    let mut stream = dial(addr);
    let mut device = SocketDevice::<1024, 1024>::orion_tcp(DeviceConfig::client("net-mcu"));
    let mut topics = Topics::new(&MCU_TOPICS);
    let mut subs = Subscriptions::new(&MCU_SUBS);
    let started = Instant::now();
    let mut latest_gain = 0.0_f64;
    let mut seq = 0_i64;
    let mut next_sample = 0_u32;
    let (mut rx, mut tx) = ([0_u8; 512], [0_u8; 512]);

    while !stop.load(Ordering::Relaxed) {
        if reconnect.swap(false, Ordering::AcqRel) {
            drop(stream);
            device.reset();
            stream = dial(addr);
            observed.lock().expect("lock").reconnects += 1;
        }

        let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
        match stream.read(&mut rx) {
            Ok(0) => {
                device.reset();
                stream = dial(addr);
            }
            Ok(n) => {
                device
                    .receive(&rx[..n], |_, frame| {
                        topics.handle(frame);
                        match subs.handle(frame) {
                            SubscriptionHeard::State {
                                topic: 1,
                                status: TopicStatus::Waiting,
                            } => {
                                observed.lock().expect("lock").late_waited = true;
                            }
                            SubscriptionHeard::Open { topic: 1 } => {
                                observed.lock().expect("lock").late_opened = true;
                            }
                            SubscriptionHeard::Sample(sample) => match sample.topic {
                                0 if sample.field == 0 => {
                                    if let Some(val) = sample.as_f64() {
                                        latest_gain = val;
                                        observed.lock().expect("lock").gains.push(val);
                                    }
                                }
                                1 if sample.field == 0 => {
                                    if let Some(text) = sample.as_str() {
                                        observed
                                            .lock()
                                            .expect("lock")
                                            .late_texts
                                            .push(text.to_owned());
                                    }
                                }
                                _ => {}
                            },
                            _ => {}
                        }
                    })
                    .expect("socket receive");
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => panic!("tcp read: {error}"),
        }

        device.link.poll(now);
        while device.link.next_event().is_some() {}
        topics.poll(&mut device.link, now);
        subs.poll(&mut device.link, now);

        if topics.subscribers(0) > 0 && now >= next_sample {
            let time = u64::from(now) * 1_000_000;
            let sent = if seq % 2 == 0 {
                topics.publish_f64(&mut device.link, 0, 0, time, latest_gain)
            } else {
                topics.publish_i64(&mut device.link, 0, 1, time, seq)
            };
            if sent.is_ok() {
                seq += 1;
                next_sample = now + 5;
            }
        }

        loop {
            let n = device.transmit(&mut tx);
            if n == 0 {
                break;
            }
            let mut out = &tx[..n];
            while !out.is_empty() {
                match stream.write(out) {
                    Ok(wrote) => out = &out[wrote..],
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("tcp write: {error}"),
                }
            }
        }

        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn socket_device_publishes_and_subscribes_over_real_tcp_carrier() {
    let board = Board::start("socket-e2e");
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "host").expect("connect");

    // Host declares `pc.cmd` before the device connects, with `OnSubscribe::Latest` so the
    // initial command reaches the device as soon as it subscribes.
    let mut cmd = host
        .declare(&TopicDecl {
            name: "pc.cmd",
            fields: &[ClientField {
                name: "gain",
                ty: FieldType::Float,
                unit: "",
                type_name: "",
            }],
            history: 4,
            expiry_ms: 0,
            max_payload: 64,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare pc.cmd");
    cmd.publish(
        FieldId(0),
        SampleTime::from_nanos(10),
        &1.5_f64.to_le_bytes(),
    )
    .expect("publish initial gain");

    // Host subscribes to the device's topic before the device even connects.
    let mut telemetry = host.subscribe("mcu.telemetry").expect("subscribe");

    let device = NetDevice::start(board.network());

    // 1. Device connects over plain `orion+tcp` with `Roles::CLIENT`, receives initial `1.5`,
    //    and echoes it back via `BrokerProxy`.
    until("device receives initial Latest gain", || {
        device
            .observed
            .lock()
            .expect("lock")
            .gains
            .contains(&1.5)
            .then_some(())
    });
    let mut saw_echo = false;
    let mut saw_seq = false;
    until("host reads echoed 1.5 and seq from device", || {
        let _ = telemetry.wait(Duration::from_millis(100));
        loop {
            match telemetry.next() {
                Next::Sample(sample) if sample.field == FieldId(0) => {
                    let val = f64::from_le_bytes(sample.payload.try_into().expect("f64"));
                    if (val - 1.5).abs() < 1e-9 {
                        saw_echo = true;
                    }
                }
                Next::Sample(sample) if sample.field == FieldId(1) => {
                    let val = i64::from_le_bytes(sample.payload.try_into().expect("i64"));
                    if val > 0 {
                        saw_seq = true;
                    }
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => break,
            }
        }
        (saw_echo && saw_seq).then_some(())
    });

    // 2. Host publishes a new command value; device receives it and echoes the new value.
    cmd.publish(
        FieldId(0),
        SampleTime::from_nanos(20),
        &4.25_f64.to_le_bytes(),
    )
    .expect("publish updated gain");
    until("host reads echoed 4.25 from device", || {
        let _ = telemetry.wait(Duration::from_millis(100));
        loop {
            match telemetry.next() {
                Next::Sample(sample) if sample.field == FieldId(0) => {
                    let val = f64::from_le_bytes(sample.payload.try_into().expect("f64"));
                    if (val - 4.25).abs() < 1e-9 {
                        return Some(());
                    }
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => return None,
            }
        }
    });

    // 3. `pc.late` was subscribed while undeclared (`Waiting`), then declared later (`Open`).
    until("device waiting on pc.late", || {
        device
            .observed
            .lock()
            .expect("lock")
            .late_waited
            .then_some(())
    });
    let mut late = host
        .declare(&TopicDecl {
            name: "pc.late",
            fields: &[ClientField {
                name: "msg",
                ty: FieldType::Text,
                unit: "",
                type_name: "",
            }],
            history: 4,
            expiry_ms: 0,
            max_payload: 64,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare pc.late");
    late.publish(FieldId(0), SampleTime::from_nanos(30), b"ready")
        .expect("publish late text");
    until(
        "device transitions Waiting -> Open and receives late sample",
        || {
            let obs = device.observed.lock().expect("lock");
            (obs.late_opened && obs.late_texts.iter().any(|t| t == "ready")).then_some(())
        },
    );

    // 4. Transport reconnect (`device.reset()` + fresh TCP connection) re-establishes pub/sub.
    device.reconnect.store(true, Ordering::Release);
    until("device completed reconnect", || {
        (device.observed.lock().expect("lock").reconnects >= 1).then_some(())
    });
    cmd.publish(
        FieldId(0),
        SampleTime::from_nanos(40),
        &9.75_f64.to_le_bytes(),
    )
    .expect("publish post-reconnect gain");
    until("host reads echoed 9.75 after reconnect", || {
        let _ = telemetry.wait(Duration::from_millis(100));
        loop {
            match telemetry.next() {
                Next::Sample(sample) if sample.field == FieldId(0) => {
                    let val = f64::from_le_bytes(sample.payload.try_into().expect("f64"));
                    if (val - 9.75).abs() < 1e-9 {
                        return Some(());
                    }
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => return None,
            }
        }
    });
}
