//! A networked microcontroller using `SocketPort` (`embedded-io` adapter over `SocketDevice`)
//! running `Actions` alongside `Topics` and `Subscriptions` against a real comm core
//! (`TcpCarrier`, `Broker`, `BrokerProxy`, `Outbound`, and `Router`).

use std::fmt;
use std::io::{ErrorKind as StdErrorKind, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use embedded_io::{Error as EmbeddedIoError, ErrorKind, ErrorType, Read, ReadReady, Write};
use orion::actions::{ActionCall, Outcome, Target as ClientTarget, Update};
use orion::topics::{Field as ClientField, FieldId, Next, OnSubscribe, SampleTime, TopicDecl};
use orion::{Address, Orion};
use orion_device_actions::{
    ActionSpec, Actions, Admits, Heard as ActionHeard, Policy, Target as DeviceTarget,
};
use orion_device_core::SocketPort;
use orion_device_topics::{
    Field, FieldType, SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, Topics,
};
use orion_stubs::Board;

use crate::common::until;

static MCU_TOPICS: [TopicSpec; 1] = [TopicSpec::latest(
    "net-mcu.status",
    &[Field::new("snapshots", FieldType::Int, "")],
)];

static MCU_SUBS: [SubscribeSpec; 1] = [SubscribeSpec::new("pc.config")];

static MCU_ACTIONS: [ActionSpec; 1] = [ActionSpec {
    name: "snapshot",
    target: DeviceTarget::Resource("net-mcu"),
    policy: Policy::new(Admits::LOCAL),
    description: "Captures a snapshot using the active threshold",
}];

#[derive(Debug)]
struct TcpErr(std::io::Error);

impl fmt::Display for TcpErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for TcpErr {}

impl EmbeddedIoError for TcpErr {
    fn kind(&self) -> ErrorKind {
        ErrorKind::Other
    }
}

/// Adapts a non-blocking `std::net::TcpStream` to `embedded_io::{Read, ReadReady, Write}` so
/// the test drives `SocketPort` end-to-end against real `TcpCarrier`.
struct TcpAdapter(TcpStream);

impl TcpAdapter {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("tcp connect");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_nonblocking(true).expect("nonblocking");
        Self(stream)
    }
}

impl ErrorType for TcpAdapter {
    type Error = TcpErr;
}

impl ReadReady for TcpAdapter {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        let mut byte = [0_u8; 1];
        match self.0.peek(&mut byte) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == StdErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(TcpErr(error)),
        }
    }
}

impl Read for TcpAdapter {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        self.0.read(buf).map_err(TcpErr)
    }
}

impl Write for TcpAdapter {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.0.write(buf) {
                Ok(n) => return Ok(n),
                Err(error) if error.kind() == StdErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(TcpErr(error)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.0.flush().map_err(TcpErr)
    }
}

struct PendingRun {
    call: u64,
    args: Vec<u8>,
    reported_progress: bool,
}

struct NetDevice {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl NetDevice {
    fn start(addr: SocketAddr) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::spawn(move || run(addr, &stopping));
        Self {
            stop,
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

fn run(addr: SocketAddr, stop: &AtomicBool) {
    let mut port =
        SocketPort::<TcpAdapter, 1024, 1024, 128>::client(TcpAdapter::connect(addr), "net-mcu");
    let mut topics = Topics::new(&MCU_TOPICS);
    let mut subs = Subscriptions::new(&MCU_SUBS);
    let mut actions = Actions::new(&MCU_ACTIONS);
    let started = Instant::now();
    let mut threshold = 0_i64;
    let mut snapshots = 0_i64;
    let mut pending: Option<PendingRun> = None;
    let mut next_status = 0_u32;

    while !stop.load(Ordering::Relaxed) {
        let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
        port.pump_read(|_, frame| {
            topics.handle(frame);
            if let SubscriptionHeard::Sample(sample) = subs.handle(frame)
                && sample.topic == 0
                && sample.field == 0
                && let Some(val) = sample.as_i64()
            {
                threshold = val;
            }
            if let ActionHeard::Run {
                action: 0,
                call,
                args,
                ..
            } = actions.handle(frame)
            {
                pending = Some(PendingRun {
                    call,
                    args: args.to_vec(),
                    reported_progress: false,
                });
            }
        })
        .expect("socket port read");

        port.poll_and_write(now, |link, now| {
            topics.poll(link, now);
            subs.poll(link, now);
            actions.poll(link, now);

            if let Some(run) = pending.as_mut() {
                if !run.reported_progress {
                    if actions.progress(link, run.call, 50, "capturing").is_ok() {
                        run.reported_progress = true;
                    }
                } else {
                    let out = format!("{};thr={threshold}", String::from_utf8_lossy(&run.args));
                    if actions
                        .finish(link, run.call, Outcome::Succeeded, out.as_bytes(), "")
                        .is_ok()
                    {
                        snapshots += 1;
                        pending = None;
                    }
                }
            } else if topics.subscribers(0) > 0 && now >= next_status {
                let time = u64::from(now) * 1_000_000;
                if topics.publish_i64(link, 0, 0, time, snapshots).is_ok() {
                    next_status = now + 5;
                }
            }
        })
        .expect("socket port write");

        while port.next_event().is_some() {}
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn call_snapshot(host: &Orion, args: &[u8]) -> (bool, Vec<u8>) {
    let mut handle = until("snapshot action registered and callable", || {
        host.run(&ActionCall {
            name: "snapshot",
            target: ClientTarget::Resource("net-mcu".parse().expect("name")),
            args,
            deadline_ms: 5_000,
            detached: false,
        })
        .ok()
    });
    let mut saw_progress = false;
    let finished = until("snapshot action finishes", || {
        match handle.wait(Duration::from_millis(100)) {
            Ok(Some(Update::Doing(doing))) => {
                if doing.percent == 50 && doing.message == "capturing" {
                    saw_progress = true;
                }
                None
            }
            Ok(Some(Update::Finished(finished))) => Some(finished),
            _ => None,
        }
    });
    assert_eq!(finished.outcome, Outcome::Succeeded);
    (saw_progress, finished.output)
}

#[test]
fn actions_work_alongside_topics_and_subscriptions_over_socket_port() {
    let board = Board::start("socket-actions");
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "host").expect("connect");

    let mut cfg = host
        .declare(&TopicDecl {
            name: "pc.config",
            fields: &[ClientField {
                name: "threshold",
                ty: FieldType::Int,
                unit: "",
                type_name: "",
            }],
            history: 4,
            expiry_ms: 0,
            max_payload: 64,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare pc.config");
    cfg.publish(
        FieldId(0),
        SampleTime::from_nanos(10),
        &128_i64.to_le_bytes(),
    )
    .expect("publish threshold 128");

    let mut status = host.subscribe("net-mcu.status").expect("subscribe status");
    let _device = NetDevice::start(board.network());

    // Wait until the device has opened its topic (so subscriptions and actions are also active).
    until("initial status sample from device", || {
        let _ = status.wait(Duration::from_millis(100));
        loop {
            match status.next() {
                Next::Sample(_) => return Some(()),
                Next::Skipped(_) => {}
                Next::Empty => return None,
            }
        }
    });

    // 1. Invoke remote `snapshot` action: progress + result reflect subscribed `threshold = 128`.
    let (saw_progress, output) = call_snapshot(&host, b"roi=64x64");
    assert!(saw_progress, "expected progress update before finish");
    assert_eq!(output, b"roi=64x64;thr=128");

    // Verify uplink topic reflects `snapshots = 1`.
    until("status topic reports 1 snapshot", || {
        let _ = status.wait(Duration::from_millis(100));
        loop {
            match status.next() {
                Next::Sample(sample) if sample.field == FieldId(0) => {
                    let count = i64::from_le_bytes(sample.payload.try_into().expect("i64"));
                    if count == 1 {
                        return Some(());
                    }
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => return None,
            }
        }
    });

    // 2. Push new threshold via `Subscriptions`, invoke `snapshot` again, verify new output + count.
    cfg.publish(
        FieldId(0),
        SampleTime::from_nanos(20),
        &210_i64.to_le_bytes(),
    )
    .expect("publish threshold 210");

    // Wait briefly until the action sees the updated threshold (retried until 210 arrives).
    until("snapshot reflects updated threshold 210", || {
        let (progress, out) = call_snapshot(&host, b"full");
        (progress && out == b"full;thr=210").then_some(())
    });

    until("status topic reports >= 2 snapshots", || {
        let _ = status.wait(Duration::from_millis(100));
        loop {
            match status.next() {
                Next::Sample(sample) if sample.field == FieldId(0) => {
                    let count = i64::from_le_bytes(sample.payload.try_into().expect("i64"));
                    if count >= 2 {
                        return Some(());
                    }
                }
                Next::Sample(_) | Next::Skipped(_) => {}
                Next::Empty => return None,
            }
        }
    });
}
