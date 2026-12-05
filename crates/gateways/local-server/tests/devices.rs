//! A microcontroller on a desktop's USB serial port, end to end, with no setup: the firmware is
//! built from the device crates and runs on one end of a pseudo-terminal standing in for the
//! port, the local server finds it by its hello, and an ordinary client finds its resource,
//! runs its action with 4 KiB of arguments and back, and reads 4 KiB samples of its topic.
//! Unplugged, the resource is lost; plugged in again, ready. A device that panics and drops off
//! USB has what it printed as its port's last fault, in the listing of ports.

use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use orion::actions::{ActionCall, Outcome, Target, Update};
use orion::provider::{Found, ResourceState};
use orion::topics::Next;
use orion::{Address, Options, Orion};
use orion_device_actions::{ActionSpec, Actions, Heard as Run};
use orion_device_core::{DeviceConfig, StreamDevice};
use orion_device_topics::{Field, FieldType, TopicSpec, Topics};
use orion_local_server::{
    Candidate, LocalServer, LocalServerConfig, PortSource, PortState, PortsConfig, UsbIds,
};
use orion_scratch::Scratch;
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};

/// The payload each way: what a firmware of the product carries at most.
const PAYLOAD: usize = 4096;

static TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: "bench-mcu.blob",
    fields: &[Field::new("data", FieldType::Bytes, "")],
    history: 2,
    expiry_ms: 0,
    max_payload: PAYLOAD as u32,
}];

static ACTIONS: [ActionSpec; 1] = [ActionSpec::on_resource(
    "echo",
    "bench-mcu",
    "Answers with its arguments",
)];

/// A pseudo-terminal: the device's end, raw and non-blocking, and the path of the other end.
fn pty() -> (File, PathBuf) {
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("openpt");
    grantpt(&master).expect("grantpt");
    unlockpt(&master).expect("unlockpt");
    let path = ptsname(&master, Vec::new()).expect("ptsname");
    if let Ok(mut tio) = rustix::termios::tcgetattr(&master) {
        tio.make_raw();
        let _ = rustix::termios::tcsetattr(&master, rustix::termios::OptionalActions::Now, &tio);
    }
    rustix::io::ioctl_fionbio(&master, true).expect("non-blocking");
    (
        File::from(master),
        PathBuf::from(path.into_string().expect("path")),
    )
}

/// The firmware, in a thread on the device's end, until dropped.
struct Firmware {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Firmware {
    fn start(port: File) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::spawn(move || run(port, &stopping));
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Firmware {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A firmware's main loop: feed what arrived, poll, send what is handed out. Its buffers
/// hold a 4 KiB payload and what goes around it.
fn run(mut port: File, stop: &AtomicBool) {
    let mut device = StreamDevice::<4608, 4608>::new(DeviceConfig::new("bench-mcu"));
    let mut topics = Topics::new(&TOPICS);
    let mut actions = Actions::new(&ACTIONS);
    let started = Instant::now();
    let mut runs: Vec<(u64, Vec<u8>)> = Vec::new();
    let (mut next_sample, mut count) = (0_u32, 0_u8);
    let (mut rx, mut tx) = ([0_u8; 1024], [0_u8; 1024]);
    while !stop.load(Ordering::Relaxed) {
        let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
        // An error is nothing come, or no host with the port open (EIO).
        if let Ok(n) = port.read(&mut rx) {
            device.receive(&rx[..n], |_, frame| {
                topics.handle(frame);
                if let Run::Run { call, args, .. } = actions.handle(frame) {
                    runs.push((call, args.to_vec()));
                }
            });
        }
        device.link.poll(now);
        while device.link.next_event().is_some() {}
        topics.poll(&mut device.link, now);
        actions.poll(&mut device.link, now);
        if let Some((call, args)) = runs.first()
            && actions
                .finish(&mut device.link, *call, Outcome::Succeeded, args, "")
                .is_ok()
        {
            runs.remove(0);
        }
        if topics.subscribers(0) > 0 && now >= next_sample {
            let sent = topics.publish_bytes_with(
                &mut device.link,
                0,
                0,
                u64::from(now) * 1_000_000,
                PAYLOAD,
                |out| {
                    out.fill(count);
                    Some(())
                },
            );
            if sent.is_ok() {
                next_sample = now + 20;
                count = count.wrapping_add(1);
            }
        }
        loop {
            let n = device.transmit(&mut tx);
            if n == 0 {
                break;
            }
            let mut out = &tx[..n];
            while !out.is_empty() && !stop.load(Ordering::Relaxed) {
                match port.write(out) {
                    Ok(wrote) => out = &out[wrote..],
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn until<T>(what: &str, mut done: impl FnMut() -> Option<T>) -> T {
    let since = Instant::now();
    loop {
        if let Some(value) = done() {
            return value;
        }
        assert!(
            since.elapsed() < Duration::from_secs(20),
            "never happened: {what}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn connect(addr: SocketAddr) -> Orion {
    Orion::connect_once(
        &Address::Network {
            host: addr.to_string(),
            key: None,
        },
        "desktop-ui",
        Options::default(),
    )
    .expect("connect to the local server")
}

fn resource(client: &Orion, state: ResourceState) -> Found {
    until(&format!("the device listed as {state:?}"), || {
        client
            .resources("bench-mcu")
            .ok()?
            .into_iter()
            .find(|found| {
                found.state == state && !found.topics.is_empty() && !found.actions.is_empty()
            })
    })
}

fn port_state(server: &LocalServer, path: &Path) -> Option<PortState> {
    server
        .device_ports()
        .into_iter()
        .find(|port| port.path == path)
        .map(|port| port.state)
}

#[test]
fn a_device_on_a_usb_serial_port_is_a_resource_any_client_drives_with_4_kib_payloads() {
    let plugged: Arc<Mutex<Vec<Candidate>>> = Arc::default();
    let (port, path) = pty();
    plugged.lock().expect("list").push(Candidate {
        path: path.clone(),
        usb: None,
    });
    let list = plugged.clone();
    let server = LocalServer::start(LocalServerConfig {
        node_name: "desk".parse().expect("name"),
        peer_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
        mdns: false,
        nt4: None,
        devices: Some(PortsConfig {
            source: PortSource::Listed(Arc::new(move || list.lock().expect("list").clone())),
            listen_for: Duration::from_millis(800),
            scan_every: Duration::from_millis(50),
            ..PortsConfig::default()
        }),
        ..LocalServerConfig::default()
    })
    .expect("start the local server");
    let firmware = Firmware::start(port.try_clone().expect("dup"));
    let client = connect(server.peer_addr());

    // Found, by a client that knows nothing of ports or devices.
    let found = resource(&client, ResourceState::Ready);
    assert_eq!(
        (
            found.name.as_str(),
            found.kind.as_str(),
            found.node.as_str()
        ),
        ("bench-mcu", "device", "desk")
    );
    assert_eq!(found.topics, ["bench-mcu.blob"]);
    assert_eq!(found.actions, ["bench-mcu.echo"]);
    assert_eq!(
        port_state(&server, &path),
        Some(PortState::Serving {
            device: "bench-mcu".to_owned()
        })
    );

    // Driven: 4 KiB of arguments there, the same 4 KiB back.
    let args: Vec<u8> = (0..PAYLOAD).map(|i| (i % 253) as u8).collect();
    let mut run = client
        .run(&ActionCall {
            name: "echo",
            target: Target::Resource("bench-mcu".parse().expect("name")),
            args: &args,
            deadline_ms: 10_000,
            detached: false,
        })
        .expect("run");
    let finished = until("the action's result", || {
        match run.wait(Duration::from_millis(200)) {
            Ok(Some(Update::Finished(finished))) => Some(finished),
            _ => None,
        }
    });
    assert_eq!(finished.outcome, Outcome::Succeeded, "{finished:?}");
    assert_eq!(finished.output, args);

    // Read: 4 KiB samples of its topic, published once someone listens.
    let mut blob = client.subscribe("bench-mcu.blob").expect("subscribe");
    let sample = until("a 4 KiB sample", || {
        let _ = blob.wait(Duration::from_millis(200));
        loop {
            match blob.next() {
                Next::Sample(sample) => break Some(sample.payload.to_vec()),
                Next::Skipped(_) => {}
                Next::Empty => break None,
            }
        }
    });
    assert_eq!(sample.len(), PAYLOAD);
    assert!(sample.iter().all(|byte| *byte == sample[0]));

    // Unplugged: the port leaves the list, the device's resource is lost, not gone.
    plugged.lock().expect("list").clear();
    drop(firmware);
    drop(port);
    resource(&client, ResourceState::Lost);
    until("the port forgotten", || {
        port_state(&server, &path).is_none().then_some(())
    });

    // Plugged in again, wherever the computer names it: ready again.
    let (port, path) = pty();
    plugged
        .lock()
        .expect("list")
        .push(Candidate { path, usb: None });
    let _firmware = Firmware::start(port);
    resource(&client, ResourceState::Ready);
}

/// What a firmware's panic handler prints: text, never a frame.
const PANIC: &str = "\r\npanicked at src/main.rs:42:5:\r\nsupport.panic asked for it\r\n";

/// A USB serial chip that resets drops off the bus and comes back on the same path, here a
/// link standing for `/dev/ttyACM3` pointed at a new pseudo-terminal: the listing of ports has
/// what the device printed before it went as the port's last fault.
#[test]
fn the_listing_of_ports_has_what_a_device_printed_before_it_dropped_off_usb() {
    let root = Scratch::new("local-server-panic");
    let path = root.path().join("ttyACM3");
    let candidate = Candidate {
        path: path.clone(),
        usb: Some(UsbIds {
            vid: 0x303a,
            pid: 0x1001,
            serial: Some("9C:CC:01:D7:D8:B4".to_owned()),
            product: Some("USB JTAG/serial debug unit".to_owned()),
        }),
    };
    let server = LocalServer::start(LocalServerConfig {
        node_name: "desk".parse().expect("name"),
        peer_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
        mdns: false,
        nt4: None,
        devices: Some(PortsConfig {
            source: PortSource::Listed(Arc::new(move || vec![candidate.clone()])),
            listen_for: Duration::from_millis(800),
            scan_every: Duration::from_millis(50),
            ..PortsConfig::default()
        }),
        ..LocalServerConfig::default()
    })
    .expect("start the local server");
    let (mut port, first) = pty();
    symlink(&first, &path).expect("link");
    let firmware = Firmware::start(port.try_clone().expect("dup"));
    until("serving", || {
        matches!(port_state(&server, &path), Some(PortState::Serving { .. })).then_some(())
    });
    let listed = |server: &LocalServer| {
        server
            .device_ports()
            .into_iter()
            .find(|port| port.path == path)
    };
    assert_eq!(listed(&server).and_then(|port| port.last_fault), None);

    // It panics: its text goes over the line, then the chip resets and the port goes.
    drop(firmware);
    port.write_all(PANIC.as_bytes()).expect("panic text");
    // Read off the line before the port goes, as USB delivers it before the reset.
    std::thread::sleep(Duration::from_millis(100));
    drop(port);
    std::fs::remove_file(&path).expect("unlink");
    let fault = until("the fault listed", || {
        listed(&server).and_then(|port| port.last_fault)
    });
    assert_eq!(fault.text, PANIC.replace('\r', ""));

    // Back on the same path, starting over: served, the fault still listed with the port.
    let (port, again) = pty();
    symlink(&again, &path).expect("link");
    let _firmware = Firmware::start(port);
    until("serving again", || {
        matches!(port_state(&server, &path), Some(PortState::Serving { .. })).then_some(())
    });
    let port = listed(&server).expect("listed");
    assert_eq!(port.last_fault, Some(fault));
    assert_eq!(
        port.usb.and_then(|usb| usb.serial).as_deref(),
        Some("9C:CC:01:D7:D8:B4")
    );
}
