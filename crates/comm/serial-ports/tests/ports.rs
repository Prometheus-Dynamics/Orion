//! Ports found and served by what they answer, over pseudo-terminals standing in for USB
//! serial ports: a device's port becomes its link, a silent one is left alone and closed, two
//! devices of one name are not both served, a port unplugged, plugged in again or let go is
//! followed, and what a device says as it panics is kept as its port's last fault.

use std::cell::Cell;
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orion_device_core::{DeviceConfig, State, StreamDevice};
use orion_msg_session::{Hello, Ping, Roles};
use orion_scratch::Scratch;
use orion_serial_ports::list::usb_ports_in;
use orion_serial_ports::{
    Candidate, DevicePorts, PortSource, PortState, PortStatus, PortsConfig, UsbIds,
};
use orion_server::{Comm, Limits, Principal, Security};
use orion_wire::{Body, StreamDecoder, encode_body, encode_frame, kind};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use tokio::net::unix::pipe;

fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, test);
}

/// A pseudo-terminal: its master, and the path of the end a computer would open.
fn pty() -> (File, PathBuf) {
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("openpt");
    grantpt(&master).expect("grantpt");
    unlockpt(&master).expect("unlockpt");
    let path = ptsname(&master, Vec::new()).expect("ptsname");
    rustix::io::ioctl_fionbio(&master, true).expect("non-blocking");
    (
        File::from(master),
        PathBuf::from(path.into_string().expect("path")),
    )
}

/// A device on a master: says hello until welcomed, then pings, until dropped.
struct Device(tokio::task::JoinHandle<()>);

/// What a test does to a device: keep it quiet, as a board halted by a panic is, or start it
/// over, as a board that resets is.
#[derive(Default)]
struct Control {
    quiet: Cell<bool>,
    restart: Cell<bool>,
}

impl Drop for Device {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn send<B: Body>(tx: &pipe::Sender, body: &B, seq: u16) {
    let (mut frame, mut wire) = ([0_u8; 256], [0_u8; 300]);
    let len = encode_body(body, seq, &mut frame).expect("encode");
    let len = encode_frame(&frame[..len], &mut wire).expect("cobs");
    write(tx, &wire[..len]).await;
}

async fn write(tx: &pipe::Sender, mut bytes: &[u8]) {
    while !bytes.is_empty() {
        if tx.writable().await.is_err() {
            return;
        }
        match tx.try_write(bytes) {
            Ok(n) => bytes = &bytes[n..],
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(_) => return,
        }
    }
}

fn device(master: &File, name: &'static str) -> Device {
    controlled(master, name, Rc::default())
}

fn controlled(master: &File, name: &'static str, control: Rc<Control>) -> Device {
    let rx = pipe::Receiver::from_file_unchecked(master.try_clone().expect("dup")).expect("rx");
    let tx = pipe::Sender::from_file_unchecked(master.try_clone().expect("dup")).expect("tx");
    Device(tokio::task::spawn_local(async move {
        let hello = Hello {
            name,
            roles: Roles::DEVICE,
            max_frame: 512,
            revision: orion_wire::frame::INTERFACE_REVISION,
            level: 0,
        };
        let mut decoder = Box::new(StreamDecoder::<1024>::new());
        let mut chunk = [0_u8; 256];
        let mut seq = 0_u16;
        let mut welcomed = false;
        loop {
            seq = seq.wrapping_add(1);
            if control.restart.take() {
                welcomed = false;
            }
            if control.quiet.get() {
            } else if welcomed {
                send(&tx, &Ping { now_ms: 0 }, seq).await;
            } else {
                send(&tx, &hello, seq).await;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
            // A master whose other end hung up stays readable and reads nothing: the clock is
            // looked at on each turn, and a turn with nothing read waits a little, so this
            // task never holds the thread the comm core shares with it.
            while tokio::time::Instant::now() < deadline {
                if tokio::time::timeout_at(deadline, rx.readable())
                    .await
                    .is_err()
                {
                    break;
                }
                let len = match rx.try_read(&mut chunk) {
                    Ok(len) if len > 0 => len,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    // Nobody has the port open: a device with no host says hello again.
                    _ => {
                        welcomed = false;
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                let mut bytes = &chunk[..len];
                while !bytes.is_empty() {
                    let (used, pushed) = decoder.push_slice(bytes);
                    bytes = bytes.get(used.max(1)..).unwrap_or_default();
                    if let Ok(Some(frame)) = pushed {
                        match frame.kind() {
                            kind::WELCOME => welcomed = true,
                            kind::REJECT => welcomed = false,
                            _ => {}
                        }
                    }
                }
            }
        }
    }))
}

/// A device built on the device crates' own [`StreamDevice`], started again on each restart.
/// After a restart its clock stands still while it has no session, so it says hello once and
/// never again: a hello the computer cannot read is never followed by another. Before its first
/// session it says hello until the computer has opened its port.
fn stream_device(master: &File, name: &'static str, control: Rc<Control>) -> Device {
    let rx = pipe::Receiver::from_file_unchecked(master.try_clone().expect("dup")).expect("rx");
    let tx = pipe::Sender::from_file_unchecked(master.try_clone().expect("dup")).expect("tx");
    Device(tokio::task::spawn_local(async move {
        let begun = Instant::now();
        let ms = || u32::try_from(begun.elapsed().as_millis()).unwrap_or(u32::MAX);
        let start = || Box::new(StreamDevice::<512, 512>::new(DeviceConfig::new(name)));
        let mut device = start();
        let mut started_at = None;
        let (mut out, mut chunk) = ([0_u8; 256], [0_u8; 256]);
        loop {
            if control.restart.take() {
                device = start();
                started_at = Some(ms());
            }
            if !control.quiet.get() {
                let connected = device.link.state() == State::Connected;
                device.link.poll(match started_at {
                    Some(at) if !connected => at,
                    _ => ms(),
                });
                while device.link.next_event().is_some() {}
                loop {
                    let n = device.transmit(&mut out);
                    if n == 0 {
                        break;
                    }
                    write(&tx, &out[..n]).await;
                }
            }
            if let Ok(Ok(())) = tokio::time::timeout(Duration::from_millis(20), rx.readable()).await
            {
                match rx.try_read(&mut chunk) {
                    Ok(len) if len > 0 && !control.quiet.get() => {
                        device.receive(&chunk[..len], |_, _| {});
                    }
                    Ok(_) | Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        }
    }))
}

fn comm() -> Comm {
    Comm::new(
        "desk".parse().expect("name"),
        Security::Off,
        None,
        Limits {
            heartbeat_ms: 500,
            ..Limits::default()
        },
    )
}

/// The ports a test has plugged in.
#[derive(Clone, Default)]
struct Plugged(Arc<Mutex<Vec<Candidate>>>);

impl Plugged {
    fn plug(&self, path: &Path, serial: &str) {
        self.0.lock().expect("list").push(Candidate {
            path: path.to_owned(),
            usb: Some(UsbIds {
                vid: 0x1234,
                pid: 0x0001,
                serial: Some(serial.to_owned()),
                product: None,
            }),
        });
    }

    fn unplug(&self, path: &Path) {
        self.0
            .lock()
            .expect("list")
            .retain(|port| port.path != path);
    }

    fn config(&self) -> PortsConfig {
        let list = self.0.clone();
        PortsConfig {
            source: PortSource::Listed(Arc::new(move || list.lock().expect("list").clone())),
            listen_for: Duration::from_millis(600),
            scan_every: Duration::from_millis(50),
            retry_every: Duration::from_millis(200),
            ..PortsConfig::default()
        }
    }
}

fn status(ports: &DevicePorts, path: &Path) -> Option<PortStatus> {
    ports.ports().into_iter().find(|port| port.path == path)
}

fn state(ports: &DevicePorts, path: &Path) -> Option<PortState> {
    ports
        .ports()
        .into_iter()
        .find(|port| port.path == path)
        .map(|port| port.state)
}

/// Whether `comm` has an open session for the device named `name`.
fn session(comm: &Comm, name: &str) -> bool {
    comm.with(|sessions, _| {
        sessions.iter().any(|info| {
            info.open && matches!(&info.principal, Principal::Device(d) if d.as_str() == name)
        })
    })
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never happened: {what}");
}

#[test]
fn the_cdc_acm_ports_are_the_candidates_with_their_usb_ids() {
    let root = Scratch::new("serial-ports-sysfs");
    let usb = root.path().join("devices/usb1/1-2");
    let interface = usb.join("1-2:1.0");
    std::fs::create_dir_all(&interface).expect("interface");
    std::fs::create_dir_all(root.path().join("drivers/cdc_acm")).expect("driver");
    std::fs::create_dir_all(root.path().join("drivers/cp210x")).expect("driver");
    std::fs::write(usb.join("idVendor"), "303a\n").expect("vid");
    std::fs::write(usb.join("idProduct"), "1001\n").expect("pid");
    std::fs::write(usb.join("serial"), "B8:1F:3F:CA:F0:54\n").expect("serial");
    std::fs::write(usb.join("product"), "USB JTAG/serial debug unit\n").expect("product");
    symlink(
        root.path().join("drivers/cdc_acm"),
        interface.join("driver"),
    )
    .expect("link");
    let bridge = root.path().join("devices/usb1/1-3/1-3:1.0");
    std::fs::create_dir_all(&bridge).expect("bridge");
    symlink(root.path().join("drivers/cp210x"), bridge.join("driver")).expect("link");
    let tty = root.path().join("class/tty");
    for (name, device) in [("ttyACM0", &interface), ("ttyUSB0", &bridge)] {
        std::fs::create_dir_all(tty.join(name)).expect("tty");
        symlink(device, tty.join(name).join("device")).expect("link");
    }
    // A console with no device at all.
    std::fs::create_dir_all(tty.join("tty0")).expect("tty");

    assert_eq!(
        usb_ports_in(&tty),
        [Candidate {
            path: PathBuf::from("/dev/ttyACM0"),
            usb: Some(UsbIds {
                vid: 0x303a,
                pid: 0x1001,
                serial: Some("B8:1F:3F:CA:F0:54".to_owned()),
                product: Some("USB JTAG/serial debug unit".to_owned()),
            }),
        }]
    );
}

#[test]
fn a_device_s_port_becomes_its_link_and_a_silent_port_is_closed_and_left_alone() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (board, board_path) = pty();
        let (silent, silent_path) = pty();
        plugged.plug(&board_path, "A");
        plugged.plug(&silent_path, "B");
        let ports = DevicePorts::start(&comm, plugged.config());
        let _device = device(&board, "imu-board");

        until("the device's port serves it", || {
            state(&ports, &board_path)
                == Some(PortState::Serving {
                    device: "imu-board".to_owned(),
                })
        })
        .await;
        until("its session", || session(&comm, "imu-board")).await;

        until("the silent port left alone", || {
            matches!(
                state(&ports, &silent_path),
                Some(PortState::LeftAlone { .. })
            )
        })
        .await;
        // Closed: it opens again, exclusively, for whoever wants it.
        let serial = orion_link_serial::Serial {
            path: silent_path.clone(),
            baud: 115_200,
        };
        orion_link_serial::SerialPort::open(&serial).expect("the silent port is free");
        drop(silent);
    });
}

#[test]
fn a_second_device_of_the_same_name_waits_until_the_first_goes() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (one, one_path) = pty();
        let (two, two_path) = pty();
        plugged.plug(&one_path, "A");
        let ports = DevicePorts::start(&comm, plugged.config());
        let _first = device(&one, "twin");
        until("the first served", || {
            matches!(state(&ports, &one_path), Some(PortState::Serving { .. }))
        })
        .await;

        plugged.plug(&two_path, "B");
        let _second = device(&two, "twin");
        until("the second waiting, saying why", || {
            matches!(
                state(&ports, &two_path),
                Some(PortState::Waiting { why }) if why.contains("twin")
            )
        })
        .await;

        plugged.unplug(&one_path);
        until("the second served once the first is gone", || {
            matches!(state(&ports, &two_path), Some(PortState::Serving { .. }))
        })
        .await;
        drop(one);
    });
}

#[test]
fn unplugged_plugged_in_again_and_let_go() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (port, path) = pty();
        plugged.plug(&path, "A");
        let ports = DevicePorts::start(&comm, plugged.config());
        let device_on = device(&port, "arm");
        until("served", || session(&comm, "arm")).await;

        // Unplugged: the port leaves the list, and its device's session ends.
        plugged.unplug(&path);
        drop(device_on);
        drop(port);
        until("the port forgotten", || state(&ports, &path).is_none()).await;
        until("the session over", || !session(&comm, "arm")).await;

        // Plugged in again, on another port as a computer may name it.
        let (port, path) = pty();
        plugged.plug(&path, "A");
        let _device_on = device(&port, "arm");
        until("served again", || session(&comm, "arm")).await;

        // Let go for another program: closed now, and left alone.
        assert!(ports.release(&path));
        assert_eq!(state(&ports, &path), Some(PortState::Released));
        until("the session closed", || !session(&comm, "arm")).await;
        let serial = orion_link_serial::Serial {
            path: path.clone(),
            baud: 115_200,
        };
        let other = orion_link_serial::SerialPort::open(&serial).expect("free for another");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(state(&ports, &path), Some(PortState::Released));
        drop(other);

        // And taken back.
        assert!(ports.listen_again(&path));
        until("served once more", || session(&comm, "arm")).await;
    });
}

/// What a firmware's panic handler prints: text, never a frame.
const PANIC: &str = "\r\n====================== PANIC ======================\r\n\
    panicked at src/main.rs:42:5:\r\nindex out of bounds: the len is 3 but the index is 7\r\n\
    \r\nBacktrace:\r\n0x42001234\r\n0x42005678\r\n";

#[test]
fn what_a_device_says_as_it_panics_is_its_port_s_last_fault_and_it_comes_back_by_itself() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (mut port, path) = pty();
        plugged.plug(&path, "A");
        let ports = DevicePorts::start(&comm, plugged.config());
        let control = Rc::new(Control::default());
        let _device = controlled(&port, "mcu", control.clone());
        until("served", || session(&comm, "mcu")).await;
        until("serving, with no fault", || {
            status(&ports, &path).is_some_and(|port| {
                port.state
                    == PortState::Serving {
                        device: "mcu".to_owned(),
                    }
                    && port.last_fault.is_none()
            })
        })
        .await;

        // It panics and halts: what it printed is the fault once its session ends, and the
        // port is listened to again.
        control.quiet.set(true);
        port.write_all(PANIC.as_bytes()).expect("panic text");
        until("the session over", || !session(&comm, "mcu")).await;
        until("listening again, with the fault", || {
            status(&ports, &path)
                .is_some_and(|port| port.state == PortState::Listening && port.last_fault.is_some())
        })
        .await;
        let fault = status(&ports, &path)
            .and_then(|port| port.last_fault)
            .expect("fault");
        assert_eq!(fault.text, PANIC.replace('\r', ""));

        // Its watchdog starts it again: back with no unplugging, and the fault still said.
        control.quiet.set(false);
        control.restart.set(true);
        until("served again", || session(&comm, "mcu")).await;
        until("serving again", || {
            matches!(state(&ports, &path), Some(PortState::Serving { .. }))
        })
        .await;
        assert_eq!(
            status(&ports, &path).and_then(|port| port.last_fault),
            Some(fault.clone())
        );

        // It panics and starts again at once, its hello inside the session it had: the new
        // fault replaces the old.
        port.write_all(b"panicked at src/radio.rs:7:1:\r\nthe second\r\n")
            .expect("panic text");
        control.restart.set(true);
        until("the second fault", || {
            status(&ports, &path)
                .and_then(|port| port.last_fault)
                .is_some_and(|last| {
                    last.text
                        .contains("panicked at src/radio.rs:7:1:\nthe second\n")
                })
        })
        .await;
        until("serving after the second", || session(&comm, "mcu")).await;
        let last = status(&ports, &path)
            .and_then(|port| port.last_fault)
            .expect("fault");
        assert!(last.at >= fault.at, "{last:?}");
        assert!(!last.text.contains("PANIC"), "{last:?}");
    });
}

#[test]
fn a_port_gone_with_a_fault_has_it_when_it_is_back() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (mut port, path) = pty();
        plugged.plug(&path, "SN-1");
        let ports = DevicePorts::start(&comm, plugged.config());
        let control = Rc::new(Control::default());
        let device_on = controlled(&port, "mcu", control.clone());
        until("served", || session(&comm, "mcu")).await;

        // It panics, and the computer loses it as it resets.
        control.quiet.set(true);
        port.write_all(PANIC.as_bytes()).expect("panic text");
        tokio::time::sleep(Duration::from_millis(100)).await;
        plugged.unplug(&path);
        drop(device_on);
        drop(port);
        until("the port forgotten", || state(&ports, &path).is_none()).await;

        // Back under another name, the same USB device: its fault comes with it.
        let (port, path) = pty();
        plugged.plug(&path, "SN-1");
        let _device_on = device(&port, "mcu");
        until("served again", || session(&comm, "mcu")).await;
        let fault = status(&ports, &path).and_then(|port| port.last_fault);
        assert_eq!(fault.map(|fault| fault.text), Some(PANIC.replace('\r', "")));
    });
}

#[test]
fn a_device_s_hello_after_its_panic_starts_its_session_at_once_and_the_fault_is_the_panic_alone() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (mut port, path) = pty();
        plugged.plug(&path, "C5");
        let ports = DevicePorts::start(&comm, plugged.config());
        let control = Rc::new(Control::default());
        let _device = stream_device(&port, "bench-c5", control.clone());
        until("served", || session(&comm, "bench-c5")).await;

        // It panics and its watchdog starts it at once: the one hello it says after the
        // panic's text starts its session, and the fault is the text and nothing of the hello.
        control.quiet.set(true);
        port.write_all(PANIC.as_bytes()).expect("panic text");
        control.restart.set(true);
        control.quiet.set(false);
        until("the fault", || {
            status(&ports, &path).is_some_and(|port| port.last_fault.is_some())
        })
        .await;
        until("served again", || session(&comm, "bench-c5")).await;
        let fault = status(&ports, &path)
            .and_then(|port| port.last_fault)
            .expect("fault");
        assert_eq!(fault.text, PANIC.replace('\r', ""));
    });
}

/// A USB serial chip that resets drops off the bus and comes back on the same path: here a
/// link standing for `/dev/ttyACM3`, pointed at a new pseudo-terminal. What the device printed
/// just before is its port's fault, whether the computer saw the port go from its list or not.
#[test]
fn what_a_device_printed_before_it_dropped_off_usb_is_its_fault_when_it_is_back_on_the_same_path() {
    for seen_gone in [false, true] {
        run(async {
            let comm = comm();
            let plugged = Plugged::default();
            let root = Scratch::new("serial-ports-reenumerate");
            let path = root.path().join("ttyACM3");
            let (mut port, first) = pty();
            symlink(&first, &path).expect("link");
            plugged.plug(&path, "9C:CC:01:D7:D8:B4");
            let ports = DevicePorts::start(&comm, plugged.config());
            let control = Rc::new(Control::default());
            let device_on = controlled(&port, "c3", control.clone());
            until("served", || session(&comm, "c3")).await;

            // It panics: its text goes over the line, then the chip resets and its port goes.
            control.quiet.set(true);
            port.write_all(PANIC.as_bytes()).expect("panic text");
            // Read off the line before the port goes, as USB delivers it before the reset.
            tokio::time::sleep(Duration::from_millis(100)).await;
            if seen_gone {
                plugged.unplug(&path);
            }
            drop(device_on);
            drop(port);
            std::fs::remove_file(&path).expect("unlink");
            until("the session over", || !session(&comm, "c3")).await;
            if seen_gone {
                until("the port forgotten", || state(&ports, &path).is_none()).await;
            }

            // Back on the same path, the same USB device, starting over.
            let (port, again) = pty();
            symlink(&again, &path).expect("link");
            if seen_gone {
                plugged.plug(&path, "9C:CC:01:D7:D8:B4");
            }
            let _device_on = device(&port, "c3");
            until("served again", || session(&comm, "c3")).await;
            until("serving again", || {
                matches!(state(&ports, &path), Some(PortState::Serving { .. }))
            })
            .await;
            let fault = status(&ports, &path).and_then(|port| port.last_fault);
            assert_eq!(
                fault.map(|fault| fault.text),
                Some(PANIC.replace('\r', "")),
                "seen gone: {seen_gone}"
            );
        });
    }
}

#[test]
fn a_device_at_a_fallback_baud_is_found_automatically() {
    run(async {
        let comm = comm();
        let plugged = Plugged::default();
        let (master, path) = pty();
        plugged.plug(&path, "P4-FALLBACK");
        let mut config = plugged.config();
        assert_eq!(config.baud, 921_600);
        assert_eq!(config.fallback_bauds, [460_800, 115_200]);
        config.listen_for = Duration::from_millis(900);
        let ports = DevicePorts::start(&comm, config);

        // Stay silent while the host probes 921_600 and 460_800, then answer at 115_200.
        let saw_921k = Rc::new(Cell::new(false));
        let saw_460k = Rc::new(Cell::new(false));
        let saw_921k_task = saw_921k.clone();
        let saw_460k_task = saw_460k.clone();
        let rx = pipe::Receiver::from_file_unchecked(master.try_clone().expect("dup")).expect("rx");
        let tx = pipe::Sender::from_file_unchecked(master.try_clone().expect("dup")).expect("tx");
        let master_check = master.try_clone().expect("dup");
        let _device = Device(tokio::task::spawn_local(async move {
            let hello = Hello {
                name: "uart-board",
                roles: Roles::DEVICE,
                max_frame: 512,
                revision: orion_wire::frame::INTERFACE_REVISION,
                level: 0,
            };
            let mut decoder = Box::new(StreamDecoder::<1024>::new());
            let mut chunk = [0_u8; 256];
            let mut seq = 0_u16;
            let mut welcomed = false;
            loop {
                let speed = rustix::termios::tcgetattr(&master_check)
                    .map(|tio| tio.input_speed())
                    .unwrap_or(0);
                if speed == 921_600 {
                    saw_921k_task.set(true);
                } else if speed == 460_800 {
                    saw_460k_task.set(true);
                } else if speed == 115_200 {
                    seq = seq.wrapping_add(1);
                    if welcomed {
                        send(&tx, &Ping { now_ms: 0 }, seq).await;
                    } else {
                        send(&tx, &hello, seq).await;
                    }
                }
                let deadline = tokio::time::Instant::now() + Duration::from_millis(60);
                while tokio::time::Instant::now() < deadline {
                    if tokio::time::timeout_at(deadline, rx.readable())
                        .await
                        .is_err()
                    {
                        break;
                    }
                    let len = match rx.try_read(&mut chunk) {
                        Ok(len) if len > 0 => len,
                        _ => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                    };
                    let mut bytes = &chunk[..len];
                    while !bytes.is_empty() {
                        let (used, pushed) = decoder.push_slice(bytes);
                        bytes = bytes.get(used.max(1)..).unwrap_or_default();
                        if let Ok(Some(frame)) = pushed
                            && frame.kind() == kind::WELCOME
                        {
                            welcomed = true;
                        }
                    }
                }
            }
        }));

        until("served after fallback to 115_200", || {
            state(&ports, &path)
                == Some(PortState::Serving {
                    device: "uart-board".to_owned(),
                })
        })
        .await;
        until("session open", || session(&comm, "uart-board")).await;
        assert!(saw_921k.get(), "should probe primary 921_600 first");
        assert!(saw_460k.get(), "should probe 460_800 before 115_200");
    });
}
