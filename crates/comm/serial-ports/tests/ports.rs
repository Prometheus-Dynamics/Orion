//! Ports found and served by what they answer, over pseudo-terminals standing in for USB
//! serial ports: a device's port becomes its link, a silent one is left alone and closed, two
//! devices of one name are not both served, and a port unplugged, plugged in again or let go
//! is followed.

use std::fs::File;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orion_msg_session::{Hello, Ping, Roles};
use orion_scratch::Scratch;
use orion_serial_ports::list::usb_ports_in;
use orion_serial_ports::{Candidate, DevicePorts, PortSource, PortState, PortsConfig, UsbIds};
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

impl Drop for Device {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn send<B: Body>(tx: &pipe::Sender, body: &B, seq: u16) {
    let (mut frame, mut wire) = ([0_u8; 256], [0_u8; 300]);
    let len = encode_body(body, seq, &mut frame).expect("encode");
    let len = encode_frame(&frame[..len], &mut wire).expect("cobs");
    let mut bytes = &wire[..len];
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
            if welcomed {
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
