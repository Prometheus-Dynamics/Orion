//! The devices on a computer's USB serial ports, found by what each port answers.
//!
//! A microcontroller plugged into a computer is a link like any other once something opens its
//! port, and on a computer with no setup nothing does. This finds the ports and serves each
//! one a device speaks the wire on as a link (`orion-link-serial`), on the comm core it is
//! given:
//!
//! - **Which ports.** The USB serial ports of the CDC-ACM class ([`list`]): a chip's built-in
//!   USB serial port and a firmware's own CDC-ACM port are both that class. Or the ports a
//!   [`PortSource::Listed`] names. The list is read again every second, nothing opened.
//! - **Found by its hello, never by a name.** A new port is opened and listened to, and
//!   nothing is written to it: a device says hello on its own, every quarter second until
//!   answered. A hello with the role `device` makes it a link, named after the hello. A port
//!   that says nothing of the wire for [`PortsConfig::listen_for`] is closed and left alone
//!   until it is plugged in again. So is one whose hello is not a device's.
//! - **A port another program has open is not opened** (Linux, by `/proc`; a Windows COM port
//!   refuses a second opener itself), and neither is one this user may not open. Each is tried
//!   again every few seconds, as is a device whose name another port's device already has.
//! - **Unplugged and plugged in again.** A port that leaves the list is let go, its link with
//!   it; the device's session ends and its resource is lost, not gone. Back, it is listened to
//!   again.
//! - **[`DevicePorts::release`]** lets a port go now and leaves it alone, for a program that
//!   needs it, such as a flasher; [`DevicePorts::listen_again`] takes it back.
//!
//! Opening a port raises DTR, as every terminal program does. A board wired to reset on DTR
//! alone resets then, once, when it is plugged in.
//!
//! What each port is doing is [`DevicePorts::ports`].

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod list;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

pub use list::{Candidate, UsbIds};
#[cfg(any(unix, windows))]
use orion_link_serial::{ByteStream, Open, Serial, SerialPort, StreamCarrier};
use orion_msg_session::{Hello, Roles};
use orion_server::{Comm, Principal, WeakComm};
use orion_types::DeviceName;
use orion_wire::{Decode, StreamDecoder, kind};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// Where the candidate ports come from.
#[derive(Clone)]
pub enum PortSource {
    /// The USB serial ports of the CDC-ACM class ([`list::usb_ports`]).
    Usb,
    /// The ports this says, asked each time the list is read: ports of another class, or
    /// ports a program chose.
    Listed(Arc<dyn Fn() -> Vec<Candidate> + Send + Sync>),
}

impl fmt::Debug for PortSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usb => f.write_str("Usb"),
            Self::Listed(_) => f.write_str("Listed"),
        }
    }
}

/// How ports are found and listened to.
#[derive(Clone, Debug)]
pub struct PortsConfig {
    /// Which ports.
    pub source: PortSource,
    /// The speed a port is opened at. A USB port of the CDC-ACM class ignores it.
    pub baud: u32,
    /// How long a port may say nothing of the wire before it is left alone. Each whole frame
    /// starts it again: a device still in a session with a host that is gone says pings until
    /// it gives that host up, then hello.
    pub listen_for: Duration,
    /// How often the list of ports is read.
    pub scan_every: Duration,
    /// How often a port that could not be listened to is tried again.
    pub retry_every: Duration,
}

impl Default for PortsConfig {
    fn default() -> Self {
        Self {
            source: PortSource::Usb,
            baud: 115_200,
            listen_for: Duration::from_secs(3),
            scan_every: Duration::from_secs(1),
            retry_every: Duration::from_secs(5),
        }
    }
}

/// What a port is doing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PortState {
    /// Open, and listened to for a hello.
    Listening,
    /// A device is on it, served as the link named `device`.
    Serving {
        /// The device's name, from its hello: its link's, and its resource's.
        device: String,
    },
    /// Not a device's: closed, and left alone until it is plugged in again.
    LeftAlone {
        /// Why.
        why: String,
    },
    /// Not listened to now; tried again every [`PortsConfig::retry_every`].
    Waiting {
        /// Why.
        why: String,
    },
    /// Let go by [`DevicePorts::release`], and left alone until it is plugged in again or
    /// taken back.
    Released,
}

/// One port, as [`DevicePorts::ports`] lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortStatus {
    /// The port.
    pub path: PathBuf,
    /// Its USB device, where known.
    pub usb: Option<UsbIds>,
    /// What it is doing.
    pub state: PortState,
}

struct Port {
    usb: Option<UsbIds>,
    state: PortState,
    /// The listening or serving task.
    task: Option<JoinHandle<()>>,
    /// When to try a waiting port again.
    retry_at: Option<Instant>,
}

impl Drop for Port {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[derive(Default)]
struct Table {
    ports: BTreeMap<PathBuf, Port>,
}

impl Table {
    fn set(&mut self, path: &Path, state: PortState) {
        if let Some(port) = self.ports.get_mut(path) {
            port.state = state;
        }
    }

    fn serving(&self, device: &str) -> Option<&Path> {
        self.ports.iter().find_map(|(path, port)| {
            matches!(&port.state, PortState::Serving { device: d } if d == device)
                .then_some(path.as_path())
        })
    }
}

/// The ports, found and served. Cheap to clone: clones share one table. The watching ends
/// when the last clone is dropped.
#[derive(Clone)]
pub struct DevicePorts {
    table: Rc<RefCell<Table>>,
    comm: WeakComm,
    _watch: Rc<Watcher>,
}

struct Watcher(JoinHandle<()>);

impl Drop for Watcher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl fmt::Debug for DevicePorts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.ports()).finish()
    }
}

impl DevicePorts {
    /// Finds and serves ports on `comm`, from the comm core's `LocalSet`.
    #[must_use]
    pub fn start(comm: &Comm, config: PortsConfig) -> Self {
        let table = Rc::new(RefCell::new(Table::default()));
        let watch = tokio::task::spawn_local(watch(comm.downgrade(), table.clone(), config));
        Self {
            table,
            comm: comm.downgrade(),
            _watch: Rc::new(Watcher(watch)),
        }
    }

    /// Every port, and what it is doing.
    #[must_use]
    pub fn ports(&self) -> Vec<PortStatus> {
        self.table
            .borrow()
            .ports
            .iter()
            .map(|(path, port)| PortStatus {
                path: path.clone(),
                usb: port.usb.clone(),
                state: port.state.clone(),
            })
            .collect()
    }

    /// Lets `path` go now, the session of a device on it with it, and leaves it alone until
    /// it is plugged in again or [`DevicePorts::listen_again`]. Returns whether it was known.
    pub fn release(&self, path: &Path) -> bool {
        let serving = {
            let mut table = self.table.borrow_mut();
            let Some(port) = table.ports.get_mut(path) else {
                return false;
            };
            if let Some(task) = port.task.take() {
                task.abort();
            }
            port.retry_at = None;
            match std::mem::replace(&mut port.state, PortState::Released) {
                PortState::Serving { device } => Some(device),
                _ => None,
            }
        };
        if let (Some(device), Some(comm)) = (serving, self.comm.upgrade()) {
            close_device(&comm, &device);
        }
        true
    }

    /// Listens to `path` again at the next reading of the list, whatever it was doing.
    /// Returns whether it was known.
    pub fn listen_again(&self, path: &Path) -> bool {
        let mut table = self.table.borrow_mut();
        let Some(port) = table.ports.get_mut(path) else {
            return false;
        };
        if matches!(port.state, PortState::Serving { .. } | PortState::Listening) {
            return true;
        }
        port.state = PortState::Waiting {
            why: "asked to listen again".to_owned(),
        };
        port.retry_at = Some(Instant::now());
        true
    }
}

/// Ends the session of the device named `device`, whose link was let go.
fn close_device(comm: &Comm, device: &str) {
    comm.with(|sessions, _| {
        let ids: Vec<_> = sessions
            .iter()
            .filter(|info| {
                matches!(&info.principal, Principal::Device(name) if name.as_str() == device)
            })
            .map(|info| info.id)
            .collect();
        for id in ids {
            sessions.close_because(id, "its port was let go");
        }
    });
}

async fn list(source: &PortSource) -> Vec<Candidate> {
    let source = source.clone();
    // Listing may take a system call per port: off the comm core's thread.
    tokio::task::spawn_blocking(move || match source {
        PortSource::Usb => list::usb_ports(),
        PortSource::Listed(list) => list(),
    })
    .await
    .unwrap_or_default()
}

async fn watch(comm: WeakComm, table: Rc<RefCell<Table>>, config: PortsConfig) {
    loop {
        let found = list(&config.source).await;
        let now = Instant::now();
        let mut due = Vec::new();
        {
            let mut table = table.borrow_mut();
            // Gone, or another device where it was: let go, and the session of a device that
            // was on it ended now rather than at its heartbeat.
            let mut ended = Vec::new();
            table.ports.retain(|path, port| {
                let here = found
                    .iter()
                    .any(|candidate| &candidate.path == path && candidate.usb == port.usb);
                if !here && let PortState::Serving { device } = &port.state {
                    ended.push(device.clone());
                }
                here
            });
            if let Some(comm) = comm.upgrade() {
                for device in ended {
                    close_device(&comm, &device);
                }
            }
            for candidate in &found {
                let port = table
                    .ports
                    .entry(candidate.path.clone())
                    .or_insert_with(|| Port {
                        usb: candidate.usb.clone(),
                        state: PortState::Waiting {
                            why: "new".to_owned(),
                        },
                        task: None,
                        retry_at: Some(now),
                    });
                if port.task.is_none()
                    && matches!(port.state, PortState::Waiting { .. })
                    && port.retry_at.is_some_and(|at| at <= now)
                {
                    due.push(candidate.path.clone());
                }
            }
        }
        if !due.is_empty() {
            let asked = due.clone();
            let busy = tokio::task::spawn_blocking(move || list::open_elsewhere(&asked))
                .await
                .unwrap_or_default();
            let Some(comm) = comm.upgrade() else { return };
            for path in due {
                let mut ports = table.borrow_mut();
                let Some(port) = ports.ports.get_mut(&path) else {
                    continue;
                };
                if busy.contains(&path) {
                    port.state = PortState::Waiting {
                        why: "another program has it open".to_owned(),
                    };
                    port.retry_at = Some(now + config.retry_every);
                    continue;
                }
                port.state = PortState::Listening;
                port.retry_at = None;
                port.task = Some(tokio::task::spawn_local(listen(
                    comm.clone(),
                    table.clone(),
                    path,
                    config.clone(),
                )));
            }
        }
        tokio::time::sleep(config.scan_every).await;
    }
}

/// Waits `retry_every`, then the port is due again.
fn wait(table: &RefCell<Table>, path: &Path, why: String, config: &PortsConfig) {
    let mut table = table.borrow_mut();
    if let Some(port) = table.ports.get_mut(path) {
        port.state = PortState::Waiting { why };
        port.retry_at = Some(Instant::now() + config.retry_every);
        port.task = None;
    }
}

fn leave(table: &RefCell<Table>, path: &Path, why: String) {
    let mut table = table.borrow_mut();
    if let Some(port) = table.ports.get_mut(path) {
        port.state = PortState::LeftAlone { why };
        port.task = None;
    }
}

/// What listening to a port heard.
enum Heard {
    /// A device's hello, with its name.
    Device(DeviceName),
    /// Not a device.
    Not(String),
}

#[cfg(any(unix, windows))]
async fn listen(comm: Comm, table: Rc<RefCell<Table>>, path: PathBuf, config: PortsConfig) {
    let serial = Serial {
        path: path.clone(),
        baud: config.baud,
    };
    let port = match SerialPort::open(&serial) {
        Ok(port) => port,
        Err(error) => {
            return wait(&table, &path, format!("can't be opened: {error}"), &config);
        }
    };
    let name = match hear(&port, config.listen_for).await {
        Heard::Device(name) => name,
        Heard::Not(why) => {
            tracing::debug!(port = %path.display(), %why, "a port left alone");
            return leave(&table, &path, why);
        }
    };
    let taken = table.borrow().serving(name.as_str()).map(Path::to_path_buf);
    if let Some(other) = taken {
        drop(port);
        let why = format!(
            "its device says it is {name}, which the device on {} is",
            other.display()
        );
        return wait(&table, &path, why, &config);
    }
    tracing::info!(port = %path.display(), device = %name, "a device on a USB serial port");
    table.borrow_mut().set(
        &path,
        PortState::Serving {
            device: name.as_str().to_owned(),
        },
    );
    let carrier = StreamCarrier::new(
        name,
        Claimed {
            first: Some(port),
            serial,
        },
    );
    comm.serve(carrier).await;
}

#[cfg(not(any(unix, windows)))]
async fn listen(_comm: Comm, table: Rc<RefCell<Table>>, path: PathBuf, _config: PortsConfig) {
    leave(&table, &path, "no serial ports on this system".to_owned());
}

/// Opens `path` and listens to it as [`DevicePorts`] does, writing nothing: the name of the
/// device on it, or why it is not one. For a person looking at a computer's ports.
///
/// # Errors
///
/// Why it is not a device's, or could not be listened to.
#[cfg(any(unix, windows))]
pub async fn ask(path: &Path, baud: u32, listen_for: Duration) -> Result<DeviceName, String> {
    let serial = Serial {
        path: path.to_owned(),
        baud,
    };
    let port = SerialPort::open(&serial).map_err(|error| format!("can't be opened: {error}"))?;
    match hear(&port, listen_for).await {
        Heard::Device(name) => Ok(name),
        Heard::Not(why) => Err(why),
    }
}

/// Listens to `port` until a hello, or `quiet` with no whole frame.
#[cfg(any(unix, windows))]
async fn hear(port: &SerialPort, quiet: Duration) -> Heard {
    let mut decoder = Box::new(StreamDecoder::<{ orion_link_serial::MAX_FRAME }>::new());
    let mut chunk = vec![0_u8; 1024];
    let mut until = Instant::now() + quiet;
    loop {
        let len = match tokio::time::timeout_at(until, port.read(&mut chunk)).await {
            Err(_) => return Heard::Not("said nothing of the wire".to_owned()),
            Ok(Ok(0)) => return Heard::Not("closed while listened to".to_owned()),
            Ok(Ok(len)) => len,
            Ok(Err(error)) => return Heard::Not(format!("failed while listened to: {error}")),
        };
        let mut bytes = &chunk[..len];
        while !bytes.is_empty() {
            let (used, pushed) = decoder.push_slice(bytes);
            bytes = bytes.get(used.max(1)..).unwrap_or_default();
            let Ok(Some(frame)) = pushed else { continue };
            until = Instant::now() + quiet;
            if frame.kind() != kind::HELLO {
                continue;
            }
            let Ok(hello) = Hello::decode(frame.payload()) else {
                return Heard::Not("a hello that does not decode".to_owned());
            };
            if !hello.roles.has(Roles::DEVICE) {
                return Heard::Not(format!("a hello from {:?}, not a device", hello.name));
            }
            return match hello.name.parse::<DeviceName>() {
                Ok(name) => Heard::Device(name),
                Err(error) => Heard::Not(format!("its hello names no device: {error}")),
            };
        }
    }
}

/// The port as it was found, handed over open; opened again by its path after that.
#[cfg(any(unix, windows))]
struct Claimed {
    first: Option<SerialPort>,
    serial: Serial,
}

#[cfg(any(unix, windows))]
impl Open for Claimed {
    type Stream = SerialPort;

    async fn open(&mut self) -> std::io::Result<SerialPort> {
        match self.first.take() {
            Some(port) => Ok(port),
            None => SerialPort::open(&self.serial),
        }
    }

    fn describe(&self) -> String {
        self.serial.path.display().to_string()
    }
}
