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
//!
//! **Why a device's session ended.** What a served port carries that is not a frame, since its
//! last whole frame, is kept: the newest [`UNFRAMED`] bytes. When the session ends they are the
//! port's [`PortStatus::last_fault`], as text: what a firmware prints as it panics, or its
//! boot loader as it starts again, lands there rather than nowhere. The port is listened to
//! again at once, so a board that restarts comes back with no unplugging. The fault stays,
//! across the next session and an unplugging of a port that says its USB serial number, until
//! another session ends with one.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod list;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

pub use list::{Candidate, UsbIds};
#[cfg(any(unix, windows))]
use orion_link_serial::{ByteStream, LinkEvent, Open, Serial, SerialPort, StreamCarrier};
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
    /// The speed a port is opened at first. A USB port of the CDC-ACM class ignores it.
    pub baud: u32,
    /// Other speeds tried in turn when the port says nothing of the wire at [`Self::baud`]
    /// (or when the system refuses a speed), for USB-to-UART bridges running at another rate.
    /// Total silent listening time stays bounded by [`Self::listen_for`].
    pub fallback_bauds: Vec<u32>,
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
            baud: 921_600,
            fallback_bauds: vec![460_800, 115_200],
            listen_for: Duration::from_secs(3),
            scan_every: Duration::from_secs(1),
            retry_every: Duration::from_secs(5),
        }
    }
}

/// How many bytes that are not frames a served port keeps, the newest, and how long a
/// [`Fault`]'s text is at most.
pub const UNFRAMED: usize = 4096;

/// What a device's port said that was not a frame, from its last whole frame to the end of its
/// session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault {
    /// The bytes as text: lossy UTF-8, no control characters but line breaks and tabs, at most
    /// [`UNFRAMED`] bytes, the newest. Whatever the device sent: not to be trusted.
    pub text: String,
    /// When the session ended.
    pub at: SystemTime,
}

/// What a port is doing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PortState {
    /// Open, and listened to for a hello: a new port, or a device's whose session ended.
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
    /// Why the last session of a device on it ended, where it said something that was not a
    /// frame.
    pub last_fault: Option<Fault>,
}

/// Who a port is across unplugging: its USB device where that says its serial number, else
/// its path.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PortKey {
    Usb { vid: u16, pid: u16, serial: String },
    Path(PathBuf),
}

impl PortKey {
    fn of(path: &Path, usb: Option<&UsbIds>) -> Self {
        match usb {
            Some(UsbIds {
                vid,
                pid,
                serial: Some(serial),
                ..
            }) => Self::Usb {
                vid: *vid,
                pid: *pid,
                serial: serial.clone(),
            },
            _ => Self::Path(path.to_owned()),
        }
    }
}

/// What a port's link said of its sessions. Apart from the table: a session ends when the comm
/// core drops it, which may be while the table is borrowed.
#[derive(Default)]
struct Seen {
    in_session: bool,
    last_fault: Option<Fault>,
}

type Sessions = Rc<RefCell<BTreeMap<PortKey, Seen>>>;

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
    seen: Sessions,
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
        let seen = Sessions::default();
        let watch =
            tokio::task::spawn_local(watch(comm.downgrade(), table.clone(), seen.clone(), config));
        Self {
            table,
            seen,
            comm: comm.downgrade(),
            _watch: Rc::new(Watcher(watch)),
        }
    }

    /// Every port, and what it is doing.
    #[must_use]
    pub fn ports(&self) -> Vec<PortStatus> {
        let seen = self.seen.borrow();
        self.table
            .borrow()
            .ports
            .iter()
            .map(|(path, port)| {
                let seen = seen.get(&PortKey::of(path, port.usb.as_ref()));
                let state = match &port.state {
                    // The link holds the port and waits for the device's next hello.
                    PortState::Serving { .. } if !seen.is_some_and(|seen| seen.in_session) => {
                        PortState::Listening
                    }
                    state => state.clone(),
                };
                PortStatus {
                    path: path.clone(),
                    usb: port.usb.clone(),
                    state,
                    last_fault: seen.and_then(|seen| seen.last_fault.clone()),
                }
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

async fn watch(comm: WeakComm, table: Rc<RefCell<Table>>, seen: Sessions, config: PortsConfig) {
    loop {
        let found = list(&config.source).await;
        let now = Instant::now();
        let mut due = Vec::new();
        {
            let mut table = table.borrow_mut();
            // Gone, or another device where it was: let go, and the session of a device that
            // was on it ended now rather than at its heartbeat.
            let mut ended = Vec::new();
            let mut forgotten = Vec::new();
            table.ports.retain(|path, port| {
                let here = found
                    .iter()
                    .any(|candidate| &candidate.path == path && candidate.usb == port.usb);
                if !here {
                    if let PortState::Serving { device } = &port.state {
                        ended.push(device.clone());
                    }
                    forgotten.push(PortKey::of(path, port.usb.as_ref()));
                }
                here
            });
            // What is kept of a port gone is its fault, for when it is back.
            seen.borrow_mut().retain(|key, seen| {
                !forgotten.contains(key) || seen.in_session || seen.last_fault.is_some()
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
                let key = PortKey::of(&path, port.usb.as_ref());
                port.task = Some(tokio::task::spawn_local(listen(
                    comm.clone(),
                    table.clone(),
                    path,
                    (key, seen.clone()),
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
    /// Timed out without a whole wire frame (the port may be silent or at another baud rate).
    Quiet,
    /// Not a device.
    Not(String),
}

#[cfg(any(unix, windows))]
/// Notes a link's sessions as they begin and end, and a fault when one ends with something
/// said that was not a frame.
fn note(seen: &Sessions, key: &PortKey, event: &LinkEvent<'_>) {
    let mut seen = seen.borrow_mut();
    match event {
        LinkEvent::Began => seen.entry(key.clone()).or_default().in_session = true,
        LinkEvent::Ended { unframed } => {
            let text = orion_link_serial::readable(unframed, UNFRAMED);
            let fault = (!text.trim().is_empty()).then(|| Fault {
                text,
                at: SystemTime::now(),
            });
            if fault.is_none() && !seen.contains_key(key) {
                return;
            }
            let seen = seen.entry(key.clone()).or_default();
            seen.in_session = false;
            if let Some(fault) = fault {
                tracing::info!(?key, fault = %fault.text, "a device's session ended with words that were not frames");
                seen.last_fault = Some(fault);
            }
        }
    }
}

#[cfg(any(unix, windows))]
async fn listen(
    comm: Comm,
    table: Rc<RefCell<Table>>,
    path: PathBuf,
    (key, seen): (PortKey, Sessions),
    config: PortsConfig,
) {
    let mut bauds = Vec::with_capacity(1 + config.fallback_bauds.len());
    bauds.push(config.baud);
    for &baud in &config.fallback_bauds {
        if !bauds.contains(&baud) {
            bauds.push(baud);
        }
    }
    let total_deadline = Instant::now() + config.listen_for;
    let mut opened_any = false;
    let mut last_open_error = None;
    let mut last_not = None;
    let mut found = None;
    for (idx, &baud) in bauds.iter().enumerate() {
        let serial = Serial {
            path: path.clone(),
            baud,
        };
        let port = match SerialPort::open(&serial) {
            Ok(port) => {
                opened_any = true;
                port
            }
            Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => {
                last_open_error = Some(error);
                continue;
            }
            Err(error) => {
                return wait(&table, &path, format!("can't be opened: {error}"), &config);
            }
        };
        let left_count = (bauds.len() - idx) as u32;
        let left_time = total_deadline.saturating_duration_since(Instant::now());
        let first_wait = if left_count <= 1 {
            left_time
        } else {
            left_time / left_count
        };
        match hear(&port, first_wait, config.listen_for).await {
            Heard::Device(name) => {
                found = Some((name, port, serial));
                break;
            }
            Heard::Quiet => {
                last_not = Some("said nothing of the wire".to_owned());
            }
            Heard::Not(why) => {
                last_not = Some(why);
                break;
            }
        }
    }
    let Some((name, port, serial)) = found else {
        if !opened_any {
            let error = last_open_error
                .map(|error| error.to_string())
                .unwrap_or_else(|| "no baud rate accepted".to_owned());
            return wait(&table, &path, format!("can't be opened: {error}"), &config);
        }
        let why = last_not.unwrap_or_else(|| "said nothing of the wire".to_owned());
        tracing::debug!(port = %path.display(), %why, "a port left alone");
        return leave(&table, &path, why);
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
    tracing::info!(
        port = %path.display(),
        baud = serial.baud,
        device = %name,
        "a device on a USB serial port"
    );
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
    )
    .watching(UNFRAMED, move |event| note(&seen, &key, &event));
    comm.serve(carrier).await;
}

#[cfg(not(any(unix, windows)))]
async fn listen(
    _comm: Comm,
    table: Rc<RefCell<Table>>,
    path: PathBuf,
    _seen: (PortKey, Sessions),
    _config: PortsConfig,
) {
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
    match hear(&port, listen_for, listen_for).await {
        Heard::Device(name) => Ok(name),
        Heard::Quiet => Err("said nothing of the wire".to_owned()),
        Heard::Not(why) => Err(why),
    }
}

/// Listens to `port` until a hello, waiting `first_wait` before the first whole wire frame and
/// `after_frame` once a whole frame confirms the port's speed.
#[cfg(any(unix, windows))]
async fn hear(port: &SerialPort, first_wait: Duration, after_frame: Duration) -> Heard {
    let mut decoder = Box::new(StreamDecoder::<{ orion_link_serial::MAX_FRAME }>::new());
    let mut chunk = vec![0_u8; 1024];
    let mut until = Instant::now() + first_wait;
    loop {
        let len = match tokio::time::timeout_at(until, port.read(&mut chunk)).await {
            Err(_) => return Heard::Quiet,
            Ok(Ok(0)) => return Heard::Not("closed while listened to".to_owned()),
            Ok(Ok(len)) => len,
            Ok(Err(error)) => return Heard::Not(format!("failed while listened to: {error}")),
        };
        let mut bytes = &chunk[..len];
        while !bytes.is_empty() {
            let (used, pushed) = decoder.push_slice(bytes);
            bytes = bytes.get(used.max(1)..).unwrap_or_default();
            let Ok(Some(frame)) = pushed else { continue };
            until = Instant::now() + after_frame;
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
