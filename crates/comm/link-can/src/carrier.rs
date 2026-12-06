//! The carrier over a CAN bus: one socket, many devices, a session each.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::io;
use std::os::fd::OwnedFd;
use std::rc::Rc;
use std::time::Duration;

use orion_server::{Carrier, Connection, FdSet, FrameRead, FrameWrite, Principal, Roles};
use orion_supervise::{Decision, Path, Report, Status, Supervisor};
use orion_types::DeviceName;
use orion_wire::{CanLinkIds, Reassembler, SegmentMtu, Segmenter, frame, kind};
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::{info, warn};

/// The largest frame of the wire a CAN link carries.
pub const MAX_FRAME: usize = 4096;
/// How many bytes of whole frames wait for a device's session to read them. More are dropped:
/// the wire's own retries cover a loss, and one slow session must not hold the bus.
const QUEUE: usize = 4 * MAX_FRAME;

/// One CAN or CAN FD data frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CanFrame {
    /// The identifier, without flags.
    pub id: u32,
    /// Whether it is a 29-bit identifier.
    pub extended: bool,
    /// How many bytes of `data` are the frame's.
    pub len: u8,
    /// The data.
    pub data: [u8; 64],
}

impl CanFrame {
    /// The frame's data.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.data[..usize::from(self.len).min(64)]
    }
}

/// A CAN socket.
pub trait CanIo {
    /// The next data frame on the bus. Remote and error frames are not returned. Dropping the
    /// future must lose no frame.
    fn recv(&self) -> impl Future<Output = io::Result<CanFrame>>;
    /// Sends `frame`, waiting while the transmit queue is full.
    fn send(&self, frame: &CanFrame) -> impl Future<Output = io::Result<()>>;
}

/// Something that can open a CAN bus, again and again.
pub trait OpenCan {
    /// What it opens.
    type Io: CanIo + 'static;
    /// Opens the bus, to receive the identifiers in `ids`.
    fn open(&mut self, ids: &[CanLinkIds]) -> impl Future<Output = io::Result<Self::Io>>;
    /// What is being opened, for the log.
    fn describe(&self) -> String;
}

/// A bus and who is on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanBus {
    /// The bus's name. A device on it is `<name>.<address>`.
    pub name: String,
    /// The interface it is on, for example `can0`.
    pub interface: String,
    /// The identifiers of address 0. A device's are these plus its address.
    pub base: CanLinkIds,
    /// The addresses that may be on this bus.
    pub addresses: Vec<u32>,
    /// CAN FD frames, up to 64 bytes, instead of classic CAN's 8.
    pub fd: bool,
}

fn number(text: &str) -> Result<u32, String> {
    let parsed = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        Some(hex) => u32::from_str_radix(hex, 16),
        None => text.parse(),
    };
    parsed.map_err(|_| format!("{text:?} is not a number"))
}

/// A bus as it is written in the settings:
/// `name=interface:device-to-host:host-to-device:addresses[:fd][:extended]`, for example
/// `can0=can0:0x100:0x180:1-8:fd`. Addresses are numbers and ranges joined by `+`: `1-4+9`.
impl std::str::FromStr for CanBus {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        const FORM: &str =
            "expected name=interface:device-to-host:host-to-device:addresses[:fd][:extended]";
        let (name, rest) = text.split_once('=').ok_or(FORM)?;
        let mut parts = rest.split(':').map(str::trim);
        let interface = parts
            .next()
            .filter(|interface| !interface.is_empty())
            .ok_or(FORM)?;
        let device_to_host = number(parts.next().ok_or(FORM)?)?;
        let host_to_device = number(parts.next().ok_or(FORM)?)?;
        let mut addresses = Vec::new();
        for range in parts.next().ok_or(FORM)?.split('+') {
            let (first, last) = match range.split_once('-') {
                Some((first, last)) => (number(first.trim())?, number(last.trim())?),
                None => (number(range.trim())?, number(range.trim())?),
            };
            if last < first || last - first > 1024 {
                return Err(format!("{range:?} is not a range of addresses"));
            }
            addresses.extend(first..=last);
        }
        let (mut fd, mut extended) = (false, false);
        for flag in parts {
            match flag {
                "fd" => fd = true,
                "extended" => extended = true,
                other => return Err(format!("{other:?} is neither `fd` nor `extended`")),
            }
        }
        let name = name.trim();
        if name.is_empty() {
            return Err(FORM.into());
        }
        Ok(Self {
            name: name.to_owned(),
            interface: interface.to_owned(),
            base: CanLinkIds::new(device_to_host, host_to_device, extended),
            addresses,
            fd,
        })
    }
}

/// What a bus has seen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BusStats {
    /// Times the bus was opened.
    pub opens: u64,
    /// CAN frames received for one of the bus's devices.
    pub segments_rx: u64,
    /// CAN frames sent.
    pub segments_tx: u64,
    /// Whole valid frames of the wire received.
    pub frames_rx: u64,
    /// Messages dropped in reassembly: a lost or repeated segment, a bad checksum, too long.
    pub broken: u64,
    /// Whole frames dropped because the device's session was not reading.
    pub overrun: u64,
    /// CAN frames with an identifier that is nobody's on this bus.
    pub foreign: u64,
    /// Connections handed to the server.
    pub connections: u64,
}

/// One device on the bus.
struct Slot {
    name: DeviceName,
    ids: CanLinkIds,
    reassembler: Box<Reassembler<MAX_FRAME>>,
    /// Whether a session has this device.
    connected: bool,
    /// Session generation for this device; bumped on bus loss or device restart (`HELLO`) so a
    /// stale reader/writer ends cleanly without interfering with the next session.
    generation: u64,
    /// Whole frames waiting to be read, each as a length and its bytes.
    queue: VecDeque<u8>,
    arrived: Rc<Notify>,
}

struct Shared<I> {
    io: RefCell<Option<Rc<I>>>,
    slots: RefCell<Vec<Slot>>,
    /// The socket failed and must be opened again.
    failed: Cell<bool>,
    /// Wakes the carrier when a writer finds the socket failed.
    broke: Notify,
    stats: Cell<BusStats>,
    mtu: SegmentMtu,
}

impl<I> Shared<I> {
    fn count(&self, change: impl FnOnce(&mut BusStats)) {
        let mut stats = self.stats.get();
        change(&mut stats);
        self.stats.set(stats);
    }
}

/// A CAN bus as a carrier of the one wire.
pub struct CanCarrier<O: OpenCan> {
    open: O,
    name: String,
    ids: Vec<CanLinkIds>,
    shared: Rc<Shared<O::Io>>,
    supervisor: Supervisor,
    started: Instant,
    report: Option<Box<dyn Report>>,
}

impl<O: OpenCan> std::fmt::Debug for CanCarrier<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CanCarrier({})", self.open.describe())
    }
}

impl<O: OpenCan> CanCarrier<O> {
    /// The bus `bus`, over what `open` opens.
    ///
    /// # Errors
    ///
    /// If an address gives identifiers outside the range or two that collide, or a device name
    /// that is not one.
    pub fn new(bus: &CanBus, open: O) -> Result<Self, String> {
        let mut slots = Vec::with_capacity(bus.addresses.len());
        let mut taken: BTreeSet<u32> = BTreeSet::new();
        for &address in &bus.addresses {
            let ids = CanLinkIds::for_address(bus.base, address).ok_or_else(|| {
                format!("address {address} has no valid identifiers on {}", bus.name)
            })?;
            if taken.contains(&ids.device_to_host) || taken.contains(&ids.host_to_device) {
                return Err(format!(
                    "address {address} shares an identifier with another on {}",
                    bus.name
                ));
            }
            taken.insert(ids.device_to_host);
            taken.insert(ids.host_to_device);
            slots.push(Slot {
                name: format!("{}.{address}", bus.name)
                    .parse()
                    .map_err(|error| format!("{}.{address}: {error}", bus.name))?,
                ids,
                reassembler: Box::new(Reassembler::new()),
                connected: false,
                generation: 0,
                queue: VecDeque::with_capacity(QUEUE),
                arrived: Rc::new(Notify::new()),
            });
        }
        Ok(Self {
            open,
            name: bus.name.clone(),
            ids: slots.iter().map(|slot| slot.ids).collect(),
            shared: Rc::new(Shared {
                io: RefCell::new(None),
                slots: RefCell::new(slots),
                failed: Cell::new(false),
                broke: Notify::new(),
                stats: Cell::new(BusStats::default()),
                mtu: if bus.fd {
                    SegmentMtu::FD
                } else {
                    SegmentMtu::CLASSIC
                },
            }),
            supervisor: Supervisor::new(Path::Access),
            started: Instant::now(),
            report: None,
        })
    }

    /// Where the bus's state goes whenever it changes: running, or retrying and when.
    #[must_use]
    pub fn reporting(mut self, report: impl Report + 'static) -> Self {
        self.report = Some(Box::new(report));
        self
    }

    /// A way to read the bus's counters from elsewhere.
    pub fn stats(&self) -> impl Fn() -> BusStats + 'static {
        let shared = self.shared.clone();
        move || shared.stats.get()
    }

    fn tell(&mut self, status: Status) {
        if let Some(report) = &mut self.report {
            report.report(&status);
        }
    }

    /// The open bus, opening it as often as it takes.
    async fn io(&mut self) -> Rc<O::Io> {
        loop {
            if let Some(io) = self.shared.io.borrow().as_ref() {
                return io.clone();
            }
            match self.open.open(&self.ids).await {
                Ok(io) => {
                    info!(bus = %self.name, on = %self.open.describe(), "bus open");
                    self.shared.count(|stats| stats.opens += 1);
                    self.supervisor.on_success();
                    self.tell(self.supervisor.status());
                    *self.shared.io.borrow_mut() = Some(Rc::new(io));
                }
                Err(error) => self.failed("open", &error).await,
            }
        }
    }

    /// Notes a failure and sleeps until the next try is due.
    async fn failed(&mut self, what: &str, error: &io::Error) {
        let now_ms = self.started.elapsed().as_millis() as u64;
        if let Some(suppressed) = self.supervisor.log_failure(now_ms) {
            warn!(bus = %self.name, on = %self.open.describe(), %error, suppressed, "bus {what} failed");
        }
        let decision = self.supervisor.on_failure(now_ms);
        self.tell(self.supervisor.status());
        let wait_ms = match decision {
            Decision::RetryAt(at_ms) => at_ms.saturating_sub(now_ms),
            Decision::StayOff => u64::from(orion_supervise::ACCESS_RETRY_MS),
        };
        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
    }

    /// The bus is gone: every session on it ends, and it is opened again.
    async fn lost(&mut self, error: &io::Error) {
        *self.shared.io.borrow_mut() = None;
        for slot in self.shared.slots.borrow_mut().iter_mut() {
            slot.reassembler.reset();
            slot.queue.clear();
            if slot.connected {
                slot.connected = false;
                slot.generation = slot.generation.wrapping_add(1);
                slot.arrived.notify_waiters();
            }
        }
        self.failed("socket", error).await;
    }

    /// Takes one CAN frame. Returns the device whose first whole frame this completed, or whose
    /// device restarted mid-session with a fresh `Hello`.
    fn take(&mut self, received: &CanFrame) -> Option<(usize, u64)> {
        let mut slots = self.shared.slots.borrow_mut();
        let Some((index, slot)) = slots.iter_mut().enumerate().find(|(_, slot)| {
            slot.ids.device_to_host == received.id && slot.ids.extended == received.extended
        }) else {
            self.shared.count(|stats| stats.foreign += 1);
            return None;
        };
        self.shared.count(|stats| stats.segments_rx += 1);
        let raw = match slot.reassembler.push_raw(received.bytes()) {
            Ok(Some(raw)) => raw,
            Ok(None) => return None,
            Err(_) => {
                self.shared.count(|stats| stats.broken += 1);
                return None;
            }
        };
        let len = raw.len();
        self.shared.count(|stats| stats.frames_rx += 1);
        let starts_over = slot.connected && len >= frame::FRAME_OVERHEAD && raw[1] == kind::HELLO;
        if starts_over {
            // Device restarted mid-session: retire the old reader/writer immediately via a new
            // generation and hand the fresh Hello straight to a new session.
            slot.generation = slot.generation.wrapping_add(1);
            slot.queue.clear();
            slot.arrived.notify_waiters();
        }
        if slot.queue.len() + 2 + len > QUEUE {
            self.shared.count(|stats| stats.overrun += 1);
            return None;
        }
        slot.queue.extend((len as u16).to_le_bytes());
        slot.queue.extend(raw);
        if slot.connected && !starts_over {
            slot.arrived.notify_waiters();
            return None;
        }
        if !starts_over {
            slot.generation = slot.generation.wrapping_add(1);
            slot.connected = true;
        }
        Some((index, slot.generation))
    }
}

impl<O: OpenCan> Carrier for CanCarrier<O> {
    type Connection = CanConnection<O::Io>;

    async fn accept(&mut self) -> io::Result<Self::Connection> {
        loop {
            if self.shared.failed.replace(false) {
                self.lost(&io::Error::other("send failed")).await;
            }
            let io = self.io().await;
            let received = tokio::select! {
                received = io.recv() => received,
                () = self.shared.broke.notified() => continue,
            };
            match received {
                Ok(received) => {
                    if let Some((index, generation)) = self.take(&received) {
                        self.shared.count(|stats| stats.connections += 1);
                        let slots = self.shared.slots.borrow();
                        return Ok(CanConnection {
                            shared: self.shared.clone(),
                            io,
                            index,
                            generation,
                            name: slots[index].name.clone(),
                            ids: slots[index].ids,
                            arrived: slots[index].arrived.clone(),
                        });
                    }
                }
                Err(error) => self.lost(&error).await,
            }
        }
    }
}

/// One device's connection over the bus.
pub struct CanConnection<I: CanIo> {
    shared: Rc<Shared<I>>,
    io: Rc<I>,
    index: usize,
    generation: u64,
    name: DeviceName,
    ids: CanLinkIds,
    arrived: Rc<Notify>,
}

impl<I: CanIo> std::fmt::Debug for CanConnection<I> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CanConnection({})", self.name)
    }
}

impl<I: CanIo + 'static> Connection for CanConnection<I> {
    type Read = CanRead<I>;
    type Write = CanWrite<I>;

    fn principal(&self) -> Principal {
        Principal::Device(self.name.clone())
    }

    fn offers(&self) -> Roles {
        Roles::DEVICE
            .and(Roles::PROVIDER)
            .and(Roles::EXECUTOR)
            .and(Roles::CLIENT)
    }

    fn passes_descriptors(&self) -> bool {
        false
    }

    fn split(self) -> (Self::Read, Self::Write) {
        (
            CanRead {
                shared: self.shared.clone(),
                index: self.index,
                generation: self.generation,
                arrived: self.arrived,
            },
            CanWrite {
                shared: self.shared,
                io: self.io,
                index: self.index,
                generation: self.generation,
                ids: self.ids,
            },
        )
    }

    /// Not a program on this board: a peer that goes quiet may be gone.
    fn local(&self) -> bool {
        false
    }

    /// What a bus's reassembler takes. Whatever a device says it takes, a larger frame
    /// would not arrive.
    fn max_frame(&self) -> Option<u32> {
        Some(MAX_FRAME as u32)
    }
}

/// The reading half.
pub struct CanRead<I> {
    shared: Rc<Shared<I>>,
    index: usize,
    generation: u64,
    arrived: Rc<Notify>,
}

impl<I> std::fmt::Debug for CanRead<I> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CanRead")
    }
}

impl<I> FrameRead for CanRead<I> {
    fn validates_frames(&self) -> bool {
        true
    }

    async fn recv(&mut self, buf: &mut [u8], _fds: &mut FdSet) -> io::Result<Option<usize>> {
        loop {
            {
                let mut slots = self.shared.slots.borrow_mut();
                let slot = &mut slots[self.index];
                if slot.generation != self.generation {
                    return Ok(None);
                }
                if slot.queue.len() >= 2 {
                    let len = usize::from(u16::from_le_bytes([slot.queue[0], slot.queue[1]]));
                    slot.queue.drain(..2);
                    let Some(to) = buf.get_mut(..len) else {
                        slot.queue.drain(..len);
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "a frame longer than the buffer",
                        ));
                    };
                    let (front, back) = slot.queue.as_slices();
                    let first = front.len().min(len);
                    to[..first].copy_from_slice(&front[..first]);
                    let second = len - first;
                    if second > 0 {
                        to[first..len].copy_from_slice(&back[..second]);
                    }
                    slot.queue.drain(..len);
                    return Ok(Some(len));
                }
            }
            self.arrived.notified().await;
        }
    }
}

impl<I> Drop for CanRead<I> {
    fn drop(&mut self) {
        // Only reset the slot if no newer session has already taken it over.
        let mut slots = self.shared.slots.borrow_mut();
        let slot = &mut slots[self.index];
        if slot.generation == self.generation {
            slot.connected = false;
            slot.queue.clear();
            slot.reassembler.reset();
        }
    }
}

/// The writing half.
pub struct CanWrite<I> {
    shared: Rc<Shared<I>>,
    io: Rc<I>,
    index: usize,
    generation: u64,
    ids: CanLinkIds,
}

impl<I> std::fmt::Debug for CanWrite<I> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CanWrite")
    }
}

impl<I: CanIo> FrameWrite for CanWrite<I> {
    async fn send(&mut self, frame: &[u8], fds: &[OwnedFd]) -> io::Result<()> {
        if !fds.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a link carries no descriptors",
            ));
        }
        let mut segments = Segmenter::for_frame(frame, self.shared.mtu);
        let mut out = CanFrame {
            id: self.ids.host_to_device,
            extended: self.ids.extended,
            len: 0,
            data: [0; 64],
        };
        loop {
            if self.shared.slots.borrow()[self.index].generation != self.generation {
                // A newer session owns this device now: never interleave stale segments.
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            let len = match segments.next_into(&mut out.data) {
                Ok(Some(len)) => len,
                Ok(None) => return Ok(()),
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "a frame that cannot be cut",
                    ));
                }
            };
            out.len = len as u8;
            if let Err(error) = self.io.send(&out).await {
                if error.kind() != io::ErrorKind::InvalidInput
                    && self
                        .shared
                        .io
                        .borrow()
                        .as_ref()
                        .is_some_and(|cur| Rc::ptr_eq(cur, &self.io))
                {
                    self.shared.failed.set(true);
                    self.shared.broke.notify_one();
                }
                return Err(error);
            }
            self.shared.count(|stats| stats.segments_tx += 1);
        }
    }
}
