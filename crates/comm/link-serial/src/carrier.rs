//! The carrier over a byte stream: open, wait for a frame, hand over a connection, and open
//! again when it fails.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::time::{Duration, Instant};

use orion_keys::SharedKeys;
use orion_net_handshake::Seal;
use orion_server::{Carrier, Connection, FdSet, FrameRead, FrameWrite, OwnedFd, Principal, Roles};
use orion_supervise::{Decision, Path, Report, Status, Supervisor};
use orion_types::DeviceName;
use orion_wire::StreamDecoder;
use orion_wire::{frame, kind};
use tokio::sync::Notify;
use tracing::{info, warn};

use crate::signed::{self, Frames, Signed};
use crate::tx::{write_frame, write_frame_more};
use crate::unframed::{LinkEvent, Watch};

/// The largest frame a link carries.
pub const MAX_FRAME: usize = 8192;
/// How many bytes are read from the stream at a time.
const CHUNK: usize = 8192;
/// Room for one maximum-size COBS-encoded frame with leading and trailing delimiters plus one
/// optional trailing `0x00` short-packet pad when the encoded length lands on a 64-byte USB
/// packet boundary, so every valid frame flushes in a single `ByteStream::write` call.
const TX_BUF: usize = MAX_FRAME + MAX_FRAME.div_ceil(254) + 3;

/// Bytes in order, both ways. Hang-up is a read of 0.
pub trait ByteStream {
    /// Waits until bytes are there and reads some. `Ok(0)` means the other end is gone.
    fn read(&self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>>;
    /// Waits until the stream takes bytes and writes some of `bytes`.
    fn write(&self, bytes: &[u8]) -> impl Future<Output = io::Result<usize>>;
}

/// Something that can open a byte stream, again and again.
pub trait Open {
    /// What it opens.
    type Stream: ByteStream + 'static;
    /// Opens the stream.
    fn open(&mut self) -> impl Future<Output = io::Result<Self::Stream>>;
    /// What is being opened, for the log.
    fn describe(&self) -> String;
}

/// What a link has seen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LinkStats {
    /// Times the stream was opened.
    pub opens: u64,
    /// Times a read returned: bytes, hang-up or an error. A silent link does not move this.
    pub reads: u64,
    /// Bytes read.
    pub bytes_rx: u64,
    /// Bytes written.
    pub bytes_tx: u64,
    /// Whole valid frames received.
    pub frames_rx: u64,
    /// Packets dropped: a bad checksum, bad framing, or longer than [`MAX_FRAME`].
    pub dropped: u64,
    /// Connections handed to the server.
    pub connections: u64,
}

/// What reading needs, kept in one allocation that outlives every connection.
struct Reading {
    decoder: StreamDecoder<MAX_FRAME>,
    chunk: [u8; CHUNK],
    at: usize,
    len: usize,
    /// The frame that made the carrier hand over a connection.
    first: Vec<u8>,
    /// The length of a hello in `first` that ended the last connection and begins the next.
    pending: usize,
}

/// Whether `frame` begins a session: a hello, or one asking for a signed session. One that
/// comes inside an open session is the other end starting over on the same link (its program
/// was restarted, or its cable plugged in again while this side saw nothing go): that session
/// ends and the hello begins the next, rather than being taken as out of turn and lost, which
/// would leave the other end waiting for a welcome that never comes.
fn starts_over(frame: &[u8]) -> bool {
    // `frame` already passed CRC-32C validation inside `StreamDecoder`.
    (frame.len() >= frame::FRAME_OVERHEAD && frame[1] == kind::HELLO) || signed::asks(frame)
}

/// Keeps `frame`, which starts over, to begin the next connection.
fn keep_for_next(reading: &mut Reading, frame: &[u8]) -> bool {
    let Some(to) = reading.first.get_mut(..frame.len()) else {
        return false;
    };
    to.copy_from_slice(frame);
    reading.pending = frame.len();
    true
}

pub(crate) struct Shared<S> {
    pub(crate) stream: RefCell<Option<Rc<S>>>,
    /// Home of the reading state while no connection has it.
    reading: RefCell<Option<Box<Reading>>>,
    /// The reading state came home.
    home: Notify,
    /// The stream failed and must be opened again.
    pub(crate) failed: Cell<bool>,
    /// The number of the connection the link carries now. A connection writes only while it
    /// is the one: what an ended session still had to send never reaches the next.
    serving: Cell<u64>,
    stats: Cell<LinkStats>,
    watch: RefCell<Option<Watch>>,
}

impl<S> Shared<S> {
    /// The next connection's number, which makes it the one the link carries.
    fn next_connection(&self) -> u64 {
        let number = self.serving.get().wrapping_add(1);
        self.serving.set(number);
        number
    }
}

impl<S> Shared<S> {
    /// Does `what` to the link's watch, if it has one.
    fn watch(&self, what: impl FnOnce(&mut Watch)) {
        if let Some(watch) = self.watch.borrow_mut().as_mut() {
            what(watch);
        }
    }

    pub(crate) fn count(&self, change: impl FnOnce(&mut LinkStats)) {
        let mut stats = self.stats.get();
        change(&mut stats);
        self.stats.set(stats);
    }
}

/// Reads until one whole valid frame is in `out`, and returns its length. `None` on hang-up.
async fn next_frame<S: ByteStream>(
    shared: &Shared<S>,
    stream: &S,
    reading: &mut Reading,
    out: &mut [u8],
) -> io::Result<Option<usize>> {
    loop {
        if reading.at == reading.len {
            let read = stream.read(&mut reading.chunk).await;
            shared.count(|stats| stats.reads += 1);
            let len = read?;
            if len == 0 {
                return Ok(None);
            }
            shared.count(|stats| stats.bytes_rx += len as u64);
            (reading.at, reading.len) = (0, len);
        }
        let (used, pushed) = reading
            .decoder
            .push_slice_raw(&reading.chunk[reading.at..reading.len]);
        let framed = matches!(pushed, Ok(Some(_)));
        shared.watch(|watch| watch.took(&reading.chunk[reading.at..reading.at + used], framed));
        reading.at += used;
        match pushed {
            Ok(Some(raw)) => {
                shared.count(|stats| stats.frames_rx += 1);
                let Some(to) = out.get_mut(..raw.len()) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "a frame longer than the buffer",
                    ));
                };
                to.copy_from_slice(raw);
                return Ok(Some(raw.len()));
            }
            Ok(None) => {}
            // Noise, a damaged frame, one too long: dropped, and the stream goes on at the
            // next delimiter.
            Err(_) => shared.count(|stats| stats.dropped += 1),
        }
    }
}

/// The handshake's frames, on the stream itself, before any connection has it.
struct Handshake<'a, S> {
    shared: &'a Shared<S>,
    stream: &'a Rc<S>,
    reading: &'a mut Reading,
    frame: Vec<u8>,
    out: Box<[u8]>,
}

impl<S: ByteStream> Frames for Handshake<'_, S> {
    async fn send(&mut self, frame: &[u8]) -> io::Result<()> {
        write_frame(self.shared, self.stream, &mut self.out, frame).await
    }

    async fn next(&mut self) -> io::Result<Option<&[u8]>> {
        match next_frame(self.shared, self.stream, self.reading, &mut self.frame).await {
            Ok(Some(len)) => Ok(Some(&self.frame[..len])),
            Ok(None) => {
                self.shared.failed.set(true);
                Ok(None)
            }
            Err(error) => {
                self.shared.failed.set(true);
                Err(error)
            }
        }
    }
}

/// A link over a byte stream, as a carrier of the one wire.
pub struct StreamCarrier<O: Open> {
    open: O,
    name: DeviceName,
    shared: Rc<Shared<O::Stream>>,
    supervisor: Supervisor,
    started: Instant,
    report: Option<Box<dyn Report>>,
    keys: Option<SharedKeys>,
}

impl<O: Open> std::fmt::Debug for StreamCarrier<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StreamCarrier({})", self.open.describe())
    }
}

impl<O: Open> StreamCarrier<O> {
    /// A link called `name`, which is who the device on it is taken to be, over what `open`
    /// opens.
    pub fn new(name: DeviceName, open: O) -> Self {
        Self {
            open,
            name,
            shared: Rc::new(Shared {
                stream: RefCell::new(None),
                reading: RefCell::new(Some(Box::new(Reading {
                    decoder: StreamDecoder::new(),
                    chunk: [0; CHUNK],
                    at: 0,
                    len: 0,
                    first: vec![0; MAX_FRAME],
                    pending: 0,
                }))),
                home: Notify::new(),
                failed: Cell::new(false),
                serving: Cell::new(0),
                stats: Cell::new(LinkStats::default()),
                watch: RefCell::new(None),
            }),
            supervisor: Supervisor::new(Path::Access),
            started: Instant::now(),
            report: None,
            keys: None,
        }
    }

    /// Takes signed sessions too: a tool that proves a key with the board's `keys` is that key's
    /// operator (or pinned peer) on this link, not its device, and its frames are sealed. Without
    /// this a tool that asks is told the link takes no signed sessions.
    #[must_use]
    pub fn signed(mut self, keys: SharedKeys) -> Self {
        self.keys = Some(keys);
        self
    }

    /// Where the link's state goes whenever it changes: running, or retrying and when.
    #[must_use]
    pub fn reporting(mut self, report: impl Report + 'static) -> Self {
        self.report = Some(Box::new(report));
        self
    }

    /// Tells `tell` as each session on the link begins and ends, and keeps for it the newest
    /// `capacity` bytes since the last whole frame that were not a frame. A link nobody watches
    /// keeps none.
    #[must_use]
    pub fn watching(self, capacity: usize, tell: impl FnMut(LinkEvent<'_>) + 'static) -> Self {
        *self.shared.watch.borrow_mut() = Some(Watch::new(capacity, tell));
        self
    }

    /// A way to read the link's counters from elsewhere.
    pub fn stats(&self) -> impl Fn() -> LinkStats + 'static {
        let shared = self.shared.clone();
        move || shared.stats.get()
    }

    fn tell(&mut self, status: Status) {
        if let Some(report) = &mut self.report {
            report.report(&status);
        }
    }

    /// The open stream, opening it as often as it takes.
    async fn stream(&mut self) -> Rc<O::Stream> {
        loop {
            if let Some(stream) = self.shared.stream.borrow().as_ref() {
                return stream.clone();
            }
            match self.open.open().await {
                Ok(stream) => {
                    info!(link = %self.name, port = %self.open.describe(), "link open");
                    self.shared.count(|stats| stats.opens += 1);
                    self.supervisor.on_success();
                    self.tell(self.supervisor.status());
                    *self.shared.stream.borrow_mut() = Some(Rc::new(stream));
                }
                Err(error) => self.failed("open", &error).await,
            }
        }
    }

    /// Notes a failure and sleeps until the next try is due.
    async fn failed(&mut self, what: &str, error: &io::Error) {
        let now_ms = self.started.elapsed().as_millis() as u64;
        if let Some(suppressed) = self.supervisor.log_failure(now_ms) {
            warn!(link = %self.name, port = %self.open.describe(), %error, suppressed, "link {what} failed");
        }
        let decision = self.supervisor.on_failure(now_ms);
        self.tell(self.supervisor.status());
        let wait_ms = match decision {
            Decision::RetryAt(at_ms) => at_ms.saturating_sub(now_ms),
            // A way in is never switched off; were it ever, look again at the usual pace.
            Decision::StayOff => u64::from(orion_supervise::ACCESS_RETRY_MS),
        };
        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
    }
}

impl<O: Open> Carrier for StreamCarrier<O> {
    type Connection = StreamConnection<O::Stream>;

    async fn accept(&mut self) -> io::Result<Self::Connection> {
        loop {
            // One device, one connection: wait for the last one to end.
            let mut reading = loop {
                let home = self.shared.reading.borrow_mut().take();
                match home {
                    Some(reading) => break reading,
                    None => self.shared.home.notified().await,
                }
            };
            if self.shared.failed.replace(false) {
                *self.shared.stream.borrow_mut() = None;
                (reading.at, reading.len, reading.pending) = (0, 0, 0);
                reading.decoder.reset();
                self.failed("stream", &io::Error::other("lost")).await;
            }
            let stream = self.stream().await;
            // Nothing is handed to the server until the other end has said something whole: a
            // hello that ended the last connection, or the next frame on the link.
            let found = match std::mem::take(&mut reading.pending) {
                0 => {
                    let mut first = std::mem::take(&mut reading.first);
                    let found = next_frame(&self.shared, &stream, &mut reading, &mut first).await;
                    reading.first = first;
                    found
                }
                len => Ok(Some(len)),
            };
            match found {
                Ok(Some(len)) if signed::asks(&reading.first[..len]) => {
                    let asked = reading.first[..len].to_vec();
                    let mut handshake = Handshake {
                        shared: &self.shared,
                        stream: &stream,
                        reading: &mut reading,
                        frame: vec![0; MAX_FRAME],
                        out: vec![0; TX_BUF].into_boxed_slice(),
                    };
                    let welcomed = tokio::time::timeout(
                        signed::HANDSHAKE,
                        signed::welcome(&mut handshake, &asked, self.keys.as_ref()),
                    )
                    .await;
                    match welcomed {
                        Ok(Ok(signed)) => {
                            info!(link = %self.name, principal = ?signed.principal, "a signed session on the link");
                            self.shared.count(|stats| stats.connections += 1);
                            self.shared.watch(Watch::began);
                            return Ok(StreamConnection {
                                name: self.name.clone(),
                                number: self.shared.next_connection(),
                                shared: self.shared.clone(),
                                stream,
                                reading: Some(reading),
                                first: 0,
                                signed: Some(signed),
                            });
                        }
                        Ok(Err(error)) => {
                            info!(link = %self.name, %error, "a signed session was not let in");
                        }
                        Err(_) => info!(link = %self.name, "a signed session took too long"),
                    }
                }
                Ok(Some(len)) => {
                    self.shared.count(|stats| stats.connections += 1);
                    self.shared.watch(Watch::began);
                    return Ok(StreamConnection {
                        name: self.name.clone(),
                        number: self.shared.next_connection(),
                        shared: self.shared.clone(),
                        stream,
                        reading: Some(reading),
                        first: len,
                        signed: None,
                    });
                }
                Ok(None) => self.shared.failed.set(true),
                Err(error) => {
                    warn!(link = %self.name, %error, "link read failed");
                    self.shared.failed.set(true);
                }
            }
            *self.shared.reading.borrow_mut() = Some(reading);
        }
    }
}

/// One device's connection over the link.
pub struct StreamConnection<S: ByteStream> {
    name: DeviceName,
    /// Which of the link's connections this is.
    number: u64,
    shared: Rc<Shared<S>>,
    stream: Rc<S>,
    reading: Option<Box<Reading>>,
    first: usize,
    /// The key the session proved, and its seals; `None` for a device.
    signed: Option<Signed>,
}

impl<S: ByteStream> Drop for StreamConnection<S> {
    fn drop(&mut self) {
        if let Some(reading) = self.reading.take() {
            self.shared.watch(Watch::ended);
            *self.shared.reading.borrow_mut() = Some(reading);
            self.shared.home.notify_one();
        }
    }
}

impl<S: ByteStream> std::fmt::Debug for StreamConnection<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StreamConnection({})", self.name)
    }
}

impl<S: ByteStream + 'static> Connection for StreamConnection<S> {
    type Read = StreamRead<S>;
    type Write = StreamWrite<S>;

    fn principal(&self) -> Principal {
        match &self.signed {
            Some(signed) => signed.principal.clone(),
            None => Principal::Device(self.name.clone()),
        }
    }

    fn offers(&self) -> Roles {
        match &self.signed {
            // What the network offers a key: a tool, or another node.
            Some(_) => Roles::CLIENT.and(Roles::PEER),
            None => Roles::DEVICE
                .and(Roles::PROVIDER)
                .and(Roles::EXECUTOR)
                .and(Roles::CLIENT),
        }
    }

    fn passes_descriptors(&self) -> bool {
        false
    }

    fn split(mut self) -> (Self::Read, Self::Write) {
        let (reading, writing) = match self.signed.take() {
            Some(signed) => (Some(signed.reading), Some(signed.writing)),
            None => (None, None),
        };
        // Room for one sealed frame each way, only on a signed session.
        let room = |seal: &Option<Seal>| {
            if seal.is_some() {
                vec![0; MAX_FRAME]
            } else {
                Vec::new()
            }
        };
        (
            StreamRead {
                shared: self.shared.clone(),
                stream: self.stream.clone(),
                reading: self.reading.take(),
                first: self.first,
                sealed: room(&reading),
                seal: reading,
            },
            StreamWrite {
                number: self.number,
                shared: self.shared.clone(),
                stream: self.stream.clone(),
                out: vec![0; TX_BUF].into_boxed_slice(),
                pending: 0,
                sealed: room(&writing),
                seal: writing,
            },
        )
    }

    /// Not a program on this board: a peer that goes quiet may be gone.
    fn local(&self) -> bool {
        false
    }

    /// What the far end's decoder takes, less what sealing adds on a signed session. Whatever
    /// the far end says it takes, a larger frame would not arrive.
    fn max_frame(&self) -> Option<u32> {
        let room = match self.signed {
            Some(_) => MAX_FRAME - orion_msg_session::LINK_SEALED_OVERHEAD,
            None => MAX_FRAME,
        };
        Some(room as u32)
    }
}

/// The reading half.
pub struct StreamRead<S: ByteStream> {
    shared: Rc<Shared<S>>,
    stream: Rc<S>,
    reading: Option<Box<Reading>>,
    first: usize,
    seal: Option<Seal>,
    sealed: Vec<u8>,
}

impl<S: ByteStream> std::fmt::Debug for StreamRead<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StreamRead")
    }
}

impl<S: ByteStream> FrameRead for StreamRead<S> {
    fn validates_frames(&self) -> bool {
        // Unsigned link frames are already CRC-32C validated by `StreamDecoder`.
        self.seal.is_none()
    }

    async fn recv(&mut self, buf: &mut [u8], _fds: &mut FdSet) -> io::Result<Option<usize>> {
        let Some(reading) = self.reading.as_mut() else {
            return Ok(None);
        };
        if self.first > 0 {
            let len = std::mem::take(&mut self.first);
            let Some(to) = buf.get_mut(..len) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a frame longer than the buffer",
                ));
            };
            to.copy_from_slice(&reading.first[..len]);
            return Ok(Some(len));
        }
        let Some(seal) = &mut self.seal else {
            let found = next_frame(&self.shared, &self.stream, reading, buf).await;
            match found {
                Ok(Some(len))
                    if starts_over(&buf[..len]) && keep_for_next(reading, &buf[..len]) =>
                {
                    self.shared.watch(Watch::keep);
                    // Advance serving immediately so the old session's writer stops draining
                    // pre-reboot frames onto the freshly restarted device.
                    self.shared.next_connection();
                    return Ok(None);
                }
                Ok(Some(_)) => {}
                _ => self.shared.failed.set(true),
            }
            return found;
        };
        match next_frame(&self.shared, &self.stream, reading, &mut self.sealed).await {
            Ok(Some(len))
                if starts_over(&self.sealed[..len])
                    && keep_for_next(reading, &self.sealed[..len]) =>
            {
                self.shared.watch(Watch::keep);
                self.shared.next_connection();
                Ok(None)
            }
            // A frame that fails its check ends the session, not the link: the next frame on
            // the link starts over.
            Ok(Some(len)) => signed::open(seal, &self.sealed[..len], buf).map(Some),
            other => {
                self.shared.failed.set(true);
                other
            }
        }
    }
}

impl<S: ByteStream> Drop for StreamRead<S> {
    fn drop(&mut self) {
        // The link is free for its next connection.
        if self.reading.is_some() {
            self.shared.watch(Watch::ended);
        }
        *self.shared.reading.borrow_mut() = self.reading.take();
        self.shared.home.notify_one();
    }
}

/// The writing half.
pub struct StreamWrite<S: ByteStream> {
    /// Which of the link's connections it writes for.
    number: u64,
    shared: Rc<Shared<S>>,
    stream: Rc<S>,
    out: Box<[u8]>,
    pending: usize,
    seal: Option<Seal>,
    sealed: Vec<u8>,
}

impl<S: ByteStream> std::fmt::Debug for StreamWrite<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StreamWrite")
    }
}

impl<S: ByteStream> FrameWrite for StreamWrite<S> {
    async fn send(&mut self, frame: &[u8], fds: &[OwnedFd]) -> io::Result<()> {
        self.send_more(frame, fds, false).await
    }

    async fn send_more(&mut self, frame: &[u8], fds: &[OwnedFd], more: bool) -> io::Result<()> {
        if !fds.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a link carries no descriptors",
            ));
        }
        if self.shared.serving.get() != self.number {
            self.pending = 0;
            // The link carries the next session now; this one's frames are not for it.
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        match &mut self.seal {
            Some(seal) => {
                let sealed = signed::seal(seal, frame, &mut self.sealed)?;
                write_frame_more(
                    &self.shared,
                    &self.stream,
                    &mut self.out,
                    &mut self.pending,
                    sealed,
                    more,
                )
                .await
            }
            None => {
                write_frame_more(
                    &self.shared,
                    &self.stream,
                    &mut self.out,
                    &mut self.pending,
                    frame,
                    more,
                )
                .await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct CountingStream {
        writes: Cell<usize>,
        bytes: Cell<usize>,
    }

    impl ByteStream for CountingStream {
        async fn read(&self, _buf: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }

        async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
            self.writes.set(self.writes.get() + 1);
            self.bytes.set(self.bytes.get() + bytes.len());
            Ok(bytes.len())
        }
    }

    #[test]
    fn max_frame_cobs_write_flushes_in_one_stream_write() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            let shared = Rc::new(Shared {
                stream: RefCell::new(None),
                reading: RefCell::new(None),
                home: Notify::new(),
                failed: Cell::new(false),
                serving: Cell::new(1),
                stats: Cell::new(LinkStats::default()),
                watch: RefCell::new(None),
            });
            let stream = Rc::new(CountingStream {
                writes: Cell::new(0),
                bytes: Cell::new(0),
            });
            let conn = StreamConnection {
                name: "usb0".parse().expect("name"),
                number: 1,
                shared,
                stream: stream.clone(),
                reading: Some(Box::new(Reading {
                    decoder: StreamDecoder::new(),
                    chunk: [0; CHUNK],
                    at: 0,
                    len: 0,
                    first: Vec::new(),
                    pending: 0,
                })),
                first: 0,
                signed: None,
            };
            let (_reader, mut writer) = conn.split();
            // Worst-case MAX_FRAME (all non-zero -> maximum COBS overhead = 8225 + 2 delimiters).
            let frame = vec![0x55_u8; MAX_FRAME];
            writer.send(&frame, &[]).await.expect("send");
            assert_eq!(
                stream.writes.get(),
                1,
                "max-size frame split across {} stream writes",
                stream.writes.get()
            );
            assert!(stream.bytes.get() > MAX_FRAME);
        });
    }

    #[test]
    fn stream_write_send_more_coalesces_burst_into_one_stream_write() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            let shared = Rc::new(Shared {
                stream: RefCell::new(None),
                reading: RefCell::new(None),
                home: Notify::new(),
                failed: Cell::new(false),
                serving: Cell::new(1),
                stats: Cell::new(LinkStats::default()),
                watch: RefCell::new(None),
            });
            let stream = Rc::new(CountingStream {
                writes: Cell::new(0),
                bytes: Cell::new(0),
            });
            let conn = StreamConnection {
                name: "usb0".parse().expect("name"),
                number: 1,
                shared,
                stream: stream.clone(),
                reading: Some(Box::new(Reading {
                    decoder: StreamDecoder::new(),
                    chunk: [0; CHUNK],
                    at: 0,
                    len: 0,
                    first: Vec::new(),
                    pending: 0,
                })),
                first: 0,
                signed: None,
            };
            let (_reader, mut writer) = conn.split();
            let frame = [0x42_u8; 64];
            for idx in 0..4 {
                writer.send_more(&frame, &[], idx < 3).await.expect("send");
            }
            assert_eq!(
                stream.writes.get(),
                1,
                "4-frame burst should flush in 1 write"
            );
        });
    }
}
