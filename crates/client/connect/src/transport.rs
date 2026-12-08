//! The ways bytes reach a comm core, behind one pair of calls: send a frame, and take a frame
//! if a whole one is there.

use std::hint::cold_path;
use std::io::{self, IoSlice, Read, Write};
use std::net::TcpStream;
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::{
    fs::{File, OpenOptions},
    os::fd::{AsFd, BorrowedFd, OwnedFd},
    os::unix::fs::OpenOptionsExt,
    os::unix::net::UnixStream,
    path::Path,
    time::Instant,
};

use orion_identity::Identity;
use orion_msg_session::{LINK_SEALED_OVERHEAD, LinkSealed};
use orion_net_handshake::{
    Fresh, MODE_PLAIN, MODE_SIGNED, SERVER_HELLO_LEN, STATUS_OK, Seal, TAG_LEN, Transcript, hello,
    preamble,
};
use orion_wire::{Bytes, Decode, StreamDecoder, StreamEncoder, encode_body, kind};
#[cfg(target_os = "linux")]
use rustix::event::{PollFd, PollFlags, Timespec, poll};
#[cfg(target_os = "linux")]
use rustix::fs::OFlags;
#[cfg(target_os = "linux")]
use rustix::termios::{ControlModes, InputModes, OptionalActions, QueueSelector, SpecialCodeIndex};
#[cfg(target_os = "linux")]
use shm_fdpass::{MAX_FDS, RecvError, SendError};

use crate::error::ClientError;
use crate::fd::{BorrowedFd as AnyBorrowedFd, FdSet};
use crate::piped::{LinkRead, LinkWrite, Piped};
#[cfg(not(target_os = "linux"))]
use crate::piped::{TcpRead, TcpWrite};

/// The largest frame a link carries.
const LINK_FRAME: usize = 8192;
/// Room for one maximum-size COBS-encoded frame with leading/trailing delimiters plus one
/// optional trailing `0x00` USB short-packet pad.
const LINK_TX_BUF: usize = LINK_FRAME + LINK_FRAME.div_ceil(254) + 3;

/// How long a send waits for the other end to make room before the session counts as lost.
const SEND_WAIT: Duration = Duration::from_secs(5);

/// Target send/receive socket buffer size for local Unix and TCP connections.
#[cfg(target_os = "linux")]
const SOCK_BUF_BYTES: usize = 256 * 1024;

/// Enables TCP keepalive and larger socket buffers so streaming bursts avoid stalls and
/// half-open network drops surface promptly instead of hanging.
fn tune_tcp(stream: &TcpStream) {
    #[cfg(target_os = "linux")]
    {
        use rustix::net::sockopt;
        let _ = sockopt::set_socket_keepalive(stream, true);
        let _ = sockopt::set_tcp_keepidle(stream, Duration::from_secs(2));
        let _ = sockopt::set_tcp_keepintvl(stream, Duration::from_secs(1));
        let _ = sockopt::set_tcp_keepcnt(stream, 3);
        let _ = sockopt::set_tcp_user_timeout(stream, 15_000);
        let _ = sockopt::set_socket_send_buffer_size(stream, SOCK_BUF_BYTES);
        let _ = sockopt::set_socket_recv_buffer_size(stream, SOCK_BUF_BYTES);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let keepalive = socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(2))
            .with_interval(Duration::from_secs(1));
        #[cfg(not(windows))]
        let keepalive = keepalive.with_retries(3);
        let _ = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive);
    }
}

/// A handshake read or write that failed: its time ran out when the kernel says "try again",
/// which is what a socket's own timeout returns.
fn hello_late(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "connecting: no answer from the node within Options::timeout",
        )
    } else {
        error
    }
}

/// Writes all slices to a non-blocking descriptor with `writev`, waiting for room when full.
/// Coalesces length prefix, frame body, and optional MAC tag into one syscall / TCP segment.
#[cfg(target_os = "linux")]
fn write_all_vectored<W: Write + AsFd>(
    mut to: W,
    mut slices: &mut [IoSlice<'_>],
) -> Result<(), ClientError> {
    while !slices.is_empty() {
        match to.write_vectored(slices) {
            Ok(0) => {
                cold_path();
                return Err(ClientError::Lost);
            }
            Ok(wrote) => IoSlice::advance_slices(&mut slices, wrote),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if !wait_for(to.as_fd(), PollFlags::OUT, SEND_WAIT)? {
                    return Err(ClientError::Lost);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Sends `parts` (up to `shm_fdpass::MAX_PARTS`) with optional `fds` over a non-blocking Unix
/// socket, finishing any partial write cleanly with `writev` so bursts of 64 KiB+ frames never
/// tear down the session.
#[cfg(target_os = "linux")]
fn send_unix_parts(
    stream: &UnixStream,
    parts: &[&[u8]],
    fds: &[AnyBorrowedFd<'_>],
) -> Result<(), ClientError> {
    let sent = loop {
        match shm_fdpass::send(stream.as_fd(), parts, fds, true) {
            Ok(()) => return Ok(()),
            // The comm core has not read what it was sent: wait for room.
            Err(SendError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                if !wait_for(stream.as_fd(), PollFlags::OUT, SEND_WAIT)? {
                    return Err(ClientError::Lost);
                }
            }
            Err(SendError::Io(error)) => return Err(error.into()),
            Err(SendError::TooLarge) => return Err(ClientError::TooLarge),
            Err(SendError::ShortWrite { sent, .. }) => break sent,
        }
    };
    let total: usize = parts.iter().map(|p| p.len()).sum();
    let header = (total as u32).to_le_bytes();
    let mut iov = [IoSlice::new(&[]); shm_fdpass::MAX_PARTS + 1];
    iov[0] = IoSlice::new(&header);
    for (slot, part) in iov[1..].iter_mut().zip(parts) {
        *slot = IoSlice::new(part);
    }
    let mut slices = &mut iov[..=parts.len()];
    IoSlice::advance_slices(&mut slices, sent);
    write_all_vectored(stream, slices)
}

/// What a read found.
pub(crate) enum Step {
    /// A whole frame of this many bytes is in the buffer.
    Frame(usize),
    /// Nothing whole yet.
    Nothing,
    /// The other end is gone.
    Closed,
}

/// The write half of halves that were let go.
struct LetGo;

impl LinkWrite for LetGo {
    fn write_all(&mut self, _: &[u8]) -> io::Result<()> {
        Err(io::Error::other("let go"))
    }
}

/// Where a transport's bytes come from and go to.
pub(crate) enum Io {
    /// A non-blocking descriptor, waited on with `poll`.
    #[cfg(target_os = "linux")]
    Fd(File),
    /// A reading thread, and the half that writes.
    Piped {
        read: Piped,
        write: Box<dyn LinkWrite>,
    },
}

impl Io {
    fn piped(read: impl LinkRead, write: impl LinkWrite) -> io::Result<Self> {
        Ok(Self::Piped {
            read: Piped::start(read)?,
            write: Box::new(write),
        })
    }

    /// What has arrived, without waiting: `WouldBlock` if nothing has, `Ok(0)` at the end.
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Fd(file) => match file.read(into) {
                // A terminal whose other end is gone reads as an error, not the end.
                Err(error) if error.raw_os_error() == Some(5) => Ok(0),
                read => read,
            },
            Self::Piped { read, .. } => match read.read(into) {
                // A link's read that fails is its end.
                Err(error) if error.kind() != io::ErrorKind::WouldBlock => Ok(0),
                read => read,
            },
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<(), ClientError> {
        let mut slices = [IoSlice::new(bytes)];
        self.write_vectored(&mut slices)
    }

    fn write_vectored(&mut self, slices: &mut [IoSlice<'_>]) -> Result<(), ClientError> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Fd(file) => write_all_vectored(&*file, slices),
            Self::Piped { write, .. } => write
                .write_vectored_all(slices)
                .map_err(|_| ClientError::Lost),
        }
    }

    fn wait(&mut self, wait: Duration) -> io::Result<bool> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Fd(file) => readable(file.as_fd(), wait),
            Self::Piped { read, .. } => read.wait(wait),
        }
    }

    #[cfg(all(feature = "tokio", not(target_os = "linux")))]
    async fn wait_async(&mut self, wait: Duration) -> io::Result<bool> {
        match self {
            Self::Piped { read, .. } => read.wait_async(wait).await,
        }
    }

    #[cfg(target_os = "linux")]
    fn fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Fd(file) => file.as_fd(),
            Self::Piped { read, .. } => read.fd(),
        }
    }
}

pub(crate) enum Transport {
    #[cfg(target_os = "linux")]
    Local(UnixStream),
    Network {
        io: Io,
        seals: Option<(Seal, Seal)>,
        /// The key the node proved it holds, on a signed session.
        node_key: Option<[u8; 32]>,
        /// Pre-zeroed receive buffer holding unread bytes at `partial[partial_at..partial_end]`,
        /// avoiding per-read `resize(..., 0)` memsets on `WouldBlock` and streaming reads.
        partial: Vec<u8>,
        /// Read cursor inside `partial`, avoiding O(N^2) `drain` shifts on multi-frame bursts.
        partial_at: usize,
        /// Write cursor inside `partial` (`partial_at <= partial_end <= partial.len()`).
        partial_end: usize,
    },
    Link {
        io: Io,
        decoder: Box<StreamDecoder<LINK_FRAME>>,
        chunk: Vec<u8>,
        tx_wire: Vec<u8>,
        at: usize,
        len: usize,
        /// Once the link's session is signed: the board's seal, then this client's.
        seals: Option<(Seal, Seal)>,
        /// Room for one sealed frame, on a signed link.
        sealed: Vec<u8>,
        /// The key the board proved it holds, once the link is signed.
        node_key: Option<[u8; 32]>,
    },
}

/// Waits until `fd` can be read, or `wait` has passed. `true` if it can.
#[cfg(target_os = "linux")]
pub(crate) fn readable(fd: BorrowedFd<'_>, wait: Duration) -> io::Result<bool> {
    wait_for(fd, PollFlags::IN, wait)
}

#[cfg(target_os = "linux")]
fn wait_for(fd: BorrowedFd<'_>, flags: PollFlags, wait: Duration) -> io::Result<bool> {
    let deadline = Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let timeout = Timespec {
            tv_sec: left.as_secs() as i64,
            tv_nsec: i64::from(left.subsec_nanos()),
        };
        let mut fds = [PollFd::from_borrowed_fd(fd, flags)];
        match poll(&mut fds, Some(&timeout)) {
            Ok(ready) => return Ok(ready > 0),
            Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(target_os = "linux")]
fn open_serial(path: &Path, baud: u32) -> io::Result<File> {
    let flags = OFlags::NOCTTY | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(flags.bits() as i32)
        .open(path)?;
    let mut tio = rustix::termios::tcgetattr(&file)?;
    tio.make_raw();
    tio.control_modes.remove(
        ControlModes::CSIZE | ControlModes::CSTOPB | ControlModes::PARENB | ControlModes::CRTSCTS,
    );
    tio.control_modes
        .insert(ControlModes::CS8 | ControlModes::CLOCAL | ControlModes::CREAD);
    tio.input_modes
        .remove(InputModes::IXON | InputModes::IXOFF | InputModes::IXANY);
    tio.special_codes[SpecialCodeIndex::VMIN] = 1;
    tio.special_codes[SpecialCodeIndex::VTIME] = 0;
    tio.set_speed(baud).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported baud rate {baud}"),
        )
    })?;
    rustix::termios::tcsetattr(&file, OptionalActions::Now, &tio)?;
    let _ = rustix::termios::tcflush(&file, QueueSelector::IOFlush);
    Ok(file)
}

impl Transport {
    /// Whether this is the board's own socket, which says when the comm core's end is closed.
    pub(crate) const fn is_local(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            matches!(self, Self::Local(_))
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn local(path: &Path) -> Result<Self, ClientError> {
        // Before any system call: too long a path is the caller's to fix, never a connection
        // that may come back.
        crate::socket_path(path)?;
        let stream = UnixStream::connect(path)?;
        // Every descriptor of a session is non-blocking, so a runtime can wait on it too.
        // Sending waits for room itself.
        stream.set_nonblocking(true)?;
        Ok(Self::Local(stream))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn serial(path: &Path, baud: u32) -> Result<Self, ClientError> {
        Ok(Self::link(Io::Fd(open_serial(path, baud)?)))
    }

    /// A link over two halves the application opened.
    pub(crate) fn over(read: impl LinkRead, write: impl LinkWrite) -> Result<Self, ClientError> {
        Ok(Self::link(Io::piped(read, write)?))
    }

    /// A link over a byte stream.
    /// Drops the write half of halves the program gave, which is its signal to end the reading
    /// thread: a link's halves that are replaced are let go before anything is said over the
    /// new ones, or the old thread could take the answer. Anything else is kept as it is.
    pub(crate) fn let_go(&mut self) {
        if let Self::Link {
            io: Io::Piped { write, .. },
            ..
        } = self
        {
            *write = Box::new(LetGo);
        }
    }

    /// Whether a frame sent can be lost with nothing said: a link that is not signed.
    pub(crate) const fn loses_frames(&self) -> bool {
        matches!(self, Self::Link { seals: None, .. })
    }

    pub(crate) fn link(io: Io) -> Self {
        Self::Link {
            io,
            decoder: Box::new(StreamDecoder::new()),
            chunk: vec![0; 8192],
            tx_wire: vec![0; LINK_TX_BUF],
            at: 0,
            len: 0,
            seals: None,
            sealed: Vec::new(),
            node_key: None,
        }
    }

    /// Seals every frame on this link from now on (`sign_link`), with the board that proved
    /// it holds `key`.
    pub(crate) fn seal_link(&mut self, from_board: Seal, to_board: Seal, key: [u8; 32]) {
        if let Self::Link {
            seals,
            sealed,
            node_key,
            ..
        } = self
        {
            *seals = Some((from_board, to_board));
            *sealed = vec![0; LINK_FRAME];
            *node_key = Some(key);
        }
    }

    /// Whether this session's frames are signed.
    pub(crate) const fn signed(&self) -> bool {
        match self {
            Self::Network { seals, .. } | Self::Link { seals, .. } => seals.is_some(),
            #[cfg(target_os = "linux")]
            Self::Local(_) => false,
        }
    }

    /// The key the node proved it holds when this session was signed.
    pub(crate) const fn node_key(&self) -> Option<[u8; 32]> {
        match self {
            Self::Network { node_key, .. } | Self::Link { node_key, .. } => *node_key,
            #[cfg(target_os = "linux")]
            Self::Local(_) => None,
        }
    }

    /// Connects to `host` and, with an identity, proves who this end is and checks who the
    /// other is.
    pub(crate) fn network(
        host: &str,
        expect: Option<&[u8; 32]>,
        identity: Option<&Identity>,
        timeout: Duration,
    ) -> Result<Self, ClientError> {
        let mut last = io::Error::new(io::ErrorKind::NotFound, "the host has no address");
        let mut connected = None;
        for addr in crate::address::socket_addrs(host)? {
            match TcpStream::connect_timeout(&addr, timeout) {
                Ok(stream) => {
                    connected = Some(stream);
                    break;
                }
                Err(error) => last = error,
            }
        }
        let mut stream = connected.ok_or(last)?;
        stream.set_nodelay(true)?;
        tune_tcp(&stream);
        // The handshake is a few fixed messages: a deadline on each is a deadline on it.
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        stream
            .write_all(&preamble(if identity.is_some() {
                MODE_SIGNED
            } else {
                MODE_PLAIN
            }))
            .map_err(hello_late)?;
        let mut status = [0_u8; 1];
        stream.read_exact(&mut status).map_err(hello_late)?;
        if status[0] != STATUS_OK {
            return Err(ClientError::Denied(
                "the node needs a signed session, and this client has no key",
            ));
        }
        let seals = match identity {
            None if expect.is_some() => {
                return Err(ClientError::Denied(
                    "a node's key can only be checked on a signed session",
                ));
            }
            None => None,
            Some(identity) => {
                let fresh = Fresh::new();
                let client = hello(&fresh, &identity.public());
                stream.write_all(&client).map_err(hello_late)?;
                let mut answer = [0_u8; SERVER_HELLO_LEN];
                stream.read_exact(&mut answer).map_err(hello_late)?;
                let mut server = [0_u8; 96];
                server.copy_from_slice(&answer[..96]);
                let transcript = Transcript { client, server };
                if !transcript.server_signed(&answer[96..]) {
                    return Err(ClientError::Denied(
                        "the node did not prove it holds its key",
                    ));
                }
                if let Some(asked) = expect.filter(|asked| **asked != transcript.server_key()) {
                    return Err(ClientError::OtherKey {
                        asked: *asked,
                        answered: transcript.server_key(),
                    });
                }
                let (to_server, to_client) = transcript.keys(&fresh, true).ok_or(
                    ClientError::Denied("the node sent a key exchange that gives no secret"),
                )?;
                stream
                    .write_all(&transcript.sign_client(identity))
                    .map_err(hello_late)?;
                stream.read_exact(&mut status).map_err(hello_late)?;
                if status[0] != STATUS_OK {
                    return Err(ClientError::Denied("the node refused this client's key"));
                }
                Some((
                    (Seal::new(to_client), Seal::new(to_server)),
                    transcript.server_key(),
                ))
            }
        };
        let (seals, node_key) = match seals {
            Some((seals, key)) => (Some(seals), Some(key)),
            None => (None, None),
        };
        stream.set_read_timeout(None)?;
        #[cfg(target_os = "linux")]
        let io = {
            stream.set_write_timeout(None)?;
            stream.set_nonblocking(true)?;
            Io::Fd(File::from(OwnedFd::from(stream)))
        };
        // A send that finds no room for this long counts the session lost.
        #[cfg(not(target_os = "linux"))]
        let io = {
            stream.set_write_timeout(Some(SEND_WAIT))?;
            Io::piped(TcpRead(stream.try_clone()?), TcpWrite(stream))?
        };
        Ok(Self::Network {
            io,
            seals,
            node_key,
            partial: vec![0_u8; 16 * 1024],
            partial_at: 0,
            partial_end: 0,
        })
    }

    /// The descriptor that is readable when there is something to take.
    #[cfg(target_os = "linux")]
    pub(crate) fn fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Local(stream) => stream.as_fd(),
            Self::Network { io, .. } | Self::Link { io, .. } => io.fd(),
        }
    }

    /// Waits up to `wait` for something to take. `true` if there is.
    pub(crate) fn wait(&mut self, wait: Duration) -> io::Result<bool> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Local(stream) => readable(stream.as_fd(), wait),
            Self::Network { io, .. } | Self::Link { io, .. } => io.wait(wait),
        }
    }

    /// Waits up to `wait` for something to take inside a tokio runtime.
    #[cfg(all(feature = "tokio", not(target_os = "linux")))]
    pub(crate) async fn wait_async(&mut self, wait: Duration) -> io::Result<bool> {
        match self {
            Self::Network { io, .. } | Self::Link { io, .. } => io.wait_async(wait).await,
        }
    }

    pub(crate) const fn passes_descriptors(&self) -> bool {
        #[cfg(target_os = "linux")]
        return matches!(self, Self::Local(_));
        #[cfg(not(target_os = "linux"))]
        false
    }

    /// The largest frame this way of connecting carries, whatever was asked for.
    pub(crate) const fn frame_limit(&self) -> usize {
        match self {
            Self::Link { seals: None, .. } => LINK_FRAME,
            Self::Link { .. } => LINK_FRAME - LINK_SEALED_OVERHEAD,
            _ => usize::MAX,
        }
    }

    /// Sends a single frame gathered from up to 4 non-contiguous parts over local Unix or plain
    /// network transports without copying into `Session::outbox`. Returns `Ok(true)` if sent
    /// directly, or `Ok(false)` when the transport requires a contiguous buffer (signed/link).
    pub(crate) fn send_parts_direct(
        &mut self,
        parts: &[&[u8]],
        fds: &[AnyBorrowedFd<'_>],
    ) -> Result<bool, ClientError> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Local(stream) => {
                send_unix_parts(stream, parts, fds)?;
                Ok(true)
            }
            Self::Network {
                io, seals: None, ..
            } => {
                if !fds.is_empty() {
                    return Err(ClientError::NoDescriptors);
                }
                let total: usize = parts.iter().map(|p| p.len()).sum();
                let prefix = (total as u32).to_le_bytes();
                let mut iov = [IoSlice::new(&[]); 5];
                iov[0] = IoSlice::new(&prefix);
                for (slot, part) in iov[1..].iter_mut().zip(parts) {
                    *slot = IoSlice::new(part);
                }
                io.write_vectored(&mut iov[..=parts.len()])?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub(crate) fn send(
        &mut self,
        frame: &[u8],
        fds: &[AnyBorrowedFd<'_>],
    ) -> Result<(), ClientError> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Local(stream) => send_unix_parts(stream, &[frame], fds),
            _ if !fds.is_empty() => Err(ClientError::NoDescriptors),
            Self::Network { io, seals, .. } => {
                let prefix = (frame.len() as u32).to_le_bytes();
                if let Some((_, to_server)) = seals {
                    let tag = to_server.seal(frame);
                    let mut slices = [
                        IoSlice::new(&prefix),
                        IoSlice::new(frame),
                        IoSlice::new(&tag),
                    ];
                    io.write_vectored(&mut slices)?;
                } else {
                    let mut slices = [IoSlice::new(&prefix), IoSlice::new(frame)];
                    io.write_vectored(&mut slices)?;
                }
                Ok(())
            }
            Self::Link {
                io,
                seals,
                sealed,
                tx_wire,
                ..
            } => {
                let frame = match seals {
                    Some((_, to_board)) => {
                        let tag = to_board.seal(frame);
                        let body = LinkSealed {
                            frame: Bytes(frame),
                            tag: Bytes(&tag),
                        };
                        let len =
                            encode_body(&body, 0, sealed).map_err(|_| ClientError::TooLarge)?;
                        &sealed[..len]
                    }
                    None => frame,
                };
                let mut encoder = StreamEncoder::for_frame(frame).with_leading_delimiter();
                let cap = tx_wire.len() - 1;
                loop {
                    let mut len = encoder.fill(&mut tx_wire[..cap]);
                    if len == 0 {
                        return Ok(());
                    }
                    if len >= 2 && tx_wire[len - 1] == 0 && len.is_multiple_of(64) {
                        tx_wire[len] = 0;
                        len += 1;
                    }
                    io.write_all(&tx_wire[..len])?;
                }
            }
        }
    }

    /// Takes one whole frame into `buf` if one is there, without waiting.
    pub(crate) fn take(&mut self, buf: &mut [u8], fds: &mut FdSet) -> Result<Step, ClientError> {
        #[cfg(not(target_os = "linux"))]
        let _ = fds;
        match self {
            #[cfg(target_os = "linux")]
            Self::Local(stream) => match shm_fdpass::recv(stream.as_fd(), buf, MAX_FDS, true) {
                Ok(Some(received)) => {
                    *fds = received.fds;
                    Ok(Step::Frame(received.len))
                }
                Ok(None) => Ok(Step::Closed),
                Err(RecvError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    Ok(Step::Nothing)
                }
                Err(RecvError::Io(error)) => Err(error.into()),
                Err(RecvError::TooLarge { .. }) => Err(ClientError::TooLarge),
                Err(_) => Err(ClientError::Protocol("a frame arrived damaged")),
            },
            Self::Network {
                io,
                seals,
                partial,
                partial_at,
                partial_end,
                ..
            } => {
                let tag = if seals.is_some() { TAG_LEN } else { 0 };
                loop {
                    let unread = &partial[*partial_at..*partial_end];
                    if let Some((prefix, rest)) = unread.split_first_chunk::<4>() {
                        let len = u32::from_le_bytes(*prefix) as usize;
                        if len > buf.len() {
                            cold_path();
                            return Err(ClientError::TooLarge);
                        }
                        let Some(body_and_tag) = len.checked_add(tag) else {
                            cold_path();
                            return Err(ClientError::TooLarge);
                        };
                        if rest.len() >= body_and_tag {
                            let payload = &rest[..len];
                            buf[..len].copy_from_slice(payload);
                            if let Some((from_server, _)) = seals
                                && !from_server.open(&buf[..len], &rest[len..body_and_tag])
                            {
                                cold_path();
                                return Err(ClientError::Protocol("a frame failed its check"));
                            }
                            *partial_at += 4 + body_and_tag;
                            if *partial_at == *partial_end {
                                *partial_at = 0;
                                *partial_end = 0;
                            }
                            return Ok(Step::Frame(len));
                        }
                    }
                    // Compact unread tail to front only before reading when we have consumed data.
                    if *partial_at > 0 {
                        let rem = *partial_end - *partial_at;
                        partial.copy_within(*partial_at..*partial_end, 0);
                        *partial_end = rem;
                        *partial_at = 0;
                    }
                    // Room for the largest frame and a bulk read, grown and zeroed once: after
                    // that reads write directly into the existing slice with zero `memset`.
                    const NET_READ_CHUNK: usize = 32 * 1024;
                    let room = 4 + buf.len() + tag + NET_READ_CHUNK;
                    if partial.len() < room {
                        partial.resize(room, 0);
                    }
                    let start = *partial_end;
                    let want = partial[..start].split_first_chunk::<4>().map_or(
                        NET_READ_CHUNK,
                        |(prefix, rest)| {
                            let need = (u32::from_le_bytes(*prefix) as usize).saturating_add(tag);
                            need.saturating_sub(rest.len()).max(NET_READ_CHUNK)
                        },
                    );
                    let end = (start + want).min(partial.len());
                    match io.read(&mut partial[start..end]) {
                        Ok(0) => return Ok(Step::Closed),
                        Ok(n) => *partial_end = start + n,
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            return Ok(Step::Nothing);
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            Self::Link {
                io,
                decoder,
                chunk,
                at,
                len,
                seals,
                ..
            } => loop {
                if *at == *len {
                    match io.read(&mut chunk[..]) {
                        Ok(0) => return Ok(Step::Closed),
                        Ok(read) => (*at, *len) = (0, read),
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            return Ok(Step::Nothing);
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                if let Some((from_board, _)) = seals.as_mut() {
                    let (used, pushed) = decoder.push_slice(&chunk[*at..*len]);
                    *at += used;
                    if let Ok(Some(view)) = pushed {
                        if view.kind() != kind::LINK_SEALED {
                            cold_path();
                            return Err(ClientError::Protocol(
                                "a frame of a signed link came unsealed",
                            ));
                        }
                        let body = LinkSealed::decode(view.payload()).map_err(|_| {
                            ClientError::Protocol("a sealed frame that does not read")
                        })?;
                        if !from_board.open(body.frame.0, body.tag.0) {
                            cold_path();
                            return Err(ClientError::Protocol("a frame failed its check"));
                        }
                        let to = buf
                            .get_mut(..body.frame.0.len())
                            .ok_or(ClientError::TooLarge)?;
                        to.copy_from_slice(body.frame.0);
                        return Ok(Step::Frame(to.len()));
                    }
                } else {
                    // Unsigned link: copy the already-CRC-verified frame bytes directly without
                    // re-encoding and recomputing CRC-32C a second time.
                    let (used, pushed) = decoder.push_slice_raw(&chunk[*at..*len]);
                    *at += used;
                    if let Ok(Some(raw)) = pushed {
                        let to = buf.get_mut(..raw.len()).ok_or(ClientError::TooLarge)?;
                        to.copy_from_slice(raw);
                        return Ok(Step::Frame(to.len()));
                    }
                }
            },
        }
    }
}

/// Makes a descriptor someone else opened non-blocking, as a link's must be.
#[cfg(target_os = "linux")]
pub(crate) fn nonblocking(fd: OwnedFd) -> io::Result<Io> {
    rustix::io::ioctl_fionbio(&fd, true)?;
    Ok(Io::Fd(File::from(fd)))
}
