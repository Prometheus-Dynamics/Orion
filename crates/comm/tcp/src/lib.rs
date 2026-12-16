//! The network carrier: `orion+tcp`.
//!
//! This is how nodes reach each other and how people's tools reach a node. It carries the same
//! frames as every other carrier, with a plain length in front.
//!
//! **A signed session.** With security on, a connection starts with a handshake in which each
//! side proves it holds its identity key (the [handshake](self) is in `handshake.rs`), and
//! every frame after carries a MAC. The server knows the other end by its key: a pinned peer,
//! an operator, or a revoked key, which is turned away. A client that knows which key to
//! expect refuses any other, so a node cannot be impersonated to its peers.
//!
//! On `dev` every request was signed and every answer signed back. A session here carries
//! streams as well as requests, so the keys are proved once and each frame is covered by a
//! MAC instead: the same guarantee for what crosses the wire, at a fraction of the cost per
//! frame.
//!
//! **With security off** a plain session is accepted: no keys, no MAC, and the other end is
//! nobody in particular. A node with security on refuses a plain session and says why.
//!
//! **One connection each way.** A node dials each peer it is told about and keeps that
//! connection for its own requests; the peer dials back for its own. [`dial`] is that: it
//! connects, hands the connection over, and when it ends connects again, at a short fixed
//! interval for as long as the program runs. The network is a way in, and ways in are never
//! backed off.
//!
//! **Always push.** Nothing polls. A session stays open and the node sends what the session
//! asked to be sent, when it happens.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use std::io::{self, IoSlice, IoSliceMut};
use std::net::SocketAddr;
use std::time::Duration;

use orion_keys::SharedKeys;
use orion_server::{
    Carrier, Connection, FdSet, FrameRead, FrameWrite, OwnedFd, Principal, Roles, Security,
};
use orion_supervise::{Path, State, Status, Supervisor};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

use orion_net_handshake::{
    CLIENT_HELLO_LEN, Fresh, MODE_PLAIN, MODE_SIGNED, MODE_VIA, PREAMBLE_LEN, SERVER_HELLO_LEN,
    SIGNATURE_LEN, STATUS_NEEDS_SIGNED, STATUS_OK, STATUS_REFUSED, Seal, TAG_LEN, Transcript,
    hello, preamble,
};

mod listen;
mod via;

pub use listen::{Listen, Retry, Watched, kept, still_kept};
pub use via::{MOST_PASSED, PassTo, Passing, connect_via};

/// The roles a connection over the network may ask for.
const NETWORK_ROLES: Roles = Roles::CLIENT.and(Roles::PEER);
/// Connections that have finished their handshake and wait to be accepted.
const READY: usize = 16;
/// Write coalescing buffer per connection so bursts queued in a session's outbox flush in a
/// single TCP/USB-NCM write while large frames scatter-write with zero copy.
const TX_BUF: usize = 64 * 1024;
/// Upper bound before shrinking a drained residual receive buffer.
const RX_SHRINK_ABOVE: usize = 256 * 1024;
const RX_SHRINK_TO: usize = 64 * 1024;

/// What both ends of the carrier need to know.
#[derive(Clone, Debug)]
pub struct TcpOptions {
    /// Whether sessions are signed. A server with this on refuses plain sessions; a client
    /// with it on asks for a signed one.
    pub security: Security,
    /// The node's identity and whom it trusts.
    pub keys: SharedKeys,
    /// The largest frame, in bytes.
    pub max_frame: u32,
    /// How long a handshake may take.
    pub handshake: Duration,
}

fn refused(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, why.to_owned())
}

/// The reading half of a [`TcpConnection`].
///
/// Uses vectored `readv` directly into the caller's frame buffer so 64 KiB+ frames land with zero
/// intermediate `BufReader` copy and a single syscall, while coalesced trailing frames spill into
/// `pending` and drain in zero syscalls.
#[derive(Debug)]
pub struct TcpRead {
    stream: OwnedReadHalf,
    seal: Option<Seal>,
    pending: Vec<u8>,
    at: usize,
    end: usize,
}

/// The writing half of a [`TcpConnection`].
#[derive(Debug)]
pub struct TcpWrite {
    stream: OwnedWriteHalf,
    seal: Option<Seal>,
    buf: Vec<u8>,
}

impl TcpRead {
    fn save_pending(&mut self, first: &[u8], second: &[u8]) {
        let total = first.len() + second.len();
        if total == 0 {
            return;
        }
        if self.at == self.end {
            self.at = 0;
            self.end = 0;
        } else if self.at > 0 {
            let rem = self.end - self.at;
            self.pending.copy_within(self.at..self.end, 0);
            self.at = 0;
            self.end = rem;
        }
        let needed = self.end + total;
        if self.pending.len() < needed {
            let alloc = needed.next_power_of_two().max(8192);
            self.pending.resize(alloc, 0);
        }
        let mid = self.end + first.len();
        if !first.is_empty() {
            self.pending[self.end..mid].copy_from_slice(first);
        }
        if !second.is_empty() {
            self.pending[mid..needed].copy_from_slice(second);
        }
        self.end = needed;
    }

    fn reset_if_empty(&mut self) {
        if self.at == self.end {
            self.at = 0;
            self.end = 0;
            if self.pending.capacity() > RX_SHRINK_ABOVE {
                self.pending.clear();
                self.pending.shrink_to(RX_SHRINK_TO);
            }
        }
    }

    async fn read_exact_two(&self, mut a: &mut [u8], mut b: &mut [u8]) -> io::Result<()> {
        while !a.is_empty() || !b.is_empty() {
            self.stream.readable().await?;
            let n = if a.is_empty() {
                match self.stream.try_read(b) {
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e),
                }
            } else if b.is_empty() {
                match self.stream.try_read(a) {
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e),
                }
            } else {
                let mut iov = [IoSliceMut::new(a), IoSliceMut::new(b)];
                match self.stream.try_read_vectored(&mut iov) {
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e),
                }
            };
            if n == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            let take_a = n.min(a.len());
            a = &mut a[take_a..];
            b = &mut b[n - take_a..];
        }
        Ok(())
    }

    fn verify_tag(&mut self, frame: &[u8], tag: &[u8; TAG_LEN]) -> io::Result<()> {
        if let Some(seal) = &mut self.seal
            && !seal.open(frame, tag)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a frame failed its check",
            ));
        }
        Ok(())
    }
}

impl FrameRead for TcpRead {
    async fn recv(&mut self, buf: &mut [u8], _fds: &mut FdSet) -> io::Result<Option<usize>> {
        let tag_len = if self.seal.is_some() { TAG_LEN } else { 0 };
        let unread = self.end - self.at;

        // Fast path 1: length prefix is already buffered in `self.pending`.
        if unread >= 4 {
            let hdr: [u8; 4] = self.pending[self.at..self.at + 4]
                .try_into()
                .unwrap_or([0; 4]);
            let len = u32::from_le_bytes(hdr) as usize;
            if len > buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "frame too large",
                ));
            }
            let have = unread - 4;
            let body_start = self.at + 4;
            let need_total = len + tag_len;
            if have >= need_total {
                buf[..len].copy_from_slice(&self.pending[body_start..body_start + len]);
                let mut tag = [0_u8; TAG_LEN];
                if tag_len > 0 {
                    tag.copy_from_slice(
                        &self.pending[body_start + len..body_start + len + TAG_LEN],
                    );
                }
                self.at = body_start + need_total;
                self.reset_if_empty();
                self.verify_tag(&buf[..len], &tag)?;
                return Ok(Some(len));
            }
            // Partial frame in `pending`: copy available bytes straight into `buf` (+ `tag`),
            // then read exact remaining bytes in one loop.
            let body_have = have.min(len);
            buf[..body_have].copy_from_slice(&self.pending[body_start..body_start + body_have]);
            let mut tag = [0_u8; TAG_LEN];
            let tag_have = have.saturating_sub(len);
            if tag_have > 0 {
                tag[..tag_have]
                    .copy_from_slice(&self.pending[body_start + len..body_start + len + tag_have]);
            }
            self.at = 0;
            self.end = 0;
            self.read_exact_two(&mut buf[body_have..len], &mut tag[tag_have..tag_len])
                .await?;
            self.verify_tag(&buf[..len], &tag)?;
            return Ok(Some(len));
        }

        // Fast path 2: 0..3 prefix bytes buffered. Read `[hdr, buf, tag_tail]` in ONE `readv`
        // syscall so 64 KiB+ frames land directly in `buf` with zero intermediate copy.
        let mut hdr = [0_u8; 4];
        let mut hdr_have = unread;
        if hdr_have > 0 {
            hdr[..hdr_have].copy_from_slice(&self.pending[self.at..self.end]);
            self.at = 0;
            self.end = 0;
        }
        let mut tag_tail = [0_u8; TAG_LEN];
        loop {
            self.stream.readable().await?;
            let got = {
                let mut iov = [
                    IoSliceMut::new(&mut hdr[hdr_have..]),
                    IoSliceMut::new(buf),
                    IoSliceMut::new(&mut tag_tail[..tag_len]),
                ];
                let iov_len = if tag_len > 0 { 3 } else { 2 };
                match self.stream.try_read_vectored(&mut iov[..iov_len]) {
                    Ok(0) => {
                        return if hdr_have == 0 {
                            Ok(None)
                        } else {
                            Err(io::Error::from(io::ErrorKind::UnexpectedEof))
                        };
                    }
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e),
                }
            };
            let hdr_need = 4 - hdr_have;
            if got < hdr_need {
                hdr_have += got;
                continue;
            }
            let after_hdr = got - hdr_need;
            let len = u32::from_le_bytes(hdr) as usize;
            if len > buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "frame too large",
                ));
            }
            let buf_got = after_hdr.min(buf.len());
            let tail_got = after_hdr - buf_got;
            if buf_got >= len {
                let extra_in_buf = buf_got - len;
                if tag_len > 0 {
                    let mut tag = [0_u8; TAG_LEN];
                    let t1 = extra_in_buf.min(TAG_LEN);
                    if t1 > 0 {
                        tag[..t1].copy_from_slice(&buf[len..len + t1]);
                    }
                    let t2 = (TAG_LEN - t1).min(tail_got);
                    if t2 > 0 {
                        tag[t1..t1 + t2].copy_from_slice(&tag_tail[..t2]);
                    }
                    self.save_pending(&buf[len + t1..buf_got], &tag_tail[t2..tail_got]);
                    if t1 + t2 < TAG_LEN {
                        self.read_exact_two(&mut [], &mut tag[t1 + t2..TAG_LEN])
                            .await?;
                    }
                    self.verify_tag(&buf[..len], &tag)?;
                } else if extra_in_buf > 0 {
                    self.save_pending(&buf[len..buf_got], &[]);
                }
                return Ok(Some(len));
            }
            // Partial body: `buf[..buf_got]` already holds the prefix; read exact remainder.
            let mut tag = [0_u8; TAG_LEN];
            self.read_exact_two(&mut buf[buf_got..len], &mut tag[..tag_len])
                .await?;
            self.verify_tag(&buf[..len], &tag)?;
            return Ok(Some(len));
        }
    }
}

/// Writes up to four slices with `write_vectored`, looping on partial writes so large frames
/// (plain or signed, standalone or following a buffered small-frame burst) skip copying into
/// `TcpWrite::buf`.
async fn write_all_vectored(stream: &mut OwnedWriteHalf, slices: &[&[u8]]) -> io::Result<()> {
    let mut bufs = [IoSlice::new(&[]); 4];
    let count = slices.len();
    for (slot, slice) in bufs.iter_mut().zip(slices.iter()) {
        *slot = IoSlice::new(slice);
    }
    let mut active = &mut bufs[..count];
    IoSlice::advance_slices(&mut active, 0);
    while !active.is_empty() {
        let n = stream.write_vectored(active).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write whole buffer",
            ));
        }
        IoSlice::advance_slices(&mut active, n);
    }
    Ok(())
}

impl FrameWrite for TcpWrite {
    async fn send(&mut self, frame: &[u8], fds: &[OwnedFd]) -> io::Result<()> {
        self.send_more(frame, fds, false).await
    }

    async fn send_more(&mut self, frame: &[u8], fds: &[OwnedFd], more: bool) -> io::Result<()> {
        if !fds.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "descriptors do not cross a network",
            ));
        }
        let prefix = (frame.len() as u32).to_le_bytes();
        let total = 4 + frame.len() + if self.seal.is_some() { TAG_LEN } else { 0 };
        // Zero-copy vectored fast path for large frames whenever we would flush immediately
        // anyway (single frame or burst hitting `TX_BUF`): avoids copying 64 KiB+ into `self.buf`
        // and flushes any prior small-frame burst in the same `writev` syscall.
        if frame.len() >= 4096 && (!more || self.buf.len() + total >= TX_BUF) {
            let res = match (self.buf.is_empty(), &mut self.seal) {
                (true, Some(seal)) => {
                    let tag = seal.seal(frame);
                    write_all_vectored(&mut self.stream, &[&prefix, frame, &tag]).await
                }
                (true, None) => write_all_vectored(&mut self.stream, &[&prefix, frame]).await,
                (false, Some(seal)) => {
                    let tag = seal.seal(frame);
                    write_all_vectored(&mut self.stream, &[&self.buf, &prefix, frame, &tag]).await
                }
                (false, None) => {
                    write_all_vectored(&mut self.stream, &[&self.buf, &prefix, frame]).await
                }
            };
            self.buf.clear();
            return res;
        }
        if !self.buf.is_empty() && self.buf.len() + total > TX_BUF {
            self.stream.write_all(&self.buf).await?;
            self.buf.clear();
        }
        self.buf.extend_from_slice(&prefix);
        self.buf.extend_from_slice(frame);
        if let Some(seal) = &mut self.seal {
            let tag = seal.seal(frame);
            self.buf.extend_from_slice(&tag);
        }
        if !more || self.buf.len() >= TX_BUF {
            self.stream.write_all(&self.buf).await?;
            self.buf.clear();
            if self.buf.capacity() > 256 * 1024 {
                self.buf.shrink_to(TX_BUF);
            }
        }
        Ok(())
    }
}

/// One connection: the server's end of it, or a client's.
#[derive(Debug)]
pub struct TcpConnection {
    read: TcpRead,
    write: TcpWrite,
    principal: Principal,
    peer_key: Option<[u8; 32]>,
    peer_addr: SocketAddr,
}

impl TcpConnection {
    /// The identity key the other end proved it holds. `None` on a plain session.
    #[must_use]
    pub const fn peer_key(&self) -> Option<&[u8; 32]> {
        self.peer_key.as_ref()
    }

    /// The other end's address.
    #[must_use]
    pub const fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    /// Sends one frame from this end.
    ///
    /// # Errors
    ///
    /// If the connection is broken.
    pub async fn send(&mut self, frame: &[u8]) -> io::Result<()> {
        self.write.send(frame, &[]).await
    }

    /// Receives one frame at this end. `None` when the other side has closed.
    ///
    /// # Errors
    ///
    /// If the connection is broken, the frame doesn't fit `buf`, or it fails its check.
    pub async fn recv(&mut self, buf: &mut [u8]) -> io::Result<Option<usize>> {
        self.read.recv(buf, &mut FdSet::default()).await
    }
}

impl Connection for TcpConnection {
    type Read = TcpRead;
    type Write = TcpWrite;

    fn principal(&self) -> Principal {
        self.principal.clone()
    }

    fn offers(&self) -> Roles {
        NETWORK_ROLES
    }

    fn passes_descriptors(&self) -> bool {
        false
    }

    fn split(self) -> (TcpRead, TcpWrite) {
        (self.read, self.write)
    }

    /// Not a program on this board: a peer that goes quiet may be gone.
    fn local(&self) -> bool {
        false
    }

    fn max_frame(&self) -> Option<u32> {
        None
    }
}

/// Keepalive probes start after this much silence and repeat this often so a silently vanished
/// peer (unplugged cable, lost Wi-Fi) is detected within seconds instead of minutes.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(2);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
/// Unanswered keepalive probes before the kernel drops the connection.
#[cfg(not(any(target_os = "windows", target_os = "openbsd", target_os = "redox")))]
const KEEPALIVE_PROBES: u32 = 3;
/// Unacknowledged write timeout on Linux (bounds half-open writes without falsely resetting
/// heavily throttled links).
#[cfg(any(target_os = "linux", target_os = "android", target_os = "fuchsia"))]
const USER_TIMEOUT: Duration = Duration::from_secs(15);

fn tune(stream: &TcpStream) {
    let socket = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE_IDLE)
        .with_interval(KEEPALIVE_INTERVAL);
    #[cfg(not(any(target_os = "windows", target_os = "openbsd", target_os = "redox")))]
    let keepalive = keepalive.with_retries(KEEPALIVE_PROBES);
    let _ = socket.set_tcp_keepalive(&keepalive);
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "fuchsia"))]
    let _ = socket.set_tcp_user_timeout(Some(USER_TIMEOUT));
}

fn connection(
    stream: TcpStream,
    seals: Option<(Seal, Seal)>,
    principal: Principal,
    peer_key: Option<[u8; 32]>,
) -> io::Result<TcpConnection> {
    // Requests and wake-ups are small and should not wait to be batched; keepalive detects
    // half-open TCP drops promptly.
    stream.set_nodelay(true)?;
    tune(&stream);
    let peer_addr = stream.peer_addr()?;
    let (read, write) = stream.into_split();
    let (reading, writing) = match seals {
        Some((reading, writing)) => (Some(reading), Some(writing)),
        None => (None, None),
    };
    Ok(TcpConnection {
        read: TcpRead {
            stream: read,
            seal: reading,
            pending: Vec::new(),
            at: 0,
            end: 0,
        },
        write: TcpWrite {
            stream: write,
            seal: writing,
            // Grow lazily only when coalescing multi-frame bursts or sealing frames.
            buf: Vec::new(),
        },
        principal,
        peer_key,
        peer_addr,
    })
}

/// What a connection that got through the handshake is.
enum Welcomed {
    /// A session here.
    Session(TcpConnection),
    /// One passed through to another board.
    Passed(via::Passed),
}

/// The server's side of the handshake.
async fn welcome(
    mut stream: TcpStream,
    options: &TcpOptions,
    passing: Option<&via::Passing>,
) -> io::Result<Welcomed> {
    let _ = stream.set_nodelay(true);
    let mut start = [0_u8; PREAMBLE_LEN];
    stream.read_exact(&mut start).await?;
    if start[..4] != orion_net_handshake::MAGIC || start[5] != orion_net_handshake::VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not an orion+tcp connection",
        ));
    }
    match start[4] {
        MODE_VIA => via::pass(stream, options, passing)
            .await
            .map(Welcomed::Passed),
        MODE_PLAIN if options.security == Security::On => {
            // Told why, so a tool can say "this node needs a key" instead of "it hung up".
            stream.write_all(&[STATUS_NEEDS_SIGNED]).await?;
            Err(refused("a plain session was refused: security is on"))
        }
        MODE_PLAIN => {
            stream.write_all(&[STATUS_OK]).await?;
            connection(stream, None, Principal::Anonymous, None).map(Welcomed::Session)
        }
        MODE_SIGNED => {
            stream.write_all(&[STATUS_OK]).await?;
            let mut client = [0_u8; CLIENT_HELLO_LEN];
            stream.read_exact(&mut client).await?;
            let fresh = Fresh::new();
            let (transcript, signature) = {
                let keys = options.keys.lock();
                let transcript = Transcript {
                    client,
                    server: hello(&fresh, &keys.identity().public()),
                };
                (transcript, transcript.sign_server(keys.identity()))
            };
            let mut answer = [0_u8; SERVER_HELLO_LEN];
            answer[..96].copy_from_slice(&transcript.server);
            answer[96..].copy_from_slice(&signature);
            stream.write_all(&answer).await?;

            let mut confirm = [0_u8; SIGNATURE_LEN];
            stream.read_exact(&mut confirm).await?;
            let key = transcript.client_key();
            let principal = options.keys.lock().principal(&key);
            let frame_keys = transcript.keys(&fresh, false);
            let genuine = transcript.client_signed(&confirm);
            let (true, Some((to_server, to_client)), false) =
                (genuine, frame_keys, principal == Principal::Anonymous)
            else {
                // A signature that does not verify, or a key that was revoked.
                stream.write_all(&[STATUS_REFUSED]).await?;
                return Err(refused("the other end's key was refused"));
            };
            stream.write_all(&[STATUS_OK]).await?;
            connection(
                stream,
                Some((Seal::new(to_server), Seal::new(to_client))),
                principal,
                Some(key),
            )
            .map(Welcomed::Session)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "an unknown session mode",
        )),
    }
}

/// Connects to the node at `addr`. With security on the session is signed, and if `expect` is
/// a key, the node must prove it holds exactly that one.
///
/// # Errors
///
/// - `PermissionDenied`: the node refused this end's key, needs a signed session, or is not
///   the node that was expected.
/// - `TimedOut`: the handshake took too long.
/// - Anything the connection fails with.
pub async fn connect(
    addr: SocketAddr,
    options: &TcpOptions,
    expect: Option<[u8; 32]>,
) -> io::Result<TcpConnection> {
    let handshake = async { begin(TcpStream::connect(addr).await?, options, expect).await };
    timeout(options.handshake, handshake)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}

/// The client's side of the handshake, over `stream`: to the node at its other end, or to the
/// board a node passed it through to.
async fn begin(
    mut stream: TcpStream,
    options: &TcpOptions,
    expect: Option<[u8; 32]>,
) -> io::Result<TcpConnection> {
    let _ = stream.set_nodelay(true);
    let signed = options.security == Security::On;
    stream
        .write_all(&preamble(if signed { MODE_SIGNED } else { MODE_PLAIN }))
        .await?;
    let mut status = [0_u8; 1];
    stream.read_exact(&mut status).await?;
    if status[0] != STATUS_OK {
        return Err(refused("the node needs a signed session"));
    }
    if !signed {
        return connection(stream, None, Principal::Anonymous, None);
    }
    let fresh = Fresh::new();
    let client = hello(&fresh, &options.keys.lock().identity().public());
    stream.write_all(&client).await?;
    let mut answer = [0_u8; SERVER_HELLO_LEN];
    stream.read_exact(&mut answer).await?;
    let transcript = Transcript {
        client,
        server: answer[..96].try_into().expect("96 bytes"),
    };
    let node_key = transcript.server_key();
    if !transcript.server_signed(&answer[96..]) {
        return Err(refused("the node did not prove it holds its key"));
    }
    if expect.is_some_and(|expected| expected != node_key) {
        return Err(refused("the node is not the one that was expected"));
    }
    if options.keys.lock().is_revoked(&node_key) {
        return Err(refused("the node's key has been revoked"));
    }
    let Some((to_server, to_client)) = transcript.keys(&fresh, true) else {
        return Err(refused("the node sent a key exchange that gives no secret"));
    };
    let signature = transcript.sign_client(options.keys.lock().identity());
    stream.write_all(&signature).await?;
    stream.read_exact(&mut status).await?;
    if status[0] != STATUS_OK {
        return Err(refused("the node refused this end's key"));
    }
    let principal = options.keys.lock().principal(&node_key);
    connection(
        stream,
        Some((Seal::new(to_client), Seal::new(to_server))),
        principal,
        Some(node_key),
    )
}

/// The carrier: a listening TCP socket.
#[derive(Debug)]
pub struct TcpCarrier {
    listener: TcpListener,
    options: TcpOptions,
    ready: mpsc::Receiver<TcpConnection>,
    done: mpsc::Sender<TcpConnection>,
    /// The interface the socket is kept to, if it is kept to one.
    follow: Option<listen::Follow>,
    /// Where connections may be passed through to, if any may.
    passing: Option<via::Passing>,
}

impl TcpCarrier {
    /// Listens at `addr`. Must be called inside the runtime the carrier will be served on.
    ///
    /// # Errors
    ///
    /// Anything `bind` fails with.
    pub async fn bind(addr: SocketAddr, options: TcpOptions) -> io::Result<Self> {
        Ok(Self::on(TcpListener::bind(addr).await?, options))
    }

    fn on(listener: TcpListener, options: TcpOptions) -> Self {
        let (done, ready) = mpsc::channel(READY);
        Self {
            listener,
            options,
            ready,
            done,
            follow: None,
            passing: None,
        }
    }

    /// From now, passes a connection that asks to be passed through to the board of the name
    /// it gives, wherever `to` says that board is ([`PassTo`]). A node with security on
    /// passes nothing, whatever it is given.
    #[must_use]
    pub fn pass_through(mut self, to: impl Into<Passing>) -> Self {
        self.passing = Some(to.into());
        self
    }

    /// The address it listens at, with the port it was given if it asked for any.
    ///
    /// # Errors
    ///
    /// If the socket has no address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

impl Carrier for TcpCarrier {
    type Connection = TcpConnection;

    async fn accept(&mut self) -> io::Result<TcpConnection> {
        loop {
            let gone = async {
                match &mut self.follow {
                    Some(follow) => follow.gone(&self.listener).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                Some(connection) = self.ready.recv() => return Ok(connection),
                () = gone => {
                    if let Some(follow) = &mut self.follow {
                        self.listener = follow.again().await;
                    }
                }
                accepted = self.listener.accept() => {
                    let (stream, from) = accepted?;
                    // Each handshake is its own task with its own deadline, so a connection
                    // that says nothing holds up nobody else's.
                    let (options, done) = (self.options.clone(), self.done.clone());
                    let passing = self.passing.clone();
                    tokio::task::spawn_local(async move {
                        let welcomed = welcome(stream, &options, passing.as_ref());
                        match timeout(options.handshake, welcomed).await {
                            Ok(Ok(Welcomed::Session(connection))) => {
                                let _ = done.send(connection).await;
                            }
                            // Carried for as long as it lasts, past the handshake's time.
                            Ok(Ok(Welcomed::Passed(passed))) => passed.carry().await,
                            Ok(Err(error)) => tracing::debug!(%from, %error, "a connection did not get through the handshake"),
                            Err(_) => tracing::debug!(%from, "a connection took too long over the handshake"),
                        }
                    });
                }
            }
        }
    }
}

/// Keeps a connection to `addr` for as long as the program runs: connects, gives the
/// connection to `serve`, and when `serve` returns (the connection ended) connects again.
///
/// The wait between tries is short and fixed. It never grows, however long the peer has been
/// gone: the network is a way in. `report` is told the state after every change, so it can be
/// shown.
pub async fn dial<Serve, Served>(
    addr: SocketAddr,
    options: TcpOptions,
    expect: Option<[u8; 32]>,
    mut report: impl FnMut(&Status),
    mut serve: Serve,
) where
    Serve: FnMut(TcpConnection) -> Served,
    Served: Future<Output = ()>,
{
    let started = Instant::now();
    let now_ms = || started.elapsed().as_millis() as u64;
    let mut supervisor = Supervisor::new(Path::Access);
    loop {
        match connect(addr, &options, expect).await {
            Ok(connection) => {
                supervisor.on_success();
                report(&supervisor.status());
                serve(connection).await;
            }
            Err(error) => {
                if let Some(repeats) = supervisor.log_failure(now_ms()) {
                    tracing::warn!(%addr, %error, repeats, "could not reach a peer");
                }
            }
        }
        let now = now_ms();
        let retry_at = match supervisor.on_failure(now) {
            orion_supervise::Decision::RetryAt(at) => at,
            // An access path cannot be switched off by policy; only by hand.
            orion_supervise::Decision::StayOff => now,
        };
        report(&supervisor.status());
        debug_assert_eq!(supervisor.status().state, State::Retrying);
        sleep(Duration::from_millis(retry_at.saturating_sub(now))).await;
    }
}
