//! The same-board carrier.
//!
//! Every program on the board connects once to one Unix socket and keeps the connection. A
//! frame on it is `[u32 length][frame]`, sent in one `sendmsg`, and file descriptors travel
//! attached to a frame: that is how a ring, a doorbell or a pool of buffers is handed over.
//!
//! Who is on the other end comes from the kernel (`SO_PEERCRED`), not from anything the
//! program says: a user id and a group id, which the one check weighs against a policy.
//!
//! Binding is careful about what is already at the path. A socket nobody answers is a leftover
//! and is replaced. A socket somebody answers means another comm core is running, and this one
//! does not take its place. Anything that is not a socket is never touched.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]
#![cfg(target_os = "linux")]

use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use orion_server::{Carrier, Connection, FdSet, FrameRead, FrameWrite, Principal, Roles};
use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, recvmsg};
use shm_fdpass::{HEADER_LEN, MAX_FDS, RecvError, SendError};
use tokio::io::Interest;
use tokio::net::{UnixListener, UnixStream};

/// The roles any program on the board may ask for.
const LOCAL_ROLES: Roles = Roles::CLIENT.and(Roles::PROVIDER).and(Roles::EXECUTOR);

/// The roles an app may ask for: it runs nothing for the board.
const APP_ROLES: Roles = Roles::CLIENT.and(Roles::PROVIDER);

/// The carrier: a listening Unix socket.
#[derive(Debug)]
pub struct UnixCarrier {
    listener: UnixListener,
    path: PathBuf,
    node_uids: Rc<[u32]>,
    app_gids: Rc<[u32]>,
}

impl UnixCarrier {
    /// Listens at `path`, replacing a stale socket there. `mode` sets the socket's permission
    /// bits, which is what decides who on the board can connect at all. `node_uids` are the
    /// users whose programs may be this board's node logic, besides root.
    ///
    /// Must be called inside the runtime the carrier will be served on.
    ///
    /// # Errors
    ///
    /// - `AddrInUse`: another program is listening at `path`.
    /// - `AlreadyExists`: something that is not a socket is at `path`. It is left alone.
    /// - `InvalidInput`: `path` is longer than a Unix socket's path can be
    ///   ([`SOCKET_PATH_MAX`] bytes), with the words that say so. Nothing is touched.
    /// - Anything `bind` or `chmod` fails with.
    pub fn bind(path: &Path, mode: Option<u32>, node_uids: &[u32]) -> io::Result<Self> {
        fits(path)?;
        clear_stale(path)?;
        let listener = UnixListener::bind(path)?;
        if let Some(mode) = mode {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
        }
        Ok(Self {
            listener,
            path: path.to_owned(),
            node_uids: node_uids.into(),
            app_gids: Rc::default(),
        })
    }

    /// The same, with a program whose group is one of `app_gids` an app
    /// ([`Principal::App`]), unless it is root's. The group is the one the kernel says the
    /// program ran as when it connected, its primary group: a program kept in a group of its
    /// own must not be able to take another on (`NoNewPrivileges=`, `RestrictSUIDSGID=`).
    #[must_use]
    pub fn with_apps(mut self, app_gids: &[u32]) -> Self {
        self.app_gids = app_gids.into();
        self
    }

    /// Where it listens.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The longest path a Unix socket can be at, in bytes: `sun_path` is 108 with its NUL.
pub const SOCKET_PATH_MAX: usize = 107;

/// Refuses, with words, a path no socket can be at, before any system call is made with it.
///
/// # Errors
///
/// `InvalidInput`, naming the path, its length and the limit.
pub fn fits(path: &Path) -> io::Result<()> {
    let len = path.as_os_str().len();
    if len > SOCKET_PATH_MAX {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "the socket path {} is {len} bytes, and a Unix socket's path is at most \
                 {SOCKET_PATH_MAX} (sun_path is 108 with its terminating NUL): use a shorter one",
                path.display()
            ),
        ));
    }
    Ok(())
}

/// Removes a socket at `path` that nobody is listening on.
fn clear_stale(path: &Path) -> io::Result<()> {
    let kind = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata.file_type(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if !kind.is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} exists and is not a socket", path.display()),
        ));
    }
    // Whether it is stale is whether anyone answers. A blocking connect to a Unix socket
    // returns at once either way.
    match std::os::unix::net::UnixStream::connect(path) {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!("another program is listening at {}", path.display()),
        )),
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
            std::fs::remove_file(path)
        }
        Err(error) => Err(error),
    }
}

impl Carrier for UnixCarrier {
    type Connection = UnixConnection;

    async fn accept(&mut self) -> io::Result<UnixConnection> {
        let (stream, _) = self.listener.accept().await?;
        let credentials = stream.peer_cred()?;
        let (uid, gid) = (credentials.uid(), credentials.gid());
        if uid != 0 && self.app_gids.contains(&gid) {
            return Ok(UnixConnection {
                stream: Rc::new(stream),
                principal: Principal::App { uid, gid },
                offers: APP_ROLES,
            });
        }
        let offers = if uid == 0 || self.node_uids.contains(&uid) {
            LOCAL_ROLES.and(Roles::NODE)
        } else {
            LOCAL_ROLES
        };
        Ok(UnixConnection {
            stream: Rc::new(stream),
            principal: Principal::Local { uid, gid },
            offers,
        })
    }
}

/// One connection on the socket: the server's end of it, or a client's.
#[derive(Debug)]
pub struct UnixConnection {
    stream: Rc<UnixStream>,
    principal: Principal,
    offers: Roles,
}

impl UnixConnection {
    /// Connects to the comm core at `path`, as a client.
    ///
    /// # Errors
    ///
    /// If nothing is listening there or the program may not connect.
    pub async fn connect(path: &Path) -> io::Result<Self> {
        Ok(Self {
            stream: Rc::new(UnixStream::connect(path).await?),
            principal: Principal::Anonymous,
            offers: Roles(0),
        })
    }

    /// Sends one frame from this end.
    ///
    /// # Errors
    ///
    /// If the connection is broken.
    pub async fn send(&self, frame: &[u8], fds: &[OwnedFd]) -> io::Result<()> {
        send(&self.stream, frame, fds).await
    }

    /// Receives one frame at this end. `None` when the other side has closed.
    ///
    /// # Errors
    ///
    /// If the connection is broken or the frame doesn't fit `buf`.
    pub async fn recv(&self, buf: &mut [u8], fds: &mut FdSet) -> io::Result<Option<usize>> {
        recv(&self.stream, buf, fds).await
    }
}

/// The reading half of a [`UnixConnection`].
///
/// Buffers coalesced trailing frames from a single `recvmsg` so bursts of small frames avoid
/// per-frame `MSG_PEEK` + `FIONREAD` + `recvmsg` syscalls while single large frames land
/// directly in the caller's buffer with zero extra copy. On Linux `AF_UNIX` `SOCK_STREAM`,
/// `recvmsg` never crosses an `SCM_RIGHTS` boundary after copying bytes, so any coalesced bytes
/// past the first frame are guaranteed descriptor-free.
#[derive(Debug)]
pub struct UnixRead {
    stream: Rc<UnixStream>,
    pending: Vec<u8>,
    at: usize,
    end: usize,
}

/// Maximum bytes buffered when coalescing descriptor-free small-frame bursts on a Unix socket.
const UNIX_COALESCE_BUF: usize = 32 * 1024;
/// Frames at or above this size bypass coalescing and scatter-write directly into the socket.
const UNIX_LARGE_FRAME: usize = 4096;

/// The writing half of a [`UnixConnection`].
#[derive(Debug)]
pub struct UnixWrite {
    stream: Rc<UnixStream>,
    buf: Vec<u8>,
}

impl Connection for UnixConnection {
    type Read = UnixRead;
    type Write = UnixWrite;

    fn principal(&self) -> Principal {
        self.principal.clone()
    }

    fn offers(&self) -> Roles {
        self.offers
    }

    fn passes_descriptors(&self) -> bool {
        true
    }

    fn local(&self) -> bool {
        true
    }

    fn max_frame(&self) -> Option<u32> {
        None
    }

    fn split(self) -> (UnixRead, UnixWrite) {
        (
            UnixRead {
                stream: self.stream.clone(),
                pending: Vec::new(),
                at: 0,
                end: 0,
            },
            UnixWrite {
                stream: self.stream,
                buf: Vec::new(),
            },
        )
    }
}

impl FrameRead for UnixRead {
    async fn recv(&mut self, buf: &mut [u8], fds: &mut FdSet) -> io::Result<Option<usize>> {
        self.recv_buffered(buf, fds).await
    }
}

impl UnixWrite {
    async fn write_all_slices(&self, slices: &[&[u8]]) -> io::Result<()> {
        let mut iov = [IoSlice::new(&[]); 3];
        let count = slices.len();
        for (slot, slice) in iov.iter_mut().zip(slices.iter()) {
            *slot = IoSlice::new(slice);
        }
        let mut active = &mut iov[..count];
        IoSlice::advance_slices(&mut active, 0);
        while !active.is_empty() {
            self.stream.writable().await?;
            match self.stream.try_write_vectored(active) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => IoSlice::advance_slices(&mut active, n),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn flush_buf(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let mut done = 0;
        while done < self.buf.len() {
            self.stream.writable().await?;
            match self.stream.try_write(&self.buf[done..]) {
                Ok(0) => {
                    self.buf.clear();
                    return Err(io::ErrorKind::WriteZero.into());
                }
                Ok(n) => done += n,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => {
                    self.buf.clear();
                    return Err(error);
                }
            }
        }
        self.buf.clear();
        Ok(())
    }
}

impl FrameWrite for UnixWrite {
    async fn send(&mut self, frame: &[u8], fds: &[OwnedFd]) -> io::Result<()> {
        self.send_more(frame, fds, false).await
    }

    async fn send_more(&mut self, frame: &[u8], fds: &[OwnedFd], more: bool) -> io::Result<()> {
        if !fds.is_empty() {
            self.flush_buf().await?;
            return send(&self.stream, frame, fds).await;
        }
        let Ok(frame_len) = u32::try_from(frame.len()) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "frame too large",
            ));
        };
        let header = frame_len.to_le_bytes();
        let total = HEADER_LEN + frame.len();
        // Large descriptor-free frames scatter-write with zero copy, flushing any buffered burst
        // in the same `writev` syscall.
        if frame.len() >= UNIX_LARGE_FRAME || (!more && self.buf.is_empty()) {
            let res = if self.buf.is_empty() {
                self.write_all_slices(&[&header, frame]).await
            } else {
                self.write_all_slices(&[&self.buf, &header, frame]).await
            };
            self.buf.clear();
            return res;
        }
        if !self.buf.is_empty() && self.buf.len() + total > UNIX_COALESCE_BUF {
            self.flush_buf().await?;
        }
        self.buf.extend_from_slice(&header);
        self.buf.extend_from_slice(frame);
        if !more || self.buf.len() >= UNIX_COALESCE_BUF {
            self.flush_buf().await?;
        }
        Ok(())
    }
}

/// Single non-blocking `recvmsg` with `MSG_CMSG_CLOEXEC`, collecting any `SCM_RIGHTS` fds.
fn recvmsg_once(
    stream: &UnixStream,
    iov: &mut [IoSliceMut<'_>],
    fds: &mut FdSet,
) -> io::Result<usize> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_FDS))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let flags = RecvFlags::DONTWAIT | RecvFlags::CMSG_CLOEXEC;
    let res = stream.try_io(Interest::READABLE, || {
        recvmsg(stream.as_fd(), iov, &mut control, flags).map_err(io::Error::from)
    });
    let msg = match res {
        Ok(msg) => msg,
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut overflow = false;
    for cmsg in control.drain() {
        if let RecvAncillaryMessage::ScmRights(iter) = cmsg {
            for fd in iter {
                if !fds.push(fd) {
                    overflow = true;
                }
            }
        }
    }
    if msg.flags.contains(ReturnFlags::CTRUNC) || overflow {
        *fds = FdSet::default();
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "more descriptors than allowed",
        ));
    }
    Ok(msg.bytes)
}

impl UnixRead {
    fn save_pending(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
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
        let needed = self.end + bytes.len();
        if self.pending.len() < needed {
            let alloc = needed.next_power_of_two().max(8192);
            self.pending.resize(alloc, 0);
        }
        self.pending[self.end..needed].copy_from_slice(bytes);
        self.end = needed;
    }

    async fn read_exact_into(&self, dst: &mut [u8], fds: &mut FdSet) -> io::Result<bool> {
        let mut got = 0;
        while got < dst.len() {
            self.stream.ready(Interest::READABLE).await?;
            let mut iov = [IoSliceMut::new(&mut dst[got..])];
            match recvmsg_once(&self.stream, &mut iov, fds) {
                Ok(0) => return Ok(false),
                Ok(n) => got += n,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error),
            }
        }
        Ok(true)
    }

    async fn recv_buffered(
        &mut self,
        buf: &mut [u8],
        fds: &mut FdSet,
    ) -> io::Result<Option<usize>> {
        if !fds.is_empty() {
            *fds = FdSet::default();
        }
        // Fast path 1: drain a complete frame already coalesced in `self.pending` (zero syscalls).
        let unread = self.end - self.at;
        if unread >= HEADER_LEN {
            let hdr: [u8; HEADER_LEN] = self.pending[self.at..self.at + HEADER_LEN]
                .try_into()
                .unwrap_or([0; HEADER_LEN]);
            let len = u32::from_le_bytes(hdr) as usize;
            if len > buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a frame larger than the buffer",
                ));
            }
            if unread >= HEADER_LEN + len {
                let body_start = self.at + HEADER_LEN;
                buf[..len].copy_from_slice(&self.pending[body_start..body_start + len]);
                self.at = body_start + len;
                if self.at == self.end {
                    self.at = 0;
                    self.end = 0;
                }
                return Ok(Some(len));
            }
            // Partial frame in `pending`: copy its prefix straight into `buf`, then read exact
            // remaining bytes so we never cross into the next frame's `SCM_RIGHTS`.
            let have = unread - HEADER_LEN;
            buf[..have].copy_from_slice(&self.pending[self.at + HEADER_LEN..self.end]);
            self.at = 0;
            self.end = 0;
            if !self.read_exact_into(&mut buf[have..len], fds).await? {
                return Ok(closed_inside_a_frame());
            }
            return Ok(Some(len));
        }

        // Fast path 2: `pending` has 0..3 header bytes. Read `[hdr[unread..], buf[..]]` in ONE
        // `recvmsg` syscall! Single frames land zero-copy in `buf`, while bursts coalesce into
        // `pending` for zero-syscall draining on subsequent calls.
        let mut hdr = [0_u8; HEADER_LEN];
        let mut hdr_have = unread;
        if hdr_have > 0 {
            hdr[..hdr_have].copy_from_slice(&self.pending[self.at..self.end]);
            self.at = 0;
            self.end = 0;
        }
        loop {
            self.stream.ready(Interest::READABLE).await?;
            let got = {
                let mut iov = [IoSliceMut::new(&mut hdr[hdr_have..]), IoSliceMut::new(buf)];
                match recvmsg_once(&self.stream, &mut iov, fds) {
                    Ok(0) => {
                        return Ok(if hdr_have > 0 {
                            closed_inside_a_frame()
                        } else {
                            None
                        });
                    }
                    Ok(n) => n,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(error) => return Err(error),
                }
            };
            let hdr_need = HEADER_LEN - hdr_have;
            if got < hdr_need {
                hdr_have += got;
                continue;
            }
            let body_got = got - hdr_need;
            let len = u32::from_le_bytes(hdr) as usize;
            if len > buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a frame larger than the buffer",
                ));
            }
            if body_got >= len {
                if body_got > len {
                    self.save_pending(&buf[len..body_got]);
                }
                return Ok(Some(len));
            }
            // Partial body: `buf[..body_got]` already holds the prefix; read exact remainder.
            if !self.read_exact_into(&mut buf[body_got..len], fds).await? {
                return Ok(closed_inside_a_frame());
            }
            return Ok(Some(len));
        }
    }
}

async fn recv(stream: &UnixStream, buf: &mut [u8], fds: &mut FdSet) -> io::Result<Option<usize>> {
    loop {
        let ready = stream.ready(Interest::READABLE).await?;
        // A frame that is only partly here stays queued and counts as "would block", which
        // makes tokio wait for more of it.
        let received = stream.try_io(Interest::READABLE, || {
            match shm_fdpass::recv(stream.as_fd(), buf, MAX_FDS, true) {
                Err(RecvError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    Err(error)
                }
                other => Ok(other),
            }
        });
        match received {
            // The peer has hung up with only part of a frame here: the rest can never come,
            // and the socket stays readable, so waiting for it would spin. It is the peer
            // closing, as a program that dies mid-send does. shm-fdpass says so itself
            // (`ShortRead`, below); before its 98fbe0c2 it said "would block" for ever.
            Err(error) if error.kind() == io::ErrorKind::WouldBlock && ready.is_read_closed() => {
                return Ok(closed_inside_a_frame());
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
            Ok(Ok(None)) => return Ok(None),
            Ok(Ok(Some(received))) => {
                *fds = received.fds;
                return Ok(Some(received.len));
            }
            // The peer went away with frames it had not read: on a Unix socket that is a reset,
            // and it is still the peer closing.
            Ok(Err(RecvError::Io(error))) if error.kind() == io::ErrorKind::ConnectionReset => {
                return Ok(None);
            }
            Ok(Err(RecvError::Io(error))) => return Err(error),
            Ok(Err(RecvError::ShortRead)) => return Ok(closed_inside_a_frame()),
            Ok(Err(error)) => {
                let why = match error {
                    RecvError::TooLarge { .. } => "a frame larger than the buffer",
                    RecvError::TruncatedControl => "more descriptors than allowed",
                    _ => "a malformed control message",
                };
                return Err(io::Error::new(io::ErrorKind::InvalidData, why));
            }
        }
    }
}

/// A peer that hung up with part of a frame sent has closed, and the part is dropped: said, so a
/// message cut off is never lost unseen.
fn closed_inside_a_frame() -> Option<usize> {
    tracing::warn!("a connection closed inside a frame: the part of it sent is dropped");
    None
}

async fn send(stream: &UnixStream, frame: &[u8], fds: &[OwnedFd]) -> io::Result<()> {
    if fds.len() > MAX_FDS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many descriptors",
        ));
    }
    let mut borrowed_buf = [stream.as_fd(); MAX_FDS];
    let borrowed: &[_] = if fds.is_empty() {
        &[]
    } else {
        for (slot, fd) in borrowed_buf.iter_mut().zip(fds) {
            *slot = fd.as_fd();
        }
        &borrowed_buf[..fds.len()]
    };
    let sent = loop {
        stream.writable().await?;
        let sent = stream.try_io(Interest::WRITABLE, || {
            match shm_fdpass::send(stream.as_fd(), &[frame], borrowed, true) {
                Err(SendError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    Err(error)
                }
                other => Ok(other),
            }
        });
        match sent {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
            Ok(Ok(())) => return Ok(()),
            Ok(Err(SendError::ShortWrite { sent, .. })) => break sent,
            Ok(Err(SendError::Io(error))) => return Err(error),
            Ok(Err(SendError::TooLarge)) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "frame too large",
                ));
            }
        }
    };
    // The socket took the first part of the frame, descriptors included. The rest follows as
    // plain bytes, so a reader that is a little behind is not cut off for it.
    let header = (frame.len() as u32).to_le_bytes();
    let mut done = sent;
    while done < HEADER_LEN + frame.len() {
        stream.writable().await?;
        let res = if done < HEADER_LEN {
            stream.try_write_vectored(&[IoSlice::new(&header[done..]), IoSlice::new(frame)])
        } else {
            stream.try_write(&frame[done - HEADER_LEN..])
        };
        match res {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(wrote) => done += wrote,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orion_scratch::Scratch;

    /// A path no socket can be at is refused with words before anything is touched.
    #[test]
    fn a_path_too_long_is_refused_with_its_length_before_anything_is_touched() {
        let dir = Scratch::new("unix-long");
        let name = "s".repeat(SOCKET_PATH_MAX + 1 - dir.as_os_str().len() - 1);
        let path = dir.join(name);
        assert_eq!(path.as_os_str().len(), SOCKET_PATH_MAX + 1);
        run(async {
            let error = UnixCarrier::bind(&path, Some(0o660), &[]).expect_err("too long");
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            let words = error.to_string();
            assert!(
                words.contains(&path.display().to_string())
                    && words.contains(&format!("{} bytes", SOCKET_PATH_MAX + 1))
                    && words.contains("108"),
                "{words}"
            );
        });
        assert!(!path.exists(), "something was made at the path");
        // One byte shorter is a socket.
        let fits = dir.join("s".repeat(SOCKET_PATH_MAX - dir.as_os_str().len() - 1));
        run(async {
            UnixCarrier::bind(&fits, None, &[]).expect("fits");
        });
        let _ = std::fs::remove_dir_all(dir);
    }

    fn run(test: impl Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(test);
    }

    /// A peer killed with frames it never read resets the socket. That reads as the peer
    /// closing, not as a broken frame.
    #[test]
    fn a_peer_gone_with_frames_unread_reads_as_closed() {
        run(async {
            let (ours, theirs) = UnixStream::pair().expect("pair");
            send(&ours, b"never read", &[]).await.expect("send");
            drop(theirs);
            let mut buf = [0_u8; 64];
            let mut fds = FdSet::default();
            let got = recv(&ours, &mut buf, &mut fds).await;
            assert!(matches!(got, Ok(None)), "{got:?}");
        });
    }

    /// A frame larger than the buffer is damage, and says what was wrong with it.
    #[test]
    fn a_frame_too_large_is_invalid_data_saying_so() {
        run(async {
            let (ours, theirs) = UnixStream::pair().expect("pair");
            theirs.try_write(&[200, 0, 0, 0, 1, 2]).expect("write");
            let mut buf = [0_u8; 64];
            let mut fds = FdSet::default();
            let error = recv(&ours, &mut buf, &mut fds)
                .await
                .expect_err("too large");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(error.to_string(), "a frame larger than the buffer");
        });
    }

    /// Any other failure of the socket keeps its own kind: reading from a listening socket is
    /// refused by the kernel as an invalid argument, not as damage.
    #[test]
    fn a_socket_failure_keeps_its_kind() {
        run(async {
            let dir = Scratch::new("unix-kind");
            let path = dir.join("s");
            let listener = std::os::unix::net::UnixListener::bind(&path).expect("bind");
            listener.set_nonblocking(true).expect("nonblocking");
            let listening = UnixStream::from_std(OwnedFd::from(listener).into()).expect("stream");
            // A waiting connection makes the listening socket readable.
            let _waiting = std::os::unix::net::UnixStream::connect(&path).expect("connect");
            let mut buf = [0_u8; 64];
            let mut fds = FdSet::default();
            let error = recv(&listening, &mut buf, &mut fds)
                .await
                .expect_err("listening");
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        });
    }
}
