//! What the device tests share: the device's end of a pseudo-terminal, a board directory,
//! node logic in a thread, and waiting for something to be true.

#![allow(dead_code)]

use std::fmt;
use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use embedded_io::{
    Error as EmbeddedIoError, ErrorKind as IoErrorKind, ErrorType, Read as ERead, ReadReady,
    Write as EWrite,
};
use orion_node_app::{Node, NodeSettings};
use orion_scratch::Scratch;
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use tokio::sync::oneshot;

/// A pseudo-terminal: the device's end, and the path of the end the board opens.
pub fn pty() -> (File, PathBuf) {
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

pub fn dir(name: &str) -> Scratch {
    Scratch::new(&format!("device-{name}"))
}

pub fn settings(dir: &Path) -> NodeSettings {
    let mut source = orion_config::Source::parse("", []).expect("no settings");
    let mut settings = NodeSettings::from_source(&mut source).expect("defaults");
    settings.config.socket = dir.join("orion.sock");
    settings.config.state_dir = dir.join("state");
    settings.files_dir = dir.join("files");
    settings.audit = Some(orion_audit::AuditConfig::new(&dir.join("state/audit.log")));
    settings.config.node_name = "board".parse().expect("name");
    settings
}

/// Node logic in a thread of its own, until dropped.
pub struct Logic {
    kill: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Logic {
    pub fn start(settings: NodeSettings) -> Self {
        let (kill, killed) = oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async move {
                let mut node = Node::load(settings).expect("node logic starts");
                tokio::select! {
                    () = node.run(std::future::pending()) => {}
                    _ = killed => {}
                }
            });
        });
        Self {
            kill: Some(kill),
            thread: Some(thread),
        }
    }
}

impl Drop for Logic {
    fn drop(&mut self) {
        if let (Some(kill), Some(thread)) = (self.kill.take(), self.thread.take()) {
            let _ = kill.send(());
            let _ = thread.join();
        }
    }
}

pub fn until<T>(what: &str, mut done: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(value) = done() {
            return value;
        }
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Debug)]
pub struct IoErr(pub std::io::Error);

impl fmt::Display for IoErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for IoErr {}

impl EmbeddedIoError for IoErr {
    fn kind(&self) -> IoErrorKind {
        match self.0.kind() {
            ErrorKind::TimedOut => IoErrorKind::TimedOut,
            ErrorKind::Interrupted => IoErrorKind::Interrupted,
            ErrorKind::BrokenPipe => IoErrorKind::BrokenPipe,
            ErrorKind::ConnectionReset => IoErrorKind::ConnectionReset,
            ErrorKind::WriteZero => IoErrorKind::WriteZero,
            _ => IoErrorKind::Other,
        }
    }
}

/// Non-blocking TCP stream adapted to `embedded-io` for `SocketPort` tests.
pub struct PollTcp(TcpStream);

impl PollTcp {
    pub fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("tcp connect");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_nonblocking(true).expect("nonblocking");
        Self(stream)
    }
}

impl ErrorType for PollTcp {
    type Error = IoErr;
}

impl ReadReady for PollTcp {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        let mut peek = [0_u8; 1];
        match self.0.peek(&mut peek) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for PollTcp {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        loop {
            match self.0.read(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }
}

impl EWrite for PollTcp {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.0.write(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.0.flush().map_err(IoErr)
    }
}

/// Non-blocking pseudo-terminal adapted to `embedded-io` for `StreamPort` tests.
pub struct PollPty {
    file: File,
    pending: Option<u8>,
}

impl PollPty {
    pub fn new(file: File) -> Self {
        Self {
            file,
            pending: None,
        }
    }
}

impl ErrorType for PollPty {
    type Error = IoErr;
}

impl ReadReady for PollPty {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        if self.pending.is_some() {
            return Ok(true);
        }
        let mut byte = [0_u8; 1];
        match self.file.read(&mut byte) {
            Ok(0) => Ok(true),
            Ok(_) => {
                self.pending = Some(byte[0]);
                Ok(true)
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) => Ok(true),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for PollPty {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut off = 0;
        if let Some(byte) = self.pending.take() {
            buf[0] = byte;
            off = 1;
        }
        match self.file.read(&mut buf[off..]) {
            Ok(n) => Ok(off + n),
            Err(e) if e.kind() == ErrorKind::WouldBlock && off > 0 => Ok(off),
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) => Ok(off),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl EWrite for PollPty {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.file.write(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}
