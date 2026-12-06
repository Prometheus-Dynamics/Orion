//! A byte stream over a blocking reader and writer, each in a thread of its own.
//!
//! What has no descriptor tokio can wait on, a serial port on Windows above all, is still a
//! [`ByteStream`]: a thread sits in each blocking call and hands bytes across through a fixed
//! ring each way, so nothing is allocated once it runs. The reader's own call may wake now
//! and then (a port's read timeout) to see whether the stream was let go; a reader that blocks
//! for good ends when its source does, a hang-up or an error.
//!
//! Dropping the stream lets both threads go. Neither is waited for: each closes its half when
//! its call returns, the reader at its next timeout.

use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use tokio::sync::Notify;

use crate::carrier::ByteStream;

/// How many bytes each ring holds.
const RING: usize = 16 * 1024;
/// How many bytes a thread moves in one call.
const CHUNK: usize = 8192;

/// Bytes waiting in one direction, and how that direction ended.
struct Ring {
    bytes: Box<[u8]>,
    head: usize,
    len: usize,
    /// The direction is over: `None` for the end, or the error that ended it.
    ended: Option<Option<io::ErrorKind>>,
}

impl Ring {
    fn new() -> Self {
        Self {
            bytes: vec![0; RING].into_boxed_slice(),
            head: 0,
            len: 0,
            ended: None,
        }
    }

    fn room(&self) -> usize {
        RING - self.len
    }

    /// Puts as much of `from` as fits, and says how much.
    fn push(&mut self, from: &[u8]) -> usize {
        let n = from.len().min(self.room());
        if n == 0 {
            return 0;
        }
        let tail = (self.head + self.len) % RING;
        let first = (RING - tail).min(n);
        self.bytes[tail..tail + first].copy_from_slice(&from[..first]);
        let second = n - first;
        if second > 0 {
            self.bytes[..second].copy_from_slice(&from[first..n]);
        }
        self.len += n;
        n
    }

    /// Takes as much as fits in `into`, and says how much.
    fn take(&mut self, into: &mut [u8]) -> usize {
        let n = into.len().min(self.len);
        if n == 0 {
            return 0;
        }
        let first = (RING - self.head).min(n);
        into[..first].copy_from_slice(&self.bytes[self.head..self.head + first]);
        let second = n - first;
        if second > 0 {
            into[first..n].copy_from_slice(&self.bytes[..second]);
        }
        self.head = (self.head + n) % RING;
        self.len -= n;
        n
    }
}

struct Inner {
    rx: Mutex<Ring>,
    tx: Mutex<Ring>,
    /// Bytes arrived, or reading ended: for the async reader.
    readable: Notify,
    /// Room to write, or writing ended: for the async writer.
    writable: Notify,
    /// Room in the receive ring: for the reading thread.
    rx_room: Condvar,
    /// Bytes to send: for the writing thread.
    tx_bytes: Condvar,
    /// The stream was let go.
    stop: AtomicBool,
}

fn lock(ring: &Mutex<Ring>) -> MutexGuard<'_, Ring> {
    // A thread that panicked holding the lock left whole bytes behind: carry on with them.
    ring.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Whether a failed call is one to make again rather than the end.
fn again(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

/// A byte stream over a blocking reader and writer. See the module's notes.
pub struct ThreadedStream {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ThreadedStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ThreadedStream")
    }
}

impl ThreadedStream {
    /// A stream that reads from `reader` and writes to `writer`, usually two handles of one
    /// port, each in a thread named after `name`.
    ///
    /// # Errors
    ///
    /// If a thread can't be started.
    pub fn new(
        name: &str,
        reader: impl Read + Send + 'static,
        writer: impl Write + Send + 'static,
    ) -> io::Result<Self> {
        let inner = Arc::new(Inner {
            rx: Mutex::new(Ring::new()),
            tx: Mutex::new(Ring::new()),
            readable: Notify::new(),
            writable: Notify::new(),
            rx_room: Condvar::new(),
            tx_bytes: Condvar::new(),
            stop: AtomicBool::new(false),
        });
        let theirs = inner.clone();
        std::thread::Builder::new()
            .name(format!("{name} rx"))
            .spawn(move || read_thread(&theirs, reader))?;
        let theirs = inner.clone();
        if let Err(error) = std::thread::Builder::new()
            .name(format!("{name} tx"))
            .spawn(move || write_thread(&theirs, writer))
        {
            inner.stop.store(true, Ordering::Relaxed);
            inner.rx_room.notify_all();
            return Err(error);
        }
        Ok(Self { inner })
    }
}

impl Drop for ThreadedStream {
    fn drop(&mut self) {
        self.inner.stop.store(true, Ordering::Relaxed);
        // Under each lock, so a thread about to wait sees `stop` or is woken.
        drop(lock(&self.inner.rx));
        self.inner.rx_room.notify_all();
        drop(lock(&self.inner.tx));
        self.inner.tx_bytes.notify_all();
    }
}

fn read_thread(inner: &Inner, mut reader: impl Read) {
    let mut chunk = [0_u8; CHUNK];
    let ended = loop {
        let room = {
            let mut ring = lock(&inner.rx);
            while ring.room() == 0 && !inner.stop.load(Ordering::Relaxed) {
                ring = inner
                    .rx_room
                    .wait(ring)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            ring.room()
        };
        if inner.stop.load(Ordering::Relaxed) {
            return;
        }
        match reader.read(&mut chunk[..room.min(CHUNK)]) {
            Ok(0) => break None,
            Ok(n) => {
                lock(&inner.rx).push(&chunk[..n]);
                inner.readable.notify_one();
            }
            Err(error) if again(&error) => {}
            Err(error) => break Some(error.kind()),
        }
    };
    lock(&inner.rx).ended = Some(ended);
    inner.readable.notify_one();
}

fn write_thread(inner: &Inner, mut writer: impl Write) {
    let mut chunk = [0_u8; CHUNK];
    loop {
        let (n, drained) = {
            let mut ring = lock(&inner.tx);
            while ring.len == 0 && !inner.stop.load(Ordering::Relaxed) {
                ring = inner
                    .tx_bytes
                    .wait(ring)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            if inner.stop.load(Ordering::Relaxed) {
                return;
            }
            let n = ring.take(&mut chunk);
            (n, ring.len == 0)
        };
        inner.writable.notify_one();
        let mut sent = 0;
        while sent < n {
            if inner.stop.load(Ordering::Relaxed) {
                return;
            }
            match writer.write(&chunk[sent..n]) {
                Ok(0) => {
                    end_writing(inner, Some(io::ErrorKind::WriteZero));
                    return;
                }
                Ok(wrote) => sent += wrote,
                Err(error) if again(&error) => std::thread::yield_now(),
                Err(error) => {
                    end_writing(inner, Some(error.kind()));
                    return;
                }
            }
        }
        if drained {
            let _ = writer.flush();
        }
    }
}

fn end_writing(inner: &Inner, why: Option<io::ErrorKind>) {
    lock(&inner.tx).ended = Some(why);
    inner.writable.notify_one();
}

impl ByteStream for ThreadedStream {
    async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            {
                let mut ring = lock(&self.inner.rx);
                if ring.len > 0 {
                    let n = ring.take(buf);
                    drop(ring);
                    self.inner.rx_room.notify_one();
                    return Ok(n);
                }
                match ring.ended {
                    Some(None) => return Ok(0),
                    Some(Some(kind)) => return Err(kind.into()),
                    None => {}
                }
            }
            // One reader: a wake that came before this wait was kept as a permit.
            self.inner.readable.notified().await;
        }
    }

    async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            {
                let mut ring = lock(&self.inner.tx);
                if let Some(why) = ring.ended {
                    return Err(why.unwrap_or(io::ErrorKind::BrokenPipe).into());
                }
                if ring.room() > 0 {
                    let n = ring.push(bytes);
                    drop(ring);
                    self.inner.tx_bytes.notify_one();
                    return Ok(n);
                }
            }
            self.inner.writable.notified().await;
        }
    }
}
