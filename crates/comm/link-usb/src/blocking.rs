//! A byte stream over two descriptors that block, such as a gadget function's bulk endpoints,
//! which can't be waited on. A thread sits in each call, so nothing is polled, and the bytes
//! cross to the comm core's task through two buffers that are made once.
//!
//! **The host going away lets the endpoints go.** An endpoint whose host is unplugged, reset,
//! or unconfigured, or whose function is disabled or unbound, fails the call that was waiting
//! with `ESHUTDOWN` (or `EAGAIN`, or `EIO`). The gadget's function cannot be reset while anyone
//! holds its files, so waiting for the host never means holding them: the thread that hit it
//! closes its endpoint and stops the other, which closes its own, and the stream ends. The link
//! then waits for the next offer, which the holder makes once the function is bound and enabled
//! again. Any other error, or the end of a file, ends the stream the same way; [`verdict`] only
//! says which it was.
//!
//! **A reader let go hands on what it reads.** A call already waiting in `read` cannot be
//! taken back, only outlived. When the same endpoint is offered again while the old thread is
//! still in that call, it is the one the host's next bytes come to. So a
//! stream that is taken over is told what took it over ([`Blocking::hand_to`]): what it still
//! holds, and anything its thread reads after it was let go, goes to the stream that took
//! over, ahead of that stream's own bytes, in the order it came. Nothing the host sends is
//! lost to a stream nobody reads.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;
use tracing::{info, warn};

/// How many bytes wait in either direction before backpressure applies.
const BUFFER: usize = 64 * 1024;
/// Bulk OUT read buffer size (exact multiple of 64, 512, and 1024-byte USB packet sizes so
/// dwc2/dwc3 FunctionFS reads never risk `EOVERFLOW` on >8 KiB transfers).
const RX_CHUNK: usize = 16 * 1024;
/// Maximum bytes written in a single bulk IN `write_all` call (coalesces queued bursts into
/// fewer FunctionFS syscalls while staying a clean multiple of 512/1024-byte USB packets).
const TX_CHUNK: usize = 16 * 1024;
/// What an endpoint's error was. Either way the stream lets its endpoints go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// The host is away, or the function disabled or unbound: it comes back with a new offer.
    Down,
    /// The endpoint failed.
    End,
}

/// The one rule: `ESHUTDOWN`, `EAGAIN` and `EIO` are the host away, everything else a failure.
pub(crate) fn verdict(error: &io::Error) -> Verdict {
    use rustix::io::Errno;
    match error.raw_os_error() {
        Some(code)
            if [Errno::AGAIN, Errno::SHUTDOWN, Errno::IO]
                .iter()
                .any(|errno| errno.raw_os_error() == code) =>
        {
            Verdict::Down
        }
        _ => Verdict::End,
    }
}

/// Says why an endpoint let go.
fn tell(error: &io::Error) {
    match verdict(error) {
        Verdict::Down => info!(
            %error,
            "usb link: the host is away; the link lets its endpoints go and waits to be offered them again"
        ),
        Verdict::End => {
            warn!(%error, "usb link: the endpoint failed; the link lets its endpoints go")
        }
    }
}

/// The stream is over: its reader takes nothing more, its writer writes nothing more and lets
/// its endpoint go, and whoever waits on either is told. What was read and not taken is still
/// read first.
fn gone(shared: &Shared) {
    shared.stop_read.store(true, Ordering::Release);
    {
        let mut incoming = lock(&shared.incoming);
        incoming.closed = true;
        incoming.stop = true;
    }
    {
        let mut outgoing = lock(&shared.outgoing);
        outgoing.failed = true;
        outgoing.stop = true;
    }
    shared.arrived.notify_one();
    shared.room.notify_one();
    shared.work.notify_one();
    shared.written.notify_one();
}

#[derive(Default)]
struct Incoming {
    bytes: VecDeque<u8>,
    /// How many bytes at the front came from a stream this one took over: what those handed on
    /// later goes after them, and ahead of what this stream's own thread read.
    handed: usize,
    /// The descriptor reached its end or failed.
    closed: bool,
    /// Nobody wants the bytes any more.
    stop: bool,
}

#[derive(Default)]
struct Outgoing {
    bytes: VecDeque<u8>,
    failed: bool,
    stop: bool,
}

#[derive(Default)]
struct Shared {
    stop_read: AtomicBool,
    incoming: Mutex<Incoming>,
    /// Room was made in `incoming`, or it is time to stop.
    room: Condvar,
    /// Bytes arrived, or the descriptor closed.
    arrived: Notify,
    outgoing: Mutex<Outgoing>,
    /// There are bytes to write, or it is time to stop.
    work: Condvar,
    /// The bytes were written, or the descriptor failed.
    written: Notify,
    /// The stream that took this one over, which gets what this one reads from now on.
    next: Mutex<Option<Arc<Shared>>>,
}

/// Gives `bytes`, read by a stream that was let go, to the stream that took it over, or to the
/// one that took that over in turn. Nobody to give them to: the link is over, and they go too.
fn hand_on(from: &Shared, bytes: impl ExactSizeIterator<Item = u8>) {
    if bytes.len() == 0 {
        return;
    }
    let Some(mut to) = lock(&from.next).clone() else {
        return;
    };
    loop {
        let mut incoming = lock(&to.incoming);
        if incoming.stop {
            let next = lock(&to.next).clone();
            drop(incoming);
            match next {
                Some(next) => to = next,
                None => return,
            }
            continue;
        }
        let at = incoming.handed.min(incoming.bytes.len());
        let len = bytes.len();
        // After what was handed on before, ahead of this stream's own.
        let own: Vec<u8> = incoming.bytes.drain(at..).collect();
        incoming.bytes.extend(bytes);
        incoming.bytes.extend(own);
        incoming.handed = at + len;
        drop(incoming);
        to.arrived.notify_one();
        return;
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) struct Blocking(Arc<Shared>);

/// The reading thread: reads until the end or an error, then closes its endpoint (it owns
/// it) and stops the writer, so the stream holds none of them.
fn reading(mut read: impl Read, shared: &Shared) {
    let mut chunk = [0_u8; RX_CHUNK];
    loop {
        if shared.stop_read.load(Ordering::Acquire) {
            return;
        }
        let len = match read.read(&mut chunk) {
            Ok(len) => len,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => {
                tell(&error);
                gone(shared);
                return;
            }
        };
        let mut incoming = lock(&shared.incoming);
        while !incoming.stop && incoming.bytes.len() + len > BUFFER {
            incoming = shared
                .room
                .wait(incoming)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if incoming.stop {
            // Let go while it was reading: what it read is the host's, for whoever took over.
            // Handed on under this stream's lock, so it goes after what it still held.
            hand_on(shared, chunk[..len].iter().copied());
            return;
        }
        incoming.bytes.extend(&chunk[..len]);
        drop(incoming);
        if len == 0 {
            gone(shared);
            return;
        }
        shared.arrived.notify_one();
    }
}

/// The writing thread: drains queued outbound bytes in coalesced bulk chunks until stopped
/// or the endpoint fails, then closes its endpoint and stops the reader on failure.
fn writing(mut write: impl Write, shared: &Shared) {
    let mut mine = Vec::with_capacity(TX_CHUNK);
    loop {
        let drained = {
            let mut outgoing = lock(&shared.outgoing);
            while !outgoing.stop && outgoing.bytes.is_empty() {
                outgoing = shared
                    .work
                    .wait(outgoing)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if outgoing.stop {
                return;
            }
            let take = outgoing.bytes.len().min(TX_CHUNK);
            let (front, back) = outgoing.bytes.as_slices();
            let first = front.len().min(take);
            mine.extend_from_slice(&front[..first]);
            let second = take - first;
            if second > 0 {
                mine.extend_from_slice(&back[..second]);
            }
            outgoing.bytes.drain(..take);
            outgoing.bytes.is_empty()
        };
        // Wake any async writer waiting for ring space immediately so the next frame pipelines
        // while this bulk IN transfer is in flight.
        shared.written.notify_one();
        let result = write
            .write_all(&mine)
            .and_then(|()| if drained { write.flush() } else { Ok(()) });
        mine.clear();
        if let Err(error) = &result {
            tell(error);
            gone(shared);
            return;
        }
    }
}

impl Blocking {
    /// Starts a thread reading `read` and one writing `write`. Each closes its descriptor when
    /// it ends.
    pub(crate) fn start(
        read: impl Read + Send + 'static,
        write: impl Write + Send + 'static,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared::default());
        lock(&shared.incoming).bytes.reserve_exact(BUFFER);
        lock(&shared.outgoing).bytes.reserve_exact(BUFFER);

        let reader = shared.clone();
        std::thread::Builder::new()
            .name("orion-usb-read".into())
            .spawn(move || reading(read, &reader))?;
        let writer = shared.clone();
        std::thread::Builder::new()
            .name("orion-usb-write".into())
            .spawn(move || writing(write, &writer))?;
        Ok(Self(shared))
    }
    pub(crate) async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            {
                let mut incoming = lock(&self.0.incoming);
                if !incoming.bytes.is_empty() {
                    let (front, back) = incoming.bytes.as_slices();
                    let first = front.len().min(buf.len());
                    buf[..first].copy_from_slice(&front[..first]);
                    let second = back.len().min(buf.len() - first);
                    buf[first..first + second].copy_from_slice(&back[..second]);
                    let len = first + second;
                    incoming.bytes.drain(..len);
                    incoming.handed = incoming.handed.saturating_sub(len);
                    drop(incoming);
                    self.0.room.notify_one();
                    return Ok(len);
                }
                if incoming.closed {
                    return Ok(0);
                }
            }
            self.0.arrived.notified().await;
        }
    }

    pub(crate) async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        loop {
            {
                let mut outgoing = lock(&self.0.outgoing);
                if outgoing.failed {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
                let room = BUFFER.saturating_sub(outgoing.bytes.len());
                if room > 0 {
                    let len = bytes.len().min(room);
                    outgoing.bytes.extend(&bytes[..len]);
                    drop(outgoing);
                    self.0.work.notify_one();
                    return Ok(len);
                }
            }
            self.0.written.notified().await;
        }
    }
}

/// A stream's reading side, kept by its link to say what took the stream over.
pub(crate) struct Reader(Arc<Shared>);

impl Reader {
    /// `next` takes this stream over: what this one still holds when it is let go, and what
    /// its thread reads after, are `next`'s.
    pub(crate) fn hand_to(&self, next: &Self) {
        *lock(&self.0.next) = Some(next.0.clone());
    }
}

impl Blocking {
    pub(crate) fn reader(&self) -> Reader {
        Reader(self.0.clone())
    }
}

impl Drop for Blocking {
    fn drop(&mut self) {
        // The writing thread ends now. The reading one ends when its call returns: a blocked
        // read cannot be taken back, only outlived, and its descriptor closes with it. What
        // was read and not taken goes to whoever took over, under the lock the thread hands
        // on under, so it stays ahead of anything the thread reads after.
        self.0.stop_read.store(true, Ordering::Release);
        {
            let mut incoming = lock(&self.0.incoming);
            incoming.stop = true;
            let held = std::mem::take(&mut incoming.bytes);
            hand_on(&self.0, held.into_iter());
        }
        lock(&self.0.outgoing).stop = true;
        self.0.room.notify_one();
        self.0.work.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use super::*;

    fn os(errno: rustix::io::Errno) -> io::Error {
        io::Error::from_raw_os_error(errno.raw_os_error())
    }

    /// An endpoint that answers from a script, and says when it was let go.
    struct Script {
        steps: VecDeque<io::Result<Vec<u8>>>,
        written: Arc<Mutex<Vec<u8>>>,
        closed: Arc<AtomicBool>,
    }

    impl Script {
        fn new(steps: Vec<io::Result<Vec<u8>>>) -> (Self, Arc<Mutex<Vec<u8>>>, Arc<AtomicBool>) {
            let (written, closed) = (Arc::default(), Arc::new(AtomicBool::new(false)));
            let script = Self {
                steps: steps.into(),
                written: Arc::clone(&written),
                closed: Arc::clone(&closed),
            };
            (script, written, closed)
        }

        fn step(&mut self) -> io::Result<Vec<u8>> {
            // A script that has run out waits, as an endpoint with nothing to say does.
            self.steps.pop_front().unwrap_or_else(|| {
                std::thread::sleep(Duration::from_secs(3600));
                Ok(Vec::new())
            })
        }
    }

    impl Read for Script {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let bytes = self.step()?;
            buf[..bytes.len()].copy_from_slice(&bytes);
            Ok(bytes.len())
        }
    }

    impl Write for Script {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.step()?;
            lock(&self.written).extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Drop for Script {
        fn drop(&mut self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    fn run(test: impl Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(test);
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        for _ in 0..1000 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("never happened: {what}");
    }

    #[test]
    fn the_host_away_is_told_from_a_failure() {
        use rustix::io::Errno;
        for down in [Errno::SHUTDOWN, Errno::AGAIN, Errno::IO] {
            assert_eq!(verdict(&os(down)), Verdict::Down, "{down:?}");
        }
        for end in [Errno::BADMSG, Errno::NODEV, Errno::PIPE, Errno::BADF] {
            assert_eq!(verdict(&os(end)), Verdict::End, "{end:?}");
        }
        assert_eq!(verdict(&io::Error::other("no code")), Verdict::End);
    }

    /// The most a host away may take for both endpoints to be closed: their threads are woken
    /// at once, and this is far above what that takes.
    const LET_GO: Duration = Duration::from_secs(2);

    async fn closed_within(what: &str, closed: &AtomicBool) {
        let since = Instant::now();
        while !closed.load(Ordering::SeqCst) {
            assert!(
                since.elapsed() < LET_GO,
                "{what} still held after {LET_GO:?}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    #[test]
    fn the_host_away_on_a_read_lets_both_endpoints_go_and_ends_the_stream() {
        use rustix::io::Errno;
        for away in [Errno::SHUTDOWN, Errno::IO, Errno::AGAIN] {
            run(async {
                let (read, _, read_closed) =
                    Script::new(vec![Ok(b"before".to_vec()), Err(os(away))]);
                let (write, _, write_closed) = Script::new(Vec::new());
                let link = Blocking::start(read, write).expect("start");
                let mut got = Vec::new();
                let mut buf = [0_u8; 64];
                loop {
                    let len = link.read(&mut buf).await.expect("read");
                    if len == 0 {
                        break;
                    }
                    got.extend_from_slice(&buf[..len]);
                }
                // What came before is read, then the end; and the link, still held here,
                // holds neither endpoint.
                assert_eq!(got, b"before", "{away:?}");
                closed_within("the endpoint read", &read_closed).await;
                closed_within("the endpoint written", &write_closed).await;
                assert!(link.write(b"after").await.is_err(), "{away:?}");
            });
        }
    }

    #[test]
    fn the_host_away_on_a_write_lets_it_go_and_ends_the_stream_at_once() {
        use rustix::io::Errno;
        run(async {
            let (host, endpoint) = std::sync::mpsc::channel::<Vec<u8>>();
            let (write, written, write_closed) =
                Script::new(vec![Ok(Vec::new()), Err(os(Errno::SHUTDOWN))]);
            let link = Blocking::start(Gated(endpoint), write).expect("start");
            assert_eq!(link.write(b"one").await.expect("written"), 3);
            until("first write reaches endpoint", || {
                lock(&written).as_slice() == b"one"
            })
            .await;
            let _ = link.write(b"lost").await;
            closed_within("the endpoint written", &write_closed).await;
            assert!(link.write(b"after").await.is_err());
            assert_eq!(&*lock(&written), b"one");
            // The stream is over though its reader is still in a read, which only the endpoint
            // can end (a function disabled ends it too); then that endpoint closes as well.
            let mut buf = [0_u8; 8];
            assert_eq!(link.read(&mut buf).await.expect("read"), 0);
            drop(host);
        });
    }

    /// An endpoint whose reads wait for the test to give them bytes, as a host's do. Its
    /// sender dropped is the end.
    struct Gated(std::sync::mpsc::Receiver<Vec<u8>>);

    impl Read for Gated {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            Ok(self.0.recv().map_or(0, |bytes| {
                buf[..bytes.len()].copy_from_slice(&bytes);
                bytes.len()
            }))
        }
    }

    #[test]
    fn a_reader_let_go_inside_a_read_hands_what_it_reads_to_the_stream_that_took_over() {
        run(async {
            let (old_host, old_endpoint) = std::sync::mpsc::channel();
            let (new_host, new_endpoint) = std::sync::mpsc::channel();
            let old = Blocking::start(Gated(old_endpoint), Script::new(Vec::new()).0).expect("old");
            let next =
                Blocking::start(Gated(new_endpoint), Script::new(Vec::new()).0).expect("next");
            // The old stream has read something nobody took.
            old_host.send(b"he".to_vec()).expect("send");
            until("the old stream holds it", || {
                lock(&old.0.incoming).bytes.len() == 2
            })
            .await;

            // The same endpoint is offered again. The new stream takes over while the old
            // thread is still waiting in its read, which cannot be taken back.
            old.reader().hand_to(&next.reader());
            drop(old);
            until("what it held is handed on", || {
                lock(&next.0.incoming).bytes.len() == 2
            })
            .await;
            // The new thread reads what came after...
            new_host.send(b" after".to_vec()).expect("send");
            until("the new stream reads", || {
                lock(&next.0.incoming).bytes.len() == 8
            })
            .await;
            // ...and the host's bytes that came before it land on the old thread, which hands
            // them on, after what it held and ahead of the new thread's.
            old_host.send(b"llo".to_vec()).expect("send");
            until("the old thread hands them on", || {
                lock(&next.0.incoming).bytes.len() == 11
            })
            .await;
            let mut buf = [0_u8; 64];
            let len = next.read(&mut buf).await.expect("read");
            assert_eq!(&buf[..len], b"hello after");
        });
    }

    #[test]
    fn large_write_fits_in_one_chunk_and_read_copies_across_ring_wrap() {
        run(async {
            let (tx_in, rx_in) = std::sync::mpsc::channel();
            let (write, written, _) = Script::new(vec![Ok(Vec::new())]);
            let link = Blocking::start(Gated(rx_in), write).expect("start");

            // A full MAX_FRAME COBS-encoded frame (8227 bytes) must cross Blocking::write in one
            // call instead of splitting across multiple round-trips.
            let big: Vec<u8> = (0..8227_u32).map(|i| (i * 37 + 11) as u8).collect();
            assert_eq!(link.write(&big).await.expect("write"), big.len());
            until("big frame written", || lock(&written).len() == big.len()).await;
            assert_eq!(&*lock(&written), &big);

            // Push enough bytes through the 64 KiB VecDeque to force wraparound past the end of
            // its ring buffer, then verify bulk two-slice copy preserves every byte in order.
            let mut expected = Vec::new();
            let mut got = Vec::new();
            let mut scratch = [0_u8; 5000];
            for round in 0..20_u8 {
                let block: Vec<u8> = (0..4096_u32)
                    .map(|i| (i as u8).wrapping_add(round))
                    .collect();
                expected.extend_from_slice(&block);
                tx_in.send(block).expect("send");
                while got.len() < expected.len() {
                    let n = link.read(&mut scratch).await.expect("read");
                    assert!(n > 0);
                    got.extend_from_slice(&scratch[..n]);
                }
            }
            assert_eq!(got, expected);
        });
    }

    #[test]
    fn burst_writes_pipeline_and_coalesce_across_slow_endpoint() {
        struct GatedWrite {
            gate: std::sync::mpsc::Receiver<()>,
            first_seen: Arc<AtomicBool>,
            calls: Arc<Mutex<Vec<usize>>>,
            total: Arc<Mutex<Vec<u8>>>,
        }
        impl Write for GatedWrite {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if !self.first_seen.swap(true, Ordering::SeqCst) {
                    let _ = self.gate.recv();
                }
                lock(&self.calls).push(buf.len());
                lock(&self.total).extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        run(async {
            let (_tx_in, rx_in) = std::sync::mpsc::channel();
            let (release, gate) = std::sync::mpsc::channel();
            let first_seen = Arc::new(AtomicBool::new(false));
            let calls = Arc::new(Mutex::new(Vec::new()));
            let total = Arc::new(Mutex::new(Vec::new()));
            let writer = GatedWrite {
                gate,
                first_seen: Arc::clone(&first_seen),
                calls: Arc::clone(&calls),
                total: Arc::clone(&total),
            };
            let link = Blocking::start(Gated(rx_in), writer).expect("start");

            // First write parks the background thread inside write() on `gate`.
            let chunk = vec![0x5A_u8; 4096];
            assert_eq!(link.write(&chunk).await.expect("w0"), 4096);
            until("writer parked on first write", || {
                first_seen.load(Ordering::SeqCst)
            })
            .await;

            // Pipelining: 4 more 4 KiB frames must return immediately while the endpoint is busy.
            for _ in 0..4 {
                let n = tokio::time::timeout(Duration::from_millis(200), link.write(&chunk))
                    .await
                    .expect("pipelined write must not stall behind in-flight endpoint call")
                    .expect("write");
                assert_eq!(n, 4096);
            }
            release.send(()).expect("release");
            until("all 5 chunks written", || lock(&total).len() == 5 * 4096).await;

            // The 4 queued 4 KiB frames coalesce into one 16 KiB write (2 total calls, not 5).
            let got_calls = lock(&calls).clone();
            assert!(
                got_calls.len() <= 2,
                "expected queued burst to coalesce into <= 2 writes, got {got_calls:?}"
            );
        });
    }
}
