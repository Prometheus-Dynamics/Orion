//! High-throughput multi-chunk binary streaming end to end across both `SocketPort` (`orion+tcp`)
//! and `StreamPort` (PTY / `StreamCarrier`) through a real comm core (`Broker`, `BrokerProxy`,
//! shared-memory ring, and local `Orion` subscriber).

use std::fmt;
use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use embedded_io::{
    Error as EmbeddedIoError, ErrorKind as IoErrorKind, ErrorType, Read as ERead, ReadReady,
    Write as EWrite,
};
use orion::topics::{FieldId, Next};
use orion::{Address, Orion};
use orion_device_core::{DeviceConfig, SocketPort, StreamPort};
use orion_device_topics::{Field, FieldType, TopicSpec, Topics};
use orion_stubs::{Board, Options};

use crate::common::{dir, pty};

const CHUNK_HDR_LEN: usize = 40;
const CHUNK_BODY_LEN: usize = 4096;
const CHUNK_LEN: usize = CHUNK_HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_FRAME: usize = 15;
const DEVICE_TX: usize = 4200;
const DEVICE_RX: usize = 4200;

static STREAM_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: "mcu.chunks",
    fields: &[Field::new("chunk", FieldType::Bytes, "")],
    history: 512,
    expiry_ms: 0,
    max_payload: CHUNK_LEN as u32,
}];

#[derive(Debug)]
struct IoErr(std::io::Error);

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

struct CountingTcp {
    stream: TcpStream,
    writes: usize,
    flushes: usize,
}

impl CountingTcp {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("tcp connect");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_nonblocking(true).expect("nonblocking");
        Self {
            stream,
            writes: 0,
            flushes: 0,
        }
    }
}

impl ErrorType for CountingTcp {
    type Error = IoErr;
}

impl ReadReady for CountingTcp {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        let mut peek = [0_u8; 1];
        match self.stream.peek(&mut peek) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for CountingTcp {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        loop {
            match self.stream.read(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }
}

impl EWrite for CountingTcp {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.stream.write(buf) {
                Ok(n) => {
                    self.writes += 1;
                    return Ok(n);
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.flushes += 1;
        self.stream.flush().map_err(IoErr)
    }
}

struct CountingPty {
    file: File,
    pending: Option<u8>,
    writes: usize,
    flushes: usize,
}

impl CountingPty {
    fn new(file: File) -> Self {
        Self {
            file,
            pending: None,
            writes: 0,
            flushes: 0,
        }
    }
}

impl ErrorType for CountingPty {
    type Error = IoErr;
}

impl ReadReady for CountingPty {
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

impl ERead for CountingPty {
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

impl EWrite for CountingPty {
    fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        loop {
            match self.file.write(buf) {
                Ok(n) => {
                    self.writes += 1;
                    return Ok(n);
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => return Err(IoErr(e)),
            }
        }
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        self.flushes += 1;
        Ok(())
    }
}

fn fill_chunk_hdr(frame_idx: u32, chunk_idx: u32, out: &mut [u8; CHUNK_HDR_LEN]) {
    out.fill(0);
    out[0..4].copy_from_slice(b"CHK1");
    out[4..8].copy_from_slice(&frame_idx.to_le_bytes());
    out[8..12].copy_from_slice(&chunk_idx.to_le_bytes());
    out[12..16].copy_from_slice(&(CHUNK_BODY_LEN as u32).to_le_bytes());
}

fn fill_body_pattern() -> [u8; CHUNK_BODY_LEN] {
    let mut body = [0_u8; CHUNK_BODY_LEN];
    for (i, b) in body.iter_mut().enumerate() {
        *b = if i % 16 == 0 {
            0
        } else {
            ((i * 31 + 17) & 0xFF) as u8
        };
    }
    body
}

struct BurstReport {
    elapsed: Duration,
    dev_elapsed: Duration,
    writes: usize,
    flushes: usize,
    got: usize,
    skipped: u64,
}

fn run_tcp_burst(name: &str, frames: usize, use_burst: bool, verify_bytes: bool) -> BurstReport {
    let body = fill_body_pattern();
    let total_chunks = frames * CHUNKS_PER_FRAME;
    let board = Board::start(name);
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "host").expect("connect");
    let mut sub = host.subscribe("mcu.chunks").expect("subscribe");
    let addr = board.network();
    let go = Arc::new(AtomicBool::new(false));
    let go_dev = go.clone();
    let done = Arc::new(AtomicBool::new(false));
    let done_dev = done.clone();
    let flushes_out = Arc::new(AtomicUsize::new(0));
    let writes_out = Arc::new(AtomicUsize::new(0));
    let dev_us_out = Arc::new(AtomicUsize::new(0));
    let flushes_dev = flushes_out.clone();
    let writes_dev = writes_out.clone();
    let dev_us_dev = dev_us_out.clone();

    let dev = std::thread::spawn(move || {
        let mut port = SocketPort::<CountingTcp, DEVICE_RX, DEVICE_TX>::client(
            CountingTcp::connect(addr),
            "net-stream",
        );
        let mut topics = Topics::new(&STREAM_TOPICS);
        let started = Instant::now();
        let mut hdr = [0_u8; CHUNK_HDR_LEN];
        while !go_dev.load(Ordering::Acquire) {
            let now = started.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                topics.handle(frame);
            });
            port.poll_and_write(now, |link, t| topics.poll(link, t))
                .expect("handshake write");
            if topics.subscribers(0) > 0 {
                fill_chunk_hdr(u32::MAX, 0, &mut hdr);
                if topics
                    .publish_parts(port.link(), 0, 0, 1, &[&hdr, &body])
                    .is_ok()
                {
                    port.pump_write().expect("warmup write");
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        port.socket_mut().writes = 0;
        port.socket_mut().flushes = 0;
        let dev_t0 = Instant::now();
        for frame_idx in 0..frames {
            if use_burst {
                let mut chunk_idx = 0_usize;
                port.pump_burst(|link| -> Result<bool, orion_device_topics::PublishError> {
                    if chunk_idx == CHUNKS_PER_FRAME {
                        return Ok(false);
                    }
                    fill_chunk_hdr(frame_idx as u32, chunk_idx as u32, &mut hdr);
                    let time_ns = ((frame_idx * CHUNKS_PER_FRAME + chunk_idx + 2) as u64) * 1000;
                    topics.publish_parts(link, 0, 0, time_ns, &[&hdr, &body])?;
                    chunk_idx += 1;
                    Ok(true)
                })
                .expect("tcp burst");
            } else {
                for chunk_idx in 0..CHUNKS_PER_FRAME {
                    fill_chunk_hdr(frame_idx as u32, chunk_idx as u32, &mut hdr);
                    let time_ns = ((frame_idx * CHUNKS_PER_FRAME + chunk_idx + 2) as u64) * 1000;
                    topics
                        .publish_parts(port.link(), 0, 0, time_ns, &[&hdr, &body])
                        .expect("publish chunk");
                    port.pump_write().expect("write chunk");
                }
            }
        }
        dev_us_dev.store(dev_t0.elapsed().as_micros() as usize, Ordering::Relaxed);
        flushes_dev.store(port.socket_mut().flushes, Ordering::Relaxed);
        writes_dev.store(port.socket_mut().writes, Ordering::Relaxed);
        while !done_dev.load(Ordering::Acquire) {
            let _ = port.pump_read(|_, frame| {
                topics.handle(frame);
            });
            std::thread::sleep(Duration::from_millis(1));
        }
    });

    let attach_deadline = Instant::now() + Duration::from_secs(10);
    'attach: loop {
        assert!(Instant::now() < attach_deadline, "TCP warmup timed out");
        let _ = sub.wait(Duration::from_millis(10));
        if let Next::Sample(_) = sub.next() {
            break 'attach;
        }
    }
    go.store(true, Ordering::Release);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(20);
    let mut got = 0_usize;
    let mut skipped = 0_u64;
    while got + (skipped as usize) < total_chunks {
        assert!(
            Instant::now() < deadline,
            "TCP burst timed out: got={got}, skipped={skipped}, want={total_chunks}"
        );
        let _ = sub.wait(Duration::from_millis(20));
        loop {
            match sub.next() {
                Next::Sample(sample) => {
                    assert_eq!(sample.field, FieldId(0));
                    assert_eq!(sample.payload.len(), CHUNK_LEN);
                    let frame_id =
                        u32::from_le_bytes(sample.payload[4..8].try_into().expect("frame_id"));
                    if frame_id != u32::MAX {
                        if verify_bytes {
                            let chunk_id = u32::from_le_bytes(
                                sample.payload[8..12].try_into().expect("chunk_id"),
                            );
                            assert_eq!(frame_id as usize, got / CHUNKS_PER_FRAME);
                            assert_eq!(chunk_id as usize, got % CHUNKS_PER_FRAME);
                            assert_eq!(&sample.payload[CHUNK_HDR_LEN..], &body[..]);
                        }
                        got += 1;
                    }
                }
                Next::Skipped(n) => skipped += n,
                Next::Empty => break,
            }
        }
    }
    let elapsed = t0.elapsed();
    done.store(true, Ordering::Release);
    dev.join().expect("dev join");
    BurstReport {
        elapsed,
        dev_elapsed: Duration::from_micros(dev_us_out.load(Ordering::Relaxed) as u64),
        writes: writes_out.load(Ordering::Relaxed),
        flushes: flushes_out.load(Ordering::Relaxed),
        got,
        skipped,
    }
}

fn run_serial_burst(name: &str, frames: usize, use_burst: bool, verify_bytes: bool) -> BurstReport {
    let body = fill_body_pattern();
    let total_chunks = frames * CHUNKS_PER_FRAME;
    let (master, slave) = pty();
    let scratch = dir(name);
    let board = Board::start_with(
        &scratch,
        Options {
            links: vec![slave],
            ..Options::default()
        },
    );
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "host").expect("connect");
    let mut sub = host.subscribe("mcu.chunks").expect("subscribe");
    let go = Arc::new(AtomicBool::new(false));
    let go_dev = go.clone();
    let done = Arc::new(AtomicBool::new(false));
    let done_dev = done.clone();
    let flushes_out = Arc::new(AtomicUsize::new(0));
    let writes_out = Arc::new(AtomicUsize::new(0));
    let dev_us_out = Arc::new(AtomicUsize::new(0));
    let flushes_dev = flushes_out.clone();
    let writes_dev = writes_out.clone();
    let dev_us_dev = dev_us_out.clone();

    let dev = std::thread::spawn(move || {
        let mut port = StreamPort::<CountingPty, DEVICE_RX, DEVICE_TX, 256>::with_config(
            CountingPty::new(master),
            DeviceConfig::new("serial-stream"),
        );
        let mut topics = Topics::new(&STREAM_TOPICS);
        let started = Instant::now();
        let mut hdr = [0_u8; CHUNK_HDR_LEN];
        while !go_dev.load(Ordering::Acquire) {
            let now = started.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                topics.handle(frame);
            });
            port.poll_and_write(now, |link, t| topics.poll(link, t))
                .expect("handshake write");
            if topics.subscribers(0) > 0 {
                fill_chunk_hdr(u32::MAX, 0, &mut hdr);
                if topics
                    .publish_parts(port.link(), 0, 0, 1, &[&hdr, &body])
                    .is_ok()
                {
                    port.pump_write().expect("warmup write");
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        port.port_mut().writes = 0;
        port.port_mut().flushes = 0;
        let dev_t0 = Instant::now();
        for frame_idx in 0..frames {
            if use_burst {
                let mut chunk_idx = 0_usize;
                port.pump_burst(|link| -> Result<bool, orion_device_topics::PublishError> {
                    if chunk_idx == CHUNKS_PER_FRAME {
                        return Ok(false);
                    }
                    fill_chunk_hdr(frame_idx as u32, chunk_idx as u32, &mut hdr);
                    let time_ns = ((frame_idx * CHUNKS_PER_FRAME + chunk_idx + 2) as u64) * 1000;
                    topics.publish_parts(link, 0, 0, time_ns, &[&hdr, &body])?;
                    chunk_idx += 1;
                    Ok(true)
                })
                .expect("serial burst");
            } else {
                for chunk_idx in 0..CHUNKS_PER_FRAME {
                    fill_chunk_hdr(frame_idx as u32, chunk_idx as u32, &mut hdr);
                    let time_ns = ((frame_idx * CHUNKS_PER_FRAME + chunk_idx + 2) as u64) * 1000;
                    topics
                        .publish_parts(port.link(), 0, 0, time_ns, &[&hdr, &body])
                        .expect("publish chunk");
                    port.pump_write().expect("write chunk");
                }
            }
        }
        dev_us_dev.store(dev_t0.elapsed().as_micros() as usize, Ordering::Relaxed);
        flushes_dev.store(port.port_mut().flushes, Ordering::Relaxed);
        writes_dev.store(port.port_mut().writes, Ordering::Relaxed);
        while !done_dev.load(Ordering::Acquire) {
            let _ = port.pump_read(|_, frame| {
                topics.handle(frame);
            });
            std::thread::sleep(Duration::from_millis(1));
        }
    });

    let attach_deadline = Instant::now() + Duration::from_secs(10);
    'attach: loop {
        assert!(Instant::now() < attach_deadline, "Serial warmup timed out");
        let _ = sub.wait(Duration::from_millis(10));
        if let Next::Sample(_) = sub.next() {
            break 'attach;
        }
    }
    go.store(true, Ordering::Release);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(20);
    let mut got = 0_usize;
    let mut skipped = 0_u64;
    while got + (skipped as usize) < total_chunks {
        assert!(
            Instant::now() < deadline,
            "Serial burst timed out: got={got}, skipped={skipped}, want={total_chunks}"
        );
        let _ = sub.wait(Duration::from_millis(20));
        loop {
            match sub.next() {
                Next::Sample(sample) => {
                    assert_eq!(sample.field, FieldId(0));
                    assert_eq!(sample.payload.len(), CHUNK_LEN);
                    let frame_id =
                        u32::from_le_bytes(sample.payload[4..8].try_into().expect("frame_id"));
                    if frame_id != u32::MAX {
                        if verify_bytes {
                            let chunk_id = u32::from_le_bytes(
                                sample.payload[8..12].try_into().expect("chunk_id"),
                            );
                            assert_eq!(frame_id as usize, got / CHUNKS_PER_FRAME);
                            assert_eq!(chunk_id as usize, got % CHUNKS_PER_FRAME);
                            assert_eq!(&sample.payload[CHUNK_HDR_LEN..], &body[..]);
                        }
                        got += 1;
                    }
                }
                Next::Skipped(n) => skipped += n,
                Next::Empty => break,
            }
        }
    }
    let elapsed = t0.elapsed();
    done.store(true, Ordering::Release);
    dev.join().expect("dev join");
    BurstReport {
        elapsed,
        dev_elapsed: Duration::from_micros(dev_us_out.load(Ordering::Relaxed) as u64),
        writes: writes_out.load(Ordering::Relaxed),
        flushes: flushes_out.load(Ordering::Relaxed),
        got,
        skipped,
    }
}

#[test]
fn socket_port_pump_burst_streams_multi_chunk_frames_end_to_end() {
    const FRAMES: usize = 8;
    let rep = run_tcp_burst("tcp-burst-e2e", FRAMES, true, true);
    assert_eq!(rep.got, FRAMES * CHUNKS_PER_FRAME);
    assert_eq!(rep.skipped, 0);
    assert_eq!(rep.flushes, FRAMES, "one flush per 15-chunk frame");
}

#[test]
fn stream_port_pump_burst_streams_multi_chunk_frames_end_to_end() {
    const FRAMES: usize = 8;
    let rep = run_serial_burst("serial-burst-e2e", FRAMES, true, true);
    assert_eq!(rep.got, FRAMES * CHUNKS_PER_FRAME);
    assert_eq!(rep.skipped, 0);
    assert_eq!(rep.flushes, FRAMES, "one flush per 15-chunk frame");
}

#[test]
#[ignore = "throughput benchmark; run with --release -- --ignored --nocapture"]
fn bench_e2e_multi_chunk_streaming_tcp_and_serial() {
    let report = |label: &str, frames: usize, rep: &BurstReport| {
        let total_bytes = (frames * CHUNKS_PER_FRAME * CHUNK_LEN) as f64;
        let mib_s = total_bytes / (1024.0 * 1024.0) / rep.elapsed.as_secs_f64();
        let fps = (frames as f64) / rep.elapsed.as_secs_f64();
        eprintln!(
            "{label}: {frames}x{CHUNKS_PER_FRAME}x{CHUNK_LEN}B = {:.2} MiB in {:.2} ms (dev {:.2} ms) -> {:.1} MiB/s ({:.1} 60KiB-FPS), writes={}, flushes={}, got={}, skipped={}",
            total_bytes / (1024.0 * 1024.0),
            rep.elapsed.as_secs_f64() * 1e3,
            rep.dev_elapsed.as_secs_f64() * 1e3,
            mib_s,
            fps,
            rep.writes,
            rep.flushes,
            rep.got,
            rep.skipped,
        );
    };

    report(
        "E2E TCP    (pump_write)",
        200,
        &run_tcp_burst("bench-tcp-pw", 200, false, false),
    );
    report(
        "E2E TCP    (pump_burst)",
        200,
        &run_tcp_burst("bench-tcp-pb", 200, true, false),
    );
    report(
        "E2E Serial (pump_write)",
        60,
        &run_serial_burst("bench-ser-pw", 60, false, false),
    );
    report(
        "E2E Serial (pump_burst)",
        60,
        &run_serial_burst("bench-ser-pb", 60, true, false),
    );
}
