//! End-to-end resilience tests for `StreamPort` (PTY / `StreamCarrier`) and `SocketPort`
//! (`orion+tcp` / `TcpCarrier`):
//! - Zero-copy strided slice-iterator publishing via `Topics::publish_slices` + `pump_burst`
//! - Live `PortStats` verification (`tx_frames`, `rx_frames`, `tx_bytes`, `rx_bytes`,
//!   `rx_errors`, `reconnects`)
//! - Mid-frame serial noise/corruption resync in both directions without dropping the session
//! - Full host disconnect & restart recovery (`replace_port` / `replace_socket`) without
//!   rebooting the MCU or recreating `Topics` / `Subscriptions`.

use std::fmt;
use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use embedded_io::{
    Error as EmbeddedIoError, ErrorKind as IoErrorKind, ErrorType, Read as ERead, ReadReady,
    Write as EWrite,
};
use orion::topics::{Field as ClientField, FieldId, Next, OnSubscribe, SampleTime, TopicDecl};
use orion::{Address, Orion};
use orion_device_core::{DeviceConfig, PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    Field, FieldType, SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, Topics,
};
use orion_stubs::{Board, Options};

use crate::common::{dir, pty};

const HDR_LEN: usize = 40;
const ROW_WIDTH: usize = 128;
const ROW_STRIDE: usize = 256;
const ROWS_PER_CHUNK: usize = 16;
const CHUNK_BODY_LEN: usize = ROW_WIDTH * ROWS_PER_CHUNK;
const CHUNK_LEN: usize = HDR_LEN + CHUNK_BODY_LEN;
const CHUNKS_PER_BURST: usize = 15;
const DEV_BUF: usize = 2304;

static SLICE_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: "mcu.slices",
    fields: &[Field::new("chunk", FieldType::Bytes, "")],
    history: 64,
    expiry_ms: 0,
    max_payload: CHUNK_LEN as u32,
}];

static MCU_SUBS: [SubscribeSpec; 1] = [SubscribeSpec::new("host.cfg")];

#[derive(Clone)]
struct StridedRows<'a> {
    buf: &'a [u8],
    stride: usize,
    width: usize,
    row: usize,
    rows: usize,
}

impl<'a> Iterator for StridedRows<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.row >= self.rows {
            return None;
        }
        let start = self.row * self.stride;
        self.row += 1;
        Some(&self.buf[start..start + self.width])
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.rows - self.row;
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for StridedRows<'_> {}

fn make_strided_backing(seed: u8) -> Vec<u8> {
    let mut backing = vec![0_u8; ROWS_PER_CHUNK * ROW_STRIDE];
    for r in 0..ROWS_PER_CHUNK {
        for c in 0..ROW_STRIDE {
            let idx = r * ROW_STRIDE + c;
            // Distinct non-cropped padding vs cropped payload bytes, with zeros mixed in.
            backing[idx] = if c < ROW_WIDTH {
                if c % 17 == 0 {
                    0
                } else {
                    seed.wrapping_add(r as u8)
                        .wrapping_mul(13)
                        .wrapping_add(c as u8)
                }
            } else {
                0xEE
            };
        }
    }
    backing
}

fn expected_chunk(burst_id: u32, chunk_idx: u32, backing: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(CHUNK_LEN);
    let mut hdr = [0_u8; HDR_LEN];
    hdr[0..4].copy_from_slice(b"SLC1");
    hdr[4..8].copy_from_slice(&burst_id.to_le_bytes());
    hdr[8..12].copy_from_slice(&chunk_idx.to_le_bytes());
    out.extend_from_slice(&hdr);
    for r in 0..ROWS_PER_CHUNK {
        let start = r * ROW_STRIDE;
        out.extend_from_slice(&backing[start..start + ROW_WIDTH]);
    }
    out
}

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

struct PtyIo {
    file: File,
    pending: Option<u8>,
}

impl PtyIo {
    fn new(file: File) -> Self {
        Self {
            file,
            pending: None,
        }
    }
}

impl ErrorType for PtyIo {
    type Error = IoErr;
}

impl ReadReady for PtyIo {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        if self.pending.is_some() {
            return Ok(true);
        }
        let mut b = [0_u8; 1];
        match self.file.read(&mut b) {
            Ok(0) => Ok(true),
            Ok(_) => {
                self.pending = Some(b[0]);
                Ok(true)
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) => Ok(true),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for PtyIo {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut off = 0;
        if let Some(b) = self.pending.take() {
            buf[0] = b;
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

impl EWrite for PtyIo {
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

struct TcpIo(TcpStream);

impl TcpIo {
    fn connect(addr: SocketAddr) -> Self {
        let s = TcpStream::connect(addr).expect("tcp connect");
        s.set_nodelay(true).expect("nodelay");
        s.set_nonblocking(true).expect("nonblocking");
        Self(s)
    }
}

impl ErrorType for TcpIo {
    type Error = IoErr;
}

impl ReadReady for TcpIo {
    fn read_ready(&mut self) -> Result<bool, Self::Error> {
        let mut peek = [0_u8; 1];
        match self.0.peek(&mut peek) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(IoErr(e)),
        }
    }
}

impl ERead for TcpIo {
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

impl EWrite for TcpIo {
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

fn wait_for_burst(sub: &mut orion::topics::Subscriber, burst_id: u32, backing: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut got = 0_usize;
    while got < CHUNKS_PER_BURST {
        assert!(
            Instant::now() < deadline,
            "burst {burst_id} timed out after {got}/{CHUNKS_PER_BURST} chunks"
        );
        let _ = sub.wait(Duration::from_millis(20));
        loop {
            match sub.next() {
                Next::Sample(sample) => {
                    assert_eq!(sample.field, FieldId(0));
                    let bid = u32::from_le_bytes(sample.payload[4..8].try_into().expect("bid"));
                    if bid == u32::MAX {
                        continue;
                    }
                    assert_eq!(bid, burst_id);
                    let exp = expected_chunk(burst_id, got as u32, backing);
                    assert_eq!(sample.payload, exp.as_slice());
                    got += 1;
                }
                Next::Skipped(n) => panic!("unexpected ring skip of {n} on burst {burst_id}"),
                Next::Empty => break,
            }
        }
    }
}

enum SerialCmd {
    SendBurst { burst_id: u32, seed: u8 },
    InjectNoise,
    ExpectDisconnectThenReattach(File),
    Stop,
}

#[test]
fn stream_port_survives_mid_frame_noise_and_host_reconnect_with_strided_slices() {
    let (master1, slave1) = pty();
    let scratch1 = dir("resil-serial-1");
    let board1 = Board::start_with(
        &scratch1,
        Options {
            links: vec![slave1],
            ..Options::default()
        },
    );
    let host1 =
        Orion::connect(&Address::Local(board1.socket().to_owned()), "host1").expect("connect");
    let mut cfg1 = host1
        .declare(&TopicDecl {
            name: "host.cfg",
            fields: &[ClientField {
                name: "val",
                ty: FieldType::Int,
                unit: "",
                type_name: "",
            }],
            history: 4,
            expiry_ms: 0,
            max_payload: 32,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare host.cfg");
    cfg1.publish(FieldId(0), SampleTime::from_nanos(1), &11_i64.to_le_bytes())
        .expect("cfg 11");
    let mut sub1 = host1.subscribe("mcu.slices").expect("sub1");

    let (cmd_tx, cmd_rx) = mpsc::channel::<SerialCmd>();
    let (evt_tx, evt_rx) = mpsc::channel::<(String, PortStats)>();

    let dev = std::thread::spawn(move || {
        let mut port = StreamPort::<PtyIo, DEV_BUF, DEV_BUF, 256>::with_config(
            PtyIo::new(master1),
            DeviceConfig::new("resil-serial"),
        );
        let mut topics = Topics::new(&SLICE_TOPICS);
        let mut subs = Subscriptions::new(&MCU_SUBS);
        let started = Instant::now();
        let mut last_cfg = 0_i64;
        let mut warming_up = true;
        let mut last_warmup = Instant::now() - Duration::from_millis(50);

        let pump = |port: &mut StreamPort<PtyIo, DEV_BUF, DEV_BUF, 256>,
                    topics: &mut Topics<1>,
                    subs: &mut Subscriptions<1>,
                    last_cfg: &mut i64| {
            let now = started.elapsed().as_millis() as u32;
            let r = port.pump_until_idle(|_, frame| {
                topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && s.topic == 0
                    && let Some(v) = s.as_i64()
                {
                    *last_cfg = v;
                }
            });
            let _ = port.poll_and_write(now, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            r
        };

        loop {
            let _ = pump(&mut port, &mut topics, &mut subs, &mut last_cfg);
            if warming_up
                && topics.subscribers(0) > 0
                && (port.stats().reconnects > 0 || last_cfg == 11)
                && last_warmup.elapsed() >= Duration::from_millis(25)
            {
                last_warmup = Instant::now();
                let backing = make_strided_backing(0);
                let mut hdr = [0_u8; HDR_LEN];
                hdr[0..4].copy_from_slice(b"SLC1");
                hdr[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
                let rows = StridedRows {
                    buf: &backing,
                    stride: ROW_STRIDE,
                    width: ROW_WIDTH,
                    row: 0,
                    rows: ROWS_PER_CHUNK,
                };
                if topics
                    .publish_slices(port.link(), 0, 0, 1, &hdr, rows)
                    .is_ok()
                {
                    let _ = port.pump_write();
                }
            }
            match cmd_rx.try_recv() {
                Ok(SerialCmd::SendBurst { burst_id, seed }) => {
                    warming_up = false;
                    while topics.subscribers(0) == 0 {
                        let _ = pump(&mut port, &mut topics, &mut subs, &mut last_cfg);
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    let backing = make_strided_backing(seed);
                    let mut idx = 0_usize;
                    let mut hdr = [0_u8; HDR_LEN];
                    port.pump_burst(|link| -> Result<bool, orion_device_topics::PublishError> {
                        if idx == CHUNKS_PER_BURST {
                            return Ok(false);
                        }
                        hdr.fill(0);
                        hdr[0..4].copy_from_slice(b"SLC1");
                        hdr[4..8].copy_from_slice(&burst_id.to_le_bytes());
                        hdr[8..12].copy_from_slice(&(idx as u32).to_le_bytes());
                        let rows = StridedRows {
                            buf: &backing,
                            stride: ROW_STRIDE,
                            width: ROW_WIDTH,
                            row: 0,
                            rows: ROWS_PER_CHUNK,
                        };
                        let ts = u64::from(burst_id) * 1000 + idx as u64 + 10;
                        topics.publish_slices(link, 0, 0, ts, &hdr, rows)?;
                        idx += 1;
                        Ok(true)
                    })
                    .expect("serial strided burst");
                    evt_tx
                        .send((format!("burst-{burst_id}-cfg-{last_cfg}"), port.stats()))
                        .expect("evt");
                }
                Ok(SerialCmd::InjectNoise) => {
                    // 1. Corrupt bytes onto the host's RX (truncated + garbage + 0x00 delimiter).
                    port.port_mut()
                        .write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x05, 0x01, 0x02, 0x00])
                        .expect("write host noise");
                    // 2. Corrupt bytes into the device's own COBS RX decoder.
                    port.device_mut()
                        .receive(&[0x55, 0xAA, 0x13, 0x00], |_, _| {});
                    evt_tx.send(("noise".into(), port.stats())).expect("evt");
                }
                Ok(SerialCmd::ExpectDisconnectThenReattach(master2)) => {
                    // Wait until host drop surfaces as EOF (`StreamIoError::Closed`).
                    let deadline = Instant::now() + Duration::from_secs(5);
                    loop {
                        assert!(Instant::now() < deadline, "never saw serial disconnect");
                        if pump(&mut port, &mut topics, &mut subs, &mut last_cfg).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    port.replace_port(PtyIo::new(master2));
                    // Wait until re-connected and topic re-declared with subscriber on board 2.
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while topics.subscribers(0) == 0 {
                        assert!(Instant::now() < deadline, "never reconnected to board 2");
                        let _ = pump(&mut port, &mut topics, &mut subs, &mut last_cfg);
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    warming_up = true;
                    evt_tx
                        .send(("reattached".into(), port.stats()))
                        .expect("evt");
                }
                Ok(SerialCmd::Stop) | Err(mpsc::TryRecvError::Disconnected) => break,
                Err(mpsc::TryRecvError::Empty) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    });

    // Wait for board 1 subscriber to receive warmup sample (ring attached).
    let d = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < d, "serial warmup 1 timed out");
        let _ = sub1.wait(Duration::from_millis(10));
        if let Next::Sample(_) = sub1.next() {
            break;
        }
    }

    // Phase 1: strided burst 1.
    let backing1 = make_strided_backing(1);
    cmd_tx
        .send(SerialCmd::SendBurst {
            burst_id: 1,
            seed: 1,
        })
        .expect("cmd");
    wait_for_burst(&mut sub1, 1, &backing1);
    let (tag, s1) = evt_rx.recv_timeout(Duration::from_secs(5)).expect("evt1");
    assert_eq!(tag, "burst-1-cfg-11");
    assert!(s1.tx_frames >= 17 && s1.rx_frames >= 2 && s1.rx_errors == 0 && s1.reconnects == 0);
    assert!(s1.tx_bytes >= (CHUNKS_PER_BURST * CHUNK_LEN) as u64);

    // Phase 2: mid-frame corruption in both directions + downlink update + burst 2.
    cmd_tx.send(SerialCmd::InjectNoise).expect("noise");
    let (_, sn) = evt_rx.recv_timeout(Duration::from_secs(5)).expect("evtn");
    assert!(sn.rx_errors >= 1, "device counted RX noise: {sn:?}");
    cfg1.publish(FieldId(0), SampleTime::from_nanos(2), &22_i64.to_le_bytes())
        .expect("cfg 22");
    std::thread::sleep(Duration::from_millis(30));

    let backing2 = make_strided_backing(2);
    cmd_tx
        .send(SerialCmd::SendBurst {
            burst_id: 2,
            seed: 2,
        })
        .expect("cmd2");
    wait_for_burst(&mut sub1, 2, &backing2);
    let (tag2, s2) = evt_rx.recv_timeout(Duration::from_secs(5)).expect("evt2");
    assert_eq!(tag2, "burst-2-cfg-22");
    assert!(s2.tx_frames >= s1.tx_frames + CHUNKS_PER_BURST as u32);

    // Phase 3: drop board 1 (host disconnect), start board 2, reattach without MCU reboot.
    drop(sub1);
    drop(cfg1);
    drop(host1);
    drop(board1);

    let (master2, slave2) = pty();
    let scratch2 = dir("resil-serial-2");
    let board2 = Board::start_with(
        &scratch2,
        Options {
            links: vec![slave2],
            ..Options::default()
        },
    );
    let host2 =
        Orion::connect(&Address::Local(board2.socket().to_owned()), "host2").expect("connect2");
    let mut sub2 = host2.subscribe("mcu.slices").expect("sub2");

    cmd_tx
        .send(SerialCmd::ExpectDisconnectThenReattach(master2))
        .expect("reattach");
    let (tag_r, sr) = evt_rx.recv_timeout(Duration::from_secs(10)).expect("evtr");
    assert_eq!(tag_r, "reattached");
    assert_eq!(sr.reconnects, 1);
    assert!(sr.rx_errors >= 1, "cumulative rx_errors preserved");

    // Wait for board 2 ring attach via warmup, then stream burst 3.
    let d = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < d, "serial warmup 2 timed out");
        let _ = sub2.wait(Duration::from_millis(10));
        if let Next::Sample(_) = sub2.next() {
            break;
        }
    }
    let backing3 = make_strided_backing(3);
    cmd_tx
        .send(SerialCmd::SendBurst {
            burst_id: 3,
            seed: 3,
        })
        .expect("cmd3");
    wait_for_burst(&mut sub2, 3, &backing3);
    let (_, s3) = evt_rx.recv_timeout(Duration::from_secs(5)).expect("evt3");
    assert_eq!(s3.reconnects, 1);
    assert!(s3.tx_frames >= sr.tx_frames + CHUNKS_PER_BURST as u32);

    cmd_tx.send(SerialCmd::Stop).expect("stop");
    dev.join().expect("join");
}

enum TcpCmd {
    SendBurst { burst_id: u32, seed: u8 },
    ExpectDisconnectThenReconnect(SocketAddr),
    Stop,
}

#[test]
fn socket_port_survives_host_disconnect_and_reconnect_with_strided_slices() {
    let board1 = Board::start("resil-tcp-1");
    let host1 =
        Orion::connect(&Address::Local(board1.socket().to_owned()), "host1").expect("connect");
    let mut sub1 = host1.subscribe("mcu.slices").expect("sub1");
    let addr1 = board1.network();

    let (cmd_tx, cmd_rx) = mpsc::channel::<TcpCmd>();
    let (evt_tx, evt_rx) = mpsc::channel::<(String, PortStats)>();

    let dev = std::thread::spawn(move || {
        let mut port =
            SocketPort::<TcpIo, DEV_BUF, DEV_BUF>::client(TcpIo::connect(addr1), "resil-tcp");
        let mut topics = Topics::new(&SLICE_TOPICS);
        let started = Instant::now();
        let mut warming_up = true;
        let mut last_warmup = Instant::now() - Duration::from_millis(50);

        let pump = |port: &mut SocketPort<TcpIo, DEV_BUF, DEV_BUF>, topics: &mut Topics<1>| {
            let now = started.elapsed().as_millis() as u32;
            let r = port.pump_until_idle(|_, frame| {
                topics.handle(frame);
            });
            let _ = port.poll_and_write(now, |link, t| topics.poll(link, t));
            r
        };

        let send_warmup = |port: &mut SocketPort<TcpIo, DEV_BUF, DEV_BUF>,
                           topics: &mut Topics<1>| {
            let backing = make_strided_backing(0);
            let mut hdr = [0_u8; HDR_LEN];
            hdr[0..4].copy_from_slice(b"SLC1");
            hdr[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
            let rows = StridedRows {
                buf: &backing,
                stride: ROW_STRIDE,
                width: ROW_WIDTH,
                row: 0,
                rows: ROWS_PER_CHUNK,
            };
            if topics
                .publish_slices(port.link(), 0, 0, 1, &hdr, rows)
                .is_ok()
            {
                let _ = port.pump_write();
            }
        };

        loop {
            let _ = pump(&mut port, &mut topics);
            if warming_up
                && topics.subscribers(0) > 0
                && last_warmup.elapsed() >= Duration::from_millis(25)
            {
                last_warmup = Instant::now();
                send_warmup(&mut port, &mut topics);
            }
            match cmd_rx.try_recv() {
                Ok(TcpCmd::SendBurst { burst_id, seed }) => {
                    warming_up = false;
                    let backing = make_strided_backing(seed);
                    let mut idx = 0_usize;
                    let mut hdr = [0_u8; HDR_LEN];
                    port.pump_burst(|link| -> Result<bool, orion_device_topics::PublishError> {
                        if idx == CHUNKS_PER_BURST {
                            return Ok(false);
                        }
                        hdr.fill(0);
                        hdr[0..4].copy_from_slice(b"SLC1");
                        hdr[4..8].copy_from_slice(&burst_id.to_le_bytes());
                        hdr[8..12].copy_from_slice(&(idx as u32).to_le_bytes());
                        let rows = StridedRows {
                            buf: &backing,
                            stride: ROW_STRIDE,
                            width: ROW_WIDTH,
                            row: 0,
                            rows: ROWS_PER_CHUNK,
                        };
                        let ts = u64::from(burst_id) * 1000 + idx as u64 + 10;
                        topics.publish_slices(link, 0, 0, ts, &hdr, rows)?;
                        idx += 1;
                        Ok(true)
                    })
                    .expect("tcp strided burst");
                    evt_tx
                        .send((format!("burst-{burst_id}"), port.stats()))
                        .expect("evt");
                }
                Ok(TcpCmd::ExpectDisconnectThenReconnect(addr2)) => {
                    let deadline = Instant::now() + Duration::from_secs(5);
                    loop {
                        assert!(Instant::now() < deadline, "never saw tcp disconnect");
                        if pump(&mut port, &mut topics).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    port.replace_socket(TcpIo::connect(addr2));
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while topics.subscribers(0) == 0 {
                        assert!(
                            Instant::now() < deadline,
                            "never reconnected to tcp board 2"
                        );
                        let _ = pump(&mut port, &mut topics);
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    warming_up = true;
                    evt_tx
                        .send(("reconnected".into(), port.stats()))
                        .expect("evt");
                }
                Ok(TcpCmd::Stop) | Err(mpsc::TryRecvError::Disconnected) => break,
                Err(mpsc::TryRecvError::Empty) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    });

    // Wait for warmup on board 1.
    let d = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < d, "tcp warmup 1 timed out");
        let _ = sub1.wait(Duration::from_millis(10));
        if let Next::Sample(_) = sub1.next() {
            break;
        }
    }

    // Phase 1: strided burst 1 over TCP.
    let backing1 = make_strided_backing(7);
    cmd_tx
        .send(TcpCmd::SendBurst {
            burst_id: 1,
            seed: 7,
        })
        .expect("cmd1");
    wait_for_burst(&mut sub1, 1, &backing1);
    let (_, s1) = evt_rx.recv_timeout(Duration::from_secs(5)).expect("evt1");
    assert!(s1.tx_frames >= 17 && s1.rx_frames >= 2 && s1.rx_errors == 0 && s1.reconnects == 0);
    assert!(s1.tx_bytes >= (CHUNKS_PER_BURST * CHUNK_LEN) as u64);

    // Phase 2: kill board 1, start board 2, reconnect without MCU reboot.
    drop(sub1);
    drop(host1);
    drop(board1);

    let board2 = Board::start("resil-tcp-2");
    let host2 =
        Orion::connect(&Address::Local(board2.socket().to_owned()), "host2").expect("connect2");
    let mut sub2 = host2.subscribe("mcu.slices").expect("sub2");

    cmd_tx
        .send(TcpCmd::ExpectDisconnectThenReconnect(board2.network()))
        .expect("reconnect");
    let (tag_r, sr) = evt_rx.recv_timeout(Duration::from_secs(10)).expect("evtr");
    assert_eq!(tag_r, "reconnected");
    assert_eq!(sr.reconnects, 1);

    let d = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < d, "tcp warmup 2 timed out");
        let _ = sub2.wait(Duration::from_millis(10));
        if let Next::Sample(_) = sub2.next() {
            break;
        }
    }

    let backing2 = make_strided_backing(9);
    cmd_tx
        .send(TcpCmd::SendBurst {
            burst_id: 2,
            seed: 9,
        })
        .expect("cmd2");
    wait_for_burst(&mut sub2, 2, &backing2);
    let (_, s2) = evt_rx.recv_timeout(Duration::from_secs(5)).expect("evt2");
    assert_eq!(s2.reconnects, 1);
    assert!(s2.tx_frames >= sr.tx_frames + CHUNKS_PER_BURST as u32);

    cmd_tx.send(TcpCmd::Stop).expect("stop");
    dev.join().expect("join");
}
