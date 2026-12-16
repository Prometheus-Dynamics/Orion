//! Tests for `embedded-io` and `embedded-io-async` `SocketDevice` adapters (`SocketPort` and
//! `AsyncSocketPort`), including preamble handshake, EOF (`Closed`), protocol errors,
//! `replace_socket`, and zero steady-state allocations.

use std::collections::VecDeque;

use orion_device_core::{Event, PLAIN_PREAMBLE, SocketIoError};
use orion_msg_session::Welcome;
use orion_wire::socket::{self, Parsed};
use orion_wire::{Body, encode_body, kind};

fn encode_socket<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
    let mut frame = [0_u8; 256];
    let len = encode_body(body, seq, &mut frame).expect("encode body");
    let mut out = Vec::with_capacity(4 + len);
    out.extend_from_slice(&(len as u32).to_le_bytes());
    out.extend_from_slice(&frame[..len]);
    out
}

fn welcome_bytes(seq: u16) -> Vec<u8> {
    encode_socket(
        &Welcome {
            node: "host".parse().expect("name"),
            session: 5,
            heartbeat_ms: 100,
            max_frame: 1024,
            revision: 1,
            idle_ms: 0,
            level: orion_wire::INTERFACE_LEVEL,
        },
        seq,
    )
}

fn parse_all(mut wire: &[u8], max: usize) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    while !wire.is_empty() {
        match socket::parse(wire, max).expect("valid socket frame") {
            Parsed::Frame { frame, consumed } => {
                frames.push((frame.kind(), frame.payload().to_vec()));
                wire = &wire[consumed..];
            }
            Parsed::Incomplete { needed } => {
                panic!(
                    "incomplete trailing bytes: have {}, need {needed}",
                    wire.len()
                );
            }
        }
    }
    frames
}

/// In-memory mock socket supporting chunked reads, EOF (`closed`), and captured writes.
#[derive(Default)]
struct MockSocket {
    rx: VecDeque<u8>,
    tx: Vec<u8>,
    #[cfg(feature = "embedded-io")]
    closed: bool,
    flushes: usize,
    read_calls: usize,
    write_calls: usize,
    max_read: Option<usize>,
}

impl MockSocket {
    fn push_rx(&mut self, bytes: &[u8]) {
        self.rx.extend(bytes);
    }

    fn take_tx(&mut self) -> Vec<u8> {
        core::mem::take(&mut self.tx)
    }
}

#[cfg(feature = "embedded-io")]
mod blocking_tests {
    use embedded_io::{ErrorType, Read, ReadReady, Write};
    use orion_device_core::{SocketError, SocketPort, State};
    use orion_msg_session::{Pong, Refusal};

    use super::*;

    impl ErrorType for MockSocket {
        type Error = core::convert::Infallible;
    }

    impl ReadReady for MockSocket {
        fn read_ready(&mut self) -> Result<bool, Self::Error> {
            Ok(!self.rx.is_empty() || self.closed)
        }
    }

    impl Read for MockSocket {
        fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            self.read_calls += 1;
            if self.rx.is_empty() {
                return Ok(0);
            }
            let cap = self.max_read.unwrap_or(buf.len()).min(buf.len());
            let mut n = 0;
            while n < cap {
                let Some(byte) = self.rx.pop_front() else {
                    break;
                };
                buf[n] = byte;
                n += 1;
            }
            Ok(n)
        }
    }

    impl Write for MockSocket {
        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.write_calls += 1;
            self.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> Result<(), Self::Error> {
            self.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn socket_port_handshakes_exchanges_frames_and_recovers_on_replace() {
        let mut sock = MockSocket {
            max_read: Some(5),
            ..MockSocket::default()
        };
        let mut port = SocketPort::<MockSocket, 256, 128>::client(sock, "net-a");

        // Pass 1: sends plain preamble only.
        port.pump_read(|_, _| panic!("no frames yet")).expect("ok");
        port.poll_and_write(0, |_, _| {}).expect("ok");
        assert_eq!(port.socket_mut().take_tx(), PLAIN_PREAMBLE);
        assert_eq!(port.socket_mut().flushes, 1);

        // Pass 2: server accepts preamble; port immediately sends HELLO.
        port.socket_mut().push_rx(&[0x00]);
        port.pump_read(|_, _| {}).expect("ok");
        port.poll_and_write(1, |_, _| {}).expect("ok");
        let sent = parse_all(&port.socket_mut().take_tx(), 256);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, kind::HELLO);

        // Pass 3: Welcome + upper-layer frame arrive; reply sent in the same pass.
        port.socket_mut().push_rx(&welcome_bytes(1));
        port.socket_mut().push_rx(&encode_socket(
            &Refusal {
                request_seq: 1,
                code: 3,
                detail: "hi",
            },
            2,
        ));
        let mut seen = Vec::new();
        port.pump_read(|link, frame| {
            seen.push(frame.kind());
            link.send_with(kind::PONG, |out| {
                orion_wire::body::encode_fields(&Pong { now_ms: 9 }, out).ok()
            })
            .expect("room");
        })
        .expect("ok");
        port.poll_and_write(2, |_, _| {}).expect("ok");
        assert_eq!(port.next_event(), Some(Event::Connected { session: 5 }));
        assert_eq!(seen, [kind::REFUSAL]);
        let replies = parse_all(&port.socket_mut().take_tx(), 256);
        // Session sends immediate PING plus our PONG reply.
        assert!(replies.iter().any(|(k, _)| *k == kind::PONG));

        // Peer closes socket: pump_read reports `SocketIoError::Closed`.
        port.socket_mut().closed = true;
        assert_eq!(port.pump_read(|_, _| {}), Err(SocketIoError::Closed));

        // Replace socket: resets state and sends preamble again.
        sock = MockSocket::default();
        let _old = port.replace_socket(sock);
        assert_eq!(port.next_event(), Some(Event::Disconnected));
        assert_eq!(port.device().link.state(), State::Connecting);
        port.poll_and_write(4, |_, _| {}).expect("ok");
        assert_eq!(port.socket_mut().take_tx(), PLAIN_PREAMBLE);
    }

    #[test]
    fn socket_port_surfaces_protocol_errors() {
        let mut sock = MockSocket::default();
        sock.push_rx(&[1]); // STATUS_NEEDS_SIGNED
        let mut port = SocketPort::<MockSocket, 64, 64>::client(sock, "net-b");
        assert_eq!(
            port.pump_read(|_, _| {}),
            Err(SocketIoError::Protocol(SocketError::PreambleRefused(1)))
        );

        // Oversized length prefix on fresh socket.
        let mut fresh = MockSocket::default();
        fresh.push_rx(&[0x00]);
        fresh.push_rx(&65_u32.to_le_bytes());
        let _ = port.replace_socket(fresh);
        assert_eq!(
            port.pump_read(|_, _| {}),
            Err(SocketIoError::Protocol(SocketError::TooLarge {
                len: 65,
                max: 64,
            }))
        );
    }

    #[test]
    fn socket_port_steady_state_allocates_nothing() {
        /// Fixed-buffer mock socket that never touches the heap.
        struct StaticSocket {
            rx: [u8; 128],
            rx_len: usize,
            rx_pos: usize,
            tx_bytes: usize,
        }
        impl ErrorType for StaticSocket {
            type Error = core::convert::Infallible;
        }
        impl ReadReady for StaticSocket {
            fn read_ready(&mut self) -> Result<bool, Self::Error> {
                Ok(self.rx_pos < self.rx_len)
            }
        }
        impl Read for StaticSocket {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
                let avail = &self.rx[self.rx_pos..self.rx_len];
                let n = avail.len().min(buf.len());
                buf[..n].copy_from_slice(&avail[..n]);
                self.rx_pos += n;
                Ok(n)
            }
        }
        impl Write for StaticSocket {
            fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
                self.tx_bytes += buf.len();
                Ok(buf.len())
            }
            fn flush(&mut self) -> Result<(), Self::Error> {
                Ok(())
            }
        }

        let mut sock = StaticSocket {
            rx: [0; 128],
            rx_len: 0,
            rx_pos: 0,
            tx_bytes: 0,
        };
        let welcome = welcome_bytes(1);
        sock.rx[0] = 0x00;
        sock.rx[1..1 + welcome.len()].copy_from_slice(&welcome);
        sock.rx_len = 1 + welcome.len();

        let mut port = SocketPort::<StaticSocket, 128, 128>::client(sock, "net-c");
        port.pump_read(|_, _| {}).expect("connected");
        port.poll_and_write(0, |_, _| {}).expect("flushed");
        assert_eq!(port.device().link.state(), State::Connected);

        let pong = encode_socket(&Pong { now_ms: 0 }, 2);
        port.socket_mut().rx[..pong.len()].copy_from_slice(&pong);
        let mut now = 1_u32;
        orion_measure::harness::assert_steady_no_allocs("socket port steady", 64, 2_048, || {
            now += 7;
            port.socket_mut().rx_pos = 0;
            port.socket_mut().rx_len = pong.len();
            port.pump_read(|_, _| {}).expect("ok");
            port.poll_and_write(now, |_, _| {}).expect("ok");
            while port.next_event().is_some() {}
        });
        assert_eq!(port.device().link.state(), State::Connected);
        assert!(port.socket_mut().tx_bytes > 0);
    }

    #[test]
    #[ignore = "benchmark: run with --release --features embedded-io,crc-slice4 -- --ignored --nocapture"]
    fn bench_socket_port_8k() {
        use std::hint::black_box;
        use std::time::Instant;

        struct BenchSocket {
            rx: Vec<u8>,
            rx_pos: usize,
            tx_sink: [u8; 8_300],
            tx_len: usize,
            read_calls: u64,
            write_calls: u64,
        }
        impl ErrorType for BenchSocket {
            type Error = core::convert::Infallible;
        }
        impl ReadReady for BenchSocket {
            fn read_ready(&mut self) -> Result<bool, Self::Error> {
                Ok(self.rx_pos < self.rx.len())
            }
        }
        impl Read for BenchSocket {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
                self.read_calls += 1;
                let avail = &self.rx[self.rx_pos..];
                let n = avail.len().min(buf.len());
                buf[..n].copy_from_slice(&avail[..n]);
                self.rx_pos += n;
                Ok(n)
            }
        }
        impl Write for BenchSocket {
            fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
                self.write_calls += 1;
                let end = (self.tx_len + buf.len()).min(self.tx_sink.len());
                let n = end - self.tx_len;
                self.tx_sink[self.tx_len..end].copy_from_slice(&buf[..n]);
                self.tx_len = end;
                Ok(buf.len())
            }
            fn flush(&mut self) -> Result<(), Self::Error> {
                Ok(())
            }
        }

        const FRAME_PAYLOAD: usize = 8_160;
        const BUF_CAP: usize = 8_256;
        let payload: Vec<u8> = (0..FRAME_PAYLOAD)
            .map(|i| (i.wrapping_mul(37) & 0xFF) as u8)
            .collect();
        let mut raw = vec![0_u8; BUF_CAP];
        let flen = orion_wire::frame::encode(
            orion_wire::FrameHeader::new(kind::TOPIC_SAMPLE, 1),
            &payload,
            &mut raw,
        )
        .expect("encode");
        let mut rx_frame = Vec::with_capacity(4 + flen);
        rx_frame.extend_from_slice(&(flen as u32).to_le_bytes());
        rx_frame.extend_from_slice(&raw[..flen]);

        let mut init = vec![0x00];
        init.extend_from_slice(&encode_socket(
            &Welcome {
                node: "host".parse().expect("name"),
                session: 5,
                heartbeat_ms: 100,
                max_frame: 16_384,
                revision: 1,
                idle_ms: 0,
                level: orion_wire::INTERFACE_LEVEL,
            },
            1,
        ));
        let sock = BenchSocket {
            rx: init,
            rx_pos: 0,
            tx_sink: [0; 8_300],
            tx_len: 0,
            read_calls: 0,
            write_calls: 0,
        };
        let mut port = SocketPort::<BenchSocket, BUF_CAP, BUF_CAP>::client(sock, "bench");
        port.pump_read(|_, _| {}).expect("connected");
        port.poll_and_write(0, |_, _| {}).expect("flushed");
        assert_eq!(port.device().link.state(), State::Connected);

        let iters = 20_000_usize;
        port.socket_mut().rx = rx_frame;
        port.socket_mut().read_calls = 0;
        port.socket_mut().write_calls = 0;

        let t0 = Instant::now();
        let mut rx_seen = 0_usize;
        for _ in 0..iters {
            port.socket_mut().rx_pos = 0;
            port.pump_read(|_, frame| {
                rx_seen = rx_seen.wrapping_add(frame.payload().len());
            })
            .expect("rx");
        }
        let rx_s = t0.elapsed().as_secs_f64();
        let rx_calls_per_frame = port.socket_mut().read_calls as f64 / iters as f64;
        black_box(rx_seen);

        let t1 = Instant::now();
        let mut tx_bytes = 0_usize;
        for _ in 0..iters {
            port.socket_mut().tx_len = 0;
            port.link()
                .send_with(kind::TOPIC_SAMPLE, |out| {
                    let dst = out.get_mut(..payload.len())?;
                    dst.copy_from_slice(black_box(&payload));
                    Some(payload.len())
                })
                .expect("send");
            tx_bytes = tx_bytes.wrapping_add(port.pump_write().expect("tx"));
        }
        let tx_s = t1.elapsed().as_secs_f64();
        let tx_calls_per_frame = port.socket_mut().write_calls as f64 / iters as f64;
        black_box(tx_bytes);

        let total_mb = (flen * iters) as f64 / (1024.0 * 1024.0);
        println!(
            "SocketPort 8K: RX {:7.1} MiB/s ({:5.2} us/frame, {:.1} read()/frame) | TX {:7.1} MiB/s ({:5.2} us/frame, {:.1} write()/frame)",
            total_mb / rx_s,
            rx_s * 1e6 / iters as f64,
            rx_calls_per_frame,
            total_mb / tx_s,
            tx_s * 1e6 / iters as f64,
            tx_calls_per_frame,
        );
    }

    #[test]
    fn socket_port_pump_burst_pipelines_15_chunks_with_single_flush_and_handles_errors() {
        use orion_device_core::BurstError;

        let mut port = SocketPort::<MockSocket, 256, 4200>::client(MockSocket::default(), "burst");
        port.poll_and_write(0, |_, _| {}).expect("preamble");
        port.socket_mut().take_tx();
        port.socket_mut().push_rx(&[0x00]);
        port.socket_mut().push_rx(&encode_socket(
            &Welcome {
                node: "host".parse().expect("name"),
                session: 9,
                heartbeat_ms: 500,
                max_frame: 8192,
                revision: 1,
                idle_ms: 0,
                level: orion_wire::INTERFACE_LEVEL,
            },
            1,
        ));
        port.pump_read(|_, _| {}).expect("welcome");
        port.poll_and_write(1, |_, _| {}).expect("hello/ping");
        port.socket_mut().take_tx();
        port.socket_mut().flushes = 0;

        // Pre-stage a frame so `pump_burst` must drain it first before `produce` runs.
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..4].copy_from_slice(b"PREV");
                Some(4)
            })
            .expect("pre-stage");

        let mut idx = 0_usize;
        let wrote = port
            .pump_burst(|link| -> Result<bool, &'static str> {
                if idx == 15 {
                    return Ok(false);
                }
                link.send_with(kind::TOPIC_SAMPLE, |out| {
                    out[0] = idx as u8;
                    out[1..4096].fill(0xA5);
                    Some(4096)
                })
                .expect("link must be free");
                idx += 1;
                Ok(true)
            })
            .expect("burst ok");
        assert!(wrote > 15 * 4096);
        assert_eq!(port.socket_mut().flushes, 1, "single flush for 16 frames");
        let frames = parse_all(&port.socket_mut().take_tx(), 4200);
        assert_eq!(frames.len(), 16);
        assert_eq!(frames[0].1, b"PREV");
        for i in 0..15 {
            assert_eq!(frames[1 + i].1.len(), 4096);
            assert_eq!(frames[1 + i].1[0], i as u8);
        }

        // Producer error mid-burst still flushes already-written chunks.
        port.socket_mut().flushes = 0;
        let mut step = 0_usize;
        let err = port
            .pump_burst(|link| -> Result<bool, &'static str> {
                if step == 2 {
                    return Err("boom");
                }
                link.send_with(kind::TOPIC_SAMPLE, |out| {
                    out[0] = step as u8;
                    Some(1)
                })
                .expect("stage");
                step += 1;
                Ok(true)
            })
            .expect_err("producer err");
        assert_eq!(err, BurstError::Produce("boom"));
        assert_eq!(port.socket_mut().flushes, 1);
        assert_eq!(parse_all(&port.socket_mut().take_tx(), 4200).len(), 2);
    }

    #[test]
    fn socket_port_pump_until_idle_replies_to_back_to_back_frames() {
        let mut port = SocketPort::<MockSocket, 256, 256>::client(MockSocket::default(), "idle");
        port.poll_and_write(0, |_, _| {}).expect("preamble");
        port.socket_mut().take_tx();
        port.socket_mut().push_rx(&[0x00]);
        port.socket_mut().push_rx(&welcome_bytes(1));
        port.pump_until_idle(|_, _| {}).expect("handshake");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.socket_mut().take_tx();
        port.socket_mut().flushes = 0;

        // Enqueue 4 back-to-back host requests; each handler stages a reply on `link`.
        // Without draining TX between reads, frame #2 would fail with `SendError::Busy`.
        for seq in 1..=4_u16 {
            let mut raw = [0_u8; 32];
            let n = orion_wire::frame::encode(
                orion_wire::FrameHeader::new(kind::TOPIC_DEMAND, seq),
                &[seq as u8],
                &mut raw,
            )
            .expect("encode");
            let mut framed = Vec::new();
            framed.extend_from_slice(&(n as u32).to_le_bytes());
            framed.extend_from_slice(&raw[..n]);
            port.socket_mut().push_rx(&framed);
        }

        let mut handled = 0_usize;
        let (rx, tx) = port
            .pump_until_idle(|link, frame| {
                handled += 1;
                let tag = frame.payload()[0];
                link.send_with(kind::TOPIC_SAMPLE, |out| {
                    out[0] = tag;
                    Some(1)
                })
                .expect("link drained between frames");
            })
            .expect("pump_until_idle");
        assert!(rx > 0 && tx > 0);
        assert_eq!(handled, 4);
        assert_eq!(port.socket_mut().flushes, 1);
        let replies = parse_all(&port.socket_mut().take_tx(), 256);
        assert_eq!(replies.len(), 4);
        assert_eq!(
            replies.iter().map(|(_, p)| p[0]).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
    }

    #[test]
    fn socket_port_single_write_single_read_and_exact_capacity_boundary() {
        let mut port = SocketPort::<MockSocket, 64, 64>::client(MockSocket::default(), "edge");
        port.poll_and_write(0, |_, _| {}).expect("preamble");
        port.socket_mut().take_tx();
        port.socket_mut().push_rx(&[0x00]);
        port.socket_mut().push_rx(&welcome_bytes(1));
        port.pump_until_idle(|_, _| {}).expect("handshake");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.socket_mut().take_tx();

        // 1. Normal frame TX fits with 4-byte prefix inside TX=64: must issue 1 write().
        port.socket_mut().write_calls = 0;
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..20].fill(0x5A);
                Some(20)
            })
            .expect("stage normal");
        port.pump_write().expect("write normal");
        assert_eq!(
            port.socket_mut().write_calls,
            1,
            "length prefix + frame must coalesce into 1 write()"
        );
        let sent = parse_all(&port.socket_mut().take_tx(), 64);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1, vec![0x5A; 20]);

        // 2. Two small back-to-back RX frames fit inside RX=64: must complete in 1 read().
        let mut two = Vec::new();
        for tag in [0xA1_u8, 0xB2] {
            let mut raw = [0_u8; 32];
            let n = orion_wire::frame::encode(
                orion_wire::FrameHeader::new(kind::TOPIC_SAMPLE, u16::from(tag)),
                &[tag; 6],
                &mut raw,
            )
            .expect("encode");
            two.extend_from_slice(&(n as u32).to_le_bytes());
            two.extend_from_slice(&raw[..n]);
        }
        assert!(two.len() <= 64);
        port.socket_mut().read_calls = 0;
        port.socket_mut().push_rx(&two);
        let mut seen = Vec::new();
        port.pump_read(|_, frame| seen.push(frame.payload().to_vec()))
            .expect("bulk rx");
        assert_eq!(
            port.socket_mut().read_calls,
            1,
            "two frames fitting in RX must decode in 1 read()"
        );
        assert_eq!(seen, vec![vec![0xA1; 6], vec![0xB2; 6]]);

        // 3. Exact-capacity boundary: frame length == 64 (RX=64, TX=64, > cap - 4).
        let max_payload = orion_wire::frame::payload_area(&mut [0_u8; 64]).len();
        let full_payload: Vec<u8> = (0..max_payload)
            .map(|i| (i as u8).wrapping_mul(7))
            .collect();
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..max_payload].copy_from_slice(&full_payload);
                Some(max_payload)
            })
            .expect("stage exact 64B");
        port.pump_write().expect("write exact 64B");
        let tx_wire = port.socket_mut().take_tx();
        assert_eq!(tx_wire.len(), 4 + 64);
        assert_eq!(parse_all(&tx_wire, 64)[0].1, full_payload);

        // Feed the exact 64-byte frame back into RX=64 (exercises bulk -> exact-body fallback).
        port.socket_mut().push_rx(&tx_wire);
        let mut rx_full = Vec::new();
        port.pump_read(|_, frame| rx_full.push(frame.payload().to_vec()))
            .expect("rx exact 64B");
        assert_eq!(rx_full, vec![full_payload]);

        // 4. Zero-length frame prefix must increment rx_errors without stalling subsequent frames.
        let before_errs = port.stats().rx_errors;
        port.socket_mut().push_rx(&0_u32.to_le_bytes());
        port.pump_read(|_, _| panic!("zero-len frame must not dispatch"))
            .expect("zero-len skipped");
        assert_eq!(port.stats().rx_errors, before_errs + 1);
    }
}

#[cfg(feature = "embedded-io-async")]
mod async_tests {
    use core::future::Future;
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};

    use embedded_io_async::{ErrorType, Read, Write};
    use orion_device_core::AsyncSocketPort;

    use super::*;

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return out;
            }
        }
    }

    struct AsyncMock(MockSocket);

    impl ErrorType for AsyncMock {
        type Error = core::convert::Infallible;
    }

    impl Read for AsyncMock {
        async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            if self.0.rx.is_empty() {
                return Ok(0);
            }
            let cap = self.0.max_read.unwrap_or(buf.len()).min(buf.len());
            let mut n = 0;
            while n < cap {
                let Some(byte) = self.0.rx.pop_front() else {
                    break;
                };
                buf[n] = byte;
                n += 1;
            }
            Ok(n)
        }
    }

    impl Write for AsyncMock {
        async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.0.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        async fn flush(&mut self) -> Result<(), Self::Error> {
            self.0.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn async_socket_port_handshakes_reads_and_flushes() {
        let mut port = AsyncSocketPort::<AsyncMock, 256, 128>::client(
            AsyncMock(MockSocket {
                max_read: Some(7),
                ..MockSocket::default()
            }),
            "net-async",
        );

        // Initial poll stages HELLO and flushes the 6-byte preamble.
        let wrote = block_on(port.poll_and_flush(0, |_, _| {})).expect("ok");
        assert_eq!(wrote, PLAIN_PREAMBLE.len());
        assert_eq!(port.socket_mut().0.take_tx(), PLAIN_PREAMBLE);

        // Server accepts preamble; flush_tx sends HELLO immediately.
        port.socket_mut().0.push_rx(&[0x00]);
        assert_eq!(block_on(port.read_once(|_, _| {})), Ok(1));
        assert!(port.device().is_ready());
        let wrote = block_on(port.flush_tx()).expect("ok");
        assert!(wrote > 4);
        assert_eq!(
            parse_all(&port.socket_mut().0.take_tx(), 256)[0].0,
            kind::HELLO
        );

        // Welcome arrives across multiple chunked reads.
        port.socket_mut().0.push_rx(&welcome_bytes(1));
        while !port.socket_mut().0.rx.is_empty() {
            block_on(port.read_once(|_, _| panic!("session frame"))).expect("ok");
        }
        assert_eq!(port.next_event(), Some(Event::Connected { session: 5 }));

        // EOF surfaces as `SocketIoError::Closed`.
        assert_eq!(
            block_on(port.read_once(|_, _| {})),
            Err(SocketIoError::Closed)
        );
    }

    #[test]
    fn async_socket_port_send_burst_flushes_once() {
        let mut port =
            AsyncSocketPort::<AsyncMock, 256, 512>::client(AsyncMock(MockSocket::default()), "ab");
        block_on(port.poll_and_flush(0, |_, _| {})).expect("preamble");
        port.socket_mut().0.take_tx();
        port.socket_mut().0.push_rx(&[0x00]);
        port.socket_mut().0.push_rx(&welcome_bytes(1));
        while !port.socket_mut().0.rx.is_empty() {
            block_on(port.read_once(|_, _| {})).expect("rx");
        }
        block_on(port.flush_tx()).expect("hello");
        port.socket_mut().0.take_tx();
        port.socket_mut().0.flushes = 0;

        let mut i = 0_u8;
        block_on(port.send_burst(|link| -> Result<bool, ()> {
            if i == 15 {
                return Ok(false);
            }
            link.send_with(kind::TOPIC_SAMPLE, |out| {
                out[0] = i;
                Some(1)
            })
            .expect("stage");
            i += 1;
            Ok(true)
        }))
        .expect("burst");
        assert_eq!(port.socket_mut().0.flushes, 1);
        assert_eq!(parse_all(&port.socket_mut().0.take_tx(), 512).len(), 15);
    }
}
