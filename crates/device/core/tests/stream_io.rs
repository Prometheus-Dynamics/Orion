//! Tests and benchmarks for `StreamPort` (`embedded-io`) and `AsyncStreamPort`
//! (`embedded-io-async`): bit-for-bit COBS parity with `orion_wire::encode_frame`, EOF handling,
//! `replace_port`, mid-frame resume, steady-state zero allocations, and 8 KiB throughput.

use std::collections::VecDeque;

use orion_device_core::{Event, StreamIoError};
use orion_msg_session::Welcome;
use orion_wire::{Body, StreamDecoder, encode_body, encode_frame, kind};

fn encode_cobs<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
    let mut frame = [0_u8; 256];
    let len = encode_body(body, seq, &mut frame).expect("encode body");
    let mut wire = [0_u8; 300];
    let n = encode_frame(&frame[..len], &mut wire).expect("cobs");
    wire[..n].to_vec()
}

fn welcome_bytes(seq: u16, max_frame: u32) -> Vec<u8> {
    encode_cobs(
        &Welcome {
            node: "host".parse().expect("name"),
            session: 11,
            heartbeat_ms: 100,
            max_frame,
            revision: 1,
            idle_ms: 0,
            level: orion_wire::INTERFACE_LEVEL,
        },
        seq,
    )
}

fn decode_all_cobs(mut wire: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut rx = Box::new(StreamDecoder::<4200>::new());
    let mut frames = Vec::new();
    while !wire.is_empty() {
        let (used, res) = rx.push_slice(wire);
        if let Ok(Some(frame)) = res {
            frames.push((frame.kind(), frame.payload().to_vec()));
        }
        wire = &wire[used.max(1)..];
    }
    frames
}

#[derive(Default)]
struct MockSerial {
    rx: VecDeque<u8>,
    tx: Vec<u8>,
    #[cfg(feature = "embedded-io")]
    closed: bool,
    flushes: usize,
    max_read: Option<usize>,
}

impl MockSerial {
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
    use orion_device_core::{State, StreamPort};
    use orion_msg_session::{Pong, Refusal};

    use super::*;

    impl ErrorType for MockSerial {
        type Error = core::convert::Infallible;
    }

    impl ReadReady for MockSerial {
        fn read_ready(&mut self) -> Result<bool, Self::Error> {
            Ok(!self.rx.is_empty() || self.closed)
        }
    }

    impl Read for MockSerial {
        fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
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

    impl Write for MockSerial {
        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> Result<(), Self::Error> {
            self.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn stream_port_handshakes_exchanges_frames_and_recovers_on_replace() {
        let sock = MockSerial {
            max_read: Some(7),
            ..MockSerial::default()
        };
        let mut port = StreamPort::<MockSerial, 256, 256, 64>::new(sock, "serial-a");

        // Poll sends HELLO over COBS.
        port.pump_read(|_, _| panic!("no frames yet")).expect("ok");
        port.poll_and_write(0, |_, _| {}).expect("ok");
        let sent = decode_all_cobs(&port.port_mut().take_tx());
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, kind::HELLO);
        assert_eq!(port.port_mut().flushes, 1);

        // Welcome + upper-layer Refusal arrive across chunked reads; inline PONG goes out.
        port.port_mut().push_rx(&welcome_bytes(1, 1024));
        port.port_mut().push_rx(&encode_cobs(
            &Refusal {
                request_seq: 1,
                code: 2,
                detail: "hi",
            },
            2,
        ));
        let mut seen = Vec::new();
        port.pump_read(|link, frame| {
            seen.push(frame.kind());
            link.send_with(kind::PONG, |out| {
                orion_wire::body::encode_fields(&Pong { now_ms: 42 }, out).ok()
            })
            .expect("room");
        })
        .expect("ok");
        port.poll_and_write(1, |_, _| {}).expect("ok");
        assert_eq!(port.next_event(), Some(Event::Connected { session: 11 }));
        assert_eq!(seen, [kind::REFUSAL]);
        let replies = decode_all_cobs(&port.port_mut().take_tx());
        assert!(replies.iter().any(|(k, _)| *k == kind::PONG));

        // EOF surfaces as `StreamIoError::Closed`.
        port.port_mut().closed = true;
        assert_eq!(port.pump_read(|_, _| {}), Err(StreamIoError::Closed));

        // Replace port resets decoder/session and re-sends HELLO.
        let _old = port.replace_port(MockSerial::default());
        assert_eq!(port.next_event(), Some(Event::Disconnected));
        assert_eq!(port.device().link.state(), State::Connecting);
        port.poll_and_write(2, |_, _| {}).expect("ok");
        assert_eq!(
            decode_all_cobs(&port.port_mut().take_tx())[0].0,
            kind::HELLO
        );
    }

    #[test]
    fn direct_cobs_tx_matches_orion_wire_bit_for_bit_across_all_edge_cases() {
        let mut port = StreamPort::<MockSerial, 256, 700>::new(MockSerial::default(), "cobs-eq");
        port.poll_and_write(0, |_, _| {}).expect("ok");
        let _ = port.port_mut().take_tx();
        port.port_mut().push_rx(&welcome_bytes(1, 700));
        port.pump_read(|_, _| {}).expect("ok");
        port.poll_and_write(1, |_, _| {}).expect("ok");
        let _ = port.port_mut().take_tx(); // drain initial PING

        // Payloads chosen to hit: empty, all-zeros (coalesce wrap > 64B), trailing zero,
        // exact 254-byte frame (246 payload + 8 overhead), 255-byte frame, 254 non-zero + zero,
        // dense zeros, and sparse zeros > 512 bytes.
        let patterns: [Vec<u8>; 8] = [
            vec![],
            vec![0_u8; 90],
            vec![0x11, 0x22, 0x00],
            vec![0xAA; 246],
            vec![0xBB; 247],
            {
                let mut v = vec![0xCC; 250];
                v.push(0x00);
                v
            },
            (0..300_usize)
                .map(|i| if i % 11 == 0 { 0 } else { (i % 251) as u8 + 1 })
                .collect(),
            (0..600_usize)
                .map(|i| ((i * 37 + 5) & 0xFF) as u8)
                .collect(),
        ];

        for (idx, payload) in patterns.iter().enumerate() {
            let seq = port
                .link()
                .send_with(kind::TOPIC_SAMPLE, |out| {
                    out[..payload.len()].copy_from_slice(payload);
                    Some(payload.len())
                })
                .expect("room");
            let wrote = port.pump_write().expect("write");
            let got_wire = port.port_mut().take_tx();
            assert_eq!(wrote, got_wire.len());

            // Reference bytes from `orion_wire::encode_frame`.
            let mut raw = [0_u8; 700];
            let raw_len = orion_wire::frame::encode(
                orion_wire::FrameHeader::new(kind::TOPIC_SAMPLE, seq),
                payload,
                &mut raw,
            )
            .expect("frame");
            let mut want_wire = [0_u8; 800];
            let want_len = encode_frame(&raw[..raw_len], &mut want_wire).expect("cobs");
            assert_eq!(
                got_wire.as_slice(),
                &want_wire[..want_len],
                "COBS mismatch on pattern {idx} (len {})",
                payload.len()
            );
        }

        // Mid-frame partial `transmit` followed by `pump_write` finishes the exact frame.
        let payload = [0x5A_u8; 100];
        let seq = port
            .link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..payload.len()].copy_from_slice(&payload);
                Some(payload.len())
            })
            .expect("room");
        let mut head = [0_u8; 10];
        let n = port.device_mut().transmit(&mut head);
        assert_eq!(n, 10);
        port.pump_write().expect("finish");
        let mut combined = head[..n].to_vec();
        combined.extend_from_slice(&port.port_mut().take_tx());

        let mut raw = [0_u8; 256];
        let raw_len = orion_wire::frame::encode(
            orion_wire::FrameHeader::new(kind::TOPIC_SAMPLE, seq),
            &payload,
            &mut raw,
        )
        .expect("frame");
        let mut want_wire = [0_u8; 300];
        let want_len = encode_frame(&raw[..raw_len], &mut want_wire).expect("cobs");
        assert_eq!(combined.as_slice(), &want_wire[..want_len]);
    }

    #[test]
    fn stream_port_steady_state_allocates_nothing() {
        struct StaticSerial {
            rx: [u8; 128],
            rx_len: usize,
            rx_pos: usize,
            tx_bytes: usize,
        }
        impl ErrorType for StaticSerial {
            type Error = core::convert::Infallible;
        }
        impl ReadReady for StaticSerial {
            fn read_ready(&mut self) -> Result<bool, Self::Error> {
                Ok(self.rx_pos < self.rx_len)
            }
        }
        impl Read for StaticSerial {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
                let avail = &self.rx[self.rx_pos..self.rx_len];
                let n = avail.len().min(buf.len());
                buf[..n].copy_from_slice(&avail[..n]);
                self.rx_pos += n;
                Ok(n)
            }
        }
        impl Write for StaticSerial {
            fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
                self.tx_bytes += buf.len();
                Ok(buf.len())
            }
            fn flush(&mut self) -> Result<(), Self::Error> {
                Ok(())
            }
        }

        let mut sock = StaticSerial {
            rx: [0; 128],
            rx_len: 0,
            rx_pos: 0,
            tx_bytes: 0,
        };
        let welcome = welcome_bytes(1, 128);
        sock.rx[..welcome.len()].copy_from_slice(&welcome);
        sock.rx_len = welcome.len();

        let mut port = StreamPort::<StaticSerial, 128, 128, 64>::new(sock, "serial-c");
        port.poll_and_write(0, |_, _| {}).expect("hello");
        port.pump_read(|_, _| {}).expect("connected");
        assert_eq!(port.device().link.state(), State::Connected);

        let pong = encode_cobs(&Pong { now_ms: 0 }, 2);
        port.port_mut().rx[..pong.len()].copy_from_slice(&pong);
        let mut now = 1_u32;
        orion_measure::harness::assert_steady_no_allocs("stream port steady", 64, 2_048, || {
            now += 7;
            port.port_mut().rx_pos = 0;
            port.port_mut().rx_len = pong.len();
            port.pump_read(|_, _| {}).expect("ok");
            port.poll_and_write(now, |_, _| {}).expect("ok");
            while port.next_event().is_some() {}
        });
        assert_eq!(port.device().link.state(), State::Connected);
        assert!(port.port_mut().tx_bytes > 0);
    }

    #[test]
    fn stream_port_pump_burst_and_until_idle() {
        use orion_device_core::BurstError;

        let mut port = StreamPort::<MockSerial, 256, 4200, 16>::new(
            MockSerial {
                max_read: Some(16),
                ..MockSerial::default()
            },
            "sb",
        );
        port.poll_and_write(0, |_, _| {}).expect("hello");
        port.port_mut().take_tx();
        port.port_mut().push_rx(&welcome_bytes(1, 8192));
        port.pump_until_idle(|_, _| {}).expect("welcome");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.port_mut().take_tx();
        port.port_mut().flushes = 0;

        // Pre-stage a frame to prove `pump_burst` drains it before calling `produce`.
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
                    for (j, slot) in out[1..4096].iter_mut().enumerate() {
                        *slot = if j % 16 == 0 { 0 } else { 0x5A };
                    }
                    Some(4096)
                })
                .expect("link free");
                idx += 1;
                Ok(true)
            })
            .expect("burst");
        assert!(wrote > 15 * 4096);
        assert_eq!(port.port_mut().flushes, 1);
        let frames = decode_all_cobs(&port.port_mut().take_tx());
        assert_eq!(frames.len(), 16);
        assert_eq!(frames[0].1, b"PREV");
        for i in 0..15 {
            assert_eq!((frames[1 + i].1.len(), frames[1 + i].1[0]), (4096, i as u8));
        }

        // Error mid-burst still flushes completed frames.
        port.port_mut().flushes = 0;
        let mut step = 0_u8;
        let err = port
            .pump_burst(|link| -> Result<bool, &'static str> {
                if step == 3 {
                    return Err("halt");
                }
                link.send_with(kind::TOPIC_SAMPLE, |out| {
                    out[0] = step;
                    Some(1)
                })
                .expect("stage");
                step += 1;
                Ok(true)
            })
            .expect_err("err");
        assert_eq!(err, BurstError::Produce("halt"));
        assert_eq!(port.port_mut().flushes, 1);
        assert_eq!(decode_all_cobs(&port.port_mut().take_tx()).len(), 3);

        // Push 3 distinct COBS frames; small `max_read` delivers them across reads so
        // `pump_until_idle` drains replies in between without `SendError::Busy`.
        port.port_mut().flushes = 0;
        for seq in 1..=3_u16 {
            let (mut raw, mut cobs) = ([0_u8; 32], [0_u8; 40]);
            let n = orion_wire::frame::encode(
                orion_wire::FrameHeader::new(kind::TOPIC_DEMAND, seq),
                &[seq as u8],
                &mut raw,
            )
            .expect("encode");
            let clen = encode_frame(&raw[..n], &mut cobs).expect("cobs");
            port.port_mut().push_rx(&cobs[..clen]);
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
        assert!(rx > 0 && tx > 0 && handled == 3 && port.port_mut().flushes == 1);
        let replies = decode_all_cobs(&port.port_mut().take_tx());
        assert_eq!(
            replies.iter().map(|(_, p)| p[0]).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    #[ignore = "benchmark: run with --release --features embedded-io,stream-fast,crc-slice4 -- --ignored --nocapture"]
    fn bench_stream_port_and_socket_receive_8k() {
        use std::hint::black_box;
        use std::time::Instant;

        use orion_device_core::{DeviceConfig, SocketDevice, StreamDevice};

        struct BenchPort {
            rx: Vec<u8>,
            rx_pos: usize,
            tx_sink: [u8; 8_400],
            tx_len: usize,
            read_calls: u64,
            write_calls: u64,
        }
        impl ErrorType for BenchPort {
            type Error = core::convert::Infallible;
        }
        impl ReadReady for BenchPort {
            fn read_ready(&mut self) -> Result<bool, Self::Error> {
                Ok(self.rx_pos < self.rx.len())
            }
        }
        impl Read for BenchPort {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
                self.read_calls += 1;
                let avail = &self.rx[self.rx_pos..];
                let n = avail.len().min(buf.len());
                buf[..n].copy_from_slice(&avail[..n]);
                self.rx_pos += n;
                Ok(n)
            }
        }
        impl Write for BenchPort {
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
            .map(|i| (i.wrapping_mul(37).wrapping_add(13) & 0xFF) as u8)
            .collect();
        let mut raw = vec![0_u8; BUF_CAP];
        let flen = orion_wire::frame::encode(
            orion_wire::FrameHeader::new(kind::TOPIC_SAMPLE, 1),
            &payload,
            &mut raw,
        )
        .expect("encode");
        let mut cobs = vec![0_u8; 8_400];
        let clen = encode_frame(&raw[..flen], &mut cobs).expect("cobs");
        let cobs = cobs[..clen].to_vec();

        let iters = 20_000_usize;
        let total_mb = (flen * iters) as f64 / (1024.0 * 1024.0);

        // 1. Legacy 32-byte UartPort-style loop over StreamDevice.
        let mut legacy = StreamDevice::<BUF_CAP, BUF_CAP>::new(DeviceConfig::new("legacy"));
        legacy.link.poll(0);
        let mut tmp = [0_u8; 32];
        while legacy.transmit(&mut tmp) != 0 {}
        legacy.receive(&welcome_bytes(1, 16_384), |_, _| {});
        let mut lport = BenchPort {
            rx: cobs.clone(),
            rx_pos: 0,
            tx_sink: [0; 8_400],
            tx_len: 0,
            read_calls: 0,
            write_calls: 0,
        };
        let t0 = Instant::now();
        let mut rx_seen = 0_usize;
        for _ in 0..iters {
            lport.rx_pos = 0;
            while lport.read_ready().unwrap() {
                let n = lport.read(&mut tmp).unwrap();
                legacy.receive(&tmp[..n], |_, f| {
                    rx_seen = rx_seen.wrapping_add(f.payload().len());
                });
            }
        }
        let lrx_s = t0.elapsed().as_secs_f64();
        let lrx_calls = lport.read_calls as f64 / iters as f64;
        black_box(rx_seen);

        let t1 = Instant::now();
        for _ in 0..iters {
            lport.tx_len = 0;
            legacy
                .link
                .send_with(kind::TOPIC_SAMPLE, |out| {
                    out[..payload.len()].copy_from_slice(black_box(&payload));
                    Some(payload.len())
                })
                .expect("send");
            loop {
                let n = legacy.transmit(&mut tmp);
                if n == 0 {
                    break;
                }
                lport.write_all(&tmp[..n]).unwrap();
            }
        }
        let ltx_s = t1.elapsed().as_secs_f64();
        let ltx_calls = lport.write_calls as f64 / iters as f64;
        println!(
            "Legacy 32B UartPort 8K: RX {:7.1} MiB/s ({:5.2} us, {:5.1} read()/f) | TX {:7.1} MiB/s ({:5.2} us, {:5.1} write()/f)",
            total_mb / lrx_s,
            lrx_s * 1e6 / iters as f64,
            lrx_calls,
            total_mb / ltx_s,
            ltx_s * 1e6 / iters as f64,
            ltx_calls,
        );

        // 2. New zero-copy StreamPort (256B bulk RX + direct COBS TX).
        let sport_sock = BenchPort {
            rx: welcome_bytes(1, 16_384),
            rx_pos: 0,
            tx_sink: [0; 8_400],
            tx_len: 0,
            read_calls: 0,
            write_calls: 0,
        };
        let mut sport = StreamPort::<BenchPort, BUF_CAP, BUF_CAP>::new(sport_sock, "stream");
        sport.poll_and_write(0, |_, _| {}).expect("hello");
        sport.pump_read(|_, _| {}).expect("welcome");
        assert_eq!(sport.device().link.state(), State::Connected);
        sport.port_mut().rx = cobs;
        sport.port_mut().read_calls = 0;
        sport.port_mut().write_calls = 0;

        let t2 = Instant::now();
        let mut srx_seen = 0_usize;
        for _ in 0..iters {
            sport.port_mut().rx_pos = 0;
            sport
                .pump_read(|_, f| {
                    srx_seen = srx_seen.wrapping_add(f.payload().len());
                })
                .expect("rx");
        }
        let srx_s = t2.elapsed().as_secs_f64();
        let srx_calls = sport.port_mut().read_calls as f64 / iters as f64;
        black_box(srx_seen);

        let t3 = Instant::now();
        let mut stx_bytes = 0_usize;
        for _ in 0..iters {
            sport.port_mut().tx_len = 0;
            sport
                .link()
                .send_with(kind::TOPIC_SAMPLE, |out| {
                    out[..payload.len()].copy_from_slice(black_box(&payload));
                    Some(payload.len())
                })
                .expect("send");
            stx_bytes = stx_bytes.wrapping_add(sport.pump_write().expect("tx"));
        }
        let stx_s = t3.elapsed().as_secs_f64();
        let stx_calls = sport.port_mut().write_calls as f64 / iters as f64;
        black_box(stx_bytes);
        println!(
            "Zero-copy StreamPort 8K: RX {:7.1} MiB/s ({:5.2} us, {:5.1} read()/f) | TX {:7.1} MiB/s ({:5.2} us, {:5.1} write()/f)",
            total_mb / srx_s,
            srx_s * 1e6 / iters as f64,
            srx_calls,
            total_mb / stx_s,
            stx_s * 1e6 / iters as f64,
            stx_calls,
        );

        // 3. SocketDevice::receive whole-slice zero-copy fast path vs split-slice reassembly.
        let mut sock_dev = SocketDevice::<BUF_CAP, BUF_CAP>::new(DeviceConfig::client("sock"));
        sock_dev.link.poll(0);
        let mut drain = [0_u8; 128];
        while sock_dev.transmit(&mut drain) != 0 {}
        let mut wframe = [0_u8; 256];
        let wlen = encode_body(
            &Welcome {
                node: "host".parse().expect("name"),
                session: 1,
                heartbeat_ms: 100,
                max_frame: 16_384,
                revision: 1,
                idle_ms: 0,
                level: orion_wire::INTERFACE_LEVEL,
            },
            1,
            &mut wframe,
        )
        .unwrap();
        let mut wwire = Vec::with_capacity(4 + wlen);
        wwire.extend_from_slice(&(wlen as u32).to_le_bytes());
        wwire.extend_from_slice(&wframe[..wlen]);
        sock_dev.receive(&wwire, |_, _| {}).unwrap();

        let mut swire = Vec::with_capacity(4 + flen);
        swire.extend_from_slice(&(flen as u32).to_le_bytes());
        swire.extend_from_slice(&raw[..flen]);
        let (part_a, part_b) = swire.split_at(swire.len() / 2);

        let t4 = Instant::now();
        let mut split_seen = 0_usize;
        for _ in 0..iters {
            sock_dev
                .receive(black_box(part_a), |_, f| {
                    split_seen = split_seen.wrapping_add(f.payload().len());
                })
                .unwrap();
            sock_dev
                .receive(black_box(part_b), |_, f| {
                    split_seen = split_seen.wrapping_add(f.payload().len());
                })
                .unwrap();
        }
        let split_s = t4.elapsed().as_secs_f64();
        black_box(split_seen);

        let t5 = Instant::now();
        let mut whole_seen = 0_usize;
        for _ in 0..iters {
            sock_dev
                .receive(black_box(&swire), |_, f| {
                    whole_seen = whole_seen.wrapping_add(f.payload().len());
                })
                .unwrap();
        }
        let whole_s = t5.elapsed().as_secs_f64();
        black_box(whole_seen);
        println!(
            "SocketDevice::receive 8K: split-copy {:7.1} MiB/s ({:5.2} us) | whole zero-copy {:7.1} MiB/s ({:5.2} us)",
            total_mb / split_s,
            split_s * 1e6 / iters as f64,
            total_mb / whole_s,
            whole_s * 1e6 / iters as f64,
        );
    }
}

#[cfg(feature = "embedded-io-async")]
mod async_tests {
    use core::future::Future;
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};

    use embedded_io_async::{ErrorType, Read, Write};
    use orion_device_core::AsyncStreamPort;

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

    struct AsyncMock(MockSerial);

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
    fn async_stream_port_handshakes_reads_and_flushes() {
        let mut port = AsyncStreamPort::<AsyncMock, 256, 256, 64>::new(
            AsyncMock(MockSerial {
                max_read: Some(9),
                ..MockSerial::default()
            }),
            "serial-async",
        );

        let wrote = block_on(port.poll_and_flush(0, |_, _| {})).expect("ok");
        assert!(wrote > 8);
        assert_eq!(
            decode_all_cobs(&port.port_mut().0.take_tx())[0].0,
            kind::HELLO
        );

        port.port_mut().0.push_rx(&welcome_bytes(1, 512));
        while !port.port_mut().0.rx.is_empty() {
            block_on(port.read_once(|_, _| panic!("session frame"))).expect("ok");
        }
        assert_eq!(port.next_event(), Some(Event::Connected { session: 11 }));

        // Pipelined 15-frame burst flushes once.
        port.port_mut().0.take_tx();
        port.port_mut().0.flushes = 0;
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
        assert_eq!(port.port_mut().0.flushes, 1);
        assert_eq!(decode_all_cobs(&port.port_mut().0.take_tx()).len(), 15);

        // EOF surfaces as `StreamIoError::Closed`.
        assert_eq!(
            block_on(port.read_once(|_, _| {})),
            Err(StreamIoError::Closed)
        );
    }
}
