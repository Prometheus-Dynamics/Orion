//! Unit tests for zero-alloc [`PortStats`] counters across `SocketPort`, `AsyncSocketPort`,
//! `StreamPort`, and `AsyncStreamPort`: tx/rx frames & bytes, corrupt-frame `rx_errors`,
//! `tx_errors` on I/O failure, `busy_drops` on `SendError::Busy`, `reconnects`, and `reset_stats`.

use std::collections::VecDeque;

use orion_msg_session::Welcome;
use orion_wire::{Body, encode_body, encode_frame};

fn welcome() -> Welcome {
    Welcome {
        node: "host".parse().expect("name"),
        session: 7,
        heartbeat_ms: 100,
        max_frame: 512,
        revision: 1,
        idle_ms: 0,
        level: orion_wire::INTERFACE_LEVEL,
    }
}

fn encode_socket<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
    let mut raw = [0_u8; 256];
    let n = encode_body(body, seq, &mut raw).expect("encode");
    let mut out = Vec::with_capacity(4 + n);
    out.extend_from_slice(&(n as u32).to_le_bytes());
    out.extend_from_slice(&raw[..n]);
    out
}

fn encode_cobs<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
    let mut raw = [0_u8; 256];
    let n = encode_body(body, seq, &mut raw).expect("encode");
    let mut wire = [0_u8; 300];
    let clen = encode_frame(&raw[..n], &mut wire).expect("cobs");
    wire[..clen].to_vec()
}

#[derive(Default)]
struct FalliblePort {
    rx: VecDeque<u8>,
    tx: Vec<u8>,
    fail_write: bool,
    fail_read_ready: bool,
}

#[cfg(feature = "embedded-io")]
mod blocking_stats {
    use embedded_io::{ErrorKind, ErrorType, Read, ReadReady, Write};
    use orion_device_core::{PortStats, SendError, SocketPort, StreamPort};
    use orion_wire::kind;

    use super::*;

    impl ErrorType for FalliblePort {
        type Error = ErrorKind;
    }

    impl ReadReady for FalliblePort {
        fn read_ready(&mut self) -> Result<bool, Self::Error> {
            if self.fail_read_ready {
                return Err(ErrorKind::BrokenPipe);
            }
            Ok(!self.rx.is_empty())
        }
    }

    impl Read for FalliblePort {
        fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            let mut n = 0;
            while n < buf.len() {
                let Some(b) = self.rx.pop_front() else {
                    break;
                };
                buf[n] = b;
                n += 1;
            }
            Ok(n)
        }
    }

    impl Write for FalliblePort {
        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            if self.fail_write {
                return Err(ErrorKind::BrokenPipe);
            }
            self.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> Result<(), Self::Error> {
            if self.fail_write {
                return Err(ErrorKind::BrokenPipe);
            }
            Ok(())
        }
    }

    #[test]
    fn socket_port_tracks_frames_bytes_errors_busy_drops_and_reconnects() {
        let mut port = SocketPort::<FalliblePort, 256, 256>::client(FalliblePort::default(), "st");
        assert_eq!(port.stats(), PortStats::new());

        // Preamble (0 frames, 6 bytes) + welcome (1 RX frame) + hello (1 TX frame).
        port.poll_and_write(0, |_, _| {}).expect("preamble");
        port.socket_mut().rx.push_back(0x00);
        port.pump_read(|_, _| {}).expect("status");
        port.pump_write().expect("hello");
        port.socket_mut().rx.extend(encode_socket(&welcome(), 1));
        port.pump_read(|_, _| {}).expect("welcome");

        let s = port.stats();
        assert_eq!(s.tx_frames, 1);
        assert_eq!(s.rx_frames, 1);
        assert!(s.tx_bytes > 6 && s.rx_bytes > 4);
        assert_eq!(
            (s.rx_errors, s.tx_errors, s.reconnects, s.busy_drops),
            (0, 0, 0, 0)
        );

        // Corrupt CRC frame increments `rx_errors` without dropping the session, and the next
        // valid frame still arrives.
        let mut bad = encode_socket(&welcome(), 2);
        let last = bad.len() - 1;
        bad[last] ^= 0xFF;
        port.socket_mut().rx.extend(bad);
        let mut good_raw = [0_u8; 32];
        let n = orion_wire::frame::encode(
            orion_wire::FrameHeader::new(kind::TOPIC_DEMAND, 3),
            &[42],
            &mut good_raw,
        )
        .expect("encode");
        port.socket_mut().rx.extend((n as u32).to_le_bytes());
        port.socket_mut().rx.extend(&good_raw[..n]);
        let mut saw_good = false;
        port.pump_read(|_, f| {
            if f.payload() == [42] {
                saw_good = true;
            }
        })
        .expect("resync");
        assert!(saw_good);
        assert_eq!(port.stats().rx_errors, 1);
        assert_eq!(port.stats().rx_frames, 2);

        // Staging while busy increments `busy_drops`.
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[0] = 1;
                Some(1)
            })
            .expect("first");
        assert_eq!(
            port.link().send_with(kind::TOPIC_SAMPLE, |_| Some(1)),
            Err(SendError::Busy)
        );
        assert_eq!(port.stats().busy_drops, 1);

        // Write error increments `tx_errors`.
        port.socket_mut().fail_write = true;
        assert_eq!(port.pump_write(), Err(ErrorKind::BrokenPipe));
        assert_eq!(port.stats().tx_errors, 1);

        // `read_ready` I/O failure must increment `rx_errors` on both `pump_read` and
        // `pump_until_idle`.
        port.socket_mut().fail_write = false;
        port.socket_mut().fail_read_ready = true;
        let rx_err_before = port.stats().rx_errors;
        assert!(port.pump_read(|_, _| {}).is_err());
        assert_eq!(port.stats().rx_errors, rx_err_before + 1);
        assert!(port.pump_until_idle(|_, _| {}).is_err());
        assert_eq!(port.stats().rx_errors, rx_err_before + 2);
        port.socket_mut().fail_read_ready = false;

        // `replace_socket` increments `reconnects` while preserving cumulative counters.
        port.replace_socket(FalliblePort::default());
        assert_eq!(port.stats().reconnects, 1);
        assert_eq!(port.stats().tx_errors, 1);
        assert_eq!(port.stats().busy_drops, 1);

        port.reset_stats();
        assert_eq!(port.stats(), PortStats::new());
    }

    #[test]
    fn stream_port_tracks_frames_bytes_cobs_noise_errors_busy_drops_and_reconnects() {
        let mut port = StreamPort::<FalliblePort, 256, 256, 64>::new(FalliblePort::default(), "ss");
        assert_eq!(port.stats(), PortStats::new());

        port.poll_and_write(0, |_, _| {}).expect("hello");
        port.port_mut().rx.extend(encode_cobs(&welcome(), 1));
        port.pump_read(|_, _| {}).expect("welcome");

        let s = port.stats();
        assert_eq!((s.tx_frames, s.rx_frames), (1, 1));
        assert!(s.tx_bytes > 0 && s.rx_bytes > 0);
        assert_eq!(s.rx_errors, 0);

        // Inject garbage COBS + corrupted-CRC frame followed by a valid frame.
        port.port_mut().rx.extend([0x55, 0xAA, 0x13, 0x00]);
        let mut bad = encode_cobs(&welcome(), 2);
        bad[3] ^= 0x40;
        port.port_mut().rx.extend(bad);
        let mut raw = [0_u8; 32];
        let mut wire = [0_u8; 40];
        let n = orion_wire::frame::encode(
            orion_wire::FrameHeader::new(kind::TOPIC_DEMAND, 3),
            &[99],
            &mut raw,
        )
        .expect("encode");
        let w = encode_frame(&raw[..n], &mut wire).expect("cobs");
        port.port_mut().rx.extend(&wire[..w]);

        let mut saw = false;
        port.pump_read(|_, f| {
            if f.payload() == [99] {
                saw = true;
            }
        })
        .expect("read");
        assert!(saw);
        assert_eq!(port.stats().rx_errors, 2);
        assert_eq!(port.device().rx_stats().dropped(), 2);
        assert_eq!(port.stats().rx_frames, 2);

        // Busy drop + write error + reconnect.
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[0] = 7;
                Some(1)
            })
            .expect("stage");
        assert_eq!(
            port.link().send_with(kind::TOPIC_SAMPLE, |_| Some(1)),
            Err(SendError::Busy)
        );
        port.port_mut().fail_write = true;
        assert_eq!(port.pump_write(), Err(ErrorKind::BrokenPipe));
        port.replace_port(FalliblePort::default());

        let s = port.stats();
        assert_eq!((s.busy_drops, s.tx_errors, s.reconnects), (1, 1, 1));

        port.reset_stats();
        assert_eq!(port.stats(), PortStats::new());
    }
}

#[cfg(feature = "embedded-io-async")]
mod async_stats {
    use core::future::Future;
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};

    use embedded_io_async::{ErrorKind, ErrorType, Read, Write};
    use orion_device_core::{AsyncSocketPort, AsyncStreamPort};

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

    struct AsyncFallible(FalliblePort);

    impl ErrorType for AsyncFallible {
        type Error = ErrorKind;
    }

    impl Read for AsyncFallible {
        async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            let mut n = 0;
            while n < buf.len() {
                let Some(b) = self.0.rx.pop_front() else {
                    break;
                };
                buf[n] = b;
                n += 1;
            }
            Ok(n)
        }
    }

    impl Write for AsyncFallible {
        async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            if self.0.fail_write {
                return Err(ErrorKind::BrokenPipe);
            }
            self.0.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        async fn flush(&mut self) -> Result<(), Self::Error> {
            if self.0.fail_write {
                return Err(ErrorKind::BrokenPipe);
            }
            Ok(())
        }
    }

    #[test]
    fn async_ports_track_stats_and_reset() {
        let mut sp = AsyncSocketPort::<AsyncFallible, 256, 256>::client(
            AsyncFallible(FalliblePort::default()),
            "as",
        );
        block_on(sp.poll_and_flush(0, |_, _| {})).expect("preamble");
        sp.socket_mut().0.rx.push_back(0x00);
        block_on(sp.read_once(|_, _| {})).expect("status");
        block_on(sp.flush_tx()).expect("hello");
        sp.socket_mut().0.rx.extend(encode_socket(&welcome(), 1));
        while !sp.socket_mut().0.rx.is_empty() {
            block_on(sp.read_once(|_, _| {})).expect("welcome");
        }
        assert_eq!((sp.stats().tx_frames, sp.stats().rx_frames), (1, 1));
        sp.replace_socket(AsyncFallible(FalliblePort::default()));
        assert_eq!(sp.stats().reconnects, 1);

        let mut stp = AsyncStreamPort::<AsyncFallible, 256, 256, 64>::new(
            AsyncFallible(FalliblePort::default()),
            "ast",
        );
        block_on(stp.poll_and_flush(0, |_, _| {})).expect("hello");
        stp.port_mut().0.rx.extend(encode_cobs(&welcome(), 1));
        block_on(stp.read_once(|_, _| {})).expect("welcome");
        assert_eq!((stp.stats().tx_frames, stp.stats().rx_frames), (1, 1));
        stp.replace_port(AsyncFallible(FalliblePort::default()));
        assert_eq!(stp.stats().reconnects, 1);
    }
}
