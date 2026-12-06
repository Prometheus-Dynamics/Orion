//! Regression tests for coalesced COBS TX framing and per-frame RX reply draining on
//! `StreamPort` (`embedded-io`) and `AsyncStreamPort` (`embedded-io-async`).

use std::collections::VecDeque;

use orion_device_core::StreamDevice;
use orion_msg_session::Welcome;
use orion_wire::{FrameHeader, StreamDecoder, encode_body, encode_frame, kind};

fn encode_cobs<B: orion_wire::Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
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
            session: 9,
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
struct RecordingPort {
    rx: VecDeque<u8>,
    tx: Vec<u8>,
    write_sizes: Vec<usize>,
    flushes: usize,
}

impl RecordingPort {
    fn clear_tx(&mut self) {
        self.tx.clear();
        self.write_sizes.clear();
        self.flushes = 0;
    }
}

#[cfg(feature = "embedded-io")]
mod blocking {
    use embedded_io::{ErrorType, Read, ReadReady, Write};
    use orion_device_core::{DeviceConfig, StreamPort};

    use super::*;

    impl ErrorType for RecordingPort {
        type Error = core::convert::Infallible;
    }

    impl ReadReady for RecordingPort {
        fn read_ready(&mut self) -> Result<bool, Self::Error> {
            Ok(!self.rx.is_empty())
        }
    }

    impl Read for RecordingPort {
        fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            let n = self.rx.len().min(buf.len());
            for slot in &mut buf[..n] {
                *slot = self.rx.pop_front().expect("len checked");
            }
            Ok(n)
        }
    }

    impl Write for RecordingPort {
        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.write_sizes.push(buf.len());
            self.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> Result<(), Self::Error> {
            self.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn cobs_tx_coalesces_leading_delimiter_and_4k_frames_without_one_byte_writes() {
        let mut port =
            StreamPort::<RecordingPort, 256, 4200>::new(RecordingPort::default(), "coalesce-sync");

        // Initial HELLO carries a leading 0x00 delimiter: both must go in a single write().
        port.poll_and_write(0, |_, _| {}).expect("hello");
        assert_eq!(
            port.port_mut().write_sizes.len(),
            1,
            "HELLO + leading delimiter must coalesce into 1 write, got {:?}",
            port.port_mut().write_sizes
        );
        assert_eq!(port.port_mut().tx.first(), Some(&0));
        assert_eq!(decode_all_cobs(&port.port_mut().tx)[0].0, kind::HELLO);

        // Connect and drain initial PING.
        port.port_mut().clear_tx();
        port.port_mut().rx.extend(welcome_bytes(1, 8192));
        port.pump_read(|_, _| {}).expect("welcome");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.port_mut().clear_tx();

        // A 4 KiB frame with sparse zeros (many runs >= 32 B) must emit only 256 B chunks + tail.
        let payload: Vec<u8> = (0..4096_usize)
            .map(|i| if i % 97 == 0 { 0 } else { (i % 251) as u8 + 1 })
            .collect();
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..payload.len()].copy_from_slice(&payload);
                Some(payload.len())
            })
            .expect("stage 4k");
        let wrote = port.pump_write().expect("write 4k");
        let sizes = port.port_mut().write_sizes.clone();
        assert_eq!(wrote, port.port_mut().tx.len());
        assert!(
            sizes.len() <= 17,
            "expected <= 17 writes for 4 KiB COBS frame, got {} ({sizes:?})",
            sizes.len()
        );
        assert!(
            sizes.iter().all(|&s| s > 1),
            "must never issue 1-byte writes, got {sizes:?}"
        );
        assert!(
            sizes[..sizes.len() - 1].iter().all(|&s| s == 256),
            "all non-final chunks must be 256 bytes, got {sizes:?}"
        );
        let decoded = decode_all_cobs(&port.port_mut().tx);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].1, payload);
    }

    #[test]
    fn pump_until_idle_drains_replies_between_frames_in_one_rx_chunk() {
        let mut port = StreamPort::<RecordingPort, 256, 256, 256>::new(
            RecordingPort::default(),
            "multi-rx-port",
        );
        port.poll_and_write(0, |_, _| {}).expect("hello");
        port.port_mut().rx.extend(welcome_bytes(1, 512));
        port.pump_until_idle(|_, _| {}).expect("welcome");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.port_mut().clear_tx();

        // Pack 4 small frames well within one 256-byte RX chunk so a single read() delivers all 4.
        let mut batch = Vec::new();
        for seq in 1..=4_u16 {
            let (mut raw, mut cobs) = ([0_u8; 32], [0_u8; 40]);
            let n = orion_wire::frame::encode(
                FrameHeader::new(kind::TOPIC_DEMAND, seq),
                &[seq as u8],
                &mut raw,
            )
            .expect("encode");
            let clen = encode_frame(&raw[..n], &mut cobs).expect("cobs");
            batch.extend_from_slice(&cobs[..clen]);
        }
        assert!(batch.len() < 256);
        port.port_mut().rx.extend(&batch);

        let mut handled = 0_usize;
        port.pump_until_idle(|link, frame| {
            handled += 1;
            let tag = frame.payload()[0];
            link.send_with(kind::TOPIC_SAMPLE, |out| {
                out[0] = tag;
                Some(1)
            })
            .expect("reply slot drained before next frame in chunk");
        })
        .expect("pump_until_idle");

        assert_eq!(handled, 4);
        assert_eq!(port.stats().busy_drops, 0);
        let replies = decode_all_cobs(&port.port_mut().tx);
        assert_eq!(
            replies.iter().map(|(_, p)| p[0]).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );

        // Same check on bare StreamDevice::pump_until_idle.
        let mut dev = StreamDevice::<256, 256>::new(DeviceConfig::new("multi-rx-dev"));
        let mut raw_port = RecordingPort::default();
        dev.poll_and_write(&mut raw_port, 0, |_, _| {})
            .expect("hello");
        raw_port.rx.extend(welcome_bytes(1, 512));
        dev.pump_until_idle::<_, 256>(&mut raw_port, |_, _| {})
            .expect("welcome");
        dev.poll_and_write(&mut raw_port, 1, |_, _| {})
            .expect("ping");
        raw_port.clear_tx();
        raw_port.rx.extend(&batch);

        dev.pump_until_idle::<_, 256>(&mut raw_port, |link, frame| {
            let tag = frame.payload()[0];
            link.send_with(kind::TOPIC_SAMPLE, |out| {
                out[0] = tag;
                Some(1)
            })
            .expect("device reply drained between frames");
        })
        .expect("dev pump_until_idle");
        assert_eq!(dev.link.busy_drops(), 0);
        let dev_replies = decode_all_cobs(&raw_port.tx);
        assert_eq!(
            dev_replies.iter().map(|(_, p)| p[0]).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
    }

    #[test]
    fn pump_burst_coalesces_small_frames_across_boundaries() {
        let mut port =
            StreamPort::<RecordingPort, 256, 256>::new(RecordingPort::default(), "burst-coal");
        port.poll_and_write(0, |_, _| {}).expect("hello");
        port.port_mut().rx.extend(welcome_bytes(1, 512));
        port.pump_read(|_, _| {}).expect("welcome");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.port_mut().clear_tx();

        let mut sent = 0_u8;
        let slice = port
            .pump_burst_n(16, |link| -> Result<bool, ()> {
                if sent == 8 {
                    return Ok(false);
                }
                let tag = sent;
                link.send_with(kind::TOPIC_SAMPLE, |out| {
                    out[0] = tag;
                    out[1..20].fill(tag.wrapping_add(0x11));
                    Some(20)
                })
                .expect("stage");
                sent += 1;
                Ok(true)
            })
            .expect("burst");
        assert_eq!(slice.bytes, port.port_mut().tx.len());
        assert!(!slice.more);
        assert_eq!(port.port_mut().flushes, 1);
        let writes = port.port_mut().write_sizes.len();
        assert!(
            writes <= 3,
            "8 small frames must coalesce across boundaries into <= 3 writes, got {writes} ({:?})",
            port.port_mut().write_sizes
        );
        let decoded = decode_all_cobs(&port.port_mut().tx);
        assert_eq!(decoded.len(), 8);
        for (i, (k, payload)) in decoded.iter().enumerate() {
            assert_eq!(*k, kind::TOPIC_SAMPLE);
            assert_eq!(payload.len(), 20);
            assert_eq!(payload[0], i as u8);
        }
    }

    #[test]
    fn partial_tx_error_rearms_leading_delimiter_so_retry_decodes_cleanly() {
        struct FailSecondWrite {
            inner: RecordingPort,
            fail_on_call: Option<usize>,
            calls: usize,
        }
        impl ErrorType for FailSecondWrite {
            type Error = embedded_io::ErrorKind;
        }
        impl ReadReady for FailSecondWrite {
            fn read_ready(&mut self) -> Result<bool, Self::Error> {
                Ok(!self.inner.rx.is_empty())
            }
        }
        impl Read for FailSecondWrite {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
                let n = self.inner.rx.len().min(buf.len());
                for slot in &mut buf[..n] {
                    *slot = self.inner.rx.pop_front().expect("len checked");
                }
                Ok(n)
            }
        }
        impl Write for FailSecondWrite {
            fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
                self.calls += 1;
                if self.fail_on_call == Some(self.calls) {
                    return Err(embedded_io::ErrorKind::Interrupted);
                }
                self.inner.write_sizes.push(buf.len());
                self.inner.tx.extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> Result<(), Self::Error> {
                self.inner.flushes += 1;
                Ok(())
            }
        }

        let mut port = StreamPort::<FailSecondWrite, 256, 600>::new(
            FailSecondWrite {
                inner: RecordingPort::default(),
                fail_on_call: None,
                calls: 0,
            },
            "retry-delim",
        );
        port.poll_and_write(0, |_, _| {}).expect("hello");
        port.port_mut().inner.rx.extend(welcome_bytes(1, 1024));
        port.pump_read(|_, _| {}).expect("welcome");
        port.poll_and_write(1, |_, _| {}).expect("ping");
        port.port_mut().inner.clear_tx();

        // Stage a 400 B payload (> 256 B COALESCE_BUF) and inject an error on the 2nd write().
        let payload: Vec<u8> = (0..400_usize).map(|i| (i % 251) as u8 + 1).collect();
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..payload.len()].copy_from_slice(&payload);
                Some(payload.len())
            })
            .expect("stage 400B");
        port.port_mut().calls = 0;
        port.port_mut().fail_on_call = Some(2);
        assert_eq!(
            port.pump_write().expect_err("mid-frame error"),
            embedded_io::ErrorKind::Interrupted
        );
        assert_eq!(port.port_mut().inner.tx.len(), 256);

        // Retry with error cleared: must emit a leading 0x00 to terminate the aborted 256 B
        // prefix so the host decoder cleanly recovers and decodes the retried frame.
        port.port_mut().fail_on_call = None;
        port.pump_write().expect("retry ok");
        let decoded = decode_all_cobs(&port.port_mut().inner.tx);
        assert_eq!(
            decoded.len(),
            1,
            "retried frame must decode after 0x00 resync"
        );
        assert_eq!(decoded[0].1, payload);
    }
}

#[cfg(feature = "embedded-io-async")]
mod asynchronous {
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

    struct AsyncRecording(RecordingPort);

    impl ErrorType for AsyncRecording {
        type Error = core::convert::Infallible;
    }

    impl Read for AsyncRecording {
        async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            let n = self.0.rx.len().min(buf.len());
            for slot in &mut buf[..n] {
                *slot = self.0.rx.pop_front().expect("len checked");
            }
            Ok(n)
        }
    }

    impl Write for AsyncRecording {
        async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.0.write_sizes.push(buf.len());
            self.0.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        async fn flush(&mut self) -> Result<(), Self::Error> {
            self.0.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn async_cobs_tx_coalesces_leading_delimiter_and_4k_frames() {
        let mut port = AsyncStreamPort::<AsyncRecording, 256, 4200>::new(
            AsyncRecording(RecordingPort::default()),
            "coalesce-async",
        );

        block_on(port.poll_and_flush(0, |_, _| {})).expect("hello");
        assert_eq!(
            port.port_mut().0.write_sizes.len(),
            1,
            "async HELLO + leading delimiter must coalesce into 1 write, got {:?}",
            port.port_mut().0.write_sizes
        );

        port.port_mut().0.clear_tx();
        port.port_mut().0.rx.extend(welcome_bytes(1, 8192));
        block_on(port.read_once(|_, _| {})).expect("welcome");
        block_on(port.poll_and_flush(1, |_, _| {})).expect("ping");
        port.port_mut().0.clear_tx();

        let payload: Vec<u8> = (0..4096_usize)
            .map(|i| if i % 97 == 0 { 0 } else { (i % 251) as u8 + 1 })
            .collect();
        port.link()
            .send_with(kind::TOPIC_SAMPLE, |out| {
                out[..payload.len()].copy_from_slice(&payload);
                Some(payload.len())
            })
            .expect("stage 4k");
        let wrote = block_on(port.flush_tx()).expect("write 4k");
        let sizes = port.port_mut().0.write_sizes.clone();
        assert_eq!(wrote, port.port_mut().0.tx.len());
        assert!(sizes.len() <= 17, "got {} writes ({sizes:?})", sizes.len());
        assert!(sizes.iter().all(|&s| s > 1), "got 1-byte write: {sizes:?}");
        assert!(sizes[..sizes.len() - 1].iter().all(|&s| s == 256));
        assert_eq!(decode_all_cobs(&port.port_mut().0.tx)[0].1, payload);
    }

    #[test]
    fn async_send_burst_coalesces_small_frames_across_boundaries() {
        let mut port = AsyncStreamPort::<AsyncRecording, 256, 256>::new(
            AsyncRecording(RecordingPort::default()),
            "async-burst-coal",
        );
        block_on(port.poll_and_flush(0, |_, _| {})).expect("hello");
        port.port_mut().0.rx.extend(welcome_bytes(1, 512));
        block_on(port.read_once(|_, _| {})).expect("welcome");
        block_on(port.poll_and_flush(1, |_, _| {})).expect("ping");
        port.port_mut().0.clear_tx();

        let mut sent = 0_u8;
        let slice = block_on(port.send_burst_n(16, |link| -> Result<bool, ()> {
            if sent == 8 {
                return Ok(false);
            }
            let tag = sent;
            link.send_with(kind::TOPIC_SAMPLE, |out| {
                out[0] = tag;
                out[1..20].fill(tag.wrapping_add(0x21));
                Some(20)
            })
            .expect("stage");
            sent += 1;
            Ok(true)
        }))
        .expect("async burst");
        assert_eq!(slice.bytes, port.port_mut().0.tx.len());
        assert!(!slice.more);
        assert_eq!(port.port_mut().0.flushes, 1);
        let writes = port.port_mut().0.write_sizes.len();
        assert!(
            writes <= 3,
            "8 small frames must coalesce into <= 3 async writes, got {writes} ({:?})",
            port.port_mut().0.write_sizes
        );
        let decoded = decode_all_cobs(&port.port_mut().0.tx);
        assert_eq!(decoded.len(), 8);
        for (i, (k, payload)) in decoded.iter().enumerate() {
            assert_eq!(*k, kind::TOPIC_SAMPLE);
            assert_eq!(payload.len(), 20);
            assert_eq!(payload[0], i as u8);
        }
    }
}
