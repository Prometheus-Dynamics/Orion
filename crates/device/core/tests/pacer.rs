//! Tests for [`TxPacer`], [`Lane`], and bounded burst slicing (`pump_burst_n` / `send_burst_n`)
//! across blocking and async `SocketPort` and `StreamPort`.

use orion_device_core::{DeviceConfig, Lane, StreamDevice, TxPacer};
use orion_msg_session::Welcome;
use orion_wire::{encode_body, encode_frame, kind};

fn connected_stream() -> StreamDevice<256, 256> {
    let mut dev = StreamDevice::<256, 256>::new(DeviceConfig::new("pacer-mcu"));
    let mut out = [0_u8; 256];
    dev.link.poll(0);
    while dev.transmit(&mut out) != 0 {}
    let mut raw = [0_u8; 128];
    let n = encode_body(
        &Welcome {
            node: "host".parse().expect("node"),
            session: 1,
            heartbeat_ms: 100,
            max_frame: 256,
            revision: 1,
            idle_ms: 0,
            level: orion_wire::INTERFACE_LEVEL,
        },
        1,
        &mut raw,
    )
    .expect("welcome");
    let mut cobs = [0_u8; 160];
    let w = encode_frame(&raw[..n], &mut cobs).expect("cobs");
    dev.receive(&cobs[..w], |_, _| {});
    dev
}

#[test]
fn tx_pacer_enforces_urgent_priority_anti_starvation_and_zero_busy_drops() {
    let mut dev = connected_stream();
    let mut out = [0_u8; 256];
    let mut pacer = TxPacer::new(2);

    let mut urgent_left = 1_usize;
    let mut high_left = 5_usize;
    let mut bulk_left = 3_usize;
    let mut order = Vec::new();

    for _ in 0..9 {
        let sent = pacer
            .schedule_one(&mut dev.link, |lane, link| -> Result<bool, ()> {
                match lane {
                    Lane::Urgent if urgent_left > 0 => {
                        urgent_left -= 1;
                        link.send_with(kind::ACTION_RESULT, |dst| {
                            dst[0] = 0x01;
                            Some(1)
                        })
                        .expect("urgent");
                        order.push(Lane::Urgent);
                        Ok(true)
                    }
                    Lane::High if high_left > 0 => {
                        high_left -= 1;
                        link.send_with(kind::TOPIC_SAMPLE, |dst| {
                            dst[0] = 0x02;
                            Some(1)
                        })
                        .expect("high");
                        order.push(Lane::High);
                        Ok(true)
                    }
                    Lane::Bulk if bulk_left > 0 => {
                        bulk_left -= 1;
                        link.send_with(kind::TOPIC_SAMPLE, |dst| {
                            dst[0] = 0x03;
                            Some(1)
                        })
                        .expect("bulk");
                        order.push(Lane::Bulk);
                        Ok(true)
                    }
                    _ => Ok(false),
                }
            })
            .expect("schedule");
        assert!(sent);

        // Calling `schedule_one` while link is busy must return Ok(false) without touching closure.
        let busy = pacer
            .schedule_one(&mut dev.link, |_, _| -> Result<bool, ()> {
                panic!("must not invoke closure when link is busy");
            })
            .expect("busy check");
        assert!(!busy);
        while dev.transmit(&mut out) != 0 {}
    }

    // Expected: Urgent first, then 2 High, 1 Bulk (anti-starvation), 2 High, 1 Bulk, 1 High, 1 Bulk.
    assert_eq!(
        order,
        vec![
            Lane::Urgent,
            Lane::High,
            Lane::High,
            Lane::Bulk,
            Lane::High,
            Lane::High,
            Lane::Bulk,
            Lane::High,
            Lane::Bulk,
        ]
    );

    // Zero steady-state allocations.
    let mut toggle = false;
    orion_measure::harness::assert_steady_no_allocs("tx pacer", 32, 2_048, || {
        toggle = !toggle;
        let _ = pacer.schedule_one(&mut dev.link, |lane, link| -> Result<bool, ()> {
            match lane {
                Lane::High if toggle => {
                    let _ = link.send_with(kind::TOPIC_SAMPLE, |d| {
                        d[0] = 1;
                        Some(1)
                    });
                    Ok(true)
                }
                Lane::Bulk => {
                    let _ = link.send_with(kind::TOPIC_SAMPLE, |d| {
                        d[0] = 2;
                        Some(1)
                    });
                    Ok(true)
                }
                _ => Ok(false),
            }
        });
        while dev.transmit(&mut out) != 0 {}
    });
}

#[cfg(feature = "embedded-io")]
mod blocking_slices {
    use std::collections::VecDeque;

    use embedded_io::{ErrorKind, ErrorType, Read, ReadReady, Write};
    use orion_device_core::{BurstSlice, SocketPort, StreamPort};
    use orion_msg_session::Welcome;
    use orion_wire::{Body, encode_body, encode_frame, kind};

    #[derive(Default)]
    struct MemPort {
        rx: VecDeque<u8>,
        tx: Vec<u8>,
        flushes: usize,
    }

    impl ErrorType for MemPort {
        type Error = ErrorKind;
    }

    impl ReadReady for MemPort {
        fn read_ready(&mut self) -> Result<bool, Self::Error> {
            Ok(!self.rx.is_empty())
        }
    }

    impl Read for MemPort {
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

    impl Write for MemPort {
        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> Result<(), Self::Error> {
            self.flushes += 1;
            Ok(())
        }
    }

    fn welcome() -> Welcome {
        Welcome {
            node: "host".parse().expect("node"),
            session: 2,
            heartbeat_ms: 100,
            max_frame: 256,
            revision: 1,
            idle_ms: 0,
            level: orion_wire::INTERFACE_LEVEL,
        }
    }

    fn encode_sock<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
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
        let w = encode_frame(&raw[..n], &mut wire).expect("cobs");
        wire[..w].to_vec()
    }

    #[test]
    fn socket_and_stream_pump_burst_n_bound_slices_and_flush_once_per_slice() {
        // SocketPort
        let mut sp = SocketPort::<MemPort, 256, 256>::client(MemPort::default(), "sp");
        sp.poll_and_write(0, |_, _| {}).expect("preamble");
        sp.socket_mut().rx.push_back(0x00);
        sp.pump_until_idle(|_, _| {}).expect("hello");
        sp.socket_mut().rx.extend(encode_sock(&welcome(), 1));
        sp.pump_until_idle(|_, _| {}).expect("welcome");
        sp.socket_mut().flushes = 0;

        // `max_frames == 0` never invokes `produce`.
        let zero = sp
            .pump_burst_n(0, |_| -> Result<bool, ()> { panic!("should not run") })
            .expect("zero");
        assert_eq!(
            zero,
            BurstSlice {
                bytes: 0,
                frames: 0,
                more: false
            }
        );

        let mut left = 6_usize;
        let s1 = sp
            .pump_burst_n(4, |link| -> Result<bool, ()> {
                if left == 0 {
                    return Ok(false);
                }
                left -= 1;
                link.send_with(kind::TOPIC_SAMPLE, |d| {
                    d[0] = left as u8;
                    Some(1)
                })
                .expect("stage");
                Ok(true)
            })
            .expect("slice 1");
        assert_eq!((s1.frames, s1.more, sp.socket_mut().flushes), (4, true, 1));
        assert!(s1.bytes > 0);

        let s2 = sp
            .pump_burst_n(4, |link| -> Result<bool, ()> {
                if left == 0 {
                    return Ok(false);
                }
                left -= 1;
                link.send_with(kind::TOPIC_SAMPLE, |d| {
                    d[0] = left as u8;
                    Some(1)
                })
                .expect("stage");
                Ok(true)
            })
            .expect("slice 2");
        assert_eq!((s2.frames, s2.more, sp.socket_mut().flushes), (2, false, 2));
        assert_eq!(sp.stats().busy_drops, 0);

        // StreamPort
        let mut stp = StreamPort::<MemPort, 256, 256, 64>::new(MemPort::default(), "stp");
        stp.poll_and_write(0, |_, _| {}).expect("hello");
        stp.port_mut().rx.extend(encode_cobs(&welcome(), 1));
        stp.pump_until_idle(|_, _| {}).expect("welcome");
        stp.port_mut().flushes = 0;

        let mut left = 5_usize;
        let a = stp
            .pump_burst_n(3, |link| -> Result<bool, ()> {
                if left == 0 {
                    return Ok(false);
                }
                left -= 1;
                link.send_with(kind::TOPIC_SAMPLE, |d| {
                    d[0] = left as u8;
                    Some(1)
                })
                .expect("stage");
                Ok(true)
            })
            .expect("stream slice 1");
        assert_eq!((a.frames, a.more, stp.port_mut().flushes), (3, true, 1));

        let b = stp
            .pump_burst_n(3, |link| -> Result<bool, ()> {
                if left == 0 {
                    return Ok(false);
                }
                left -= 1;
                link.send_with(kind::TOPIC_SAMPLE, |d| {
                    d[0] = left as u8;
                    Some(1)
                })
                .expect("stage");
                Ok(true)
            })
            .expect("stream slice 2");
        assert_eq!((b.frames, b.more, stp.port_mut().flushes), (2, false, 2));
        assert_eq!(stp.stats().busy_drops, 0);
    }
}

#[cfg(feature = "embedded-io-async")]
mod async_slices {
    use core::future::Future;
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};
    use std::collections::VecDeque;

    use embedded_io_async::{ErrorKind, ErrorType, Read, Write};
    use orion_device_core::{AsyncSocketPort, AsyncStreamPort};
    use orion_msg_session::Welcome;
    use orion_wire::{Body, encode_body, encode_frame, kind};

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return out;
            }
        }
    }

    #[derive(Default)]
    struct AsyncMem {
        rx: VecDeque<u8>,
        tx: Vec<u8>,
        flushes: usize,
    }

    impl ErrorType for AsyncMem {
        type Error = ErrorKind;
    }

    impl Read for AsyncMem {
        async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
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

    impl Write for AsyncMem {
        async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.tx.extend_from_slice(buf);
            Ok(buf.len())
        }

        async fn flush(&mut self) -> Result<(), Self::Error> {
            self.flushes += 1;
            Ok(())
        }
    }

    fn welcome() -> Welcome {
        Welcome {
            node: "host".parse().expect("node"),
            session: 3,
            heartbeat_ms: 100,
            max_frame: 256,
            revision: 1,
            idle_ms: 0,
            level: orion_wire::INTERFACE_LEVEL,
        }
    }

    fn encode_sock<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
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
        let w = encode_frame(&raw[..n], &mut wire).expect("cobs");
        wire[..w].to_vec()
    }

    #[test]
    fn async_send_burst_n_bounds_slices_on_socket_and_stream() {
        let mut sp = AsyncSocketPort::<AsyncMem, 256, 256>::client(AsyncMem::default(), "asp");
        block_on(sp.poll_and_flush(0, |_, _| {})).expect("preamble");
        sp.socket_mut().rx.push_back(0x00);
        block_on(sp.read_once(|_, _| {})).expect("status");
        block_on(sp.flush_tx()).expect("hello");
        sp.socket_mut().rx.extend(encode_sock(&welcome(), 1));
        while !sp.socket_mut().rx.is_empty() {
            block_on(sp.read_once(|_, _| {})).expect("welcome");
        }
        sp.socket_mut().flushes = 0;

        let mut left = 5_usize;
        let s1 = block_on(sp.send_burst_n(3, |link| -> Result<bool, ()> {
            if left == 0 {
                return Ok(false);
            }
            left -= 1;
            link.send_with(kind::TOPIC_SAMPLE, |d| {
                d[0] = left as u8;
                Some(1)
            })
            .expect("stage");
            Ok(true)
        }))
        .expect("async sock slice 1");
        assert_eq!((s1.frames, s1.more, sp.socket_mut().flushes), (3, true, 1));

        let s2 = block_on(sp.send_burst_n(3, |link| -> Result<bool, ()> {
            if left == 0 {
                return Ok(false);
            }
            left -= 1;
            link.send_with(kind::TOPIC_SAMPLE, |d| {
                d[0] = left as u8;
                Some(1)
            })
            .expect("stage");
            Ok(true)
        }))
        .expect("async sock slice 2");
        assert_eq!((s2.frames, s2.more, sp.socket_mut().flushes), (2, false, 2));

        let mut stp = AsyncStreamPort::<AsyncMem, 256, 256, 64>::new(AsyncMem::default(), "astp");
        block_on(stp.poll_and_flush(0, |_, _| {})).expect("hello");
        stp.port_mut().rx.extend(encode_cobs(&welcome(), 1));
        block_on(stp.read_once(|_, _| {})).expect("welcome");
        stp.port_mut().flushes = 0;

        let mut left = 4_usize;
        let a = block_on(stp.send_burst_n(2, |link| -> Result<bool, ()> {
            if left == 0 {
                return Ok(false);
            }
            left -= 1;
            link.send_with(kind::TOPIC_SAMPLE, |d| {
                d[0] = left as u8;
                Some(1)
            })
            .expect("stage");
            Ok(true)
        }))
        .expect("async stream slice 1");
        assert_eq!((a.frames, a.more, stp.port_mut().flushes), (2, true, 1));

        let b = block_on(stp.send_burst_n(2, |link| -> Result<bool, ()> {
            if left == 0 {
                return Ok(false);
            }
            left -= 1;
            link.send_with(kind::TOPIC_SAMPLE, |d| {
                d[0] = left as u8;
                Some(1)
            })
            .expect("stage");
            Ok(true)
        }))
        .expect("async stream slice 2");
        assert_eq!((b.frames, b.more, stp.port_mut().flushes), (2, true, 2));

        let c = block_on(stp.send_burst_n(2, |_| -> Result<bool, ()> { Ok(false) }))
            .expect("async stream done");
        assert_eq!((c.frames, c.more, stp.port_mut().flushes), (0, false, 2));
    }
}
