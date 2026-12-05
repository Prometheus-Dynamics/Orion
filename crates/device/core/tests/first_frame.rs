//! A device's first frame after a start goes behind a delimiter of its own: what it printed
//! before (boot text, a panic) is then a packet apart, and the hello decodes the first time.

use orion_device_core::{DeviceConfig, Event, StreamDevice};
use orion_msg_session::Welcome;
use orion_wire::{StreamDecoder, encode_body, encode_frame, kind};

/// What a board's ROM and a panic handler print: text, never a frame.
const BOOT: &[u8] =
    b"ESP-ROM:esp32c5\r\nrst:0x1 (POWERON),boot:0x1c\r\npanicked at src/main.rs:9:5\r\n";

type Device = StreamDevice<256, 256>;

fn device() -> Device {
    StreamDevice::new(DeviceConfig::new("bench-c5"))
}

/// The kinds of the frames the host decodes from `wire`, in order.
fn frames(wire: &[u8]) -> Vec<u8> {
    let mut rx = Box::new(StreamDecoder::<1024>::new());
    let mut kinds = Vec::new();
    let mut wire = wire;
    while !wire.is_empty() {
        let (used, pushed) = rx.push_slice(wire);
        if let Ok(Some(frame)) = pushed {
            kinds.push(frame.kind());
        }
        wire = wire.get(used.max(1)..).unwrap_or_default();
    }
    kinds
}

/// Everything the device has to send, through [`StreamDevice::transmit`] in small pieces.
fn drain(device: &mut Device) -> Vec<u8> {
    let mut wire = Vec::new();
    let mut out = [0_u8; 7];
    loop {
        let n = device.transmit(&mut out);
        if n == 0 {
            return wire;
        }
        wire.extend_from_slice(&out[..n]);
    }
}

fn welcome() -> Vec<u8> {
    let body = Welcome {
        node: "desk".parse().expect("name"),
        session: 7,
        heartbeat_ms: 100,
        max_frame: 512,
        revision: 1,
        idle_ms: 0,
        level: orion_wire::INTERFACE_LEVEL,
    };
    let (mut frame, mut wire) = ([0_u8; 256], [0_u8; 300]);
    let len = encode_body(&body, 1, &mut frame).expect("encode");
    let len = encode_frame(&frame[..len], &mut wire).expect("cobs");
    wire[..len].to_vec()
}

/// Text, then what the device sends: the host decodes exactly one hello, and the text is a
/// packet of its own, ended by the device's delimiter.
fn hello_after_text(sent: &[u8]) {
    assert_eq!(sent.first(), Some(&0), "the delimiter goes first");
    let mut wire = BOOT.to_vec();
    wire.extend_from_slice(sent);
    assert_eq!(frames(&wire), [kind::HELLO]);
    assert_eq!(wire.iter().position(|&byte| byte == 0), Some(BOOT.len()));
}

#[test]
fn the_first_hello_after_a_start_decodes_behind_what_was_printed_before_it() {
    // Started: its one hello, with the clock never moving, so there is no second.
    let mut device = device();
    device.link.poll(0);
    hello_after_text(&drain(&mut device));
    device.link.poll(0);
    assert!(drain(&mut device).is_empty(), "one hello only");

    // Welcomed: the frames of a session go as before, with no delimiter of their own.
    device.receive(&welcome(), |_, _| {});
    device.link.poll(1);
    assert_eq!(
        device.link.next_event(),
        Some(Event::Connected { session: 7 })
    );
    let ping = drain(&mut device);
    assert_ne!(ping.first(), Some(&0), "{ping:?}");
    assert_eq!(frames(&ping), [kind::PING]);

    // Its session lapses and it says hello again: behind a delimiter.
    device.link.poll(100_000);
    assert_eq!(device.link.next_event(), Some(Event::Disconnected));
    hello_after_text(&drain(&mut device));

    // Reset, as after its port is opened again: the same.
    device.reset();
    device.link.poll(100_001);
    hello_after_text(&drain(&mut device));
}

#[cfg(feature = "embedded-io")]
#[test]
fn a_port_s_first_hello_after_a_start_decodes_behind_what_was_printed_before_it() {
    struct Wire(Vec<u8>);
    impl embedded_io::ErrorType for Wire {
        type Error = core::convert::Infallible;
    }
    impl embedded_io::Write for Wire {
        fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    let mut device = device();
    let mut wire = Wire(Vec::new());
    device.link.poll(0);
    device.write_pending(&mut wire).expect("write");
    hello_after_text(&wire.0);

    device.reset();
    device.link.poll(1);
    wire.0.clear();
    device.write_pending(&mut wire).expect("write");
    hello_after_text(&wire.0);
}

#[cfg(feature = "embedded-io-async")]
#[test]
fn an_async_port_s_first_hello_after_a_start_decodes_behind_what_was_printed_before_it() {
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};

    struct Wire(Vec<u8>);
    impl embedded_io_async::ErrorType for Wire {
        type Error = core::convert::Infallible;
    }
    impl embedded_io_async::Write for Wire {
        async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }
        async fn flush(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    let mut device = device();
    let mut wire = Wire(Vec::new());
    device.link.poll(0);
    {
        let mut written = pin!(device.write_pending_async(&mut wire));
        let Poll::Ready(written) = written
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("a write to memory is ready at once");
        };
        written.expect("write");
    }
    hello_after_text(&wire.0);
}
