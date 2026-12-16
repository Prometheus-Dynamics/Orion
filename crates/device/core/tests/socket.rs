//! Length-prefixed socket transport (`SocketDevice`): raw `[u32 LE len][frame]` framing,
//! plain `orion+tcp` preamble, configurable roles, mid-frame timeout recovery, error handling,
//! and zero steady-state allocations.

use orion_device_core::{
    DeviceConfig, Event, PLAIN_PREAMBLE, Roles, SendError, SocketDevice, SocketError, State,
};
use orion_msg_session::{Hello, Ping, Pong, Refusal, Welcome};
use orion_wire::socket::{self, Parsed};
use orion_wire::{Body, FrameHeader, FrameView, decode_body, encode_body, kind};

/// Drains everything the device wants to send into a byte buffer, using tiny chunks to exercise
/// incremental streaming of both preamble and length-prefixed frames.
fn drain_bytes<const RX: usize, const TX: usize>(device: &mut SocketDevice<RX, TX>) -> Vec<u8> {
    let mut all = Vec::new();
    let mut chunk = [0_u8; 3];
    loop {
        let n = device.transmit(&mut chunk);
        if n == 0 {
            break;
        }
        all.extend_from_slice(&chunk[..n]);
    }
    all
}

/// Parses every length-prefixed frame out of `wire` using `orion_wire::socket::parse`.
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

/// Encodes one body into a length-prefixed socket frame.
fn encode_socket<B: Body + serde::Serialize>(body: &B, seq: u16) -> Vec<u8> {
    let mut frame = [0_u8; 256];
    let len = encode_body(body, seq, &mut frame).expect("encode body");
    let mut out = Vec::with_capacity(4 + len);
    out.extend_from_slice(&(len as u32).to_le_bytes());
    out.extend_from_slice(&frame[..len]);
    out
}

fn welcome_bytes(seq: u16, heartbeat_ms: u32, max_frame: u32) -> Vec<u8> {
    encode_socket(
        &Welcome {
            node: "host".parse().expect("name"),
            session: 9,
            heartbeat_ms,
            max_frame,
            revision: 1,
            idle_ms: 0,
            level: orion_wire::INTERFACE_LEVEL,
        },
        seq,
    )
}

#[test]
fn plain_orion_tcp_preamble_and_client_role_round_trip() {
    let mut device = SocketDevice::<256, 128>::orion_tcp(DeviceConfig::client("sensor-net"));
    assert!(!device.is_ready());

    // Poll before preamble completes: HELLO is staged, but only the 6-byte preamble goes out.
    device.link.poll(0);
    assert_eq!(drain_bytes(&mut device), PLAIN_PREAMBLE);
    // Still waiting for server status byte: no frames go out yet.
    assert!(drain_bytes(&mut device).is_empty());

    // Server accepts plain mode with `[0x00]`.
    device
        .receive(&[0x00], |_, _| panic!("no frame yet"))
        .expect("ok");
    assert!(device.is_ready());

    // Staged HELLO goes out immediately, carrying `Roles::CLIENT` (not forced to `DEVICE`).
    let wire = drain_bytes(&mut device);
    let frames = parse_all(&wire, 256);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0, kind::HELLO);
    let mut raw = [0_u8; 128];
    let raw_len =
        orion_wire::frame::encode(FrameHeader::new(kind::HELLO, 1), &frames[0].1, &mut raw)
            .expect("frame");
    let view = orion_wire::frame::decode(&raw[..raw_len]).expect("decode");
    let hello: Hello<'_> = decode_body(&view).expect("hello");
    assert_eq!(hello.name, "sensor-net");
    assert_eq!(hello.roles, Roles::CLIENT);
    assert_eq!(hello.max_frame, 256);

    // Feed Welcome one byte at a time.
    let welcome = welcome_bytes(1, 100, 4096);
    for byte in &welcome {
        device
            .receive(core::slice::from_ref(byte), |_, _| panic!("session frame"))
            .expect("ok");
    }
    assert_eq!(
        device.link.next_event(),
        Some(Event::Connected { session: 9 })
    );
    assert_eq!(device.link.state(), State::Connected);
    assert_eq!(device.link.node(), b"host");

    // Upper-layer frame arrives and can be answered inline.
    let refusal = encode_socket(
        &Refusal {
            request_seq: 3,
            code: 7,
            detail: "nope",
        },
        2,
    );
    let mut seen = Vec::new();
    device
        .receive(&refusal, |link, frame: &FrameView<'_>| {
            seen.push(frame.kind());
            link.send_with(kind::PONG, |out| {
                orion_wire::body::encode_fields(&Pong { now_ms: 42 }, out).ok()
            })
            .expect("room");
        })
        .expect("ok");
    assert_eq!(seen, [kind::REFUSAL]);
    let reply = parse_all(&drain_bytes(&mut device), 256);
    assert_eq!(reply.len(), 1);
    assert_eq!(reply[0].0, kind::PONG);
}

#[test]
fn raw_socket_skips_bad_frames_and_reports_oversized_until_reset() {
    let mut device = SocketDevice::<64, 64>::new(DeviceConfig::new("raw-dev"));
    assert!(device.is_ready());
    device.link.poll(0);

    let frames = parse_all(&drain_bytes(&mut device), 64);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0, kind::HELLO);

    // Connect, then feed: 0-length frame + corrupted-CRC frame + valid Refusal frame.
    device
        .receive(&welcome_bytes(1, 100, 64), |_, _| {})
        .expect("ok");
    assert_eq!(device.link.state(), State::Connected);
    assert_eq!(
        device.link.next_event(),
        Some(Event::Connected { session: 9 })
    );

    let mut wire = Vec::new();
    // 0-length prefix: skipped cleanly.
    wire.extend_from_slice(&0_u32.to_le_bytes());
    // Valid-length frame with corrupted CRC: skipped cleanly.
    let mut corrupt = encode_socket(&Ping { now_ms: 1 }, 2);
    *corrupt.last_mut().expect("non-empty") ^= 0xFF;
    wire.extend_from_slice(&corrupt);
    // Followed by a valid upper-layer frame: stream stayed in step.
    wire.extend_from_slice(&encode_socket(
        &Refusal {
            request_seq: 1,
            code: 2,
            detail: "ok",
        },
        3,
    ));

    let mut seen = Vec::new();
    device
        .receive(&wire, |_, frame| seen.push(frame.kind()))
        .expect("ok");
    assert_eq!(seen, [kind::REFUSAL]);

    // Oversized length prefix fails immediately and blocks further I/O until reset.
    let too_big = 65_u32.to_le_bytes();
    assert_eq!(
        device.receive(&too_big, |_, _| {}),
        Err(SocketError::TooLarge { len: 65, max: 64 })
    );
    assert!(drain_bytes(&mut device).is_empty());

    // Reset clears error and starts a fresh session.
    device.reset();
    assert_eq!(device.link.state(), State::Connecting);
    assert_eq!(device.link.next_event(), Some(Event::Disconnected));
    device.link.poll(10);
    let hello = parse_all(&drain_bytes(&mut device), 64);
    assert_eq!(hello.len(), 1);
    assert_eq!(hello[0].0, kind::HELLO);
}

#[test]
fn refused_preamble_fails_until_reset() {
    let mut device = SocketDevice::<128, 128>::orion_tcp(DeviceConfig::client("net"));
    device.link.poll(0);
    assert_eq!(drain_bytes(&mut device), PLAIN_PREAMBLE);

    // Server says STATUS_NEEDS_SIGNED (1).
    assert_eq!(
        device.receive(&[1], |_, _| {}),
        Err(SocketError::PreambleRefused(1))
    );
    assert!(!device.is_ready());
    assert!(drain_bytes(&mut device).is_empty());

    // Reset re-sends preamble on the next connection.
    device.reset();
    device.link.poll(50);
    assert_eq!(drain_bytes(&mut device), PLAIN_PREAMBLE);
    device.receive(&[0], |_, _| {}).expect("ok");
    assert!(device.is_ready());
    assert_eq!(parse_all(&drain_bytes(&mut device), 128)[0].0, kind::HELLO);
}

#[test]
fn mid_frame_timeout_drains_cleanly_without_desyncing_socket() {
    let mut device = SocketDevice::<128, 128>::new(DeviceConfig::client("net"));
    device.link.poll(0);
    let _ = drain_bytes(&mut device);
    device
        .receive(&welcome_bytes(1, 100, 128), |_, _| {})
        .expect("ok");
    assert_eq!(device.link.state(), State::Connected);
    // Stamp `last_heard` and drain the initial ping so the user frame goes out first.
    device.link.poll(1);
    let _ = drain_bytes(&mut device);

    // Stage a user frame and transmit only 5 bytes (past the 4-byte length prefix).
    device
        .link
        .send_with(0x70, |payload| {
            payload[..20].fill(0xAB);
            Some(20)
        })
        .expect("room");
    let mut wire = Vec::new();
    let mut first = [0_u8; 5];
    assert_eq!(device.transmit(&mut first), 5);
    wire.extend_from_slice(&first);

    // Trigger quiet timeout while the frame is half-sent.
    device.link.poll(500);
    assert_eq!(device.link.state(), State::Connecting);
    assert_eq!(
        device.link.send_with(0x70, |_| Some(1)),
        Err(SendError::NotConnected)
    );

    // Drain remaining bytes: the in-flight frame finishes cleanly, followed by HELLO.
    wire.extend_from_slice(&drain_bytes(&mut device));
    let frames = parse_all(&wire, 128);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].0, 0x70);
    assert_eq!(frames[0].1.len(), 20);
    assert_eq!(frames[1].0, kind::HELLO);
}

#[test]
fn socket_device_steady_state_allocates_nothing() {
    let mut device = SocketDevice::<128, 128>::orion_tcp(DeviceConfig::client("net"));
    device.link.poll(0);
    let _ = drain_bytes(&mut device);
    device.receive(&[0], |_, _| {}).expect("ok");
    let _ = drain_bytes(&mut device);
    device
        .receive(&welcome_bytes(1, 100, 128), |_, _| {})
        .expect("ok");

    let pong = encode_socket(&Pong { now_ms: 0 }, 2);
    let other = encode_socket(
        &Refusal {
            request_seq: 1,
            code: 2,
            detail: "x",
        },
        3,
    );
    let mut out = [0_u8; 64];
    let mut now = 0_u32;
    let mut seen = 0_u32;
    orion_measure::harness::assert_steady_no_allocs("socket device session", 64, 4_096, || {
        now += 7;
        device.link.poll(now);
        device.receive(&pong, |_, _| {}).expect("ok");
        device
            .receive(&other, |link, _| {
                seen += 1;
                let _ = link.send_with(kind::PING, |buf| {
                    orion_wire::body::encode_fields(&Ping { now_ms: 1 }, buf).ok()
                });
            })
            .expect("ok");
        while device.transmit(&mut out) != 0 {}
        while device.link.next_event().is_some() {}
    });
    assert!(seen > 4_000);
    assert_eq!(device.link.state(), State::Connected);
}
