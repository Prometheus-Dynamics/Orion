//! A microcontroller on a byte stream (`StreamDevice` over a PTY serial link) end to end
//! against a real comm core (`StreamCarrier`, `Broker`, `BrokerProxy`, `Outbound`):
//! bidirectional `Bytes` publish and subscribe carrying binary frame payloads uplink and
//! parameter updates downlink, with zero host-side changes.

use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use orion::topics::{Field as ClientField, FieldId, Next, OnSubscribe, SampleTime, TopicDecl};
use orion::{Address, Orion};
use orion_device_core::{DeviceConfig, StreamDevice};
use orion_device_topics::{
    Field, FieldType, SubscribeSpec, SubscriptionHeard, Subscriptions, TopicSpec, TopicStatus,
    Topics,
};
use orion_stubs::{Board, Options};

use crate::common::{dir, pty, until};

const HEADER_LEN: usize = 16;
const BODY_LEN: usize = 256;
const FRAME_LEN: usize = HEADER_LEN + BODY_LEN;

static MCU_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: "mcu.frames",
    fields: &[Field::new("frame", FieldType::Bytes, "")],
    history: 4,
    expiry_ms: 0,
    max_payload: 1024,
}];

static MCU_SUBS: [SubscribeSpec; 2] = [
    SubscribeSpec::new("host.params"),
    SubscribeSpec::new("host.late"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Params {
    mode: u8,
    threshold: u8,
    gain: u16,
}

impl Params {
    fn decode(bytes: &[u8]) -> Option<Self> {
        let [mode, threshold, g0, g1] = *bytes else {
            return None;
        };
        Some(Self {
            mode,
            threshold,
            gain: u16::from_le_bytes([g0, g1]),
        })
    }

    fn encode(self) -> [u8; 4] {
        let [g0, g1] = self.gain.to_le_bytes();
        [self.mode, self.threshold, g0, g1]
    }
}

/// Builds a deterministic binary frame (`HEADER_LEN + BODY_LEN` bytes) containing every byte
/// value including `0x00` so COBS escaping and multi-byte varint payload lengths are exercised.
fn build_frame(seq: u32, params: Params, out: &mut [u8; FRAME_LEN]) {
    out[0..4].copy_from_slice(b"FRM1");
    out[4..8].copy_from_slice(&seq.to_le_bytes());
    out[8] = params.mode;
    out[9] = params.threshold;
    out[10..12].copy_from_slice(&params.gain.to_le_bytes());
    out[12..16].copy_from_slice(&(BODY_LEN as u32).to_le_bytes());
    for i in 0..BODY_LEN {
        out[HEADER_LEN + i] = (i as u8) ^ params.threshold;
    }
}

fn parse_frame(bytes: &[u8]) -> Option<(u32, Params)> {
    if bytes.len() != FRAME_LEN || &bytes[0..4] != b"FRM1" {
        return None;
    }
    let seq = u32::from_le_bytes(bytes[4..8].try_into().ok()?);
    let params = Params {
        mode: bytes[8],
        threshold: bytes[9],
        gain: u16::from_le_bytes(bytes[10..12].try_into().ok()?),
    };
    let body_len = u32::from_le_bytes(bytes[12..16].try_into().ok()?) as usize;
    if body_len != BODY_LEN {
        return None;
    }
    for i in 0..BODY_LEN {
        if bytes[HEADER_LEN + i] != (i as u8) ^ params.threshold {
            return None;
        }
    }
    Some((seq, params))
}

#[derive(Default)]
struct Observed {
    params: Vec<Params>,
    scalar_thresholds: Vec<i64>,
    late_blobs: Vec<Vec<u8>>,
    late_waited: bool,
    late_opened: bool,
}

struct SerialFirmware {
    stop: Arc<AtomicBool>,
    observed: Arc<Mutex<Observed>>,
    thread: Option<JoinHandle<()>>,
}

impl SerialFirmware {
    fn start(port: File) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(Mutex::new(Observed::default()));
        let (s, o) = (stop.clone(), observed.clone());
        let thread = std::thread::spawn(move || run(port, &s, &o));
        Self {
            stop,
            observed,
            thread: Some(thread),
        }
    }
}

impl Drop for SerialFirmware {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run(mut port: File, stop: &AtomicBool, observed: &Mutex<Observed>) {
    let mut device = StreamDevice::<2048, 2048>::new(DeviceConfig::new("vision-mcu"));
    let mut topics = Topics::new(&MCU_TOPICS);
    let mut subs = Subscriptions::new(&MCU_SUBS);
    let started = Instant::now();
    let mut active = Params {
        mode: 0,
        threshold: 0,
        gain: 0,
    };
    let mut seq = 0_u32;
    let mut next_frame = 0_u32;
    let mut frame_buf = [0_u8; FRAME_LEN];
    let (mut rx, mut tx) = ([0_u8; 512], [0_u8; 512]);

    while !stop.load(Ordering::Relaxed) {
        let now = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
        match port.read(&mut rx) {
            Ok(n) => {
                device.receive(&rx[..n], |_, frame| {
                    topics.handle(frame);
                    match subs.handle(frame) {
                        SubscriptionHeard::State {
                            topic: 1,
                            status: TopicStatus::Waiting,
                        } => {
                            observed.lock().expect("lock").late_waited = true;
                        }
                        SubscriptionHeard::Open { topic: 1 } => {
                            observed.lock().expect("lock").late_opened = true;
                        }
                        SubscriptionHeard::Sample(sample) => match sample.topic {
                            0 if sample.field == 0 => {
                                if let Some(parsed) = Params::decode(sample.payload) {
                                    active = parsed;
                                    observed.lock().expect("lock").params.push(parsed);
                                }
                            }
                            0 if sample.field == 1 => {
                                if let Some(val) = sample.as_i64() {
                                    observed.lock().expect("lock").scalar_thresholds.push(val);
                                }
                            }
                            1 if sample.field == 0 => {
                                observed
                                    .lock()
                                    .expect("lock")
                                    .late_blobs
                                    .push(sample.payload.to_vec());
                            }
                            _ => {}
                        },
                        _ => {}
                    }
                });
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => panic!("pty read: {error}"),
        }

        device.link.poll(now);
        while device.link.next_event().is_some() {}
        topics.poll(&mut device.link, now);
        subs.poll(&mut device.link, now);

        if topics.subscribers(0) > 0 && now >= next_frame {
            build_frame(seq, active, &mut frame_buf);
            let time = u64::from(now) * 1_000_000;
            if topics
                .publish(&mut device.link, 0, 0, time, &frame_buf)
                .is_ok()
            {
                seq = seq.wrapping_add(1);
                next_frame = now + 5;
            }
        }

        loop {
            let n = device.transmit(&mut tx);
            if n == 0 {
                break;
            }
            let mut out = &tx[..n];
            while !out.is_empty() {
                match port.write(out) {
                    Ok(wrote) => out = &out[wrote..],
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("pty write: {error}"),
                }
            }
        }

        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn stream_device_bidirectional_bytes_pub_sub_over_serial_link() {
    let dir = dir("stream-pubsub");
    let (port, link) = pty();
    let board = Board::start_with(
        &dir,
        Options {
            links: vec![link],
            heartbeat_ms: 200,
            ..Options::default()
        },
    );
    let host = Orion::connect(&Address::Local(board.socket().to_owned()), "host").expect("connect");

    // Host declares parameter topic ahead of device connect with `OnSubscribe::Latest`.
    let mut params_pub = host
        .declare(&TopicDecl {
            name: "host.params",
            fields: &[
                ClientField {
                    name: "blob",
                    ty: FieldType::Bytes,
                    unit: "",
                    type_name: "",
                },
                ClientField {
                    name: "threshold",
                    ty: FieldType::Int,
                    unit: "",
                    type_name: "",
                },
            ],
            history: 4,
            expiry_ms: 0,
            max_payload: 64,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare host.params");

    let initial = Params {
        mode: 1,
        threshold: 120,
        gain: 0x0200, // includes a `0x00` byte on the COBS wire
    };
    params_pub
        .publish(FieldId(0), SampleTime::from_nanos(10), &initial.encode())
        .expect("publish initial params");

    // Host subscribes to the device's `Bytes` uplink topic before the device connects.
    let mut frames_sub = host.subscribe("mcu.frames").expect("subscribe mcu.frames");

    let firmware = SerialFirmware::start(port.try_clone().expect("dup pty"));

    // 1. Device receives initial `Latest` Bytes parameter blob over COBS serial and publishes
    //    deterministic 272-byte `Bytes` frames verified end-to-end by the host.
    until("device receives initial Bytes params", || {
        firmware
            .observed
            .lock()
            .expect("lock")
            .params
            .contains(&initial)
            .then_some(())
    });
    until(
        "host reads valid binary frame matching initial params",
        || {
            let _ = frames_sub.wait(Duration::from_millis(100));
            loop {
                match frames_sub.next() {
                    Next::Sample(sample) if sample.field == FieldId(0) => {
                        if let Some((_, p)) = parse_frame(sample.payload)
                            && p == initial
                        {
                            return Some(());
                        }
                    }
                    Next::Sample(_) | Next::Skipped(_) => {}
                    Next::Empty => return None,
                }
            }
        },
    );

    // 2. Host pushes updated Bytes params + scalar Int threshold; device applies them live
    //    and subsequent uplink binary frames carry the new parameters.
    let updated = Params {
        mode: 2,
        threshold: 200,
        gain: 0x0010,
    };
    params_pub
        .publish(FieldId(0), SampleTime::from_nanos(20), &updated.encode())
        .expect("publish updated params");
    params_pub
        .publish(
            FieldId(1),
            SampleTime::from_nanos(21),
            &200_i64.to_le_bytes(),
        )
        .expect("publish scalar threshold");

    until("device receives scalar threshold update", || {
        firmware
            .observed
            .lock()
            .expect("lock")
            .scalar_thresholds
            .contains(&200)
            .then_some(())
    });
    until(
        "host reads valid binary frame matching updated params",
        || {
            let _ = frames_sub.wait(Duration::from_millis(100));
            loop {
                match frames_sub.next() {
                    Next::Sample(sample) if sample.field == FieldId(0) => {
                        if let Some((_, p)) = parse_frame(sample.payload)
                            && p == updated
                        {
                            return Some(());
                        }
                    }
                    Next::Sample(_) | Next::Skipped(_) => {}
                    Next::Empty => return None,
                }
            }
        },
    );

    // 3. Late-declared `Bytes` topic transitions `Waiting -> Open` and delivers bytes with zeros.
    until("device waiting on host.late", || {
        firmware
            .observed
            .lock()
            .expect("lock")
            .late_waited
            .then_some(())
    });
    let mut late_pub = host
        .declare(&TopicDecl {
            name: "host.late",
            fields: &[ClientField {
                name: "blob",
                ty: FieldType::Bytes,
                unit: "",
                type_name: "",
            }],
            history: 4,
            expiry_ms: 0,
            max_payload: 64,
            on_subscribe: OnSubscribe::Latest,
        })
        .expect("declare host.late");
    let late_bytes = [0x00_u8, 0xCA, 0xFE, 0x00, 0x42];
    late_pub
        .publish(FieldId(0), SampleTime::from_nanos(30), &late_bytes)
        .expect("publish late blob");
    until(
        "device transitions Waiting -> Open and receives late Bytes blob",
        || {
            let obs = firmware.observed.lock().expect("lock");
            (obs.late_opened && obs.late_blobs.iter().any(|b| b.as_slice() == late_bytes))
                .then_some(())
        },
    );

    // 4. Device restart on the same serial link re-establishes session, subscriptions, and uplink.
    drop(firmware);
    let _restarted = SerialFirmware::start(port);
    let after_restart = Params {
        mode: 3,
        threshold: 77,
        gain: 0x0105,
    };
    params_pub
        .publish(
            FieldId(0),
            SampleTime::from_nanos(40),
            &after_restart.encode(),
        )
        .expect("publish post-restart params");
    until(
        "host reads valid binary frame after serial device restart",
        || {
            let _ = frames_sub.wait(Duration::from_millis(100));
            loop {
                match frames_sub.next() {
                    Next::Sample(sample) if sample.field == FieldId(0) => {
                        if let Some((_, p)) = parse_frame(sample.payload)
                            && p == after_restart
                        {
                            return Some(());
                        }
                    }
                    Next::Sample(_) | Next::Skipped(_) => {}
                    Next::Empty => return None,
                }
            }
        },
    );
}
