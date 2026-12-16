//! Unit and steady-state zero-allocation tests for [`FleetRelayMux`] and [`RelaySinkEndpoint`].

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FleetRelayMux, RELAY_ACK_LEN, RELAY_FRAME_MAX_WIRE_LEN, RelayAckOutcome,
    RelayAckStatus, RelayCodec, RelayMuxConfig, RelayMuxError, RelaySinkEndpoint, RelaySinkState,
    TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 2_048;
type TopicRig = Rig<Topics<2>, 2_048, TX>;

static SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "relay.frames",
        fields: &[Field::new("rm", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: RELAY_FRAME_MAX_WIRE_LEN as u32,
    },
    TopicSpec {
        name: "relay.acks",
        fields: &[Field::new("ra", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: RELAY_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (idx, dec) in declares.iter().enumerate() {
        let handle = 997 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
        rig.send(&Demand {
            handle,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn drain_sample_into(rig: &mut TopicRig, out: &mut [u8; TX]) -> Option<usize> {
    let mut wire = [0_u8; TX + 64];
    let mut dec = StreamDecoder::<TX>::new();
    let mut got = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_, _, _, _, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                out[..bytes.len()].copy_from_slice(bytes);
                got = Some(bytes.len());
            }
        }
    }
    got
}

#[test]
fn relay_mux_coalesces_slow_sink_recovers_crc_and_stale_sinks_without_stalling_fast_sink() {
    let mut mux = FleetRelayMux::<4, 128>::with_config(
        101,
        RelayMuxConfig {
            stale_timeout_ms: 300,
            in_flight_timeout_ms: 100,
            stale_probe_ms: 150,
            require_subscriber: false,
        },
    );
    assert!(mux.register_sink(102, 0)); // fast sink
    assert!(mux.register_sink(103, 0)); // slow sink
    assert!(mux.register_sink(104, 0)); // CRC-corrupted sink
    assert!(mux.register_sink(105, 0)); // disconnect/reconnect sink
    assert!(!mux.register_sink(106, 0)); // table full (SINKS == 4)
    assert_eq!(mux.sink_count(), 4);
    assert_eq!(mux.active_sink_count(), 4);

    let mut fast = RelaySinkEndpoint::new(102, 101);
    let mut slow = RelaySinkEndpoint::new(103, 101);
    let mut corrupt = RelaySinkEndpoint::new(104, 101);
    let mut disc = RelaySinkEndpoint::new(105, 101);

    let mut wire = [0_u8; RELAY_FRAME_MAX_WIRE_LEN];
    let mut ack_buf = [0_u8; RELAY_ACK_LEN];

    // Step 1: Submit 6 frames at 16 ms cadence (60 Hz).
    // - Fast sink 102 ACKs every frame immediately (RTT 400..=1_400 us).
    // - Slow sink 103 holds frame 1 in-flight across frames 2..5, then ACKs at frame 6 -> coalesces!
    // - Sink 104 receives 2 corrupted CRC frames, reports CrcError, then receives clean frames!
    // - Sink 105 receives frame 1 cleanly, then goes silent!
    let mut slow_held_ack: Option<orion_device_topics::RelayAckFrame> = None;

    for f in 1_u32..=6 {
        let now_ms = f * 16;
        let now_us = u64::from(now_ms) * 1_000;
        let payload = [f as u8; 48];
        assert_eq!(
            mux.submit_frame(RelayCodec::Btc4, 320, 240, now_us, f == 1, &payload),
            Ok(f)
        );

        while let Some((target, n)) = mux.next_packet_into(now_ms, now_us, &mut wire).unwrap() {
            match target {
                102 => {
                    let view = fast.handle_frame_bytes(&wire[..n], 120).unwrap().unwrap();
                    assert_eq!(view.header.frame_seq, f);
                    let ack = fast.pop_ack().unwrap();
                    ack.encode(&mut ack_buf).unwrap();
                    let rtt = 400 + u64::from(f) * 150;
                    let out = mux
                        .handle_ack_bytes(now_ms, now_us + rtt, &ack_buf)
                        .unwrap();
                    assert!(matches!(
                        out,
                        RelayAckOutcome::Applied {
                            sink_id: 102,
                            status: RelayAckStatus::Accepted,
                            rtt_us: Some(_),
                            recovered: false
                        }
                    ));
                }
                103 => {
                    let view = slow.handle_frame_bytes(&wire[..n], 900).unwrap().unwrap();
                    let ack = slow.pop_ack().unwrap();
                    if f == 1 {
                        // Hold ACK so slow sink stays busy during frames 2..5!
                        slow_held_ack = Some(ack);
                    } else {
                        assert!(view.header.is_coalesced());
                        ack.encode(&mut ack_buf).unwrap();
                        mux.handle_ack_bytes(now_ms, now_us + 2_000, &ack_buf)
                            .unwrap();
                    }
                }
                104 => {
                    if f <= 2 {
                        // Corrupt payload byte on wire -> fail-closed BadCrc + CrcError ACK.
                        wire[40] ^= 0xFF;
                        assert_eq!(
                            corrupt.handle_frame_bytes(&wire[..n], 50),
                            Err(RelayMuxError::BadCrc)
                        );
                        let ack = corrupt.pop_ack().unwrap();
                        assert_eq!(ack.status, RelayAckStatus::CrcError);
                        ack.encode(&mut ack_buf).unwrap();
                        mux.handle_ack_bytes(now_ms, now_us + 300, &ack_buf)
                            .unwrap();
                    } else {
                        let view = corrupt
                            .handle_frame_bytes(&wire[..n], 100)
                            .unwrap()
                            .unwrap();
                        if f == 3 {
                            assert!(view.header.is_keyframe());
                        }
                        let ack = corrupt.pop_ack().unwrap();
                        ack.encode(&mut ack_buf).unwrap();
                        mux.handle_ack_bytes(now_ms, now_us + 500, &ack_buf)
                            .unwrap();
                    }
                }
                105 => {
                    if f == 1 {
                        let view = disc.handle_frame_bytes(&wire[..n], 150).unwrap().unwrap();
                        assert_eq!(view.header.frame_seq, 1);
                        let ack = disc.pop_ack().unwrap();
                        ack.encode(&mut ack_buf).unwrap();
                        mux.handle_ack_bytes(now_ms, now_us + 600, &ack_buf)
                            .unwrap();
                    }
                    // On f >= 2, sink 105 is disconnected (drops packets, sends no ACKs).
                }
                other => panic!("unexpected sink {other}"),
            }
        }

        // Release slow sink's frame-1 ACK right before frame 6 arrives.
        if f == 5 {
            let ack = slow_held_ack.take().unwrap();
            ack.encode(&mut ack_buf).unwrap();
            mux.handle_ack_bytes(now_ms + 4, now_us + 68_000, &ack_buf)
                .unwrap();
        }
    }

    let s_fast = mux.sink_snapshot(102).unwrap();
    assert_eq!(s_fast.frames_sent, 6);
    assert_eq!(s_fast.frames_acked, 6);
    assert_eq!(s_fast.frames_dropped, 0);
    assert_eq!(s_fast.crc_err_count, 0);
    assert_eq!(s_fast.ack_max_us, 1_300);
    assert!(s_fast.ack_p99_us >= 1_000 && s_fast.ack_p99_us <= s_fast.ack_max_us);

    let s_slow = mux.sink_snapshot(103).unwrap();
    assert_eq!(s_slow.frames_sent, 2);
    assert_eq!(s_slow.frames_acked, 2);
    assert_eq!(s_slow.frames_dropped, 4); // frames 2, 3, 4, 5 coalesced cleanly!
    assert_eq!(slow.stats().frames_coalesced, 1);

    let s_corrupt = mux.sink_snapshot(104).unwrap();
    assert_eq!(s_corrupt.crc_err_count, 2);
    assert_eq!(s_corrupt.frames_acked, 4);
    assert_eq!(corrupt.stats().crc_err_count, 2);

    // Step 2: Tampered RA frame rejected fail-closed without mutating sink state.
    ack_buf[10] ^= 0x55;
    assert_eq!(
        mux.handle_ack_bytes(120, 120_000, &ack_buf),
        Err(RelayMuxError::BadCrc)
    );
    assert_eq!(mux.stats().acks_bad, 1);

    // Step 3: Advance time past stale_timeout_ms (300 ms) for silent sink 105 (last_ack_ms = 16)
    // while sinks 102/103/104 (last_ack_ms = 96) remain Active!
    let stale_now = 360_u32;
    assert_eq!(mux.poll_stale(stale_now), 1);
    assert_eq!(mux.active_sink_count(), 3);
    assert_eq!(
        mux.sink_snapshot(102).unwrap().state,
        RelaySinkState::Active
    );
    assert_eq!(
        mux.sink_snapshot(103).unwrap().state,
        RelaySinkState::Active
    );
    assert_eq!(
        mux.sink_snapshot(104).unwrap().state,
        RelaySinkState::Active
    );
    let s_disc_stale = mux.sink_snapshot(105).unwrap();
    assert_eq!(s_disc_stale.state, RelaySinkState::Stale);
    assert_eq!(s_disc_stale.stale_transitions, 1);

    // Step 4: Sink 105 reconnects -> notifies mux -> transitions Stale -> Active -> gets keyframe!
    disc.notify_reconnected();
    let rec_ack = disc.pop_ack().unwrap();
    assert_eq!(rec_ack.status, RelayAckStatus::Reconnected);
    rec_ack.encode(&mut ack_buf).unwrap();
    let rec_out = mux
        .handle_ack_bytes(stale_now + 10, 460_000, &ack_buf)
        .unwrap();
    assert!(matches!(
        rec_out,
        RelayAckOutcome::Applied {
            sink_id: 105,
            status: RelayAckStatus::Reconnected,
            recovered: true,
            ..
        }
    ));
    let s_disc_rec = mux.sink_snapshot(105).unwrap();
    assert_eq!(s_disc_rec.state, RelaySinkState::Active);
    assert_eq!(s_disc_rec.recoveries, 1);

    // Submit frame 7 (non-keyframe) -> recovered sink 105 MUST receive it promoted to KEYFRAME!
    mux.submit_frame(RelayCodec::Btc4, 320, 240, 470_000, false, &[7; 48])
        .unwrap();
    let mut got_105 = false;
    while let Some((target, n)) = mux.next_packet_into(470, 470_000, &mut wire).unwrap() {
        if target == 105 {
            let view = disc.handle_frame_bytes(&wire[..n], 80).unwrap().unwrap();
            assert_eq!(view.header.frame_seq, 7);
            assert!(view.header.is_keyframe());
            got_105 = true;
        }
    }
    assert!(got_105);
}

#[test]
fn relay_mux_and_sink_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut mux = FleetRelayMux::<4, 256>::new(101);
    assert!(mux.register_sink(102, 0));
    let mut sink = RelaySinkEndpoint::new(102, 101);
    let mut scratch = [0_u8; TX];
    let payload = [0xA5_u8; 128];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("relay mux steady state", 2, 32, || {
        step += 1;
        let now_ms = step * 16;
        let now_us = u64::from(now_ms) * 1_000;
        let seq = mux
            .submit_frame(RelayCodec::Btc4, 320, 240, now_us, step == 1, &payload)
            .unwrap();
        assert_eq!(
            mux.poll_publish(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now_ms,
                now_us,
                now_us * 1_000,
            )
            .unwrap(),
            Some(102)
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        let view = sink.handle_frame_bytes(&scratch[..n], 90).unwrap().unwrap();
        assert_eq!(view.header.frame_seq, seq);
        assert!(
            sink.poll_ack(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_us * 1_000 + 250_000,
            )
            .unwrap()
        );
        let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            mux.handle_ack_bytes(now_ms, now_us + 350, &scratch[..an])
                .unwrap(),
            RelayAckOutcome::Applied {
                sink_id: 102,
                status: RelayAckStatus::Accepted,
                rtt_us: Some(350),
                recovered: false
            }
        ));
    });

    let snap = mux.sink_snapshot(102).unwrap();
    assert_eq!(snap.frames_sent, 34);
    assert_eq!(snap.frames_acked, 34);
    assert_eq!(snap.frames_dropped, 0);
    assert_eq!(snap.ack_p99_us, 350);
    assert_eq!(snap.ack_max_us, 350);
    assert_eq!(mux.stats().acks_bad, 0);
}
