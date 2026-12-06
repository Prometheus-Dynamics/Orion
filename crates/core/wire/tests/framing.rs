//! A frame round-trips in every framing, and none of it allocates.

use orion_measure::harness::assert_steady_no_allocs;
use orion_wire::socket::{self, Parsed, SocketError};
use orion_wire::stream::{StreamDecoder, encode_frame, encode_message, max_encoded_len};
use orion_wire::{FrameHeader, Reassembler, SegmentMtu, Segmenter, frame, frame_len, kind};

#[global_allocator]
static GLOBAL: orion_measure::CountingAlloc = orion_measure::CountingAlloc::system();

fn payload(len: usize) -> Vec<u8> {
    // Holds zeros on purpose: COBS has to escape them.
    (0..len).map(|i| (i % 7) as u8).collect()
}

const SIZES: [usize; 8] = [0, 1, 7, 8, 63, 64, 254, 600];

#[test]
fn plain_frames() {
    let mut buf = [0; 700];
    for size in SIZES {
        let body = payload(size);
        let len = frame::encode(FrameHeader::new(kind::PING, 9), &body, &mut buf).unwrap();
        assert_eq!(len, frame_len(size));
        let view = frame::decode(&buf[..len]).unwrap();
        assert_eq!(
            (view.kind(), view.seq(), view.payload()),
            (kind::PING, 9, &body[..])
        );
    }
}

#[test]
fn a_flipped_bit_is_caught() {
    let mut buf = [0; 64];
    let len = frame::encode(FrameHeader::new(kind::PING, 1), b"hello", &mut buf).unwrap();
    for byte in 0..len {
        let mut bad = buf;
        bad[byte] ^= 0x10;
        assert!(frame::decode(&bad[..len]).is_err(), "byte {byte}");
    }
}

#[test]
fn cobs_streams() {
    let mut out = [0; 800];
    for size in SIZES {
        let body = payload(size);
        assert!(max_encoded_len(size) <= out.len());
        let len = encode_message(FrameHeader::new(kind::PONG, 2), &body, &mut out).unwrap();
        assert!(!out[..len - 1].contains(&0), "only the delimiter is zero");
        // Any chunking gives the same frame.
        for chunk in [1, 3, len] {
            let mut rx = StreamDecoder::<700>::new();
            let mut delivered = None;
            for part in out[..len].chunks(chunk) {
                let mut rest = part;
                while !rest.is_empty() {
                    let (used, result) = rx.push_slice(rest);
                    if let Ok(Some(view)) = result {
                        delivered = Some((view.kind(), view.payload().to_vec()));
                    }
                    rest = &rest[used..];
                }
            }
            assert_eq!(
                delivered,
                Some((kind::PONG, body.clone())),
                "size {size} chunk {chunk}"
            );
        }
    }
}

#[test]
fn can_segments() {
    for mtu in [SegmentMtu::CLASSIC, SegmentMtu::FD] {
        for size in SIZES {
            let body = payload(size);
            let mut rx = Reassembler::<700>::new();
            let mut delivered = None;
            for segment in Segmenter::for_message(FrameHeader::new(kind::PUT, 3), &body, mtu) {
                assert!(segment.as_bytes().len() <= mtu.frame_len());
                if let Some(view) = rx.push(segment.as_bytes()).unwrap() {
                    delivered = Some((view.kind(), view.payload().to_vec()));
                }
            }
            assert_eq!(
                delivered,
                Some((kind::PUT, body)),
                "mtu {mtu:?} size {size}"
            );
        }
    }
}

#[test]
fn sockets() {
    let mut buf = [0; 700];
    for size in SIZES {
        let body = payload(size);
        let len = socket::encode(FrameHeader::new(kind::GET, 5), &body, &mut buf).unwrap();
        for short in [0, 3, len - 1] {
            assert!(matches!(
                socket::parse(&buf[..short], 700).unwrap(),
                Parsed::Incomplete { .. }
            ));
        }
        let Parsed::Frame { frame, consumed } = socket::parse(&buf[..len], 700).unwrap() else {
            panic!("no frame");
        };
        assert_eq!(consumed, len);
        assert_eq!((frame.kind(), frame.payload()), (kind::GET, &body[..]));
    }
}

#[test]
fn a_socket_frame_over_the_limit_is_refused_before_it_arrives() {
    let prefix = 1_000_u32.to_le_bytes();
    assert!(matches!(
        socket::parse(&prefix, 100),
        Err(SocketError::TooLarge {
            len: 1000,
            max: 100
        })
    ));
}

#[test]
fn a_bad_socket_frame_keeps_the_stream_in_step() {
    let mut buf = [0; 64];
    let len = socket::encode(FrameHeader::new(kind::GET, 5), b"x", &mut buf).unwrap();
    buf[6] ^= 1;
    let Err(SocketError::Frame { consumed, .. }) = socket::parse(&buf[..len], 64) else {
        panic!("expected a bad frame");
    };
    assert_eq!(consumed, len);
}

#[test]
fn unknown_kinds_are_not_in_the_table() {
    assert!(kind::info(kind::HELLO).is_some());
    assert!(kind::info(0x00).is_none());
    assert!(kind::info(0x7F).is_none());
    assert!(kind::info(0xF0).is_none());
}

#[test]
fn no_framing_allocates() {
    let body = [0x55_u8; 200];
    let header = FrameHeader::new(kind::TOPIC_SAMPLE, 1);
    let (mut a, mut b) = ([0_u8; 400], [0_u8; 400]);
    assert_steady_no_allocs("plain frame", 1, 200, || {
        let len = frame::encode(header, &body, &mut a).unwrap();
        frame::decode(&a[..len]).unwrap();
    });
    assert_steady_no_allocs("socket frame", 1, 200, || {
        let len = socket::encode(header, &body, &mut a).unwrap();
        socket::parse(&a[..len], 400).unwrap();
    });
    let mut stream = StreamDecoder::<400>::new();
    assert_steady_no_allocs("cobs", 1, 200, || {
        let len = encode_message(header, &body, &mut b).unwrap();
        let mut rest = &b[..len];
        while !rest.is_empty() {
            let (used, _) = stream.push_slice(rest);
            rest = &rest[used..];
        }
    });
    let mut can = Reassembler::<400>::new();
    assert_steady_no_allocs("can", 1, 200, || {
        for segment in Segmenter::for_message(header, &body, SegmentMtu::FD) {
            can.push(segment.as_bytes()).unwrap();
        }
    });
}

#[test]
fn cobs_large_frames_and_every_zero_alignment() {
    // Exercise every byte offset within a word (0..16), full 254-byte runs, and 4 KiB / 8 KiB frames.
    let mut raw = [0_u8; 8_224];
    let mut wire = [0_u8; 8_300];
    let mut rx = StreamDecoder::<8_224>::new();

    for zero_at in 0..32_usize {
        let mut body = [0xA5_u8; 64];
        body[zero_at] = 0;
        let flen = frame::encode(FrameHeader::new(kind::TOPIC_SAMPLE, 1), &body, &mut raw).unwrap();
        let wlen = encode_frame(&raw[..flen], &mut wire).unwrap();
        assert!(!wire[..wlen - 1].contains(&0));
        let (used, res) = rx.push_slice(&wire[..wlen]);
        assert_eq!(used, wlen);
        let view = res.unwrap().unwrap();
        assert_eq!(view.payload(), &body[..]);
    }

    for size in [4_096_usize, 8_192] {
        for pattern in 0..3_u8 {
            let body: Vec<u8> = (0..size)
                .map(|i| match pattern {
                    0 => ((i * 37 + 13) & 0xFF) as u8, // sparse zeros (~1/256, image-like)
                    1 => {
                        if i % 16 == 0 {
                            0
                        } else {
                            ((i % 251) + 1) as u8
                        }
                    } // dense zeros
                    _ => ((i % 255) + 1) as u8,        // all non-zero (max 254-byte blocks)
                })
                .collect();
            let flen =
                frame::encode(FrameHeader::new(kind::TOPIC_SAMPLE, 7), &body, &mut raw).unwrap();
            let wlen = encode_frame(&raw[..flen], &mut wire).unwrap();
            assert!(!wire[..wlen - 1].contains(&0));
            for chunk in [13_usize, 64, 512, wlen] {
                let mut delivered = None;
                for part in wire[..wlen].chunks(chunk) {
                    let mut rest = part;
                    while !rest.is_empty() {
                        let (used, res) = rx.push_slice(rest);
                        if let Ok(Some(view)) = res {
                            delivered = Some(view.payload().to_vec());
                        }
                        rest = &rest[used..];
                    }
                }
                assert_eq!(
                    delivered.as_deref(),
                    Some(body.as_slice()),
                    "size={size} pattern={pattern} chunk={chunk}"
                );
            }
        }
    }
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_cobs_4k_8k() {
    use std::hint::black_box;
    use std::time::Instant;

    let mut raw = [0_u8; 8_224];
    let mut wire = [0_u8; 8_300];
    let mut rx = StreamDecoder::<8_224>::new();
    let iters = 20_000_usize;

    for (label, pattern) in [("sparse-zeros", 0_u8), ("dense-zeros", 1), ("no-zeros", 2)] {
        for size in [4_096_usize, 8_192] {
            let body: Vec<u8> = (0..size)
                .map(|i| match pattern {
                    0 => ((i * 37 + 13) & 0xFF) as u8,
                    1 => {
                        if i % 16 == 0 {
                            0
                        } else {
                            ((i % 251) + 1) as u8
                        }
                    }
                    _ => ((i % 255) + 1) as u8,
                })
                .collect();
            let flen =
                frame::encode(FrameHeader::new(kind::TOPIC_SAMPLE, 7), &body, &mut raw).unwrap();
            let frame_slice = &raw[..flen];

            // Warm up
            let wlen = encode_frame(frame_slice, &mut wire).unwrap();
            let _ = rx.push_slice(&wire[..wlen]);

            let t0 = Instant::now();
            let mut acc = 0_usize;
            for _ in 0..iters {
                acc = acc.wrapping_add(encode_frame(black_box(frame_slice), &mut wire).unwrap());
            }
            let enc_s = t0.elapsed().as_secs_f64();
            black_box(acc);

            let t1 = Instant::now();
            let mut dec_acc = 0_usize;
            for _ in 0..iters {
                let (used, res) = rx.push_slice(black_box(&wire[..wlen]));
                dec_acc = dec_acc.wrapping_add(used);
                black_box(res.unwrap().unwrap().seq());
            }
            let dec_s = t1.elapsed().as_secs_f64();
            black_box(dec_acc);

            let total_mb = (flen * iters) as f64 / (1024.0 * 1024.0);
            println!(
                "{label:12} {size:4}B: encode {:7.1} MiB/s ({:5.2} us/frame) | decode {:7.1} MiB/s ({:5.2} us/frame)",
                total_mb / enc_s,
                enc_s * 1e6 / iters as f64,
                total_mb / dec_s,
                dec_s * 1e6 / iters as f64,
            );
        }
    }
}

#[test]
fn push_slice_raw_returns_exact_validated_frame_bytes() {
    let mut raw = [0_u8; 256];
    let mut wire = [0_u8; 300];
    let payload: [u8; 64] = core::array::from_fn(|i| if i % 7 == 0 { 0 } else { i as u8 });
    let flen = frame::encode(FrameHeader::new(kind::TOPIC_SAMPLE, 42), &payload, &mut raw).unwrap();
    let wlen = encode_frame(&raw[..flen], &mut wire).unwrap();

    let mut rx = StreamDecoder::<256>::new();
    let (used1, res1) = rx.push_slice_raw(&wire[..17]);
    assert_eq!(used1, 17);
    assert_eq!(res1, Ok(None));
    let (used2, res2) = rx.push_slice_raw(&wire[17..wlen]);
    assert_eq!(used1 + used2, wlen);
    assert_eq!(res2, Ok(Some(&raw[..flen])));

    // Corrupt a byte: returns CrcMismatch error and recovers on next valid frame.
    let mut bad = wire;
    bad[5] ^= 0x80;
    let (_, err) = rx.push_slice_raw(&bad[..wlen]);
    assert!(err.is_err());
    let (used3, ok) = rx.push_slice_raw(&wire[..wlen]);
    assert_eq!(used3, wlen);
    assert_eq!(ok, Ok(Some(&raw[..flen])));
}

#[test]
fn reassembler_push_raw_returns_exact_validated_frame_bytes() {
    use orion_wire::{Reassembler, SegmentMtu, Segmenter};

    let mut raw = [0_u8; 256];
    let payload: [u8; 100] = core::array::from_fn(|i| (i as u8).wrapping_mul(13));
    let flen = frame::encode(FrameHeader::new(kind::TOPIC_SAMPLE, 99), &payload, &mut raw).unwrap();

    let mut rx = Reassembler::<256>::new();
    let mut segs = Segmenter::for_frame(&raw[..flen], SegmentMtu::CLASSIC);
    let mut seg = [0_u8; 8];
    let mut got = None;
    while let Some(n) = segs.next_into(&mut seg).unwrap() {
        if let Some(frame_bytes) = rx.push_raw(&seg[..n]).unwrap() {
            got = Some(frame_bytes.to_vec());
        }
    }
    assert_eq!(got.as_deref(), Some(&raw[..flen]));
    assert_eq!(rx.stats().frames, 1);

    // Corrupt a payload byte in a segmented frame: reports Frame error and recovers cleanly.
    let mut bad = raw;
    bad[10] ^= 0x40;
    let mut bad_segs = Segmenter::for_frame(&bad[..flen], SegmentMtu::FD);
    let mut fd_seg = [0_u8; 64];
    let mut saw_err = false;
    while let Some(n) = bad_segs.next_into(&mut fd_seg).unwrap() {
        if rx.push_raw(&fd_seg[..n]).is_err() {
            saw_err = true;
        }
    }
    assert!(saw_err);
    assert_eq!(rx.stats().crc_errors, 1);
}

#[test]
fn batch_writer_and_reader_round_trip_zero_copy_and_fail_closed() {
    use orion_wire::{BATCH_HEADER_LEN, BatchError, BatchReader, BatchRecord, BatchWriter};

    let mut tiny = [0_u8; BATCH_HEADER_LEN - 1];
    assert_eq!(
        BatchWriter::new(&mut tiny).unwrap_err(),
        BatchError::TooLarge
    );

    // Pack 16 mixed 32..64 B telemetry records into a bounded buffer.
    let mut buf = [0_u8; 1024];
    let mut w = BatchWriter::new(&mut buf).expect("writer");
    assert!(w.is_empty());
    let mut expected = Vec::new();
    for i in 0..16_u16 {
        let len = 32 + usize::from(i % 4) * 8;
        let payload: Vec<u8> = (0..len).map(|b| (b as u8).wrapping_add(i as u8)).collect();
        let dt_us = u32::from(i) * 500;
        w.push(i * 3, dt_us, &payload).expect("push");
        expected.push((i * 3, dt_us, payload));
    }
    assert_eq!(w.count(), 16);

    // Pushing a record that overflows remaining capacity returns Err(Full) without mutating batch.
    let len_before = w.len();
    assert_eq!(w.push(99, 10, &[0xAA; 512]), Err(BatchError::Full));
    assert_eq!((w.count(), w.len()), (16, len_before));

    let wire = w.finish().to_vec();
    let base_ptr = wire.as_ptr() as usize;
    let end_ptr = base_ptr + wire.len();

    // Unpack zero-copy: every record slice borrows directly inside `wire`.
    let reader = BatchReader::new(&wire).expect("reader");
    assert_eq!(reader.declared(), 16);
    let decoded: Vec<BatchRecord<'_>> = reader.map(|r| r.expect("record")).collect();
    assert_eq!(decoded.len(), 16);
    for (got, (tag, dt_us, payload)) in decoded.iter().zip(&expected) {
        assert_eq!(
            (got.tag, got.dt_us, got.payload),
            (*tag, *dt_us, payload.as_slice())
        );
        let p = got.payload.as_ptr() as usize;
        assert!(
            p >= base_ptr && p + got.payload.len() <= end_ptr,
            "must borrow zero-copy"
        );
    }

    // Fail-closed checks: bad magic, bad version, non-zero flags, truncation, trailing garbage.
    for (idx, xor) in [(0, 1), (2, 1), (3, 1)] {
        let mut bad = wire.clone();
        bad[idx] ^= xor;
        assert_eq!(BatchReader::new(&bad).unwrap_err(), BatchError::Malformed);
    }
    let truncated = &wire[..wire.len() - 5];
    let items: Vec<_> = BatchReader::new(truncated).expect("hdr ok").collect();
    assert_eq!(items.last(), Some(&Err(BatchError::Malformed)));

    let mut trailing = wire.clone();
    trailing.push(0xFF);
    let items: Vec<_> = BatchReader::new(&trailing).expect("hdr ok").collect();
    assert_eq!(items.last(), Some(&Err(BatchError::Malformed)));
}

#[test]
fn clock_sync_codec_sample_math_and_exact_ns_to_us() {
    use orion_wire::{
        CLOCK_MONOTONIC, CLOCK_REALTIME, SYNC_REPLY_MAX_LEN, SYNC_REQUEST_MAX_LEN, SyncReply,
        SyncRequest, ns_to_us_i64, ns_to_us_u64,
    };

    // Exactness of division-free ns_to_us over boundary + pseudo-random values across full u64/i64.
    let u_cases = [
        0_u64,
        1,
        999,
        1_000,
        1_001,
        999_999,
        1_000_000,
        1_750_000_000_000_000_000,
        (1_u64 << 61) - 1,
        u64::MAX - 1000,
        u64::MAX - 1,
        u64::MAX,
    ];
    for x in u_cases {
        assert_eq!(ns_to_us_u64(x), x / 1_000, "u64 mismatch for {x}");
    }
    let mut rng = 0x9E37_79B9_7F4A_7C15_u64;
    for _ in 0..50_000 {
        rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        assert_eq!(ns_to_us_u64(rng), rng / 1_000);
        let s = rng as i64;
        assert_eq!(ns_to_us_i64(s), s / 1_000);
    }
    for s in [
        i64::MIN,
        i64::MIN + 1,
        -1001,
        -1000,
        -999,
        -1,
        0,
        1,
        999,
        1000,
        i64::MAX,
    ] {
        assert_eq!(ns_to_us_i64(s), s / 1_000, "i64 mismatch for {s}");
    }

    // Request/reply round-trip + append-only tolerance + truncation fail-closed.
    let req = SyncRequest::monotonic(123_456_789);
    let mut rbuf = [0_u8; SYNC_REQUEST_MAX_LEN];
    let rlen = req.encode(&mut rbuf).expect("encode req");
    assert_eq!(SyncRequest::decode(&rbuf[..rlen]), Some(req));
    assert_eq!(SyncRequest::decode(&rbuf[..rlen - 1]), None);
    let req_rt = SyncRequest::realtime(u64::MAX);
    let rlen2 = req_rt.encode(&mut rbuf).expect("encode max req");
    assert_eq!(SyncRequest::decode(&rbuf[..rlen2]), Some(req_rt));
    assert_eq!(req_rt.clock, CLOCK_REALTIME);
    assert_eq!(req.clock, CLOCK_MONOTONIC);

    // Positive offset (host ahead of MCU by 1_000 s = 1e12 ns), 600 us RTT, 50 us host hold.
    let rep = SyncReply {
        sent_ns: 1_000_000,
        received_ns: 1_000_001_300_000,
        replied_ns: 1_000_001_350_000,
    };
    let mut pbuf = [0_u8; SYNC_REPLY_MAX_LEN];
    let plen = rep.encode(&mut pbuf).expect("encode rep");
    assert_eq!(SyncReply::decode(&pbuf[..plen]), Some(rep));
    assert_eq!(SyncReply::decode(&pbuf[..plen - 1]), None);
    let s = rep.sample(1_650_000).expect("sample");
    assert_eq!(s.offset_ns, 1_000_000_000_000);
    assert_eq!(s.offset_us(), 1_000_000_000);
    assert_eq!(s.rtt_ns, 600_000);
    assert_eq!(s.rtt_us(), 600);

    // Negative offset (MCU ahead of host by 4 ms), 600 us RTT.
    let neg = SyncReply {
        sent_ns: 5_000_000,
        received_ns: 1_300_000,
        replied_ns: 1_350_000,
    };
    let sn = neg.sample(5_650_000).expect("neg sample");
    assert_eq!(
        (sn.offset_ns, sn.offset_us(), sn.rtt_us()),
        (-4_000_000, -4_000, 600)
    );

    // Backwards local clock fails closed.
    assert_eq!(neg.sample(4_999_999), None);
}

#[test]
fn media_segmenter_reassembler_drop_stale_and_keyframe_resync() {
    use orion_wire::{
        MEDIA_FLAG_DELTA, MEDIA_FLAG_KEYFRAME, MEDIA_HEADER_LEN, MEDIA_MIN_CHUNK_BYTES,
        MediaDropReason, MediaError, MediaFrameHeader, MediaReassembler, MediaRxEvent,
        MediaSegmenter, compute_chunk_count, decode_chunk,
    };

    // Header validation & fail-closed round-trip.
    let bad_flags = MediaFrameHeader {
        flags: MEDIA_FLAG_KEYFRAME | MEDIA_FLAG_DELTA,
        ..MediaFrameHeader::default()
    };
    assert_eq!(bad_flags.validate(), Err(MediaError::Malformed));
    let mut hdr_buf = [0_u8; MEDIA_HEADER_LEN];
    assert_eq!(bad_flags.encode(&mut hdr_buf), None);

    let kf_hdr = MediaFrameHeader::keyframe(1, 320, 240, *b"BTC4", 123_456, 19_200);
    assert_eq!(kf_hdr.encode(&mut hdr_buf), Some(MEDIA_HEADER_LEN));
    assert_eq!(MediaFrameHeader::decode(&hdr_buf), Ok(kf_hdr));
    hdr_buf[0] = b'X';
    assert_eq!(
        MediaFrameHeader::decode(&hdr_buf),
        Err(MediaError::Malformed)
    );

    // Chunk counts for 19.2 KiB keyframe and 5 KiB delta under 4096 B chunks.
    assert_eq!(compute_chunk_count(19_200, 4096), Ok(5));
    assert_eq!(compute_chunk_count(5_120, 4096), Ok(2));
    assert_eq!(compute_chunk_count(0, MEDIA_MIN_CHUNK_BYTES), Ok(1));
    assert_eq!(
        compute_chunk_count(100, MEDIA_MIN_CHUNK_BYTES - 1),
        Err(MediaError::InvalidChunkSize)
    );

    let kf_payload: Vec<u8> = (0..19_200_usize)
        .map(|i| (i.wrapping_mul(13) & 0xFF) as u8)
        .collect();
    let d_payload: Vec<u8> = (0..5_120_usize)
        .map(|i| (i.wrapping_mul(7) ^ 0x5A) as u8)
        .collect();
    let mut rx = MediaReassembler::<20_480>::new();
    assert!(rx.need_keyframe());

    // Delta arriving before initial keyframe is skipped.
    let d0_hdr = MediaFrameHeader::delta(0, 0, 320, 240, *b"BTC4", 100, d_payload.len() as u32);
    let mut seg = MediaSegmenter::new(d0_hdr, &d_payload, 4096).expect("seg d0");
    let mut cbuf = [0_u8; 4096];
    let n = seg.write_next_into(&mut cbuf).expect("c0");
    assert_eq!(
        rx.push_chunk(&cbuf[..n]),
        MediaRxEvent::Dropped(MediaDropReason::AwaitingKeyframe)
    );
    assert_eq!(rx.stats().deltas_skipped_awaiting_keyframe, 1);

    // Keyframe 1 assembles cleanly across 5 chunks.
    let mut seg = MediaSegmenter::new(kf_hdr, &kf_payload, 4096).expect("seg kf1");
    assert_eq!(seg.chunk_count(), 5);
    assert!(seg.is_next_keyframe_start());
    let mut got_kf = false;
    while let Some(need) = seg.next_chunk_len() {
        let n = seg.write_next_into(&mut cbuf).expect("write chunk");
        assert_eq!(n, need);
        let view = decode_chunk(&cbuf[..n]).expect("decode chunk");
        assert_eq!(view.frame_id, 1);
        match rx.push_chunk(&cbuf[..n]) {
            MediaRxEvent::Pending => {}
            MediaRxEvent::Frame { header, payload } => {
                assert_eq!(header, kf_hdr);
                assert_eq!(payload, kf_payload.as_slice());
                got_kf = true;
            }
            MediaRxEvent::Dropped(why) => panic!("unexpected drop: {why:?}"),
        }
    }
    assert!(got_kf && !rx.need_keyframe() && rx.last_keyframe_id() == Some(1));

    // Delta 2 referencing keyframe 1 delivers cleanly.
    let d2_hdr = MediaFrameHeader::delta(2, 1, 320, 240, *b"BTC4", 140_123, d_payload.len() as u32);
    let mut seg = MediaSegmenter::new(d2_hdr, &d_payload, 4096).expect("seg d2");
    let mut got_d2 = false;
    while let Some(n) = seg.write_next_into(&mut cbuf) {
        if let MediaRxEvent::Frame { header, payload } = rx.push_chunk(&cbuf[..n]) {
            assert_eq!(header, d2_hdr);
            assert_eq!(payload, d_payload.as_slice());
            got_d2 = true;
        }
    }
    assert!(got_d2);

    // Partial delta 3 preempted by delta 4 -> stale dropped, enters need_keyframe, skips delta 4 & 5.
    let d3_hdr = MediaFrameHeader::delta(3, 1, 320, 240, *b"BTC4", 156_790, d_payload.len() as u32);
    let mut seg3 = MediaSegmenter::new(d3_hdr, &d_payload, 4096).expect("seg d3");
    let n3 = seg3.write_next_into(&mut cbuf).expect("d3 c0");
    assert_eq!(rx.push_chunk(&cbuf[..n3]), MediaRxEvent::Pending);
    assert!(rx.is_in_progress());

    let d4_hdr = MediaFrameHeader::delta(4, 1, 320, 240, *b"BTC4", 173_456, d_payload.len() as u32);
    let mut seg4 = MediaSegmenter::new(d4_hdr, &d_payload, 4096).expect("seg d4");
    let n4 = seg4.write_next_into(&mut cbuf).expect("d4 c0");
    assert_eq!(
        rx.push_chunk(&cbuf[..n4]),
        MediaRxEvent::Dropped(MediaDropReason::AwaitingKeyframe)
    );
    assert!(rx.need_keyframe());
    assert_eq!(rx.stats().gap_resyncs, 1);
    assert_eq!(rx.stats().stale_frames_dropped, 1);

    // Keyframe 31 immediately resyncs and clears need_keyframe!
    let kf31_hdr =
        MediaFrameHeader::keyframe(31, 320, 240, *b"BTC4", 600_000, kf_payload.len() as u32);
    let mut seg31 = MediaSegmenter::new(kf31_hdr, &kf_payload, 4096).expect("seg kf31");
    let mut got_kf31 = false;
    while let Some(n) = seg31.write_next_into(&mut cbuf) {
        if let MediaRxEvent::Frame { header, payload } = rx.push_chunk(&cbuf[..n]) {
            assert_eq!(header, kf31_hdr);
            assert_eq!(payload, kf_payload.as_slice());
            got_kf31 = true;
        }
    }
    assert!(got_kf31 && !rx.need_keyframe() && rx.last_keyframe_id() == Some(31));

    // Malformed & oversized frames fail closed.
    assert_eq!(
        rx.push_chunk(&[0_u8; 4]),
        MediaRxEvent::Dropped(MediaDropReason::Malformed)
    );
    let big_hdr = MediaFrameHeader::keyframe(32, 640, 480, *b"BTC4", 616_666, 25_000);
    let big = vec![0xAA_u8; 25_000];
    let mut seg_big = MediaSegmenter::new(big_hdr, &big, 4096).expect("seg big");
    let nb = seg_big.write_next_into(&mut cbuf).expect("big c0");
    assert_eq!(
        rx.push_chunk(&cbuf[..nb]),
        MediaRxEvent::Dropped(MediaDropReason::Oversized)
    );
    assert_eq!(rx.stats().oversized_frames, 1);
}

#[test]
fn param_set_and_ack_codec_round_trip_and_fail_closed() {
    use orion_wire::{
        PARAM_ACK_LEN, PARAM_FLAG_SNAPSHOT, ParamAck, ParamEntry, ParamError, ParamSetReader,
        ParamSetWriter, ParamStatus, ParamValue,
    };

    let mut buf = [0_u8; 64];
    let mut w = ParamSetWriter::new_with_flags(&mut buf, 7, PARAM_FLAG_SNAPSHOT).expect("writer");
    w.push_i32(1, -42).expect("i32");
    w.push_u32(2, 60_000).expect("u32");
    w.push_bool(3, true).expect("bool");
    let wire = w.finish();
    assert_eq!(wire.len(), 10 + 7 + 7 + 4);

    let reader = ParamSetReader::new(wire).expect("reader");
    assert_eq!(reader.revision(), 7);
    assert!(reader.is_snapshot());
    assert_eq!(reader.declared(), 3);
    let entries: Vec<ParamEntry> = reader.map(|r| r.expect("entry")).collect();
    assert_eq!(
        entries,
        vec![
            ParamEntry {
                id: 1,
                value: ParamValue::I32(-42)
            },
            ParamEntry {
                id: 2,
                value: ParamValue::U32(60_000)
            },
            ParamEntry {
                id: 3,
                value: ParamValue::Bool(true)
            },
        ]
    );

    // Trailing byte & invalid bool fail closed.
    let mut with_tail = wire.to_vec();
    with_tail.push(0);
    let mut r_tail = ParamSetReader::new(&with_tail).expect("hdr");
    assert!(r_tail.next().unwrap().is_ok());
    assert!(r_tail.next().unwrap().is_ok());
    assert_eq!(r_tail.next(), Some(Err(ParamError::Malformed)));

    let mut bad_bool = wire.to_vec();
    *bad_bool.last_mut().unwrap() = 2;
    let mut r_bool = ParamSetReader::new(&bad_bool).expect("hdr");
    assert!(r_bool.next().unwrap().is_ok());
    assert!(r_bool.next().unwrap().is_ok());
    assert_eq!(r_bool.next(), Some(Err(ParamError::Malformed)));

    // Truncated set fails closed.
    assert_eq!(
        ParamSetReader::new(&wire[..wire.len() - 1]).unwrap().last(),
        Some(Err(ParamError::Malformed))
    );

    // ParamAck round-trip & fail-closed checks.
    let ack = ParamAck {
        status: ParamStatus::OutOfRange,
        request_revision: 9,
        current_revision: 7,
        rejected_id: 2,
        applied_count: 0,
    };
    let mut abuf = [0_u8; PARAM_ACK_LEN];
    assert_eq!(ack.encode(&mut abuf), Some(PARAM_ACK_LEN));
    assert_eq!(ParamAck::decode(&abuf), Ok(ack));
    assert_eq!(
        ParamAck::decode(&abuf[..PARAM_ACK_LEN - 1]),
        Err(ParamError::Malformed)
    );
    abuf[3] = 99; // invalid status
    assert_eq!(ParamAck::decode(&abuf), Err(ParamError::Malformed));
}

#[test]
fn stream_decoder_skips_leading_delimiters_and_decodes_back_to_back_frames() {
    let payload_a: Vec<u8> = (0..512_usize)
        .map(|i| if i % 73 == 0 { 0 } else { (i % 251) as u8 + 1 })
        .collect();
    let payload_b: Vec<u8> = (0..300_usize)
        .map(|i| ((i * 29 + 3) & 0xFF) as u8)
        .collect();
    let mut wire = vec![0_u8, 0_u8, 0_u8];
    let mut buf = [0_u8; 600];
    let n1 = encode_message(
        FrameHeader::new(kind::TOPIC_SAMPLE, 1),
        &payload_a,
        &mut buf,
    )
    .expect("encode a");
    wire.extend_from_slice(&buf[..n1]);
    wire.extend_from_slice(&[0_u8, 0_u8]);
    let n2 = encode_message(
        FrameHeader::new(kind::TOPIC_SAMPLE, 2),
        &payload_b,
        &mut buf,
    )
    .expect("encode b");
    wire.extend_from_slice(&buf[..n2]);

    let mut dec = StreamDecoder::<600>::new();
    let (u1, f1) = dec.push_slice(&wire);
    let f1 = f1.expect("ok a").expect("frame a");
    assert_eq!(
        (u1, f1.seq(), f1.payload()),
        (3 + n1, 1, payload_a.as_slice())
    );

    let (u2, f2) = dec.push_slice(&wire[u1..]);
    let f2 = f2.expect("ok b").expect("frame b");
    assert_eq!(
        (u2, f2.seq(), f2.payload()),
        (2 + n2, 2, payload_b.as_slice())
    );
    assert_eq!(u1 + u2, wire.len());
    assert_eq!(dec.stats().frames, 2);
    assert_eq!(dec.stats().dropped(), 0);
}
