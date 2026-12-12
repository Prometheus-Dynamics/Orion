//! The host's subscribers in the five-board soak (`fleet_soak.rs`): one for each board, that
//! checks every burst chunk arrives in order, and one that stalls past its ring on purpose.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion::topics::Next;
use orion::{Address, Orion};

use crate::common::clock::UsableTimer;
use crate::common::u32_le;
use crate::fleet_soak::{
    BOARD_TOPICS, CHUNK_BODY_LEN, CHUNK_HDR_LEN, CHUNK_LEN, CHUNKS_PER_FRAME, TELEM_LEN, fill_body,
};

pub(crate) struct SubReport {
    pub(crate) bid: usize,
    pub(crate) elapsed: Duration,
    pub(crate) frames_rx: u32,
    pub(crate) telem_rx: u32,
    pub(crate) max_mode: u32,
    pub(crate) max_cal: u32,
}

pub(crate) fn run_sub(
    bid: usize,
    path: PathBuf,
    ready: Arc<AtomicBool>,
    frames: u32,
    verify_body: bool,
) -> SubReport {
    let client = Orion::connect(&Address::Local(path), &format!("soak-sub-{bid}")).expect("sub");
    let mut chunk_sub = client.subscribe(BOARD_TOPICS[bid][0].name).expect("chunks");
    let mut telem_sub = client.subscribe(BOARD_TOPICS[bid][1].name).expect("telem");
    ready.store(true, Ordering::Release);

    let (mut t0, mut exp_fid, mut exp_cidx) = (None, 0_u32, 0_u32);
    let mut expected_body = [0_u8; CHUNK_BODY_LEN];
    let (mut telem_rx, mut last_seq, mut max_mode, mut max_cal) = (0, 0, 0, 0);
    let mut bound = UsableTimer::new(Duration::from_secs(45));

    while exp_fid < frames {
        bound.assert_within(&format!("board {bid} timeout at {exp_fid}/{frames}"));
        let _ = chunk_sub.wait(Duration::from_millis(20));
        loop {
            match chunk_sub.next() {
                Next::Sample(s) => {
                    assert_eq!(s.payload.len(), CHUNK_LEN);
                    t0.get_or_insert_with(Instant::now);
                    let (got_bid, fid, cidx) = (
                        u32_le(s.payload, 0),
                        u32_le(s.payload, 4),
                        u32_le(s.payload, 8),
                    );
                    max_mode = max_mode.max(u32_le(s.payload, 12));
                    max_cal = max_cal.max(u32_le(s.payload, 16));
                    assert_eq!((got_bid, &s.payload[24..28]), (bid as u32, &b"SOAK"[..]));
                    assert_eq!((fid, cidx), (exp_fid, exp_cidx), "board {bid} chunk order");
                    if verify_body {
                        fill_body(got_bid, fid, cidx, &mut expected_body);
                        assert_eq!(&s.payload[CHUNK_HDR_LEN..], &expected_body[..]);
                    }
                    exp_cidx += 1;
                    if exp_cidx as usize == CHUNKS_PER_FRAME {
                        exp_cidx = 0;
                        exp_fid += 1;
                        if exp_fid >= frames {
                            break;
                        }
                    }
                }
                Next::Skipped(n) => panic!("board {bid} skipped {n} burst chunks"),
                Next::Empty => break,
            }
        }
        loop {
            match telem_sub.next() {
                Next::Sample(s) => {
                    assert_eq!(
                        (s.payload.len(), u32_le(s.payload, 0)),
                        (TELEM_LEN, bid as u32)
                    );
                    assert_eq!(&s.payload[36..40], b"TELM");
                    let seq = u32_le(s.payload, 4);
                    assert!(seq > last_seq, "board {bid} telemetry out of order");
                    last_seq = seq;
                    if t0.is_some() {
                        telem_rx += 1;
                    }
                }
                Next::Skipped(_) => {}
                Next::Empty => break,
            }
        }
    }
    SubReport {
        bid,
        elapsed: t0.expect("started").elapsed(),
        frames_rx: exp_fid,
        telem_rx,
        max_mode,
        max_cal,
    }
}

/// What the subscriber that stalled was told: chunks skipped, and chunks read after.
pub(crate) struct Stalled {
    pub(crate) skipped: u64,
    pub(crate) read: u32,
}

/// Subscribes to board `bid`'s chunks and reads nothing until `sent` says `stall` frames have
/// gone out, more chunks than its ring holds; then reads to the end of `frames`. Each skip it
/// is told of is counted, and every chunk it reads must be the one the count puts next.
pub(crate) fn run_stalled_sub(
    bid: usize,
    path: PathBuf,
    ready: Arc<AtomicBool>,
    sent: &AtomicU32,
    stall: u32,
    frames: u32,
) -> Stalled {
    let client =
        Orion::connect(&Address::Local(path), &format!("soak-stalled-{bid}")).expect("sub");
    let mut chunks = client.subscribe(BOARD_TOPICS[bid][0].name).expect("chunks");
    ready.store(true, Ordering::Release);
    let mut bound = UsableTimer::new(Duration::from_secs(45));
    while sent.load(Ordering::Acquire) < stall {
        bound.assert_within(&format!("board {bid} never sent {stall} frames"));
        std::thread::sleep(Duration::from_millis(1));
    }
    let total = u64::from(frames) * CHUNKS_PER_FRAME as u64;
    let (mut at, mut skipped, mut read) = (0_u64, 0_u64, 0_u32);
    while at < total {
        bound.assert_within(&format!("stalled subscriber at {at} of {total} chunks"));
        let _ = chunks.wait(Duration::from_millis(20));
        loop {
            match chunks.next() {
                Next::Sample(s) => {
                    let (fid, cidx) = (u32_le(s.payload, 4), u32_le(s.payload, 8));
                    assert_eq!(
                        u64::from(fid) * CHUNKS_PER_FRAME as u64 + u64::from(cidx),
                        at,
                        "after {skipped} skipped, the chunk read is not the one the count puts next"
                    );
                    at += 1;
                    read += 1;
                }
                Next::Skipped(lost) => {
                    skipped += lost;
                    at += lost;
                }
                Next::Empty => break,
            }
        }
    }
    eprintln!(
        "board {bid}: a subscriber stalled past its ring skipped {skipped} chunks, read {read}"
    );
    Stalled { skipped, read }
}
