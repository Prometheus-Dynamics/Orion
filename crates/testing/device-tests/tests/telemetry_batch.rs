//! End-to-end PTY `StreamPort` telemetry batching (`SampleBatch` + zero-copy `BatchReader`)
//! integration test and unbatched-vs-batched release throughput comparison.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use orion::topics::{Next, Status};
use orion::{Address, Orion};
use orion_device_core::{PortStats, StreamPort};
use orion_device_topics::{BatchReader, Field, FieldType, SampleBatch, TopicSpec, Topics};
use orion_stubs::Board;

use crate::common::{Logic, PollPty, dir, pty, settings, u32_le, until};

const BATCH_CAP: usize = 1024;
const REC_LEN: usize = 52;
const RECS_PER_BATCH: usize = 16;

static FIELDS: [Field; 1] = [Field::new("batch", FieldType::Bytes, "")];
static SPECS: [TopicSpec; 1] = [TopicSpec {
    name: "sensor.batch",
    fields: &FIELDS,
    history: 128,
    expiry_ms: 0,
    max_payload: BATCH_CAP as u32,
}];

fn encode_rec(seq: u32) -> [u8; REC_LEN] {
    let mut out = [0_u8; REC_LEN];
    out[0..4].copy_from_slice(&seq.to_le_bytes());
    out[4..8].copy_from_slice(b"BTCH");
    for (k, b) in out[8..].iter_mut().enumerate() {
        *b = (seq as u8).wrapping_add(k as u8);
    }
    out
}

fn run_compare(name: &str, total_records: u32) -> (Duration, u32, u32, Duration, u32, PortStats) {
    let scratch = dir(name);
    let (master, slave) = pty();
    let mut board = Board::start_for_node_with_links(scratch.path(), &[slave]);
    let logic = Logic::start(settings(scratch.path()));
    let sock = board.socket().to_owned();

    let host = Orion::connect(&Address::Local(sock), "batch-sub").expect("sub");
    let mut sub = host.subscribe("sensor.batch").expect("sub batch");
    let go = Arc::new(AtomicBool::new(false));
    let mode_batched = Arc::new(AtomicBool::new(false));
    let done_phase = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mcu_ready = Arc::new(AtomicBool::new(false));

    let (g, mb, dp, st, rdy) = (
        go.clone(),
        mode_batched.clone(),
        done_phase.clone(),
        stop.clone(),
        mcu_ready.clone(),
    );
    let mcu_t = std::thread::spawn(move || {
        let mut port =
            StreamPort::<PollPty, 4096, 1500, 512>::new(PollPty::new(master), "batch-mcu");
        let mut topics = Topics::<1>::new(&SPECS);
        let mut batch = SampleBatch::<BATCH_CAP>::new();
        let mut unb_tx_frames = 0_u32;
        let t0 = Instant::now();
        while !st.load(Ordering::Acquire) {
            let now_ms = t0.elapsed().as_millis() as u32;
            let _ = port.pump_until_idle(|_, frame| {
                topics.handle(frame);
            });
            let _ = port.poll_and_write(now_ms, |link, t| topics.poll(link, t));
            if !rdy.load(Ordering::Acquire) && topics.subscribers(0) > 0 {
                rdy.store(true, Ordering::Release);
            }
            if !g.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            let batched = mb.load(Ordering::Acquire);
            let mut sent = 0_u32;
            let stats0 = port.stats().tx_frames;
            while sent < total_records || (batched && !batch.is_empty()) {
                let now_ns = t0.elapsed().as_nanos() as u64;
                if batched {
                    let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                        if batch.is_empty() && sent < total_records {
                            while sent < total_records && batch.count() < RECS_PER_BATCH as u16 {
                                sent += 1;
                                let rec = encode_rec(sent);
                                if batch
                                    .push((sent % 4) as u16, (sent % 16) * 250, &rec)
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                        Ok(batch
                            .flush(&mut topics, link, 0, 0, now_ns)
                            .unwrap_or(false))
                    });
                } else {
                    let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                        if sent >= total_records {
                            return Ok(false);
                        }
                        sent += 1;
                        let rec = encode_rec(sent);
                        topics.publish(link, 0, 0, now_ns, &rec).expect("unbatched");
                        Ok(true)
                    });
                }
            }
            // Drain any remaining TX bytes of the final COBS frame out to the PTY.
            let _ = port.pump_burst_n(8, |_| Ok::<bool, ()>(false));
            let tx_frames = port.stats().tx_frames.wrapping_sub(stats0);
            g.store(false, Ordering::Release);
            dp.store(true, Ordering::Release);
            if batched {
                // Keep PTY master open until host finishes draining the final frames.
                while !st.load(Ordering::Acquire) {
                    let _ = port.pump_until_idle(|_, frame| {
                        topics.handle(frame);
                    });
                    std::thread::sleep(Duration::from_millis(1));
                }
                return (unb_tx_frames, tx_frames, port.stats());
            }
            unb_tx_frames = tx_frames;
            while dp.load(Ordering::Acquire) && !st.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        (unb_tx_frames, 0, PortStats::default())
    });

    until("batch MCU ready", || {
        mcu_ready.load(Ordering::Acquire).then_some(())
    });

    // Phase 1: unbatched (1 record per wire frame).
    until("subscriber live", || {
        let _ = sub.wait(Duration::from_millis(10));
        (sub.status() == Status::Live).then_some(())
    });
    let t1 = Instant::now();
    let deadline1 = t1 + Duration::from_secs(15);
    go.store(true, Ordering::Release);
    let (mut rx1, mut skip1) = (0_u32, 0_u32);
    while rx1 < total_records {
        assert!(
            Instant::now() < deadline1,
            "phase 1 timeout at {rx1}/{total_records}"
        );
        let _ = sub.wait(Duration::from_millis(10));
        loop {
            match sub.next() {
                Next::Sample(_) => rx1 += 1,
                Next::Skipped(n) => {
                    rx1 += n as u32;
                    skip1 += n as u32;
                }
                Next::Empty => break,
            }
        }
    }
    let unbatched_dur = t1.elapsed();
    until("phase 1 done", || {
        done_phase.load(Ordering::Acquire).then_some(())
    });

    // Phase 2: batched (16 records per wire frame via SampleBatch<1024> + zero-copy BatchReader).
    mode_batched.store(true, Ordering::Release);
    done_phase.store(false, Ordering::Release);
    let t2 = Instant::now();
    let deadline2 = t2 + Duration::from_secs(15);
    go.store(true, Ordering::Release);
    let mut rx2 = 0_u32;
    let mut last_seq = 0_u32;
    while rx2 < total_records {
        assert!(
            Instant::now() < deadline2,
            "phase 2 timeout at {rx2}/{total_records}"
        );
        let _ = sub.wait(Duration::from_millis(10));
        loop {
            match sub.next() {
                Next::Sample(s) => {
                    let base = s.payload.as_ptr() as usize;
                    let end = base + s.payload.len();
                    for rec in BatchReader::new(s.payload).expect("batch") {
                        let rec = rec.expect("record");
                        let p = rec.payload.as_ptr() as usize;
                        assert!(p >= base && p + rec.payload.len() <= end);
                        assert_eq!(rec.payload.len(), REC_LEN);
                        assert_eq!(&rec.payload[4..8], b"BTCH");
                        let seq = u32_le(rec.payload, 0);
                        assert_eq!(seq, last_seq + 1);
                        assert_eq!(rec.tag, (seq % 4) as u16);
                        assert_eq!(rec.dt_us, (seq % 16) * 250);
                        last_seq = seq;
                        rx2 += 1;
                    }
                }
                Next::Skipped(_) => panic!("batched stream should not skip"),
                Next::Empty => break,
            }
        }
    }
    let batched_dur = t2.elapsed();
    stop.store(true, Ordering::Release);
    let (unb_frames, batched_frames, stats) = mcu_t.join().expect("bench mcu");
    drop(logic);
    board.stop();
    (
        unbatched_dur,
        unb_frames,
        skip1,
        batched_dur,
        batched_frames,
        stats,
    )
}

#[test]
fn pty_sample_batch_packs_and_unpacks_zero_copy_with_16x_fewer_frames() {
    let recs = 640;
    let (_, unb_frames, _, _, bat_frames, stats) = run_compare("batch-e2e", recs);
    assert_eq!(unb_frames, recs);
    assert_eq!(bat_frames, recs / RECS_PER_BATCH as u32);
    assert_eq!(
        (stats.rx_errors, stats.tx_errors, stats.busy_drops),
        (0, 0, 0)
    );
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_pty_telemetry_batching() {
    let recs = 8_000;
    let (unb_dur, unb_frames, unb_skip, bat_dur, bat_frames, stats) =
        run_compare("batch-bench", recs);
    assert_eq!(
        (stats.rx_errors, stats.tx_errors, stats.busy_drops),
        (0, 0, 0)
    );
    let unb_rps = recs as f64 / unb_dur.as_secs_f64();
    let bat_rps = recs as f64 / bat_dur.as_secs_f64();
    eprintln!(
        "\n=== Small-Frame Telemetry Batching (PTY StreamPort, {recs} x {REC_LEN} B records) ==="
    );
    eprintln!(
        "  unbatched : {unb_frames:5} wire frames in {:>7.2} ms  ({:>9.0} rec/s, skipped={unb_skip})",
        unb_dur.as_secs_f64() * 1e3,
        unb_rps
    );
    eprintln!(
        "  batched16 : {bat_frames:5} wire frames in {:>7.2} ms  ({:>9.0} rec/s, skipped=0)  | {:.1}x fewer frames, {:.2}x faster",
        bat_dur.as_secs_f64() * 1e3,
        bat_rps,
        unb_frames as f64 / bat_frames.max(1) as f64,
        bat_rps / unb_rps
    );
}
