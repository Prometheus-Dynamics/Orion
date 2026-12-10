//! 5-board live 60 Hz camera fan-out soak test and release benchmark.
//!
//! Runs 5 simultaneous MCUs through one real comm core (`Broker`, `BrokerProxy`, `Outbound`,
//! `TimeService`, `DeviceGateway`, `link-serial`) and real node logic:
//! - Board 0 (TCP `SocketPort` producer) locks 2-way `ClockSync` against `TimeService` from a
//!   skewed local clock epoch and streams 60 Hz chunked frames via `FrameStreamTx<20_480>`:
//!   `19.2 KiB` (`19_200 B`) keyframes (`fourcc = *b"BTC4"`, `320x240`, flagged with
//!   `SampleFlags::OTHERS_DEPEND` on chunk 0) and `4–6 KiB` (`4_096..6_144 B`) delta frames.
//! - Boards 1–4 (4 PTY `StreamPort` subscribers) each lock 2-way `ClockSync` from distinct skewed
//!   epochs, reassemble frames via `FrameStreamRx<20_480>`, verify every payload byte, and record
//!   `ClockSync`-aligned delivery latencies (AVG / P50 / P90 / P99 / MAX; min omitted).
//! - Subscriber 2 (`idx == 1`) stalls mid-stream (~450 ms PTY pause -> `Outbound` backpressure +
//!   `OTHERS_DEPEND` shedding) and later drops an incoming delta chunk (MCU-side gap -> automatic
//!   delta skip until the next keyframe), proving clean resync without disturbing the other 3
//!   subscribers, with 0 `Rc` leaks on `Board::stop()`.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::{JoinHandle, spawn};
use std::time::{Duration, Instant};

use orion::topics::SampleTime;
use orion_device_core::{Link, PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    ClockSync, Field, FieldType, FrameStreamRx, FrameStreamTx, FrameStreamTxStats,
    MediaFrameHeader, MediaRxEvent, MediaRxStats, SubscribeSpec, SubscriptionHeard, Subscriptions,
    TopicSpec, Topics,
};
use orion_stubs::Board;
use orion_wire::FrameView;

use crate::common::clock::{
    ClockHandle, SteppedClock, UsableTimer, btc4_delta_len_6k, btc4_payload_byte,
    btc4_verify_payload_with, soak_clock_cfg,
};
use crate::common::{Logic, PollPty, PollTcp, dir, pty, settings, summarize_latencies, until};

const SUBS: usize = 4;
const FRAME_CAP: usize = 20_480;
const CHUNK_CAP: usize = 4_096;
const KEYFRAME_BYTES: usize = 19_200;
const WIDTH: u16 = 320;
const HEIGHT: u16 = 240;
const FOURCC: [u8; 4] = *b"BTC4";
const FRAME_PERIOD_US: u64 = 16_666; // 60 Hz
const DEVICE_RX: usize = 8_192;
const DEVICE_TX: usize = 4_224;
const STALL_SUB_IDX: usize = 1; // Subscriber 2 (0-indexed among the 4 PTY subscribers)

static MEDIA_FIELDS: [Field; 1] = [Field::new("chunk", FieldType::Bytes, "")];
static PROD_TOPICS: [TopicSpec; 1] = [TopicSpec {
    name: "media.cam0",
    fields: &MEDIA_FIELDS,
    history: 128,
    expiry_ms: 0,
    max_payload: CHUNK_CAP as u32,
}];
static SUB_SPECS: [SubscribeSpec; 1] = [SubscribeSpec::new("media.cam0")];
const SUB_NAMES: [&str; SUBS] = ["sub-mcu-1", "sub-mcu-2", "sub-mcu-3", "sub-mcu-4"];

fn fill_payload(frame_id: u32, keyframe_id: u32, is_kf: bool, dst: &mut [u8]) {
    for (i, b) in dst.iter_mut().enumerate() {
        *b = btc4_payload_byte(frame_id, keyframe_id, is_kf, i);
    }
}

#[derive(Debug)]
struct ProducerReport {
    tx_stats: FrameStreamTxStats,
    port_stats: PortStats,
    clock_offset_us: i64,
    clock_rtt_us: u32,
    max_host_clock_err_us: u64,
    wall_ms: f64,
}

#[derive(Debug)]
struct SubscriberReport {
    idx: usize,
    rx_stats: MediaRxStats,
    port_stats: PortStats,
    clock_offset_us: i64,
    clock_rtt_us: u32,
    max_host_clock_err_us: u64,
    corrupt_frames: u32,
    post_resync_frames: u32,
    post_resync_deltas: u32,
    stall_done: bool,
    drop_injected: bool,
    latencies_us: Vec<u64>,
    post_resync_latencies_us: Vec<u64>,
}

#[derive(Default)]
struct SubProgress {
    rx: [AtomicU32; SUBS],
    stall_kf: AtomicU32,
    stall_post_frames: AtomicU32,
    stall_post_deltas: AtomicU32,
}

struct ProducerCfg {
    addr: SocketAddr,
    total_frames: u32,
    keyframe_interval: u32,
    clock_h: ClockHandle,
    clock_ready: Arc<AtomicBool>,
    subs_open: Arc<AtomicU32>,
    start_stream: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
}

fn spawn_producer(cfg: ProducerCfg) -> JoinHandle<ProducerReport> {
    spawn(move || {
        let mut clk = cfg.clock_h.register();
        let mut port = SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(
            PollTcp::connect(cfg.addr),
            "cam-producer",
        );
        let mut topics = Topics::<1>::new(&PROD_TOPICS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut stream = FrameStreamTx::<FRAME_CAP>::new(CHUNK_CAP);

        let boot = Instant::now();
        // Artificial +120 s MCU local epoch skew so ClockSync must compute a real large offset.
        let skew_ns: u64 = 120_000_000_000;
        let local_ns = || skew_ns + boot.elapsed().as_nanos() as u64;

        let mut next_frame_id = 1_u32;
        let mut last_kf_id = 1_u32;
        let mut stream_wall_t0: Option<Instant> = None;
        let mut stream_t0_us: Option<u64> = None;
        let mut stream_wall_ms = 0.0_f64;
        let mut max_host_clock_err_us = 0_u64;

        while !cfg.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let now_us = clk.now_us();
            let lns = local_ns();
            let _ = port.pump_until_idle(|_link: &mut Link<DEVICE_TX>, frame: &FrameView<'_>| {
                let _ = topics.handle(frame);
                let _ = clock.handle(frame, now_ms, lns);
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });

            if clock.is_settled() && topics.is_open(0) {
                cfg.clock_ready.store(true, Ordering::Release);
            }
            cfg.subs_open
                .store(topics.subscribers(0), Ordering::Release);

            if cfg.start_stream.load(Ordering::Acquire) && next_frame_id <= cfg.total_frames {
                stream_wall_t0.get_or_insert_with(Instant::now);
                let t0_us = *stream_t0_us.get_or_insert(now_us);
                let due_us = u64::from(next_frame_id - 1) * FRAME_PERIOD_US;
                if now_us.saturating_sub(t0_us) >= due_us {
                    let fid = next_frame_id;
                    let is_kf = (fid - 1).is_multiple_of(cfg.keyframe_interval);
                    if is_kf {
                        last_kf_id = fid;
                    }
                    let plen = if is_kf {
                        KEYFRAME_BYTES
                    } else {
                        btc4_delta_len_6k(fid)
                    };
                    let now_lns = local_ns();
                    let host_ns = clock.to_host_ns(now_lns);
                    let host_us = orion_wire::ns_to_us_u64(host_ns);
                    let truth_us = SampleTime::now().as_nanos() / 1_000;
                    max_host_clock_err_us = max_host_clock_err_us.max(host_us.abs_diff(truth_us));

                    let hdr = if is_kf {
                        MediaFrameHeader::keyframe(fid, WIDTH, HEIGHT, FOURCC, host_us, plen as u32)
                    } else {
                        MediaFrameHeader::delta(
                            fid,
                            last_kf_id,
                            WIDTH,
                            HEIGHT,
                            FOURCC,
                            host_us,
                            plen as u32,
                        )
                    };
                    stream
                        .submit_with(hdr, host_ns, |dst| {
                            fill_payload(fid, last_kf_id, is_kf, dst);
                            Some(())
                        })
                        .expect("submit frame");
                    next_frame_id += 1;
                }
            }

            // Drain up to 8 chunks per loop turn so a 5-chunk keyframe emits in one burst.
            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                Ok(stream.poll(&mut topics, link, 0, 0).unwrap_or(false))
            });

            if next_frame_id > cfg.total_frames
                && stream.is_idle()
                && !cfg.done.load(Ordering::Relaxed)
            {
                if let Some(t0) = stream_wall_t0 {
                    stream_wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;
                }
                cfg.done.store(true, Ordering::Release);
            }

            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(300));
        }

        ProducerReport {
            tx_stats: stream.stats(),
            port_stats: port.stats(),
            clock_offset_us: clock.offset_us(),
            clock_rtt_us: clock.rtt_us(),
            max_host_clock_err_us,
            wall_ms: stream_wall_ms,
        }
    })
}

struct SubCfg {
    idx: usize,
    master: File,
    inject_stall_and_drop: bool,
    stall_ms: u64,
    clock_h: ClockHandle,
    progress: Arc<SubProgress>,
    ready: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
}

fn spawn_subscriber(cfg: SubCfg) -> JoinHandle<SubscriberReport> {
    spawn(move || {
        let mut clk = cfg.clock_h.register();
        let mut port = StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(cfg.master),
            SUB_NAMES[cfg.idx],
        );
        let mut subs = Subscriptions::<1>::new(&SUB_SPECS);
        let mut clock = ClockSync::with_config(soak_clock_cfg());
        let mut stream = FrameStreamRx::<FRAME_CAP>::new();

        let boot = Instant::now();
        // Distinct artificial MCU clock skew per board: +180 s, +360 s, +540 s, +720 s.
        let skew_ns: u64 = ((cfg.idx as u64) + 1) * 180_000_000_000;
        let local_ns = || skew_ns + boot.elapsed().as_nanos() as u64;

        let mut corrupt_frames = 0_u32;
        let mut max_host_clock_err_us = 0_u64;
        let mut latencies_us = Vec::with_capacity(256);
        let mut post_resync_latencies_us = Vec::with_capacity(128);

        // Stall & chunk-drop state machine for Subscriber 2 (`inject_stall_and_drop == true`).
        let mut stall_done = false;
        let mut drop_injected = false;
        let mut post_stall_kf_seen = false;
        let mut post_drop_resynced = false;
        let mut post_resync_frames = 0_u32;
        let mut post_resync_deltas = 0_u32;

        while !cfg.stop.load(Ordering::Relaxed) {
            let now_ms = clk.now_ms();
            let lns = local_ns();
            stream.sync_session(port.link().session());

            let _ = port.pump_until_idle(|_link: &mut Link<DEVICE_TX>, frame: &FrameView<'_>| {
                let _ = clock.handle(frame, now_ms, lns);
                if let SubscriptionHeard::Sample(sample) = subs.handle(frame) {
                    // Phase B: after recovering from the link stall and receiving a fresh keyframe,
                    // drop 1 incoming delta chunk on the MCU side to force a MediaReassembler
                    // chunk-gap resync -> skip remaining deltas -> resync on next keyframe.
                    if cfg.inject_stall_and_drop
                        && stall_done
                        && post_stall_kf_seen
                        && !drop_injected
                        && !stream.need_keyframe()
                        && let Ok(view) = orion_wire::decode_chunk(sample.payload)
                        && view.is_delta()
                    {
                        drop_injected = true;
                        return;
                    }
                    if let Some(MediaRxEvent::Frame { header, payload }) =
                        stream.handle_sample(sample, 0)
                    {
                        if !btc4_verify_payload_with(
                            &header,
                            payload,
                            KEYFRAME_BYTES,
                            btc4_delta_len_6k,
                        ) {
                            corrupt_frames += 1;
                        }
                        let recv_lns = local_ns();
                        let recv_host_us = orion_wire::ns_to_us_u64(clock.to_host_ns(recv_lns));
                        let truth_us = SampleTime::now().as_nanos() / 1_000;
                        max_host_clock_err_us =
                            max_host_clock_err_us.max(recv_host_us.abs_diff(truth_us));
                        let lat_us = recv_host_us.saturating_sub(header.ts_us);

                        if cfg.inject_stall_and_drop {
                            if stall_done && !post_stall_kf_seen && header.is_keyframe() {
                                post_stall_kf_seen = true;
                            }
                            if drop_injected && !post_drop_resynced && header.is_keyframe() {
                                post_drop_resynced = true;
                            }
                            if post_drop_resynced {
                                post_resync_frames += 1;
                                if header.is_delta() {
                                    post_resync_deltas += 1;
                                }
                                post_resync_latencies_us.push(lat_us);
                            } else {
                                latencies_us.push(lat_us);
                            }
                        } else {
                            latencies_us.push(lat_us);
                        }
                    }
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                subs.poll(link, t);
                let _ = clock.poll(link, t, lns);
            });

            if clock.is_settled() && subs.status(0).is_some() {
                cfg.ready.store(true, Ordering::Release);
            }
            let rx_s = stream.stats();
            cfg.progress.rx[cfg.idx].store(rx_s.frames_delivered, Ordering::Release);
            if cfg.inject_stall_and_drop {
                cfg.progress
                    .stall_kf
                    .store(rx_s.keyframes_delivered, Ordering::Release);
                cfg.progress
                    .stall_post_frames
                    .store(post_resync_frames, Ordering::Release);
                cfg.progress
                    .stall_post_deltas
                    .store(post_resync_deltas, Ordering::Release);
            }

            // Phase A: once 15 frames have been cleanly received, deregister from SteppedClock and
            // stall this PTY subscriber for `stall_ms` so the producer keeps advancing at 60 Hz and
            // Outbound buffers back up, drop chunks, and shed dependent deltas.
            if cfg.inject_stall_and_drop && !stall_done && rx_s.frames_delivered >= 15 {
                stall_done = true;
                drop(clk);
                std::thread::sleep(Duration::from_millis(cfg.stall_ms));
                clk = cfg.clock_h.register();
            } else {
                clk.checkpoint();
                std::thread::sleep(Duration::from_micros(300));
            }
        }

        SubscriberReport {
            idx: cfg.idx,
            rx_stats: stream.stats(),
            port_stats: port.stats(),
            clock_offset_us: clock.offset_us(),
            clock_rtt_us: clock.rtt_us(),
            max_host_clock_err_us,
            corrupt_frames,
            post_resync_frames,
            post_resync_deltas,
            stall_done,
            drop_injected,
            latencies_us,
            post_resync_latencies_us,
        }
    })
}

fn run_fanout_soak(total_frames: u32, keyframe_interval: u32, stall_ms: u64, print_report: bool) {
    let scratch = dir("camera-fanout");

    let mut masters = Vec::with_capacity(SUBS);
    let mut paths = Vec::with_capacity(SUBS);
    for _ in 0..SUBS {
        let (master, path) = pty();
        masters.push(master);
        paths.push(path);
    }

    let mut board = Board::start_for_node_with_links(scratch.path(), &paths);
    let tcp_addr = board.network();
    let logic = Logic::start(settings(scratch.path()));
    let sim_clk = SteppedClock::start(Duration::from_millis(5));

    let prod_ready = Arc::new(AtomicBool::new(false));
    let subs_open = Arc::new(AtomicU32::new(0));
    let start_stream = Arc::new(AtomicBool::new(false));
    let prod_done = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let progress = Arc::new(SubProgress::default());

    let prod_handle = spawn_producer(ProducerCfg {
        addr: tcp_addr,
        total_frames,
        keyframe_interval,
        clock_h: sim_clk.handle(),
        clock_ready: Arc::clone(&prod_ready),
        subs_open: Arc::clone(&subs_open),
        start_stream: Arc::clone(&start_stream),
        done: Arc::clone(&prod_done),
        stop: Arc::clone(&stop),
    });

    let mut sub_readies = Vec::with_capacity(SUBS);
    let mut sub_handles = Vec::with_capacity(SUBS);
    for (idx, master) in masters.into_iter().enumerate() {
        let ready = Arc::new(AtomicBool::new(false));
        sub_readies.push(Arc::clone(&ready));
        sub_handles.push(spawn_subscriber(SubCfg {
            idx,
            master,
            inject_stall_and_drop: idx == STALL_SUB_IDX,
            stall_ms,
            clock_h: sim_clk.handle(),
            progress: Arc::clone(&progress),
            ready,
            stop: Arc::clone(&stop),
        }));
    }

    // Wait until producer + all 4 PTY subscribers have settled ClockSync and live subscriptions.
    until(
        "producer + 4 PTY subscribers ClockSync settled and subscribed",
        || {
            let all_subs = sub_readies.iter().all(|r| r.load(Ordering::Acquire));
            (prod_ready.load(Ordering::Acquire)
                && all_subs
                && subs_open.load(Ordering::Acquire) == SUBS as u32)
                .then_some(())
        },
    );

    // Begin 60 Hz fan-out!
    start_stream.store(true, Ordering::Release);

    until("producer finishes streaming all 60 Hz frames", || {
        prod_done.load(Ordering::Acquire).then_some(())
    });
    let min_expected = (total_frames * 95) / 100;
    until("all 4 subscribers drained final frames", || {
        let healthy_ok = (0..SUBS)
            .filter(|&i| i != STALL_SUB_IDX)
            .all(|i| progress.rx[i].load(Ordering::Acquire) >= min_expected);
        let stall_ok = progress.stall_kf.load(Ordering::Acquire) >= 3
            && progress.stall_post_frames.load(Ordering::Acquire) >= 10
            && progress.stall_post_deltas.load(Ordering::Acquire) >= 5;
        (healthy_ok && stall_ok).then_some(())
    });

    stop.store(true, Ordering::Release);
    let prod = prod_handle.join().expect("producer thread");
    let mut subs = Vec::with_capacity(SUBS);
    for h in sub_handles {
        subs.push(h.join().expect("subscriber thread"));
    }
    drop(sim_clk);

    // Teardown timing + Board::stop() 0-Rc-leak assertion.
    let mut td = UsableTimer::watched(Duration::from_secs(2));
    drop(logic);
    board.stop();
    let teardown_ms = td.elapsed().as_secs_f64() * 1_000.0;

    if print_report {
        let fps = f64::from(prod.tx_stats.frames_sent) / (prod.wall_ms / 1_000.0);
        println!("\n=== 5-Board Live 60 Hz Camera Fan-Out Soak (1 TCP Producer -> 4 PTY MCUs) ===");
        println!(
            "  Producer: {} frames ({} KF + {} delta, {} chunks) in {:.1} ms ({:.1} Hz) | stale_preempt={} busy_drops={} | ClockSync off={} us rtt={} us err<={} us",
            prod.tx_stats.frames_sent,
            prod.tx_stats.keyframes_sent,
            prod.tx_stats.deltas_sent,
            prod.tx_stats.chunks_sent,
            prod.wall_ms,
            fps,
            prod.tx_stats.stale_preempted,
            prod.port_stats.busy_drops,
            prod.clock_offset_us,
            prod.clock_rtt_us,
            prod.max_host_clock_err_us,
        );
        for s in &subs {
            let role = if s.idx == STALL_SUB_IDX {
                "stalled+drop"
            } else {
                "healthy"
            };
            let lat = if s.idx == STALL_SUB_IDX {
                summarize_latencies(s.post_resync_latencies_us.clone())
            } else {
                summarize_latencies(s.latencies_us.clone())
            };
            println!(
                "  Sub {} ({}): rx={} ({} KF + {} delta) | resyncs={} skipped_deltas={} stale_drop={} corrupt={} | lat {lat} | ClockSync off={} us rtt={} us err<={} us",
                s.idx + 1,
                role,
                s.rx_stats.frames_delivered,
                s.rx_stats.keyframes_delivered,
                s.rx_stats.deltas_delivered,
                s.rx_stats.gap_resyncs,
                s.rx_stats.deltas_skipped_awaiting_keyframe,
                s.rx_stats.stale_frames_dropped,
                s.corrupt_frames,
                s.clock_offset_us,
                s.clock_rtt_us,
                s.max_host_clock_err_us,
            );
        }
        println!(
            "  Teardown (Logic + Board::stop 0-Rc-leak check): {:.1} ms",
            teardown_ms
        );
    }

    // 1. Producer assertions.
    assert_eq!(prod.tx_stats.frames_sent, total_frames, "all frames sent");
    assert_eq!(prod.tx_stats.stale_preempted, 0, "no producer preemption");
    assert_eq!(prod.port_stats.busy_drops, 0, "0 producer busy_drops");
    assert_eq!(prod.port_stats.rx_errors, 0, "0 producer rx_errors");
    assert_eq!(prod.port_stats.tx_errors, 0, "0 producer tx_errors");
    assert!(
        prod.max_host_clock_err_us < 50_000,
        "producer ClockSync err {} us >= 50 ms",
        prod.max_host_clock_err_us
    );

    // 2. Per-subscriber assertions.
    for s in &subs {
        assert_eq!(s.corrupt_frames, 0, "sub {} had corrupt frames", s.idx + 1);
        assert_eq!(
            s.rx_stats.malformed_chunks,
            0,
            "sub {} had malformed chunks",
            s.idx + 1
        );
        assert_eq!(s.port_stats.rx_errors, 0, "sub {} had rx_errors", s.idx + 1);
        assert_eq!(s.port_stats.tx_errors, 0, "sub {} had tx_errors", s.idx + 1);
        assert!(
            s.max_host_clock_err_us < 50_000,
            "sub {} ClockSync err {} us >= 50 ms",
            s.idx + 1,
            s.max_host_clock_err_us
        );

        if s.idx == STALL_SUB_IDX {
            // Stalled + chunk-dropped subscriber MUST automatically skip deltas and resync on keyframe.
            assert!(s.stall_done, "stalled subscriber executed Phase A stall");
            assert!(
                s.drop_injected,
                "stalled subscriber executed Phase B chunk drop"
            );
            assert!(
                s.rx_stats.gap_resyncs >= 1,
                "expected gap_resyncs >= 1, got {}",
                s.rx_stats.gap_resyncs
            );
            assert!(
                s.rx_stats.deltas_skipped_awaiting_keyframe >= 1,
                "expected deltas skipped while awaiting keyframe, got {}",
                s.rx_stats.deltas_skipped_awaiting_keyframe
            );
            assert!(
                s.rx_stats.keyframes_delivered >= 3,
                "expected >= 3 keyframes (pre-stall + post-stall + post-drop resync), got {}",
                s.rx_stats.keyframes_delivered
            );
            assert!(
                s.post_resync_frames >= 10 && s.post_resync_deltas >= 5,
                "expected clean post-resync streaming (frames={}, deltas={})",
                s.post_resync_frames,
                s.post_resync_deltas
            );
            let post_lat = summarize_latencies(s.post_resync_latencies_us.clone());
            assert!(
                post_lat.p99 < 150_000,
                "post-resync P99 latency {} us too high",
                post_lat.p99
            );
        } else {
            // Healthy subscribers must stay unaffected by the stalled sibling.
            assert!(
                s.rx_stats.frames_delivered >= min_expected,
                "healthy sub {} received only {}/{} frames",
                s.idx + 1,
                s.rx_stats.frames_delivered,
                total_frames
            );
            let lat = summarize_latencies(s.latencies_us.clone());
            assert!(
                lat.count >= min_expected as usize,
                "healthy sub {} missing latency samples",
                s.idx + 1
            );
            assert!(
                lat.p99 < 150_000,
                "healthy sub {} P99 latency {} us too high",
                s.idx + 1,
                lat.p99
            );
        }
    }

    // 3. Distinct skewed clocks must have produced distinct offsets spaced by ~180 s each.
    for i in 0..SUBS - 1 {
        let diff_s = (subs[i].clock_offset_us - subs[i + 1].clock_offset_us) / 1_000_000;
        assert!(
            (175..=185).contains(&diff_s),
            "expected ~180 s offset step between sub {} and {}, got {} s",
            i + 1,
            i + 2,
            diff_s
        );
    }

    td.assert_within("camera fanout teardown");
}

#[test]
fn five_board_60hz_camera_fanout_keyframe_resync_and_clocksync_soak() {
    // 120 frames at 60 Hz (~2.0 s), keyframe every 20 frames (6 keyframes), 420 ms stall.
    run_fanout_soak(120, 20, 420, false);
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_five_board_60hz_camera_fanout_soak() {
    // 180 frames at 60 Hz (~3.0 s), keyframe every 30 frames (6 keyframes), 500 ms stall.
    run_fanout_soak(180, 30, 500, true);
}
