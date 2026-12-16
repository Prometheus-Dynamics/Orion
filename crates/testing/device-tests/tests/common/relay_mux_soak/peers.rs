//! Source (MCU 101) and 4-sink (MCUs 102–105) tasks for the 5-MCU mixed-transport
//! `FleetRelayMux` (`"RM"`/`"RA"` v1) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{Lane, PortStats, SocketPort, StreamPort, TxPacer};
use orion_device_topics::{
    DENSE_TAG_FLAG_CLOCK_LOCKED, DenseTag2d, DenseTagEntry, DenseTagPose, DenseTagPubStats,
    DenseTagPublisher, DenseTagSubStats, DenseTagSubscriber, FleetRelayMux,
    RELAY_FRAME_MAX_WIRE_LEN, RelayAckOutcome, RelayCodec, RelayMuxConfig, RelayMuxError,
    RelayMuxStats, RelaySinkEndpoint, RelaySinkEndpointStats, RelaySinkSnapshot, RelaySinkState,
    SubscriptionHeard, SubscriptionState, Subscriptions, Topics, tag_family,
};

use super::{
    CORRUPT_SINK_ID, CORRUPT_SINK_TOPICS, DEVICE_RX, DEVICE_TX, FAST_SINK_ID, FAST_SINK_SUBS,
    FAST_SINK_TOPICS, FRAME_PAYLOAD_LEN, FRAME_PERIOD_US, RECONNECT_SINK_ID, RECONNECT_SINK_TOPICS,
    SINK_FRAME_SUB, SINK_IDS, SLOW_SINK_DELAY_MS, SLOW_SINK_ID, SLOW_SINK_TOPICS, SOURCE_ID,
    SOURCE_SUBS, SOURCE_TOPICS, Shared, fill_payload, verify_payload,
};
use crate::common::clock::{ClockHandle, swap_symlink};
use crate::common::{PollPty, PollTcp, pty};

pub struct SourceReport {
    pub port: PortStats,
    pub mux: RelayMuxStats,
    pub sinks: [RelaySinkSnapshot; 4],
    pub tag_pub: DenseTagPubStats,
    pub submit_loop_us: Vec<u64>,
    pub fast_ack_rtt_us: Vec<u64>,
}

pub struct SinkReport {
    pub sink_id: u32,
    pub port: PortStats,
    pub endpoint: RelaySinkEndpointStats,
    pub corrupt_payloads_accepted: u32,
    pub delivery_us: Vec<u64>,
    pub tag_sub: Option<DenseTagSubStats>,
    pub tag_lat_us: Vec<u64>,
    pub post_reconnect_keyframes: u32,
}

fn make_tags_16(seq: u32) -> [DenseTagEntry; 16] {
    let shift = ((seq & 0x1F) as i16) * 2;
    std::array::from_fn(|i| DenseTagEntry {
        tag: DenseTag2d {
            tag_id: (i as u16) + 1,
            family_id: tag_family::TAG_36H11,
            hamming: 0,
            decision_margin_q4: 600,
            corners_q4: [
                100 + shift,
                80,
                160 + shift,
                80,
                160 + shift,
                140,
                100 + shift,
                140,
            ],
        },
        pose: Some(DenseTagPose {
            translation_q12_mm: [(1_000 + (i as i32) * 30) << 12, -100 << 12, 1_800 << 12],
            quat_q14: [16_384, 0, 0, 0],
            reproj_err_q8: 24,
        }),
    })
}

fn all_topics_open<const N: usize>(topics: &Topics<N>, min_subs: u32) -> bool {
    (0..N).all(|i| topics.is_open(i) && topics.subscribers(i) >= min_subs)
}

fn all_subs_open<const N: usize>(subs: &Subscriptions<N>) -> bool {
    (0..N).all(|i| matches!(subs.state(i), Some(SubscriptionState::Subscribed { .. })))
}

/// Source MCU 101 (Ethernet/TCP): 60 Hz BTC4 relay fan-out via `FleetRelayMux<4>` + concurrent
/// 60 Hz 16-tag `DenseTagPublisher`.
pub fn spawn_source_mcu(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SourceReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "rmux-src");
        let mut topics = Topics::<2>::new(&SOURCE_TOPICS);
        let mut subs = Subscriptions::<4>::new(&SOURCE_SUBS);
        let mut mux = FleetRelayMux::<4, FRAME_PAYLOAD_LEN>::with_config(
            SOURCE_ID,
            RelayMuxConfig {
                stale_timeout_ms: 280,
                in_flight_timeout_ms: 140,
                stale_probe_ms: 120,
                require_subscriber: true,
            },
        );
        let mut tpub = DenseTagPublisher::new(SOURCE_ID, 0, 320, 240);
        let mut pacer = TxPacer::new(4);

        let mut payload = [0_u8; FRAME_PAYLOAD_LEN];
        let mut pending_tags: Option<(u64, [DenseTagEntry; 16])> = None;
        let mut registered = false;
        let mut next_frame_us = 0_u64;
        let mut last_submit_us = 0_u64;
        let mut submit_loop_us = Vec::with_capacity(256);
        let mut fast_ack_rtt_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let clk_us = clk.now_us();

            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && registered
                    && let Ok(RelayAckOutcome::Applied {
                        sink_id,
                        rtt_us: Some(rtt),
                        ..
                    }) = mux.handle_ack_bytes(now_ms, sh.now_us(), s.payload)
                    && sink_id == FAST_SINK_ID
                {
                    fast_ack_rtt_us.push(u64::from(rtt));
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[0].load(Ordering::Relaxed)
                && topics.is_open(0)
                && topics.subscribers(0) >= 4
                && topics.is_open(1)
                && topics.subscribers(1) >= 1
                && all_subs_open(&subs)
            {
                sh.ready[0].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                if !registered {
                    for &sid in &SINK_IDS {
                        assert!(mux.register_sink(sid, now_ms));
                    }
                    registered = true;
                    next_frame_us = clk_us;
                }

                mux.poll_stale(now_ms);

                if clk_us >= next_frame_us {
                    let seq = mux.latest_seq().wrapping_add(1).max(1);
                    fill_payload(seq, &mut payload);
                    let is_kf = seq == 1 || (seq & 15) == 0;
                    let submit_t = sh.now_us();
                    let _ = mux.submit_frame(RelayCodec::Btc4, 320, 240, submit_t, is_kf, &payload);
                    if last_submit_us > 0 {
                        submit_loop_us.push(submit_t.saturating_sub(last_submit_us));
                    }
                    last_submit_us = submit_t;
                    if pending_tags.is_none() {
                        pending_tags = Some((submit_t, make_tags_16(tpub.next_seq())));
                    }
                    next_frame_us = clk_us + FRAME_PERIOD_US;
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => {
                            let tus = sh.now_us();
                            let tms = clk.now_ms();
                            Ok(mux
                                .poll_publish(&mut topics, link, (0, 0), tms, tus, tus * 1_000)
                                .unwrap_or(None)
                                .is_some())
                        }
                        Lane::High => {
                            if let Some((cap_us, ref entries)) = pending_tags
                                && tpub
                                    .publish_entries_wanted(
                                        &mut topics,
                                        link,
                                        (1, 0),
                                        (cap_us, 1_100, DENSE_TAG_FLAG_CLOCK_LOCKED),
                                        cap_us * 1_000,
                                        entries,
                                    )
                                    .unwrap_or(false)
                            {
                                pending_tags = None;
                                return Ok(true);
                            }
                            Ok(false)
                        }
                        Lane::Bulk => Ok(false),
                    })
                });

                sh.src_frames_submitted
                    .store(mux.stats().frames_submitted, Ordering::Release);
                sh.src_active_sinks
                    .store(mux.active_sink_count() as u32, Ordering::Release);
                for (idx, &sid) in SINK_IDS.iter().enumerate() {
                    if let Some(sn) = mux.sink_snapshot(sid) {
                        sh.src_sink_acked[idx].store(sn.frames_acked, Ordering::Release);
                        sh.src_sink_dropped[idx].store(sn.frames_dropped, Ordering::Release);
                        sh.src_sink_crc_err[idx].store(sn.crc_err_count, Ordering::Release);
                        sh.src_sink_stale_trans[idx].store(sn.stale_transitions, Ordering::Release);
                        sh.src_sink_recoveries[idx].store(sn.recoveries, Ordering::Release);
                        sh.src_sink_is_stale[idx]
                            .store(sn.state == RelaySinkState::Stale, Ordering::Release);
                    }
                }
            }

            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        let sinks = std::array::from_fn(|i| {
            mux.sink_snapshot(SINK_IDS[i])
                .expect("sink snapshot present")
        });
        SourceReport {
            port: port.stats(),
            mux: mux.stats(),
            sinks,
            tag_pub: tpub.stats(),
            submit_loop_us,
            fast_ack_rtt_us,
        }
    })
}

/// Fast Sink MCU 102 (USB-NCM/TCP): full-rate 60 Hz BTC4 relay consumer + 60 Hz 16-tag subscriber.
pub fn spawn_fast_sink(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SinkReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "rmux-s1");
        let mut topics = Topics::<1>::new(&FAST_SINK_TOPICS);
        let mut subs = Subscriptions::<2>::new(&FAST_SINK_SUBS);
        let mut ep = RelaySinkEndpoint::new(FAST_SINK_ID, SOURCE_ID);
        let mut tsub = DenseTagSubscriber::new();
        let mut pacer = TxPacer::new(4);

        let mut corrupt_accepted = 0_u32;
        let mut delivery_us = Vec::with_capacity(256);
        let mut tag_lat_us = Vec::with_capacity(256);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = sh.now_us();
                    if s.topic == 0 {
                        if let Ok(Some(view)) = ep.handle_frame_bytes(s.payload, 80) {
                            if !verify_payload(view.header.frame_seq, view.payload) {
                                corrupt_accepted += 1;
                            }
                            delivery_us.push(rx_us.saturating_sub(view.header.capture_ts_us));
                        }
                    } else if s.topic == 1
                        && let Ok(view) = tsub.decode(s.payload)
                    {
                        tag_lat_us.push(rx_us.saturating_sub(view.header().capture_ts_us));
                        sh.tags_rx.store(tsub.stats().frames_ok, Ordering::Release);
                    }
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[1].load(Ordering::Relaxed)
                && all_topics_open(&topics, 1)
                && all_subs_open(&subs)
            {
                sh.ready[1].store(true, Ordering::Release);
            }

            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(ep
                        .poll_ack(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                        .unwrap_or(false)),
                    _ => Ok(false),
                })
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        SinkReport {
            sink_id: FAST_SINK_ID,
            port: port.stats(),
            endpoint: ep.stats(),
            corrupt_payloads_accepted: corrupt_accepted,
            delivery_us,
            tag_sub: Some(tsub.stats()),
            tag_lat_us,
            post_reconnect_keyframes: 0,
        }
    })
}

/// Slow Sink MCU 103 (Wi-Fi/TCP): intentionally delays ACK by `SLOW_SINK_DELAY_MS` (~70 ms) to
/// prove per-sink latest-frame coalescing without stalling source or fast sink.
pub fn spawn_slow_sink(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SinkReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "rmux-s2");
        let mut topics = Topics::<1>::new(&SLOW_SINK_TOPICS);
        let mut subs = Subscriptions::<1>::new(&SINK_FRAME_SUB);
        let mut ep = RelaySinkEndpoint::new(SLOW_SINK_ID, SOURCE_ID);
        let mut pacer = TxPacer::new(4);

        let mut corrupt_accepted = 0_u32;
        let mut delivery_us = Vec::with_capacity(64);
        let mut ack_release_ms: Option<u32> = None;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                    && let Ok(Some(view)) =
                        ep.handle_frame_bytes(s.payload, (SLOW_SINK_DELAY_MS as u32) * 1_000)
                {
                    if !verify_payload(view.header.frame_seq, view.payload) {
                        corrupt_accepted += 1;
                    }
                    delivery_us.push(sh.now_us().saturating_sub(view.header.capture_ts_us));
                    ack_release_ms = Some(now_ms.wrapping_add(SLOW_SINK_DELAY_MS as u32));
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[2].load(Ordering::Relaxed)
                && all_topics_open(&topics, 1)
                && all_subs_open(&subs)
            {
                sh.ready[2].store(true, Ordering::Release);
            }

            let allow_ack = ack_release_ms.is_none_or(|t| now_ms.wrapping_sub(t) < 0x8000_0000);
            if allow_ack {
                let _ = port.pump_burst_n(4, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(ep
                            .poll_ack(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                            .unwrap_or(false)),
                        _ => Ok(false),
                    })
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        SinkReport {
            sink_id: SLOW_SINK_ID,
            port: port.stats(),
            endpoint: ep.stats(),
            corrupt_payloads_accepted: corrupt_accepted,
            delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
            post_reconnect_keyframes: 0,
        }
    })
}

/// Corrupted-CRC Sink MCU 104 (Wi-Fi/TCP): flips a payload byte on `corrupt_104_budget` incoming
/// `"RM"` packets addressed to 104 to prove fail-closed CRC-32C rejection, `"RA"` `CrcError`
/// feedback, and clean recovery once corruption stops.
pub fn spawn_corrupt_sink(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SinkReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, DEVICE_RX, DEVICE_TX>::client(PollTcp::connect(addr), "rmux-s3");
        let mut topics = Topics::<1>::new(&CORRUPT_SINK_TOPICS);
        let mut subs = Subscriptions::<1>::new(&SINK_FRAME_SUB);
        let mut ep = RelaySinkEndpoint::new(CORRUPT_SINK_ID, SOURCE_ID);
        let mut pacer = TxPacer::new(4);

        let mut corrupt_accepted = 0_u32;
        let mut delivery_us = Vec::with_capacity(256);
        let mut scratch = [0_u8; RELAY_FRAME_MAX_WIRE_LEN];

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let is_for_104 = s.payload.len() >= 24
                        && u32::from_le_bytes([
                            s.payload[20],
                            s.payload[21],
                            s.payload[22],
                            s.payload[23],
                        ]) == CORRUPT_SINK_ID;
                    let cur_budget = sh.corrupt_104_budget.load(Ordering::Acquire);
                    let inject_bad =
                        is_for_104 && s.payload.len() <= RELAY_FRAME_MAX_WIRE_LEN && cur_budget > 0;
                    if inject_bad {
                        sh.corrupt_104_budget
                            .store(cur_budget - 1, Ordering::Release);
                        let n = s.payload.len();
                        scratch[..n].copy_from_slice(s.payload);
                        scratch[40] ^= 0xA5;
                        sh.corrupt_104_injected.fetch_add(1, Ordering::Release);
                        let res = ep.handle_frame_bytes(&scratch[..n], 60);
                        if res != Err(RelayMuxError::BadCrc) {
                            corrupt_accepted += 1;
                        }
                    } else if let Ok(Some(view)) = ep.handle_frame_bytes(s.payload, 90) {
                        if !verify_payload(view.header.frame_seq, view.payload) {
                            corrupt_accepted += 1;
                        }
                        delivery_us.push(sh.now_us().saturating_sub(view.header.capture_ts_us));
                    }
                }
            });

            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });

            if !sh.ready[3].load(Ordering::Relaxed)
                && all_topics_open(&topics, 1)
                && all_subs_open(&subs)
            {
                sh.ready[3].store(true, Ordering::Release);
            }

            let _ = port.pump_burst_n(8, |link| -> Result<bool, ()> {
                pacer.schedule_one(link, |lane, link| match lane {
                    Lane::Urgent => Ok(ep
                        .poll_ack(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                        .unwrap_or(false)),
                    _ => Ok(false),
                })
            });
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        SinkReport {
            sink_id: CORRUPT_SINK_ID,
            port: port.stats(),
            endpoint: ep.stats(),
            corrupt_payloads_accepted: corrupt_accepted,
            delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
            post_reconnect_keyframes: 0,
        }
    })
}

/// Disconnect/Reconnect Sink MCU 105 (USB-UART/PTY COBS): receives cleanly, unplugs PTY so source
/// marks it `Stale`, then replugs via atomic PTY symlink swap + `notify_reconnected()` to prove
/// deterministic `Stale -> Active` recovery and keyframe resync.
pub fn spawn_reconnect_pty_sink(
    master: File,
    pty_link: PathBuf,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<SinkReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
            PollPty::new(master),
            "rmux-pty4",
        ));
        let mut topics = Topics::<1>::new(&RECONNECT_SINK_TOPICS);
        let mut subs = Subscriptions::<1>::new(&SINK_FRAME_SUB);
        let mut ep = RelaySinkEndpoint::new(RECONNECT_SINK_ID, SOURCE_ID);
        let mut pacer = TxPacer::new(4);

        let mut last_port_stats = PortStats::default();
        let mut corrupt_accepted = 0_u32;
        let mut delivery_us = Vec::with_capacity(128);
        let mut disconnected = false;
        let mut reconnected = false;
        let mut post_reconnect_keyframes = 0_u32;

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();

            if !disconnected && sh.disconnect_105.load(Ordering::Acquire) {
                disconnected = true;
                if let Some(p) = port.take() {
                    last_port_stats = p.stats();
                }
                let _ = std::fs::remove_file(&pty_link);
                sh.disconnected_105.store(true, Ordering::Release);
            }

            if disconnected && !reconnected && sh.reconnect_105.load(Ordering::Acquire) {
                reconnected = true;
                sh.reconnect_105_t0_us
                    .store(sh.now_us() as u32, Ordering::Release);
                let (new_master, new_slave) = pty();
                swap_symlink(&pty_link, &new_slave);
                topics = Topics::<1>::new(&RECONNECT_SINK_TOPICS);
                subs = Subscriptions::<1>::new(&SINK_FRAME_SUB);
                ep.notify_reconnected();
                port = Some(StreamPort::<PollPty, DEVICE_RX, DEVICE_TX, 256>::new(
                    PollPty::new(new_master),
                    "rmux-pty4",
                ));
            }

            if let Some(p) = port.as_mut() {
                let _ = p.pump_until_idle(|_, frame| {
                    let _ = topics.handle(frame);
                    if let SubscriptionHeard::Sample(s) = subs.handle(frame)
                        && let Ok(Some(view)) = ep.handle_frame_bytes(s.payload, 110)
                    {
                        if !verify_payload(view.header.frame_seq, view.payload) {
                            corrupt_accepted += 1;
                        }
                        let rx_us = sh.now_us();
                        delivery_us.push(rx_us.saturating_sub(view.header.capture_ts_us));
                        if reconnected {
                            let prev = sh.reconnected_105_frames.fetch_add(1, Ordering::AcqRel);
                            if view.header.is_keyframe() {
                                post_reconnect_keyframes += 1;
                            }
                            if prev == 0 {
                                let t0 = u64::from(sh.reconnect_105_t0_us.load(Ordering::Acquire));
                                sh.reconnect_105_lat_us
                                    .store(rx_us.saturating_sub(t0) as u32, Ordering::Release);
                            }
                        }
                    }
                });

                let _ = p.poll_and_write(now_ms, |link, t| {
                    topics.poll(link, t);
                    subs.poll(link, t);
                });

                if !sh.ready[4].load(Ordering::Relaxed)
                    && all_topics_open(&topics, 1)
                    && all_subs_open(&subs)
                {
                    sh.ready[4].store(true, Ordering::Release);
                }

                let _ = p.pump_burst_n(8, |link| -> Result<bool, ()> {
                    pacer.schedule_one(link, |lane, link| match lane {
                        Lane::Urgent => Ok(ep
                            .poll_ack(&mut topics, link, (0, 0), sh.now_us() * 1_000)
                            .unwrap_or(false)),
                        _ => Ok(false),
                    })
                });
                last_port_stats = p.stats();
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(250));
        }

        SinkReport {
            sink_id: RECONNECT_SINK_ID,
            port: last_port_stats,
            endpoint: ep.stats(),
            corrupt_payloads_accepted: corrupt_accepted,
            delivery_us,
            tag_sub: None,
            tag_lat_us: Vec::new(),
            post_reconnect_keyframes,
        }
    })
}
