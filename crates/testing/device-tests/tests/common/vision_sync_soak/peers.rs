//! Runner-up coordinator (MCU 1) and follower (MCUs 2–4) tasks for the 5-MCU `FleetVisionSync`
//! (`"VS"`/`"VA"` v1) soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    DenseTagSubscriber, FleetCoordinatorElector, FleetVisionSync, FleetVisionTracker,
    McuFaultFrame, SubscriptionHeard, Subscriptions, Topics, VISION_SYNC_LEN, VisionSyncAckOutcome,
    VisionSyncAckStatus, VisionSyncAnnounceFrame, VisionTelemetry,
};

use super::{
    FOLLOWER_SUBS, FOLLOWER_TOPICS, FollowerVisionReport, MCU_RX, MCU_TX, MCU1_SUBS, MCU1_TOPICS,
    Mcu1VisionReport, NODE_DET_MAX, NODE_LOOP_MAX, NODE_POSE_VALID, NODE_TAG_MASK, PEER_IDS,
    PRIORITIES, STALE_TTL_MS, Shared, elector_cfg, now_host_us, subs_ready, topics_ready_exact,
};
use crate::common::clock::ClockHandle;
use crate::common::{PollPty, PollTcp};

const VS_PERIOD_US: u64 = 25_000; // 40 Hz real-time fleet vision sync announcements.

pub fn spawn_mcu1_runner_up(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu1VisionReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "vsyn-ncm-1");
        let mut topics = Topics::<3>::new(&MCU1_TOPICS);
        let mut subs = Subscriptions::<13>::new(&MCU1_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[1], PRIORITIES[1], elector_cfg());
        let mut tracker = FleetVisionTracker::<4>::new(PEER_IDS[1], 1, STALE_TTL_MS);
        let mut tsub = DenseTagSubscriber::new();

        let mut vs_delivery_us = Vec::with_capacity(256);
        let mut tag_lat_us = Vec::with_capacity(512);

        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| {
                let _ = topics.handle(frame);
                if let SubscriptionHeard::Sample(s) = subs.handle(frame) {
                    let rx_us = now_host_us();
                    if s.topic < 4 {
                        let _ = elector.ingest_lease(s.payload, now_ms);
                    } else if s.topic < 8 {
                        let was_coord = elector.is_coordinator();
                        let _ = elector.ingest_vote_ack(s.payload, now_ms);
                        if !was_coord && elector.is_coordinator() {
                            sh.failover_done_us.store(rx_us, Ordering::Release);
                        }
                    } else if s.topic == 8 {
                        if let Ok(f) = McuFaultFrame::decode(s.payload) {
                            let _ = elector.observe_fault(&f, now_ms, rx_us);
                        }
                    } else if s.topic == 9 {
                        if let Ok(view) = tsub.decode(s.payload) {
                            tag_lat_us.push(rx_us.saturating_sub(view.header().capture_ts_us));
                            sh.peer_tags_ok[0].store(tsub.stats().frames_ok, Ordering::Release);
                        }
                    } else if elector.is_coordinator()
                        && let Ok((_, st, sum)) = tracker.ingest_announce(s.payload, now_ms)
                    {
                        if st == VisionSyncAckStatus::Accepted && s.time_ns > 0 {
                            vs_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                        }
                        sh.mcu1_active
                            .store(u32::from(sum.active_nodes), Ordering::Release);
                        sh.mcu1_pose_valid
                            .store(u32::from(sum.pose_valid_nodes), Ordering::Release);
                        sh.mcu1_worst_loop
                            .store(sum.worst_loop_max_us, Ordering::Release);
                        sh.mcu1_worst_det
                            .store(sum.worst_det_max_us, Ordering::Release);
                        sh.mcu1_announces_ok
                            .store(tracker.stats().announces_ok, Ordering::Release);
                    }
                    sh.update_coord_bit(1, elector.is_coordinator());
                    sh.elected[1].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    tracker.sync_elector(&elector);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready_exact(&topics, &[4, 4, 3]) && subs_ready(&subs) {
                sh.ready[1].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let host_us = now_host_us();
                let _ = elector.tick(now_ms, host_us);
                sh.update_coord_bit(1, elector.is_coordinator());
                sh.elected[1].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                tracker.sync_elector(&elector);

                if elector.is_coordinator() {
                    let _ = tracker.prune_stale(now_ms);
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if elector.is_coordinator()
                        && tracker
                            .poll_ack_wanted(&mut topics, link, (2, 0), hns)
                            .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    if elector
                        .poll_lease_wanted(&mut topics, link, (0, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    Ok(elector
                        .poll_vote_ack_wanted(&mut topics, link, (1, 0), hns)
                        .unwrap_or(false))
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        sh.update_coord_bit(1, false);
        Mcu1VisionReport {
            port: port.stats(),
            elector: elector.stats(),
            tracker: tracker.stats(),
            tag_sub: tsub.stats(),
            vs_delivery_us,
            tag_lat_us,
        }
    })
}

struct FollowerState {
    fidx: usize,
    topics: Topics<3>,
    subs: Subscriptions<12>,
    elector: FleetCoordinatorElector<8>,
    client: FleetVisionSync,
    tsub: DenseTagSubscriber,
    next_vs_us: u64,
    last_frame: Option<VisionSyncAnnounceFrame>,
    pending_tamper: Option<[u8; VISION_SYNC_LEN]>,
    last_f0_cmd: u32,
    pending_seq: u32,
    pending_tx_us: u64,
    vs_va_rtt_us: Vec<u64>,
    tag_lat_us: Vec<u64>,
}

impl FollowerState {
    fn new(fidx: usize) -> Self {
        let board_idx = fidx + 2;
        Self {
            fidx,
            topics: Topics::new(&FOLLOWER_TOPICS[fidx]),
            subs: Subscriptions::new(&FOLLOWER_SUBS[fidx]),
            elector: FleetCoordinatorElector::new(
                PEER_IDS[board_idx],
                PRIORITIES[board_idx],
                elector_cfg(),
            ),
            client: FleetVisionSync::new(PEER_IDS[board_idx]),
            tsub: DenseTagSubscriber::new(),
            next_vs_us: 0,
            last_frame: None,
            pending_tamper: None,
            last_f0_cmd: 0,
            pending_seq: 0,
            pending_tx_us: 0,
            vs_va_rtt_us: Vec::with_capacity(256),
            tag_lat_us: Vec::with_capacity(512),
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, now_ms: u32, sh: &Shared) {
        let board_idx = self.fidx + 2;
        let peer_tag_idx = self.fidx + 1;
        let _ = self.topics.handle(frame);
        if let SubscriptionHeard::Sample(s) = self.subs.handle(frame) {
            let rx_us = now_host_us();
            if s.topic < 4 {
                let _ = self.elector.ingest_lease(s.payload, now_ms);
            } else if s.topic < 8 {
                let _ = self.elector.ingest_vote_ack(s.payload, now_ms);
            } else if s.topic == 8 {
                if let Ok(f) = McuFaultFrame::decode(s.payload) {
                    let _ = self.elector.observe_fault(&f, now_ms, rx_us);
                }
            } else if s.topic == 9 || s.topic == 10 {
                self.client.sync_elector(&self.elector);
                match self.client.ingest_ack(s.payload) {
                    Ok(VisionSyncAckOutcome::Accepted(ack)) => {
                        if ack.status == VisionSyncAckStatus::Accepted
                            && ack.ack_seq == self.pending_seq
                            && self.pending_tx_us != 0
                        {
                            self.vs_va_rtt_us
                                .push(rx_us.saturating_sub(self.pending_tx_us));
                            self.pending_tx_us = 0;
                        }
                    }
                    Ok(VisionSyncAckOutcome::StaleEpochRejected { .. }) => {
                        sh.follower_stale_va[self.fidx]
                            .store(self.client.stats().acks_stale_epoch, Ordering::Release);
                    }
                    Err(_) => {
                        sh.follower_bad_va[self.fidx]
                            .store(self.client.stats().acks_bad, Ordering::Release);
                    }
                    Ok(VisionSyncAckOutcome::OtherNode(_)) => {}
                }
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                self.tag_lat_us
                    .push(rx_us.saturating_sub(view.header().capture_ts_us));
                sh.peer_tags_ok[peer_tag_idx].store(self.tsub.stats().frames_ok, Ordering::Release);
            }
            sh.update_coord_bit(board_idx, self.elector.is_coordinator());
            sh.elected[board_idx].store(
                self.elector.elected_peer_id().unwrap_or(0),
                Ordering::Release,
            );
            self.client.sync_elector(&self.elector);
        }
    }

    fn maybe_announce(&mut self, now_ms: u32, sim_us: u64, host_us: u64, sh: &Shared) {
        if self.elector.elected_peer_id().is_none() {
            return;
        }
        if self.fidx == 2 && sh.silence_peer4.load(Ordering::Acquire) {
            return;
        }
        if self.fidx == 0 {
            let cmd = sh.f0_cmd.load(Ordering::Acquire);
            if cmd != self.last_f0_cmd
                && let Some(prev) = self.last_frame
                // One of an earlier term is refused as that, not as sent twice.
                && prev.epoch == self.elector.current_term()
            {
                self.last_f0_cmd = cmd;
                // Inject 1 duplicate seq, 1 out-of-order seq, and 1 CRC-tampered VS!
                let _ = self.client.enqueue_raw_announce(prev);
                let ooo = VisionSyncAnnounceFrame {
                    seq: prev.seq.saturating_sub(1).max(1),
                    ..prev
                };
                let _ = self.client.enqueue_raw_announce(ooo);
                let mut raw = [0_u8; VISION_SYNC_LEN];
                prev.encode(&mut raw).expect("encode");
                raw[33] ^= 0x42;
                self.pending_tamper = Some(raw);
                sh.f0_cmd_ack.store(cmd, Ordering::Release);
            }
        }
        if sim_us >= self.next_vs_us {
            let det_max = NODE_DET_MAX[self.fidx];
            let loop_max = NODE_LOOP_MAX[self.fidx];
            if let Ok(f) = self.client.announce(VisionTelemetry {
                uptime_ms: u64::from(now_ms),
                fps_x10: 600,
                det_avg_us: det_max / 2,
                det_p99_us: det_max - 400,
                det_max_us: det_max,
                loop_avg_us: loop_max / 2,
                loop_p99_us: loop_max - 500,
                loop_max_us: loop_max,
                detected_tag_mask: NODE_TAG_MASK[self.fidx],
                reproj_err_x100_px: 32,
                board_pose_valid: NODE_POSE_VALID[self.fidx],
            }) {
                self.last_frame = Some(f);
                self.pending_seq = f.seq;
                self.pending_tx_us = host_us;
            }
            self.next_vs_us = sim_us + VS_PERIOD_US;
        }
    }

    fn into_report(self, port: PortStats) -> FollowerVisionReport {
        FollowerVisionReport {
            peer_id: PEER_IDS[self.fidx + 2],
            port,
            elector: self.elector.stats(),
            client: self.client.stats(),
            tag_sub: self.tsub.stats(),
            vs_va_rtt_us: self.vs_va_rtt_us,
            tag_lat_us: self.tag_lat_us,
        }
    }
}

pub fn spawn_tcp_follower(
    fidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerVisionReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = if fidx == 0 {
            "vsyn-wifi-2"
        } else {
            "vsyn-wifi-3"
        };
        let mut port = SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), name);
        let mut st = FollowerState::new(fidx);
        let board_idx = fidx + 2;
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready_exact(&st.topics, &[4, 4, 2]) && subs_ready(&st.subs) {
                sh.ready[board_idx].store(true, Ordering::Release);
            }
            if sh.start.load(Ordering::Acquire) {
                let sim_us = clk.now_us();
                let host_us = now_host_us();
                let _ = st.elector.tick(now_ms, host_us);
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                st.client.sync_elector(&st.elector);
                st.maybe_announce(now_ms, sim_us, host_us, &sh);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if let Some(raw) = st.pending_tamper
                        && link.is_free()
                        && st.topics.is_open(2)
                        && st.topics.publish(link, 2, 0, hns, &raw).is_ok()
                    {
                        st.pending_tamper = None;
                        return Ok(true);
                    }
                    if st
                        .client
                        .poll_announce_wanted(&mut st.topics, link, (2, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    if st
                        .elector
                        .poll_lease_wanted(&mut st.topics, link, (0, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    Ok(st
                        .elector
                        .poll_vote_ack_wanted(&mut st.topics, link, (1, 0), hns)
                        .unwrap_or(false))
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        sh.update_coord_bit(board_idx, false);
        st.into_report(port.stats())
    })
}

pub fn spawn_pty_follower(
    fidx: usize,
    master: File,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerVisionReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            StreamPort::<PollPty, MCU_RX, MCU_TX>::new(PollPty::new(master), "vsyn-uart-4");
        let mut st = FollowerState::new(fidx);
        let board_idx = fidx + 2;
        while !sh.stop.load(Ordering::Acquire) {
            let now_ms = clk.now_ms();
            let _ = port.pump_until_idle(|_, frame| st.handle_frame(frame, now_ms, &sh));
            let _ = port.poll_and_write(now_ms, |link, t| {
                st.topics.poll(link, t);
                st.subs.poll(link, t);
            });
            if topics_ready_exact(&st.topics, &[4, 4, 2]) && subs_ready(&st.subs) {
                sh.ready[board_idx].store(true, Ordering::Release);
            }
            if sh.start.load(Ordering::Acquire) {
                let sim_us = clk.now_us();
                let host_us = now_host_us();
                let _ = st.elector.tick(now_ms, host_us);
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                st.client.sync_elector(&st.elector);
                st.maybe_announce(now_ms, sim_us, host_us, &sh);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .client
                        .poll_announce_wanted(&mut st.topics, link, (2, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    if st
                        .elector
                        .poll_lease_wanted(&mut st.topics, link, (0, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    Ok(st
                        .elector
                        .poll_vote_ack_wanted(&mut st.topics, link, (1, 0), hns)
                        .unwrap_or(false))
                });
            }
            clk.checkpoint();
            std::thread::sleep(Duration::from_micros(200));
        }
        sh.update_coord_bit(board_idx, false);
        st.into_report(port.stats())
    })
}
