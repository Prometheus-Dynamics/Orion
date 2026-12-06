//! Runner-up coordinator (MCU 1) and follower (MCUs 2–4) tasks for the 5-MCU Diagnostic Alert &
//! NVRAM Crash-Breadcrumb Aggregation soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    AlertAckOutcome, AlertReporter, AlertSeverity, CrashKind, DenseTagSubscriber, FaultSeverity,
    FleetAlertAggregator, FleetCoordinatorElector, McuFaultCode, McuFaultFrame, SubscriptionHeard,
    Subscriptions, Topics,
};

use super::{
    FOLLOWER_SUBS, FOLLOWER_TOPICS, FollowerDiagReport, MCU_RX, MCU_TX, MCU1_SUBS, MCU1_TOPICS,
    Mcu1DiagReport, PEER_IDS, PRIORITIES, Shared, elector_cfg, now_host_us, subs_ready,
    topics_ready_exact,
};
use crate::common::clock::ClockHandle;
use crate::common::{PollPty, PollTcp};

pub fn spawn_mcu1_runner_up(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu1DiagReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "diag-ncm-1");
        let mut topics = Topics::<3>::new(&MCU1_TOPICS);
        let mut subs = Subscriptions::<13>::new(&MCU1_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[1], PRIORITIES[1], elector_cfg());
        let mut agg = FleetAlertAggregator::<4>::new(PEER_IDS[1], 1);
        agg.register_peer(PEER_IDS[2], 0);
        agg.register_peer(PEER_IDS[3], 1);
        agg.register_peer(PEER_IDS[4], 2);
        let mut tsub = DenseTagSubscriber::new();

        let mut crit_prop_us = Vec::with_capacity(64);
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
                        && let Ok((rep, sum, true)) = agg.ingest_report(s.payload)
                    {
                        if rep.highest_severity >= AlertSeverity::Critical && s.time_ns > 0 {
                            crit_prop_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                        }
                        sh.mcu1_worst
                            .store(sum.fleet_worst_severity as u32, Ordering::Release);
                        sh.mcu1_isolated_mask
                            .store(u32::from(sum.isolated_peer_mask), Ordering::Release);
                    }
                    sh.update_coord_bit(1, elector.is_coordinator());
                    sh.elected[1].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    agg.sync_elector(&elector);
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
                agg.sync_elector(&elector);

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if elector.is_coordinator()
                        && agg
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
        Mcu1DiagReport {
            port: port.stats(),
            elector: elector.stats(),
            agg: agg.stats(),
            tag_sub: tsub.stats(),
            crit_prop_us,
            tag_lat_us,
            wdt_breadcrumb: agg.peer_crash_breadcrumb(PEER_IDS[3]),
        }
    })
}

struct FollowerState {
    fidx: usize, // 0=103 cam, 1=104 wdt, 2=105 thermal (PTY)
    topics: Topics<3>,
    subs: Subscriptions<12>,
    elector: FleetCoordinatorElector<8>,
    rep: AlertReporter,
    tsub: DenseTagSubscriber,
    last_cmd: u32,
    crash_seq: u32,
    pending_alert_seq: u32,
    pending_alert_us: u64,
    alert_rtt_us: Vec<u64>,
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
            rep: AlertReporter::new(PEER_IDS[board_idx], 2_000),
            tsub: DenseTagSubscriber::new(),
            last_cmd: 0,
            crash_seq: 0,
            pending_alert_seq: 0,
            pending_alert_us: 0,
            alert_rtt_us: Vec::with_capacity(64),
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
                self.rep.sync_elector(&self.elector);
                match self.rep.ingest_ack(s.payload) {
                    Ok(AlertAckOutcome::Accepted(ack)) => {
                        if ack.ack_seq == self.pending_alert_seq && self.pending_alert_us != 0 {
                            self.alert_rtt_us
                                .push(rx_us.saturating_sub(self.pending_alert_us));
                            self.pending_alert_us = 0;
                        }
                        sh.follower_action_flags[self.fidx]
                            .store(u32::from(ack.action_flags), Ordering::Release);
                        sh.follower_ack_cnt[self.fidx].fetch_add(1, Ordering::AcqRel);
                    }
                    Ok(AlertAckOutcome::StaleEpochRejected { .. }) => {
                        sh.follower_stale_rej[self.fidx]
                            .store(self.rep.stats().acks_stale_epoch, Ordering::Release);
                    }
                    Err(_) => {
                        sh.follower_bad_acks[self.fidx]
                            .store(self.rep.stats().acks_bad, Ordering::Release);
                    }
                    Ok(AlertAckOutcome::OtherPeer(_)) => {}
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
            self.rep.sync_elector(&self.elector);
        }
    }

    fn process_cmd(&mut self, now_ms: u32, host_us: u64, sh: &Shared) {
        let cmd = sh.follower_cmd[self.fidx].load(Ordering::Acquire);
        if cmd == self.last_cmd {
            return;
        }
        self.last_cmd = cmd;
        self.rep.sync_elector(&self.elector);
        let peer_id = PEER_IDS[self.fidx + 2];
        match cmd & 0xFF {
            1 => {
                // Immediate < 1 tick Critical/Fatal escalation!
                let frame = match self.fidx {
                    0 => {
                        let f = McuFaultFrame::new(
                            peer_id,
                            McuFaultCode::CsiTimeout,
                            FaultSeverity::Critical,
                            0xDEAD_0103,
                            1,
                            host_us,
                            1,
                            "csi timeout",
                        );
                        self.rep.observe_fault(&f, now_ms).expect("cam fault alert")
                    }
                    1 => {
                        self.crash_seq += 1;
                        self.rep.record_crash_breadcrumb(
                            self.crash_seq,
                            CrashKind::WatchdogReset,
                            0x0000_0004,
                            now_ms,
                        )
                    }
                    _ => self.rep.update_thermal(950, now_ms).expect("thermal crit"),
                };
                self.pending_alert_seq = frame.seq;
                self.pending_alert_us = host_us;
            }
            2 => {
                let _ = self.rep.update_thermal(450, now_ms);
                let frame = self.rep.clear_all_alerts(now_ms);
                self.pending_alert_seq = frame.seq;
                self.pending_alert_us = host_us;
            }
            _ => {}
        }
        sh.follower_cmd_ack[self.fidx].store(cmd, Ordering::Release);
    }

    fn into_report(self, port: PortStats) -> FollowerDiagReport {
        FollowerDiagReport {
            peer_id: PEER_IDS[self.fidx + 2],
            port,
            elector: self.elector.stats(),
            rep: self.rep.stats(),
            tag_sub: self.tsub.stats(),
            alert_rtt_us: self.alert_rtt_us,
            tag_lat_us: self.tag_lat_us,
            final_severity: self.rep.current_severity(),
            final_actions: self.rep.last_action_flags(),
        }
    }
}

pub fn spawn_tcp_follower(
    fidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerDiagReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = if fidx == 0 {
            "diag-wifi-2"
        } else {
            "diag-wifi-3"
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
                let host_us = now_host_us();
                let _ = st.elector.tick(now_ms, host_us);
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                st.rep.sync_elector(&st.elector);
                st.process_cmd(now_ms, host_us, &sh);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .rep
                        .poll_report_wanted(&mut st.topics, link, (2, 0), hns)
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
) -> JoinHandle<FollowerDiagReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            StreamPort::<PollPty, MCU_RX, MCU_TX>::new(PollPty::new(master), "diag-uart-4");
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
                let host_us = now_host_us();
                let _ = st.elector.tick(now_ms, host_us);
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                st.rep.sync_elector(&st.elector);
                st.process_cmd(now_ms, host_us, &sh);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .rep
                        .poll_report_wanted(&mut st.topics, link, (2, 0), hns)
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
