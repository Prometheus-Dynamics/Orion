//! Runner-up coordinator (MCU 1) and follower (MCUs 2–4) tasks for the 5-MCU Staged OTA Rollout
//! & Trial-Boot Health Consensus soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    DenseTagSubscriber, FaultSeverity, FleetCoordinatorElector, FleetOtaRolloutCoordinator,
    McuFaultFrame, OtaRolloutPhase, OtaRolloutSubscriber, OtaSlotState, RolloutPhaseEvent,
    RolloutRxOutcome, SubscriptionHeard, Subscriptions, Topics,
};

use super::{
    FOLLOWER_SUBS, FOLLOWER_TOPICS, FollowerRolloutReport, INITIAL_RELEASE, MCU_RX, MCU_TX,
    MCU1_SUBS, MCU1_TOPICS, Mcu1RolloutReport, PEER_IDS, PRIORITIES, RELEASE_2, RELEASE_BAD,
    Shared, elector_cfg, now_host_us, plan_for, subs_ready, topics_ready_exact,
};
use crate::common::clock::ClockHandle;
use crate::common::{PollPty, PollTcp};

pub fn spawn_mcu1_runner_up(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu1RolloutReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "otar-ncm-1");
        let mut topics = Topics::<3>::new(&MCU1_TOPICS);
        let mut subs = Subscriptions::<13>::new(&MCU1_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[1], PRIORITIES[1], elector_cfg());
        let mut coord = FleetOtaRolloutCoordinator::<4>::new(PEER_IDS[1], 1);
        coord.register_peer(PEER_IDS[2], 0);
        coord.register_peer(PEER_IDS[3], 1);
        coord.register_peer(PEER_IDS[4], 2);
        let mut tsub = DenseTagSubscriber::new();

        let mut clean_rollout_us = Vec::with_capacity(32);
        let mut abort_rollback_us = Vec::with_capacity(16);
        let mut tag_lat_us = Vec::with_capacity(512);
        let mut last_cmd = 0_u32;
        let mut rollout_start_us = 0_u64;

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
                    } else if let Ok((_, Some(ev))) = coord.ingest_ack(s.payload, now_ms) {
                        match ev {
                            RolloutPhaseEvent::Committed { .. } => {
                                if rollout_start_us != 0 {
                                    clean_rollout_us.push(rx_us.saturating_sub(rollout_start_us));
                                }
                                sh.mcu1_commits.fetch_add(1, Ordering::AcqRel);
                            }
                            RolloutPhaseEvent::AbortedRollback { .. } => {
                                sh.mcu1_aborts.fetch_add(1, Ordering::AcqRel);
                            }
                            RolloutPhaseEvent::RollbackConverged { .. } => {
                                let t0 = sh.canary_fault_us.load(Ordering::Acquire);
                                if t0 != 0 {
                                    abort_rollback_us.push(rx_us.saturating_sub(t0));
                                }
                                sh.mcu1_rollback_converged.fetch_add(1, Ordering::AcqRel);
                            }
                            _ => {}
                        }
                    }
                    sh.update_coord_bit(1, elector.is_coordinator());
                    sh.elected[1].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    coord.sync_elector(&elector);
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
                coord.sync_elector(&elector);

                let cmd = sh.mcu1_cmd.load(Ordering::Acquire);
                if cmd != last_cmd && elector.is_coordinator() {
                    last_cmd = cmd;
                    match cmd & 0xFF {
                        1 => {
                            // Adopt Rollout #2 mid-rollout in Fleet phase under new epoch!
                            rollout_start_us = host_us;
                            let _ = coord
                                .adopt_active_rollout(
                                    plan_for(2, RELEASE_2),
                                    OtaRolloutPhase::Fleet,
                                    now_ms,
                                )
                                .expect("adopt rollout 2");
                        }
                        2 => {
                            let rid = sh.mcu1_next_rid.fetch_add(1, Ordering::AcqRel);
                            let _ = coord
                                .start_rollout(plan_for(rid, RELEASE_BAD), now_ms)
                                .expect("start bad rollout");
                        }
                        3 => {
                            let rid = sh.mcu1_next_rid.fetch_add(1, Ordering::AcqRel);
                            rollout_start_us = host_us;
                            let _ = coord
                                .start_rollout(plan_for(rid, 0xEEEE_0000 + u64::from(rid)), now_ms)
                                .expect("start clean rollout");
                        }
                        _ => {}
                    }
                    sh.mcu1_cmd_ack.store(cmd, Ordering::Release);
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if coord
                        .poll_directive_wanted(&mut topics, link, (2, 0), hns)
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
        Mcu1RolloutReport {
            port: port.stats(),
            elector: elector.stats(),
            coord: coord.stats(),
            tag_sub: tsub.stats(),
            clean_rollout_us,
            abort_rollback_us,
            tag_lat_us,
        }
    })
}

struct FollowerState {
    fidx: usize, // 0=canary 103, 1=fleet 104, 2=fleet 105 (PTY)
    topics: Topics<3>,
    subs: Subscriptions<12>,
    elector: FleetCoordinatorElector<8>,
    rsub: OtaRolloutSubscriber,
    tsub: DenseTagSubscriber,
    or_delivery_us: Vec<u64>,
    tag_lat_us: Vec<u64>,
    next_health_us: u64,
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
            rsub: OtaRolloutSubscriber::new(PEER_IDS[board_idx], fidx as u8, INITIAL_RELEASE),
            tsub: DenseTagSubscriber::new(),
            or_delivery_us: Vec::with_capacity(64),
            tag_lat_us: Vec::with_capacity(512),
            next_health_us: 0,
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
                    let _ = self.rsub.observe_fault(&f);
                    if self.fidx == 0
                        && f.node_id == PEER_IDS[2]
                        && f.severity == FaultSeverity::Cleared
                    {
                        sh.canary_fault_cleared.fetch_add(1, Ordering::AcqRel);
                    }
                }
            } else if s.topic == 9 || s.topic == 10 {
                self.rsub.sync_elector(&self.elector);
                if s.time_ns > 0 {
                    self.or_delivery_us
                        .push(rx_us.saturating_sub(s.time_ns / 1_000));
                }
                match self.rsub.ingest(s.payload) {
                    Ok(RolloutRxOutcome::Committed { .. }) => {
                        sh.follower_commits[self.fidx]
                            .store(self.rsub.stats().commits_applied, Ordering::Release);
                    }
                    Ok(RolloutRxOutcome::TrialStarted { .. }) => {
                        sh.follower_trials[self.fidx]
                            .store(self.rsub.stats().trials_started, Ordering::Release);
                    }
                    Ok(RolloutRxOutcome::StaleEpochRejected { .. }) => {
                        sh.follower_stale_rej[self.fidx]
                            .store(self.rsub.stats().stale_epoch_rejected, Ordering::Release);
                    }
                    Err(_) => {
                        sh.follower_bad_frames[self.fidx]
                            .store(self.rsub.stats().bad_frames, Ordering::Release);
                    }
                    _ => {}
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
            self.rsub.sync_elector(&self.elector);
        }
    }

    fn maybe_health_tick(&mut self, host_us: u64, sh: &Shared) {
        if self.rsub.slot_state() != OtaSlotState::TrialPending {
            return;
        }
        let held = if self.fidx == 0 {
            sh.hold_canary_ticks.load(Ordering::Acquire)
        } else {
            sh.hold_non_canary_ticks.load(Ordering::Acquire)
        };
        if held {
            return;
        }
        if host_us >= self.next_health_us {
            let _ = self.rsub.record_healthy_tick();
            self.next_health_us = host_us + 2_000; // 2 ms per healthy vision/link tick.
        }
    }

    fn into_report(self, port: PortStats) -> FollowerRolloutReport {
        FollowerRolloutReport {
            peer_id: PEER_IDS[self.fidx + 2],
            port,
            elector: self.elector.stats(),
            sub: self.rsub.stats(),
            tag_sub: self.tsub.stats(),
            or_delivery_us: self.or_delivery_us,
            tag_lat_us: self.tag_lat_us,
            final_committed_hash: self.rsub.committed_release_hash(),
        }
    }
}

pub fn spawn_tcp_follower(
    fidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerRolloutReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = if fidx == 0 {
            "otar-wifi-2"
        } else {
            "otar-wifi-3"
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
                st.rsub.sync_elector(&st.elector);
                st.maybe_health_tick(clk.now_us(), &sh);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .rsub
                        .poll_ack_wanted(&mut st.topics, link, (2, 0), hns)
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
) -> JoinHandle<FollowerRolloutReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            StreamPort::<PollPty, MCU_RX, MCU_TX>::new(PollPty::new(master), "otar-uart-4");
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
                st.rsub.sync_elector(&st.elector);
                st.maybe_health_tick(clk.now_us(), &sh);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .rsub
                        .poll_ack_wanted(&mut st.topics, link, (2, 0), hns)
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
