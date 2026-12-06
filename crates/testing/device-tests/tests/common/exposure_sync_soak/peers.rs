//! Runner-up coordinator (MCU 1) and follower (MCUs 2–4) tasks for the 5-MCU Exposure/Gain & AWB
//! Synchronization + Live Failover soak test.

use std::fs::File;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;

use orion_device_core::{PortStats, SocketPort, StreamPort};
use orion_device_topics::{
    DenseTagSubscriber, ExposureSyncPublisher, ExposureSyncSettings, ExposureSyncSubscriber,
    FaultSeverity, FleetCoordinatorElector, McuFaultFrame, SensorExposureCaps, SubscriptionHeard,
    Subscriptions, Topics,
};

use super::{
    ALL_LOCKS, FINAL_LOCK_SETTINGS, FOLLOWER_SUBS, FOLLOWER_TOPICS, FollowerExpReport, MCU_RX,
    MCU_TX, MCU1_SUBS, MCU1_TOPICS, Mcu1ExpReport, PEER_IDS, PRIORITIES, Shared, elector_cfg,
    now_host_us, subs_ready, topics_ready_exact,
};
use crate::common::clock::ClockHandle;
use crate::common::{PollPty, PollTcp};

pub fn spawn_mcu1_runner_up(
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<Mcu1ExpReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            SocketPort::<PollTcp, MCU_RX, MCU_TX>::client(PollTcp::connect(addr), "exps-ncm-1");
        let mut topics = Topics::<4>::new(&MCU1_TOPICS);
        let mut subs = Subscriptions::<14>::new(&MCU1_SUBS);
        let mut elector =
            FleetCoordinatorElector::<8>::new(PEER_IDS[1], PRIORITIES[1], elector_cfg());
        let mut esub = ExposureSyncSubscriber::new(PEER_IDS[1], SensorExposureCaps::full_range());
        let mut epub = ExposureSyncPublisher::<4>::new(PEER_IDS[1], 1);
        let mut tsub = DenseTagSubscriber::new();

        let mut ex_delivery_us = Vec::with_capacity(64);
        let mut converge_us = Vec::with_capacity(64);
        let mut tag_lat_us = Vec::with_capacity(512);
        let mut last_cmd = 0_u32;
        let mut step = 0_u32;
        let mut last_bcast_us = 0_u64;
        let mut last_bcast_seq = 0_u32;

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
                            esub.observe_fault(&f);
                        }
                    } else if s.topic == 9 {
                        esub.sync_elector(&elector);
                        if s.time_ns > 0 {
                            ex_delivery_us.push(rx_us.saturating_sub(s.time_ns / 1_000));
                        }
                        if esub.ingest(s.payload).is_err() {
                            sh.peer_bad_frames[0].store(esub.stats().bad_frames, Ordering::Release);
                        }
                    } else if s.topic == 10 {
                        if let Ok(view) = tsub.decode(s.payload) {
                            tag_lat_us.push(rx_us.saturating_sub(view.header().capture_ts_us));
                            sh.peer_tags_ok[0].store(tsub.stats().frames_ok, Ordering::Release);
                        }
                    } else if let Ok((_, Some(c))) = epub.ingest_ack(s.payload) {
                        let tot =
                            c.applied_peers + c.clamped_peers + c.stale_peers + c.faulted_peers;
                        if tot == 3 {
                            if c.seq == last_bcast_seq && last_bcast_us != 0 {
                                converge_us.push(rx_us.saturating_sub(last_bcast_us));
                            }
                            if c.applied_peers == 3 {
                                sh.mcu1_full_applied.fetch_add(1, Ordering::AcqRel);
                            } else if c.applied_peers == 2 && c.faulted_peers == 1 {
                                sh.mcu1_faulted_cycles.fetch_add(1, Ordering::AcqRel);
                            }
                        }
                    }
                    sh.update_coord_bit(1, elector.is_coordinator());
                    sh.elected[1].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                    esub.sync_elector(&elector);
                    epub.sync_elector(&elector);
                }
            });
            let _ = port.poll_and_write(now_ms, |link, t| {
                topics.poll(link, t);
                subs.poll(link, t);
            });
            if topics_ready_exact(&topics, &[4, 4, 3, 1]) && subs_ready(&subs) {
                sh.ready[1].store(true, Ordering::Release);
            }

            if sh.start.load(Ordering::Acquire) {
                let host_us = now_host_us();
                let _ = elector.tick(now_ms, host_us);
                sh.update_coord_bit(1, elector.is_coordinator());
                sh.elected[1].store(elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                esub.sync_elector(&elector);
                epub.sync_elector(&elector);

                let cmd = sh.mcu1_cmd.load(Ordering::Acquire);
                if cmd != last_cmd && elector.is_coordinator() {
                    last_cmd = cmd;
                    match cmd & 0xFF {
                        1 => {
                            step += 1;
                            let f = epub
                                .broadcast(ExposureSyncSettings {
                                    exposure_us: 1_800 + (step % 6) * 100,
                                    gain_q8_8: 320 + ((step % 4) as u16) * 16,
                                    anti_flicker_hz: 50,
                                    awb_r_q8_8: 300,
                                    awb_g_q8_8: 256,
                                    awb_b_q8_8: 290,
                                    lock_flags: ALL_LOCKS,
                                })
                                .expect("mcu1 EX");
                            last_bcast_seq = f.seq;
                            last_bcast_us = host_us;
                        }
                        2 => {
                            let f = epub.broadcast(FINAL_LOCK_SETTINGS).expect("final EX");
                            last_bcast_seq = f.seq;
                            last_bcast_us = host_us;
                        }
                        _ => {}
                    }
                    sh.mcu1_cmd_ack.store(cmd, Ordering::Release);
                }

                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if epub
                        .poll_broadcast_wanted(&mut topics, link, (2, 0), hns)
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                    if esub
                        .poll_ack_wanted(&mut topics, link, (3, 0), hns)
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
        Mcu1ExpReport {
            port: port.stats(),
            elector: elector.stats(),
            exp_sub: esub.stats(),
            exp_pub: epub.stats(),
            tag_sub: tsub.stats(),
            ex_delivery_us,
            converge_us,
            tag_lat_us,
        }
    })
}

struct FollowerState {
    fidx: usize,
    topics: Topics<3>,
    subs: Subscriptions<12>,
    elector: FleetCoordinatorElector<8>,
    esub: ExposureSyncSubscriber,
    tsub: DenseTagSubscriber,
    ex_delivery_us: Vec<u64>,
    tag_lat_us: Vec<u64>,
}

impl FollowerState {
    fn new(fidx: usize) -> Self {
        let board_idx = fidx + 2;
        let caps = if fidx == 1 {
            SensorExposureCaps {
                min_exposure_us: 100,
                max_exposure_us: 3_000,
                min_gain_q8_8: 128,
                max_gain_q8_8: 768,
                min_awb_q8_8: 128,
                max_awb_q8_8: 448,
                supports_anti_flicker: true,
            }
        } else {
            SensorExposureCaps::full_range()
        };
        Self {
            fidx,
            topics: Topics::new(&FOLLOWER_TOPICS[fidx]),
            subs: Subscriptions::new(&FOLLOWER_SUBS[fidx]),
            elector: FleetCoordinatorElector::new(
                PEER_IDS[board_idx],
                PRIORITIES[board_idx],
                elector_cfg(),
            ),
            esub: ExposureSyncSubscriber::new(PEER_IDS[board_idx], caps),
            tsub: DenseTagSubscriber::new(),
            ex_delivery_us: Vec::with_capacity(64),
            tag_lat_us: Vec::with_capacity(512),
        }
    }

    fn handle_frame(&mut self, frame: &orion_wire::FrameView<'_>, now_ms: u32, sh: &Shared) {
        let board_idx = self.fidx + 2;
        let peer_idx = self.fidx + 1;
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
                    self.esub.observe_fault(&f);
                    if self.fidx == 2 && f.node_id == PEER_IDS[4] {
                        sh.peer4_faulted
                            .store(f.severity != FaultSeverity::Cleared, Ordering::Release);
                    }
                }
            } else if s.topic == 9 || s.topic == 10 {
                self.esub.sync_elector(&self.elector);
                if s.time_ns > 0 {
                    self.ex_delivery_us
                        .push(rx_us.saturating_sub(s.time_ns / 1_000));
                }
                if self.esub.ingest(s.payload).is_err() {
                    sh.peer_bad_frames[peer_idx]
                        .store(self.esub.stats().bad_frames, Ordering::Release);
                }
            } else if let Ok(view) = self.tsub.decode(s.payload) {
                self.tag_lat_us
                    .push(rx_us.saturating_sub(view.header().capture_ts_us));
                sh.peer_tags_ok[peer_idx].store(self.tsub.stats().frames_ok, Ordering::Release);
            }
            sh.update_coord_bit(board_idx, self.elector.is_coordinator());
            sh.elected[board_idx].store(
                self.elector.elected_peer_id().unwrap_or(0),
                Ordering::Release,
            );
            self.esub.sync_elector(&self.elector);
        }
    }

    fn into_report(self, port: PortStats) -> FollowerExpReport {
        FollowerExpReport {
            peer_id: PEER_IDS[self.fidx + 2],
            port,
            elector: self.elector.stats(),
            exp_sub: self.esub.stats(),
            tag_sub: self.tsub.stats(),
            ex_delivery_us: self.ex_delivery_us,
            tag_lat_us: self.tag_lat_us,
            final_applied: self.esub.applied(),
        }
    }
}

pub fn spawn_tcp_follower(
    fidx: usize,
    addr: SocketAddr,
    sh: Arc<Shared>,
    clk_h: ClockHandle,
) -> JoinHandle<FollowerExpReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let name = if fidx == 0 {
            "exps-wifi-2"
        } else {
            "exps-wifi-3"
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
                let _ = st.elector.tick(now_ms, now_host_us());
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                st.esub.sync_elector(&st.elector);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .esub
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
) -> JoinHandle<FollowerExpReport> {
    spawn(move || {
        let mut clk = clk_h.register();
        let mut port =
            StreamPort::<PollPty, MCU_RX, MCU_TX>::new(PollPty::new(master), "exps-uart-4");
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
                let _ = st.elector.tick(now_ms, now_host_us());
                sh.update_coord_bit(board_idx, st.elector.is_coordinator());
                sh.elected[board_idx]
                    .store(st.elector.elected_peer_id().unwrap_or(0), Ordering::Release);
                st.esub.sync_elector(&st.elector);
                let _ = port.pump_burst_n(12, |link| -> Result<bool, ()> {
                    let hns = now_host_us() * 1_000;
                    if st
                        .esub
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
