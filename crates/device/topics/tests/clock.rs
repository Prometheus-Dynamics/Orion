//! Tests for [`ClockSync`]: 2-way lock, median + shift-EWMA outlier rejection, RTT gating,
//! automatic session re-lock on reconnect/reboot, stale-reply rejection, and steady-state zero
//! heap allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{ClockConfig, ClockHeard, ClockSync, SyncReply, SyncRequest};
use orion_wire::{FrameHeader, FrameView, encode_frame, frame, kind};

const TX: usize = 256;

fn encode_cobs_reply(seq: u16, reply: SyncReply, out: &mut [u8]) -> usize {
    let mut payload = [0_u8; 32];
    let plen = reply.encode(&mut payload).expect("encode reply");
    let mut raw = [0_u8; 128];
    let rlen = frame::encode(
        FrameHeader::new(kind::TIME_REPLY, seq),
        &payload[..plen],
        &mut raw,
    )
    .expect("encode raw frame");
    encode_frame(&raw[..rlen], out).expect("encode cobs")
}

fn empty_rig() -> Rig<(), 256, TX> {
    fn poll(_: &mut (), _: &mut Link<TX>, _: u32) {}
    fn handle(_: &mut (), _: &mut Link<TX>, _: &FrameView<'_>) -> String {
        String::new()
    }
    Rig::new((), Drive { poll, handle })
}

fn send_reply(
    rig: &mut Rig<(), 256, TX>,
    clock: &mut ClockSync,
    reply: SyncReply,
    now_ms: u32,
    recv_local_ns: u64,
) -> ClockHeard {
    let mut cobs = [0_u8; 128];
    let flen = encode_cobs_reply(7, reply, &mut cobs);
    let mut heard = ClockHeard::Other;
    rig.device.receive(&cobs[..flen], |_, f| {
        heard = clock.handle(f, now_ms, recv_local_ns);
    });
    heard
}

fn take_request(rig: &mut Rig<(), 256, TX>) -> SyncRequest {
    let sent = rig.drain();
    assert_eq!(sent.len(), 1, "expected 1 TIME_REQUEST frame");
    assert_eq!(sent[0].kind(), kind::TIME_REQUEST);
    SyncRequest::decode(sent[0].view().payload()).expect("decoded SyncRequest")
}

#[test]
fn clock_sync_locks_rejects_outliers_and_relocks_on_new_session() {
    let mut rig = empty_rig();
    assert!(rig.device.link.session().is_some());

    let mut clk = ClockSync::with_config(ClockConfig {
        fast_poll_ms: 20,
        poll_ms: 500,
        retry_ms: 100,
        max_rtt_us: 10_000, // 10 ms outlier gate
        ewma_shift: 2,
        ..ClockConfig::new()
    });
    assert!(!clk.is_locked());

    // Host clock is +500_000_000 us (500 s) ahead of MCU clock.
    let true_offset_ns: i64 = 500_000_000_000;
    let mut now_ms = 10_u32;
    for step in 0..5_u64 {
        let t1 = 1_000_000 + step * 25_000_000;
        assert!(clk.poll(&mut rig.device.link, now_ms, t1));
        let req = take_request(&mut rig);
        assert_eq!(req.sent_ns, t1);

        // Stale reply with wrong sent_ns is ignored (Quiet) and leaves inflight intact.
        assert_eq!(
            send_reply(
                &mut rig,
                &mut clk,
                SyncReply {
                    sent_ns: t1 + 999,
                    received_ns: 0,
                    replied_ns: 0,
                },
                now_ms,
                t1 + 400_000,
            ),
            ClockHeard::Quiet
        );

        // Inject one huge +4 ms jitter spike on step 2 (still within RTT gate) to test median!
        let asym_ns: i64 = if step == 2 { 4_000_000 } else { 0 };
        let rtt_ns = 600_000_u64; // 600 us
        let t2 = (t1 as i64 + true_offset_ns + (rtt_ns as i64 / 2) + asym_ns) as u64;
        let t3 = t2 + 40_000;
        let t4 = t1 + rtt_ns + 40_000;
        let heard = send_reply(
            &mut rig,
            &mut clk,
            SyncReply {
                sent_ns: t1,
                received_ns: t2,
                replied_ns: t3,
            },
            now_ms,
            t4,
        );
        assert!(matches!(heard, ClockHeard::Updated { rtt_us: 600, .. }));
        now_ms += 25;
    }

    assert!(clk.is_locked());
    assert!(clk.is_settled());
    // Median-of-5 rejected the 4 ms spike completely -> aligned within 10 us of true 500 s offset!
    assert!(
        (clk.offset_us() - 500_000_000).abs() <= 10,
        "offset_us={}",
        clk.offset_us()
    );
    assert_eq!(clk.rtt_us(), 600);
    assert_eq!(clk.min_rtt_us(), 600);
    let aligned = clk.to_host_ns(10_000_000);
    assert!((aligned as i64 - 500_010_000_000).abs() <= 10_000);

    // High-RTT outlier (> max_rtt_us = 10_000 us) is rejected and does NOT corrupt lock.
    now_ms += 600;
    let t1_bad = 900_000_000;
    assert!(clk.poll(&mut rig.device.link, now_ms, t1_bad));
    let _ = take_request(&mut rig);
    let bad = send_reply(
        &mut rig,
        &mut clk,
        SyncReply {
            sent_ns: t1_bad,
            received_ns: (t1_bad as i64 + true_offset_ns + 40_000_000) as u64,
            replied_ns: (t1_bad as i64 + true_offset_ns + 40_050_000) as u64,
        },
        now_ms,
        t1_bad + 45_050_000, // 45 ms RTT
    );
    assert_eq!(bad, ClockHeard::Rejected { rtt_us: 45_000 });
    assert_eq!(clk.stats().rejected, 1);
    assert!((clk.offset_us() - 500_000_000).abs() <= 10);

    // Simulated reconnect / new session: Link gets a new session id -> ClockSync resets & relocks
    // to a brand-new offset (-12_000 us)!
    rig.device.reset();
    rig.connect();
    let new_offset_ns: i64 = -12_000_000;
    let t1_new = 500_000;
    assert!(clk.poll(&mut rig.device.link, now_ms + 10, t1_new));
    assert!(!clk.is_locked());
    assert_eq!(clk.stats().relocks, 1);
    let _ = take_request(&mut rig);
    let relocked = send_reply(
        &mut rig,
        &mut clk,
        SyncReply {
            sent_ns: t1_new,
            received_ns: (t1_new as i64 + new_offset_ns + 200_000) as u64,
            replied_ns: (t1_new as i64 + new_offset_ns + 220_000) as u64,
        },
        now_ms + 11,
        t1_new + 420_000,
    );
    assert_eq!(
        relocked,
        ClockHeard::Updated {
            offset_us: -12_000,
            rtt_us: 400
        }
    );
    assert!(clk.is_locked());
    assert_eq!(clk.offset_us(), -12_000);
}

#[test]
fn clock_sync_steady_state_allocates_nothing_and_respects_busy_link() {
    let mut rig = empty_rig();

    // Occupy link: ClockSync::poll returns false without causing busy_drops.
    let _ = rig.device.link.send_with(kind::PING, |_| Some(0));
    let mut clk = ClockSync::with_config(ClockConfig {
        fast_poll_ms: 1,
        poll_ms: 1,
        ..ClockConfig::new()
    });
    assert!(!clk.poll(&mut rig.device.link, 0, 1_000));
    let mut wire = [0_u8; 256];
    let _ = rig.device.transmit(&mut wire);

    let mut now_ms = 10_u32;
    let mut local_ns = 1_000_000_u64;
    let mut cobs = [0_u8; 128];

    orion_measure::harness::assert_steady_no_allocs("clock sync steady state", 16, 1_024, || {
        now_ms = now_ms.wrapping_add(2);
        local_ns = local_ns.wrapping_add(2_000_000);
        if clk.poll(&mut rig.device.link, now_ms, local_ns) {
            let _ = rig.device.transmit(&mut wire);
            let rep = SyncReply {
                sent_ns: local_ns,
                received_ns: local_ns + 50_000_000 + 250_000,
                replied_ns: local_ns + 50_000_000 + 270_000,
            };
            let flen = encode_cobs_reply(1, rep, &mut cobs);
            rig.device.receive(&cobs[..flen], |_, f| {
                let _ = clk.handle(f, now_ms, local_ns + 520_000);
            });
        }
    });
    assert!(clk.is_locked());
    assert_eq!(clk.offset_us(), 50_000);
}
