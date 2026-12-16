//! Unit and steady-state zero-allocation tests for [`FleetPacingCoordinator`] and
//! [`PacingNodeResponder`].

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, FleetPacingCoordinator, PACING_ACK_LEN, PACING_CMD_LEN, PC_FLAG_REQUIRE_ACK,
    PC_FLAG_SAFE_EXPOSURE_FIRST, PC_FLAG_URGENT, PacingAckOutcome, PacingAckStatus, PacingAction,
    PacingCmdOutcome, PacingCoordinatorConfig, PacingError, PacingHardwareCaps,
    PacingNodeResponder, TopicSpec, Topics, VH_FLAG_THERMAL_WARN, VisionHealthFrame, XipBusMode,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "pacing.pc",
        fields: &[Field::new("pc", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: PACING_CMD_LEN as u32,
    },
    TopicSpec {
        name: "pacing.pa",
        fields: &[Field::new("pa", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: PACING_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (idx, dec) in declares.iter().enumerate() {
        let handle = 997 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 1024,
            boot: 0,
        });
        rig.send(&Demand {
            handle,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn drain_sample_into(rig: &mut TopicRig, out: &mut [u8; TX]) -> Option<usize> {
    let mut wire = [0_u8; TX + 64];
    let mut dec = StreamDecoder::<TX>::new();
    let mut got = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_, _, _, _, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                out[..bytes.len()].copy_from_slice(bytes);
                got = Some(bytes.len());
            }
        }
    }
    got
}

#[test]
fn pacing_coordinator_clamps_replays_idempotently_retries_and_closes_vh_loop() {
    let mut coord = FleetPacingCoordinator::<8>::with_config(
        101,
        PacingCoordinatorConfig {
            ack_timeout_ms: 50,
            max_retries: 2,
            require_subscriber: false,
            ..PacingCoordinatorConfig::new()
        },
    );
    let mut node = PacingNodeResponder::new(102, 101, PacingHardwareCaps::new());
    let mut cbuf = [0_u8; PACING_CMD_LEN];
    let mut abuf = [0_u8; PACING_ACK_LEN];

    // 1) Out-of-range SetVts(50_000) -> clamped to caps.vts_hi (4_096) with Clamped status!
    let c1 = coord
        .issue_command(
            102,
            PacingAction::SetVts,
            50_000,
            0,
            1,
            PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
            10,
        )
        .unwrap();
    let (sent1, n1) = coord.next_cmd_into(10, 10_000, &mut cbuf).unwrap().unwrap();
    assert_eq!(sent1, c1);
    assert_eq!(n1, PACING_CMD_LEN);

    // Corrupted CRC rejected fail-closed before applying
    let mut bad = cbuf;
    bad[12] ^= 0xFF;
    assert_eq!(node.handle_cmd_bytes(&bad), Err(PacingError::BadCrc));
    assert_eq!(node.stats().cmds_bad, 1);
    assert_eq!(node.stats().apply_count, 0);

    // Valid command -> Clamped!
    let o1 = node.handle_cmd_bytes(&cbuf).unwrap().unwrap();
    let ack1 = match o1 {
        PacingCmdOutcome::Processed(a) => a,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(ack1.status, PacingAckStatus::Clamped);
    assert_eq!(ack1.applied_vts, 4_096);
    assert_eq!(node.stats().apply_count, 1);

    // 2) Duplicate cmd_seq replay: replays exact cached PA WITHOUT double-applying!
    let dup = node.handle_cmd_bytes(&cbuf).unwrap().unwrap();
    assert_eq!(dup, PacingCmdOutcome::DuplicateReplayed(ack1));
    assert_eq!(node.stats().apply_count, 1);
    assert_eq!(node.stats().duplicate_replays, 1);

    // Deliver ACK to coordinator -> clears in-flight & increments clamped_acks!
    let _ = node.pop_ack().unwrap();
    let dup_ack = node.pop_ack().unwrap();
    dup_ack.encode(&mut abuf).unwrap();
    let co1 = coord.handle_ack_bytes(11_200, &abuf).unwrap();
    assert!(matches!(
        co1,
        PacingAckOutcome::Completed {
            ack,
            rtt_us: 1_200
        } if ack == ack1
    ));
    assert_eq!(coord.stats().clamped_acks, 1);

    // 3) Closed-loop VH evaluation: thermal warning triggers ThrottleFps -> cool restores default!
    let hot_vh = VisionHealthFrame {
        node_id: 102,
        frame_seq: 10,
        fps_x10: 600,
        det_avg_us: 2_000,
        det_p99_us: 3_000,
        det_max_us: 3_500,
        loop_avg_us: 8_000,
        loop_p99_us: 12_000,
        loop_max_us: 14_000,
        cpu_permille: 650,
        temp_dc: 810,
        xip_bus_mode: XipBusMode::Quad,
        xip_mhz: 80,
        crc_err_count: 0,
        flags: VH_FLAG_THERMAL_WARN,
    };
    let thr = coord.evaluate_vision_health(100, &hot_vh).unwrap();
    assert_eq!(thr.action, PacingAction::ThrottleFps);
    let _ = coord
        .next_cmd_into(100, 100_000, &mut cbuf)
        .unwrap()
        .unwrap();

    // Simulate lost packet -> after ack_timeout_ms (50 ms), poll_retries schedules bounded retry!
    assert_eq!(coord.poll_retries(160), (1, 0));
    let (retry_cmd, _) = coord
        .next_cmd_into(160, 160_000, &mut cbuf)
        .unwrap()
        .unwrap();
    assert_eq!(retry_cmd.cmd_seq, thr.cmd_seq);
    assert_eq!(coord.stats().retries, 1);

    // Node receives retry -> Applied (33_333 us, 2_400 VTS)
    let _ = node.handle_cmd_bytes(&cbuf).unwrap().unwrap();
    let ack2 = node.pop_ack().unwrap();
    assert_eq!(ack2.status, PacingAckStatus::Applied);
    assert_eq!(ack2.applied_period_us, 33_333);
    assert_eq!(ack2.applied_vts, 2_400);
    ack2.encode(&mut abuf).unwrap();
    coord.handle_ack_bytes(161_000, &abuf).unwrap();
    assert!(coord.node_snapshot(102).unwrap().throttled);

    // Cool VH -> automatically triggers RestoreDefault!
    let cool_vh = VisionHealthFrame {
        frame_seq: 11,
        temp_dc: 520,
        flags: 0,
        loop_max_us: 9_000,
        ..hot_vh
    };
    let rest = coord.evaluate_vision_health(200, &cool_vh).unwrap();
    assert_eq!(rest.action, PacingAction::RestoreDefault);
    let _ = coord
        .next_cmd_into(200, 200_000, &mut cbuf)
        .unwrap()
        .unwrap();
    let _ = node.handle_cmd_bytes(&cbuf).unwrap().unwrap();
    let ack3 = node.pop_ack().unwrap();
    assert_eq!(ack3.status, PacingAckStatus::Applied);
    assert_eq!(ack3.applied_period_us, 16_666);
    assert_eq!(ack3.applied_vts, 1_200);
    ack3.encode(&mut abuf).unwrap();
    coord.handle_ack_bytes(201_000, &abuf).unwrap();
    assert!(!coord.node_snapshot(102).unwrap().throttled);

    // 4) Bounded retry exhaustion times out cleanly without hanging!
    let _ = coord
        .issue_command(103, PacingAction::Hold, 0, 0, 0, PC_FLAG_REQUIRE_ACK, 300)
        .unwrap();
    let _ = coord
        .next_cmd_into(300, 300_000, &mut cbuf)
        .unwrap()
        .unwrap();
    assert_eq!(coord.poll_retries(360), (1, 0));
    let _ = coord
        .next_cmd_into(360, 360_000, &mut cbuf)
        .unwrap()
        .unwrap();
    assert_eq!(coord.poll_retries(420), (1, 0));
    let _ = coord
        .next_cmd_into(420, 420_000, &mut cbuf)
        .unwrap()
        .unwrap();
    assert_eq!(coord.poll_retries(480), (0, 1));
    assert!(coord.node_snapshot(103).unwrap().in_flight.is_none());
    assert_eq!(coord.stats().timeouts, 1);
}

#[test]
fn pacing_coordinator_and_responder_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut coord = FleetPacingCoordinator::<8>::new(101);
    let mut node = PacingNodeResponder::new(102, 101, PacingHardwareCaps::new());
    let mut scratch = [0_u8; TX];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("pacing steady state", 2, 32, || {
        step += 1;
        let now_ms = step * 20;
        let now_us = u64::from(now_ms) * 1_000;
        let vts = if (step & 1) == 0 { 1_200 } else { 1_800 };
        let _ = coord
            .issue_command(
                102,
                PacingAction::SetVts,
                vts,
                0,
                1,
                PC_FLAG_URGENT | PC_FLAG_REQUIRE_ACK | PC_FLAG_SAFE_EXPOSURE_FIRST,
                now_ms,
            )
            .unwrap();
        assert!(
            coord
                .poll_publish(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    now_ms,
                    now_us,
                    now_us * 1_000,
                )
                .unwrap()
                .is_some()
        );
        let n = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            node.handle_cmd_bytes(&scratch[..n]).unwrap().unwrap(),
            PacingCmdOutcome::Processed(_)
        ));
        assert!(
            node.poll_ack(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                now_us * 1_000 + 200_000,
            )
            .unwrap()
        );
        let an = drain_sample_into(&mut rig, &mut scratch).unwrap();
        assert!(matches!(
            coord
                .handle_ack_bytes(now_us + 400, &scratch[..an])
                .unwrap(),
            PacingAckOutcome::Completed { rtt_us: 400, .. }
        ));
    });

    assert_eq!(coord.stats().acks_ok, 34);
    assert_eq!(coord.stats().acks_bad, 0);
    assert_eq!(node.stats().apply_count, 34);
    assert_eq!(node.stats().cmds_bad, 0);
}
