//! Tests for [`TimeSyncMaster`], [`TimeSyncClient`], [`FleetControlMaster`], and
//! [`FleetControlAgent`] (4-timestamp integer NTP-style convergence, idempotent fleet/unicast
//! camera/pipeline reconfig + ACK readback, tampered-CRC rejection, and zero steady-state heap
//! allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    CameraPipelineConfig, FCTRL_FIELD_DICT, FCTRL_FIELD_EXPOSURE, FCTRL_FLAG_FORCE_APPLY,
    FLEET_CTRL_ACK_LEN, FLEET_CTRL_CMD_LEN, FiducialDict, Field, FieldType, FleetControlAgent,
    FleetControlCmd, FleetControlMaster, FleetControlStatus, TIME_SYNC_LEN, TimeSyncClient,
    TimeSyncMaster, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 512;
type TopicRig = Rig<Topics<4>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 4] = [
    TopicSpec {
        name: "fleet.ts.req",
        fields: &[Field::new("ts", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: TIME_SYNC_LEN as u32,
    },
    TopicSpec {
        name: "fleet.ts.rep",
        fields: &[Field::new("ts", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: TIME_SYNC_LEN as u32,
    },
    TopicSpec {
        name: "fleet.ctrl.cmd",
        fields: &[Field::new("cc", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: FLEET_CTRL_CMD_LEN as u32,
    },
    TopicSpec {
        name: "fleet.ctrl.ack",
        fields: &[Field::new("ca", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: FLEET_CTRL_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<4>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<4>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 4);
    for (idx, h) in [310_u32, 311, 312, 313].into_iter().enumerate() {
        rig.send(&Opened {
            request_seq: declares[idx].seq(),
            handle: h,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
        rig.send(&Demand {
            handle: h,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

#[test]
fn time_sync_master_and_client_converge_to_sub_ms_across_large_clock_skew() {
    let mut rig = open_rig();
    let mut master = TimeSyncMaster::new(101);
    let mut client = TimeSyncClient::new(102, 101);

    // Client local clock leads fleet clock by +55_000_000 us (+55 s); true offset = -55_000_000.
    let true_offset: i64 = -55_000_000;
    let mut now_ms = 100_u32;
    for _ in 0..5_u32 {
        let local_t1 = 80_000_000_u64 + u64::from(now_ms) * 1_000;
        assert!(
            client
                .poll_request(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    now_ms,
                    local_t1,
                    local_t1 * 1_000,
                )
                .unwrap()
        );
        let req_frames = rig.drain();
        assert_eq!(req_frames.len(), 1);
        let req_sample: Sample<'_> = req_frames[0].body();

        let master_rx = local_t1.wrapping_add_signed(true_offset) + 180;
        assert!(
            master
                .handle_request_bytes(req_sample.payload.0, master_rx)
                .unwrap()
        );
        let master_tx = master_rx + 35;
        assert!(
            master
                .poll_reply(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    master_tx,
                    master_tx * 1_000,
                )
                .unwrap()
        );
        let rep_frames = rig.drain();
        assert_eq!(rep_frames.len(), 1);
        let rep_sample: Sample<'_> = rep_frames[0].body();

        let local_t4 = local_t1 + 395; // 180 + 35 + 180 us.
        let sample = client
            .observe_reply_bytes(rep_sample.payload.0, local_t4)
            .unwrap()
            .expect("accepted reply");
        assert_eq!(sample.rtt_us, 360);
        assert_eq!(sample.raw_offset_us, true_offset);
        now_ms += if client.is_locked() { 260 } else { 30 };
    }

    assert!(client.is_locked());
    assert_eq!(client.offset_us(), true_offset);
    assert_eq!(client.filter().stratum(), 1);
    assert_eq!(client.local_to_fleet_us(100_000_000), Some(45_000_000));
    assert_eq!((master.stats().malformed, client.stats().malformed), (0, 0));
}

#[test]
fn fleet_control_master_and_agent_enforce_idempotency_unicast_and_crc_tamper_rejection() {
    let mut rig = open_rig();
    let mut master = FleetControlMaster::<4>::new();
    let mut agent = FleetControlAgent::new(102, CameraPipelineConfig::new());

    let want_cfg = CameraPipelineConfig {
        exposure_us: 4_200,
        gain_q8: 512,
        ae_enable: false,
        dictionary: FiducialDict::Tag36h11,
        tag_size_mm: 165,
        pipeline_enabled: true,
    };
    let seq1 = master.alloc_seq();
    let cmd1 = FleetControlCmd::from_config(0, seq1, want_cfg, 10_000);
    assert!(
        master
            .publish_cmd(
                &mut rig.layer,
                &mut rig.device.link,
                (2, 0),
                10_000_000,
                cmd1
            )
            .unwrap()
    );
    let f1 = rig.drain();
    let s1: Sample<'_> = f1[0].body();

    // First application -> Applied.
    let ack1 = agent.apply_bytes(s1.payload.0);
    assert_eq!(ack1.status, FleetControlStatus::Applied);
    assert_eq!(agent.config(), want_cfg);
    assert!(
        agent
            .poll_ack(&mut rig.layer, &mut rig.device.link, (3, 0), 11_000_000)
            .unwrap()
    );
    let af1 = rig.drain();
    let as1: Sample<'_> = af1[0].body();
    master.observe_ack_bytes(as1.payload.0).unwrap();
    assert_eq!(master.count_acked_ok(seq1), 1);

    // Duplicate cmd_seq -> AlreadyApplied without re-applying.
    let ack_dup = agent.apply_bytes(s1.payload.0);
    assert_eq!(ack_dup.status, FleetControlStatus::AlreadyApplied);
    assert_eq!(agent.stats().cmds_applied, 1);
    assert_eq!(agent.stats().duplicates_acked, 1);
    assert!(
        agent
            .poll_ack(&mut rig.layer, &mut rig.device.link, (3, 0), 12_000_000)
            .unwrap()
    );
    let _ = rig.drain();

    // Unicast for another node (103) -> WrongTarget, zero ACK queued, config untouched.
    let seq2 = master.alloc_seq();
    let mut cmd_other = FleetControlCmd::from_config(103, seq2, want_cfg, 20_000);
    cmd_other.dictionary = FiducialDict::Tag16h5;
    let mut raw_other = [0_u8; FLEET_CTRL_CMD_LEN];
    cmd_other.encode(&mut raw_other).unwrap();
    let ack_other = agent.apply_bytes(&raw_other);
    assert_eq!(ack_other.status, FleetControlStatus::WrongTarget);
    assert_eq!(agent.pending_acks(), 0);
    assert_eq!(agent.config().dictionary, FiducialDict::Tag36h11);

    // Tampered CRC -> BadCrc ACK queued, config untouched!
    let mut tampered = [0_u8; FLEET_CTRL_CMD_LEN];
    tampered.copy_from_slice(s1.payload.0);
    tampered[17] ^= 0x40;
    let ack_bad = agent.apply_bytes(&tampered);
    assert_eq!(ack_bad.status, FleetControlStatus::BadCrc);
    assert_eq!(agent.config(), want_cfg);
    assert_eq!(agent.stats().tampered_rejected, 1);
    assert!(
        agent
            .poll_ack(&mut rig.layer, &mut rig.device.link, (3, 0), 13_000_000)
            .unwrap()
    );
    let af_bad = rig.drain();
    let as_bad: Sample<'_> = af_bad[0].body();
    let obs_bad = master.observe_ack_bytes(as_bad.payload.0).unwrap();
    assert_eq!(obs_bad.status, FleetControlStatus::BadCrc);

    // Partial unicast update with FORCE_APPLY on stale seq still works when requested.
    let mut partial = FleetControlCmd {
        target_node_id: 102,
        cmd_seq: seq1,
        apply_mask: FCTRL_FIELD_EXPOSURE | FCTRL_FIELD_DICT,
        exposure_us: 2_000,
        gain_q8: 0,
        ae_enable: true,
        dictionary: FiducialDict::Tag16h5,
        tag_size_mm: 0,
        pipeline_enabled: false,
        flags: FCTRL_FLAG_FORCE_APPLY,
        issued_ts_us: 30_000,
    };
    let mut raw_partial = [0_u8; FLEET_CTRL_CMD_LEN];
    partial.cmd_seq = seq1 + 2;
    partial.encode(&mut raw_partial).unwrap();
    let ack_p = agent.apply_bytes(&raw_partial);
    assert_eq!(ack_p.status, FleetControlStatus::Applied);
    assert_eq!(agent.config().exposure_us, 2_000);
    assert_eq!(agent.config().dictionary, FiducialDict::Tag16h5);
    assert_eq!(agent.config().gain_q8, 512);
}

#[test]
fn fleet_clock_sync_and_control_steady_state_allocate_zero_heap() {
    let mut rig = open_rig();
    let mut ts_master = TimeSyncMaster::new(101);
    let mut ts_client = TimeSyncClient::new(102, 101);
    let mut fc_master = FleetControlMaster::<4>::new();
    let mut fc_agent = FleetControlAgent::new(102, CameraPipelineConfig::new());

    let mut wire = [0_u8; TX + 32];
    let mut now_ms = 100_u32;

    orion_measure::harness::assert_steady_no_allocs("fleet_ctrl steady state", 4, 64, || {
        now_ms = now_ms.wrapping_add(30);
        let t1 = u64::from(now_ms) * 1_000 + 50_000_000;
        if ts_client
            .poll_request(
                &mut rig.layer,
                &mut rig.device.link,
                (0, 0),
                now_ms,
                t1,
                t1 * 1_000,
            )
            .unwrap()
        {
            let n = rig.device.transmit(&mut wire);
            let mut dec = StreamDecoder::<TX>::new();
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
                    let _ = ts_master.handle_request_bytes(bytes, t1 - 10_000_000 + 100);
                }
            }
        }
        if ts_master
            .poll_reply(
                &mut rig.layer,
                &mut rig.device.link,
                (1, 0),
                t1 - 10_000_000 + 130,
                t1 * 1_000,
            )
            .unwrap()
        {
            let n = rig.device.transmit(&mut wire);
            let mut dec = StreamDecoder::<TX>::new();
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
                    let _ = ts_client.observe_reply_bytes(bytes, t1 + 230);
                }
            }
        }
        let seq = fc_master.alloc_seq();
        let cmd = FleetControlCmd::from_config(0, seq, CameraPipelineConfig::new(), now_ms);
        assert!(
            fc_master
                .publish_cmd(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (2, 0),
                    t1 * 1_000,
                    cmd
                )
                .unwrap()
        );
        let n = rig.device.transmit(&mut wire);
        let mut dec = StreamDecoder::<TX>::new();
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
                let _ = fc_agent.apply_bytes(bytes);
            }
        }
        assert!(
            fc_agent
                .poll_ack(&mut rig.layer, &mut rig.device.link, (3, 0), t1 * 1_000)
                .unwrap()
        );
        let n = rig.device.transmit(&mut wire);
        let mut dec = StreamDecoder::<TX>::new();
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
                let _ = fc_master.observe_ack_bytes(bytes).unwrap();
            }
        }
    });
    assert!(ts_client.is_locked());
    assert_eq!(fc_master.stats().malformed_acks, 0);
}
