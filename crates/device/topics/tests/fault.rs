//! Tests for [`McuFaultPublisher`] and [`FleetFaultSubscriber`] (burst `"FE"` v1 fault queuing,
//! immediate [`McuPeerTable`] failover on critical camera faults, clean auto-recovery on
//! [`FaultSeverity::Cleared`], tamper rejection, and zero steady-state heap allocations).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    FaultError, FaultSeverity, Field, FieldType, FleetFaultSubscriber, FleetHealthEvent,
    MCU_FAULT_LEN, MESH_CAP_CAMERA, MESH_CAP_VISION, McuFaultCode, McuFaultPublisher,
    McuPeerBeacon, McuPeerTableConfig, McuTransportKind, MeshBeaconSubscriber, PeerTableEvent,
    TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened, Sample};
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 512;
type TopicRig = Rig<Topics<1>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 1] = [TopicSpec {
    name: "fleet.faults",
    fields: &[Field::new("fe", FieldType::Bytes, "")],
    history: 16,
    expiry_ms: 0,
    max_payload: MCU_FAULT_LEN as u32,
}];

fn poll(topics: &mut Topics<1>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<1>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 1);
    rig.send(&Opened {
        request_seq: declares[0].seq(),
        handle: 410,
        shared_memory: false,
        ring_bytes: 4096,
        boot: 0,
    });
    rig.send(&Demand {
        handle: 410,
        subscribers: 1,
        request: Bytes(b""),
    });
    rig
}

#[test]
fn fault_pub_sub_triggers_immediate_failover_and_clean_auto_recovery_with_tamper_rejection() {
    let mut rig = open_rig();
    let mut fpub = McuFaultPublisher::new(101);
    let mut fsub = FleetFaultSubscriber::<16>::new();
    let mut bsub = MeshBeaconSubscriber::<16>::with_config(McuPeerTableConfig { lease_ms: 5_000 });

    let p101 = McuPeerBeacon::new(
        101,
        McuTransportKind::Ethernet,
        [192, 168, 50, 11],
        7447,
        MESH_CAP_CAMERA | MESH_CAP_VISION,
        10,
        1,
    )
    .with_priority(200);
    let p102 = McuPeerBeacon::new(
        102,
        McuTransportKind::UsbNcm,
        [10, 42, 0, 12],
        7447,
        MESH_CAP_CAMERA | MESH_CAP_VISION,
        10,
        1,
    )
    .with_priority(150);
    let mut bbuf = [0_u8; 32];
    p101.encode(&mut bbuf).unwrap();
    bsub.observe(&bbuf, 100, |_| {}).unwrap();
    p102.encode(&mut bbuf).unwrap();
    bsub.observe(&bbuf, 100, |_| {}).unwrap();
    assert_eq!(bsub.primary_camera_node_id(), Some(101));

    // Burst-queue CsiTimeout + IspError on 101.
    fpub.report(
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xDEAD_0104,
        1,
        1_000_000,
        "csi0 rx timeout",
    )
    .unwrap();
    fpub.report(
        McuFaultCode::IspError,
        FaultSeverity::Critical,
        0xDEAD_0208,
        2,
        1_000_500,
        "isp fifo overflow",
    )
    .unwrap();
    assert_eq!(fpub.pending(), 2);

    // Drain #1 (CsiTimeout) -> immediate failover to 102!
    assert!(
        fpub.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 1_000_000_000)
            .unwrap()
    );
    let f1 = rig.drain();
    let s1: Sample<'_> = f1[0].body();
    let mut switched = None;
    let mut raised = false;
    fsub.observe_with_peers(
        s1.payload.0,
        110,
        bsub.table_mut(),
        |hev| {
            if matches!(
                hev,
                FleetHealthEvent::FaultRaised {
                    node_id: 101,
                    fault_code: McuFaultCode::CsiTimeout,
                    triggers_failover: true,
                    ..
                }
            ) {
                raised = true;
            }
        },
        |pev| {
            if let PeerTableEvent::PrimaryChanged {
                prev_node_id: Some(101),
                new_node_id,
            } = pev
            {
                switched = new_node_id;
            }
        },
    )
    .unwrap();
    assert!(raised);
    assert_eq!(switched, Some(102));
    assert_eq!(bsub.primary_camera_node_id(), Some(102));

    // Drain #2 (IspError) -> stays failed over on 102, records critical_faults == 2.
    assert!(
        fpub.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 1_000_500_000)
            .unwrap()
    );
    let f2 = rig.drain();
    let s2: Sample<'_> = f2[0].body();
    fsub.observe_with_peers(s2.payload.0, 112, bsub.table_mut(), |_| {}, |_| {})
        .unwrap();
    assert_eq!(fsub.peer(101).unwrap().critical_faults, 2);
    assert_eq!(bsub.primary_camera_node_id(), Some(102));

    // Tampered CRC rejected fail-closed.
    let mut tampered = [0_u8; MCU_FAULT_LEN];
    tampered.copy_from_slice(s2.payload.0);
    tampered[20] ^= 0x04;
    assert_eq!(
        fsub.observe_with_peers(&tampered, 115, bsub.table_mut(), |_| {}, |_| {}),
        Err(FaultError::BadCrc)
    );
    assert_eq!(fsub.stats().malformed, 1);

    // Cleared recovery restores 101 as primary!
    fpub.report_cleared(McuFaultCode::IspError, 1_100_000, "csi0 isp recovered")
        .unwrap();
    assert!(
        fpub.poll(&mut rig.layer, &mut rig.device.link, (0, 0), 1_100_000_000)
            .unwrap()
    );
    let f3 = rig.drain();
    let s3: Sample<'_> = f3[0].body();
    fsub.observe_with_peers(s3.payload.0, 200, bsub.table_mut(), |_| {}, |_| {})
        .unwrap();
    assert_eq!(bsub.primary_camera_node_id(), Some(101));
    assert!(!fsub.is_peer_faulted(101));
    assert_eq!(fsub.stats().recoveries_completed, 1);
}

#[test]
fn fault_pub_sub_and_peer_table_integration_allocate_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let mut fpub = McuFaultPublisher::new(101);
    let mut fsub = FleetFaultSubscriber::<16>::new();
    let mut bsub = MeshBeaconSubscriber::<16>::new();

    let mut bbuf = [0_u8; 32];
    McuPeerBeacon::new(
        101,
        McuTransportKind::Ethernet,
        [192, 168, 50, 11],
        7447,
        MESH_CAP_CAMERA | MESH_CAP_VISION,
        10,
        1,
    )
    .with_priority(200)
    .encode(&mut bbuf)
    .unwrap();
    bsub.observe(&bbuf, 100, |_| {}).unwrap();
    McuPeerBeacon::new(
        102,
        McuTransportKind::UsbNcm,
        [10, 42, 0, 12],
        7447,
        MESH_CAP_CAMERA | MESH_CAP_VISION,
        10,
        1,
    )
    .with_priority(150)
    .encode(&mut bbuf)
    .unwrap();
    bsub.observe(&bbuf, 100, |_| {}).unwrap();

    let mut wire = [0_u8; TX + 32];
    let mut step = 0_u32;

    orion_measure::harness::assert_steady_no_allocs("fault steady state", 4, 64, || {
        step = step.wrapping_add(1);
        let ts = u64::from(step) * 10_000;
        if (step & 1) == 1 {
            fpub.report(
                McuFaultCode::CsiTimeout,
                FaultSeverity::Critical,
                0x0001_0004,
                1,
                ts,
                "csi0 timeout",
            )
            .unwrap();
        } else {
            fpub.report_cleared(McuFaultCode::CsiTimeout, ts, "recovered")
                .unwrap();
        }
        assert!(
            fpub.poll(&mut rig.layer, &mut rig.device.link, (0, 0), ts * 1_000)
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
                fsub.observe_with_peers(bytes, step, bsub.table_mut(), |_| {}, |_| {})
                    .unwrap();
            }
        }
    });
    assert_eq!(fsub.stats().malformed, 0);
}
