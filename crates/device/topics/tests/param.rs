//! Tests for [`ParamTable`]: atomic all-or-nothing apply, range refusal & clamping, monotonic
//! revision enforcement, snapshot encoding, topic `poll_ack`/`poll_snapshot`, zero `busy_drops`,
//! and steady-state zero heap allocations.

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    Field, FieldType, ParamAck, ParamSetReader, ParamSetWriter, ParamSpec, ParamStatus, ParamTable,
    ParamValue, TopicSpec, Topics,
};
use orion_msg_topics::{Opened, Sample};
use orion_wire::FrameView;

const TX: usize = 384;
type TopicRig = Rig<Topics<2>, 256, TX>;

static PARAM_SPECS: [ParamSpec; 4] = [
    ParamSpec::u32(1, "kf_interval", 30, 5, 120),
    ParamSpec::u32(2, "batch_hz", 50, 10, 200).with_clamp(),
    ParamSpec::i32(3, "bias_offset", 0, -100, 100),
    ParamSpec::bool(4, "stream_enable", true),
];

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec::latest("cfg.ack", &[Field::new("ack", FieldType::Bytes, "")]),
    TopicSpec::latest("cfg.snap", &[Field::new("snap", FieldType::Bytes, "")]),
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (i, d) in declares.iter().enumerate() {
        rig.send(&Opened {
            request_seq: d.seq(),
            handle: 30 + i as u32,
            shared_memory: false,
            ring_bytes: 4096,
            boot: 0,
        });
    }
    rig
}

#[test]
fn param_table_atomic_apply_range_refusal_clamp_revision_and_snapshot() {
    let mut table = ParamTable::new(&PARAM_SPECS);
    assert_eq!(table.len(), 4);
    assert_eq!(table.revision(), 0);
    assert_eq!(table.get_u32(0), Some(30));
    assert_eq!(table.get_u32(1), Some(50));
    assert_eq!(table.get_i32(2), Some(0));
    assert_eq!(table.get_bool(3), Some(true));

    // Revision 0 is rejected as StaleRevision.
    let mut buf = [0_u8; 64];
    let mut w = ParamSetWriter::new(&mut buf, 0).unwrap();
    w.push_u32(1, 20).unwrap();
    let ack = table.apply_bytes(w.as_bytes());
    assert_eq!(ack.status, ParamStatus::StaleRevision);
    assert_eq!(table.revision(), 0);
    assert_eq!(table.get_u32(0), Some(30));

    // Atomic fail-closed: entry 1 valid (kf_interval=15), entry 3 out of range (bias_offset=500)
    // -> ENTIRE update rejected, kf_interval stays 30, revision stays 0!
    let mut w = ParamSetWriter::new(&mut buf, 1).unwrap();
    w.push_u32(1, 15).unwrap();
    w.push_i32(3, 500).unwrap();
    let ack = table.apply_bytes(w.as_bytes());
    assert_eq!(
        ack,
        ParamAck {
            status: ParamStatus::OutOfRange,
            request_revision: 1,
            current_revision: 0,
            rejected_id: 3,
            applied_count: 0,
        }
    );
    assert_eq!(table.get_u32(0), Some(30));
    assert_eq!(table.get_i32(2), Some(0));
    assert_eq!(table.revision(), 0);

    // Unknown ID & TypeMismatch fail closed.
    let mut w = ParamSetWriter::new(&mut buf, 1).unwrap();
    w.push_u32(99, 1).unwrap();
    assert_eq!(
        table.apply_bytes(w.as_bytes()).status,
        ParamStatus::UnknownParam
    );
    let mut w = ParamSetWriter::new(&mut buf, 1).unwrap();
    w.push_i32(1, 10).unwrap(); // id=1 is U32, not I32
    assert_eq!(
        table.apply_bytes(w.as_bytes()).status,
        ParamStatus::TypeMismatch
    );

    // Valid atomic apply with clamping on id=2 (batch_hz=999 -> clamped to 200).
    let mut w = ParamSetWriter::new(&mut buf, 1).unwrap();
    w.push_u32(1, 15).unwrap();
    w.push_u32(2, 999).unwrap();
    w.push_i32(3, -25).unwrap();
    w.push_bool(4, false).unwrap();
    let ack = table.apply_bytes(w.as_bytes());
    assert_eq!(
        ack,
        ParamAck {
            status: ParamStatus::Applied,
            request_revision: 1,
            current_revision: 1,
            rejected_id: 0,
            applied_count: 4,
        }
    );
    assert_eq!(table.revision(), 1);
    assert_eq!(table.get_u32(0), Some(15));
    assert_eq!(table.get_u32(1), Some(200)); // clamped!
    assert_eq!(table.get_i32(2), Some(-25));
    assert_eq!(table.get_bool(3), Some(false));
    assert_eq!(table.stats().clamped_entries, 1);

    // Replay of revision 1 is rejected as StaleRevision.
    let replay = table.apply_bytes(w.as_bytes());
    assert_eq!(replay.status, ParamStatus::StaleRevision);
    assert_eq!(replay.current_revision, 1);

    // Atomic full snapshot round-trips all 4 values at revision 1.
    let mut sbuf = [0_u8; 64];
    let slen = table.encode_snapshot(&mut sbuf).expect("snapshot");
    assert_eq!(slen, table.snapshot_len());
    let reader = ParamSetReader::new(&sbuf[..slen]).expect("reader");
    assert!(reader.is_snapshot());
    assert_eq!(reader.revision(), 1);
    let entries: Vec<_> = reader.map(|r| r.unwrap()).collect();
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[0].value, ParamValue::U32(15));
    assert_eq!(entries[1].value, ParamValue::U32(200));
    assert_eq!(entries[2].value, ParamValue::I32(-25));
    assert_eq!(entries[3].value, ParamValue::Bool(false));
}

#[test]
fn param_table_topic_ack_snapshot_and_steady_state_zero_allocs() {
    let mut rig = open_rig();
    let mut table = ParamTable::new(&PARAM_SPECS);
    let mut req_buf = [0_u8; 64];
    let mut wire = [0_u8; TX + 32];
    let mut rev = 1_u32;

    // Poll ack & snapshot via Rig topics.
    let mut w = ParamSetWriter::new(&mut req_buf, rev).unwrap();
    w.push_u32(1, 20).unwrap();
    let ack = table.apply_bytes(w.as_bytes());
    assert_eq!(ack.status, ParamStatus::Applied);
    assert_eq!(
        table.poll_ack(&mut rig.layer, &mut rig.device.link, 0, 0, 100),
        Ok(true)
    );
    // Link busy: poll_snapshot returns Ok(false) with zero busy_drops.
    assert_eq!(
        table.poll_snapshot(&mut rig.layer, &mut rig.device.link, 1, 0, 100),
        Ok(false)
    );
    let frames = rig.drain();
    assert_eq!(frames.len(), 1);
    let s: Sample<'_> = frames[0].body();
    assert_eq!(ParamAck::decode(s.payload.0), Ok(ack));

    // Link free: poll_snapshot emits atomic snapshot.
    assert_eq!(
        table.poll_snapshot(&mut rig.layer, &mut rig.device.link, 1, 0, 200),
        Ok(true)
    );
    let frames = rig.drain();
    assert_eq!(frames.len(), 1);
    let s: Sample<'_> = frames[0].body();
    let snap = ParamSetReader::new(s.payload.0).expect("snap reader");
    assert!(snap.is_snapshot() && snap.revision() == 1 && snap.declared() == 4);

    orion_measure::harness::assert_steady_no_allocs("param table steady state", 4, 256, || {
        rev = rev.wrapping_add(1);
        let kf = 10 + (rev % 50);
        let mut w = ParamSetWriter::new(&mut req_buf, rev).unwrap();
        w.push_u32(1, kf).unwrap();
        w.push_bool(4, (rev & 1) == 0).unwrap();
        let a = table.apply_bytes(w.as_bytes());
        assert_eq!(a.status, ParamStatus::Applied);
        assert_eq!(
            table.poll_ack(&mut rig.layer, &mut rig.device.link, 0, 0, u64::from(rev)),
            Ok(true)
        );
        let _ = rig.device.transmit(&mut wire);
        assert_eq!(
            table.poll_snapshot(&mut rig.layer, &mut rig.device.link, 1, 0, u64::from(rev)),
            Ok(true)
        );
        let _ = rig.device.transmit(&mut wire);
    });
    assert_eq!(table.revision(), rev);
}
