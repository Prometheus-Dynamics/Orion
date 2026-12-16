//! Bodies as an older peer sends them, without the fields appended since: each decodes, with
//! those fields at what asks for nothing new.

use orion_msg_peers::Nt4ConfigState;
use orion_msg_topics::Subscribe;
use orion_types::{SampleTime, TopicRef};
use orion_wire::Bytes;
use orion_wire::Decode;
use orion_wire::body::encode_fields;

#[test]
fn an_older_peer_s_subscribe_asks_for_no_history() {
    let mut buf = [0_u8; 128];
    // Its fields before history was asked for, in order.
    let old = (
        TopicRef::parse("arm.angle").expect("topic"),
        Bytes(b"r"),
        3_u32,
        4_u32,
    );
    let len = encode_fields(&old, &mut buf).expect("encode");
    let new = Subscribe::decode(&buf[..len]).expect("decode");
    assert_eq!(new.topic, old.0);
    assert_eq!(
        (new.request.0, new.max_held, new.max_hold_ms),
        (&b"r"[..], 3, 4)
    );
    assert_eq!(
        (new.back_ms, new.count, new.after, new.after_n, new.boot),
        (0, 0, SampleTime::ZERO, 0, 0)
    );
}

#[test]
fn an_older_board_s_nt4_status_has_no_fragments_and_counts_nothing_skipped() {
    // NT4_CONFIG as a level-12 board sends it, before the counters and fragments were appended.
    let hex = "0a06636c69656e740d31302e302e302e323a35383130056f72696f6e148008010126252474616e6b2e6c6576656c3a6c69747265733d646f75626c65402f54616e6b2f6c6576656c302f2e6d616368696e652e73746174653a656e61626c65643d626f6f6c65616e402f4d616368696e652f656e61626c656401020000";
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect();
    let state = Nt4ConfigState::decode(&bytes).expect("decode");
    assert_eq!((state.mode, state.sent, state.taken), ("client", 1, 2));
    assert_eq!((state.skipped, state.missed), (0, 0));
    assert_eq!(state.fragments.iter().flatten().count(), 0);
}

#[test]
fn a_board_that_sends_marked_fields_at_the_period_counts_no_wakes() {
    // NT4_CONFIG as a board sent it before `woken` was appended.
    let hex = "0a06636c69656e740d31302e302e302e323a35383130056f72696f6e148008010126252474616e6b2e6c6576656c3a6c69747265733d646f75626c65402f54616e6b2f6c6576656c302f2e6d616368696e652e73746174653a656e61626c65643d626f6f6c65616e402f4d616368696e652f656e61626c656401020000030416150a6164646f6e2d6b65797306616374697665000101";
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect();
    let state = Nt4ConfigState::decode(&bytes).expect("decode");
    assert_eq!((state.skipped, state.missed, state.woken), (3, 4, 0));
    assert_eq!(state.fragments.iter().flatten().count(), 1);
    assert_eq!(state.connected_server, "");

    // A board sending all counters up to and including `woken` has no peer address yet.
    let mut previous = bytes;
    previous.push(5);
    let state = Nt4ConfigState::decode(&previous).expect("prior status");
    assert_eq!((state.woken, state.connected_server), (5, ""));
}

#[test]
fn an_older_tool_s_operator_enroll_asks_for_no_more_than_it_did() {
    // OPERATOR_ENROLL as a tool sent it before `everything` was appended.
    let old = (Bytes(b"pk"), "me", Bytes(b""));
    let mut buf = [0_u8; 64];
    let len = encode_fields(&old, &mut buf).expect("encode");
    let new = orion_msg_peers::OperatorEnroll::decode(&buf[..len]).expect("decode");
    assert_eq!(
        (new.public_key.0, new.name, new.everything),
        (&b"pk"[..], "me", false)
    );
}
