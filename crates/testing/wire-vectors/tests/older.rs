//! Bodies as an older peer sends them, without the fields appended since: each decodes, with
//! those fields at what asks for nothing new.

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
