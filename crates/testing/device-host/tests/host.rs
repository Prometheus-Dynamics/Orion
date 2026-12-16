//! The host takes every frame its welcome says it takes.

use orion_device_host::{Host, MAX_FRAME};
use orion_msg_session::Welcome;
use orion_wire::frame::FRAME_OVERHEAD;
use orion_wire::{FrameHeader, encode_message, kind};

#[test]
fn the_host_reads_a_frame_as_large_as_its_welcome_says_it_takes() {
    let mut host = Host::default();
    let welcome = host.welcome();
    let mut reader = Host::default();
    let sent = reader.read(&welcome);
    let said: Welcome = sent[0].body();
    assert_eq!(usize::try_from(said.max_frame), Ok(MAX_FRAME));

    // The largest frame it said, and one byte more.
    let payload = vec![0x5a_u8; MAX_FRAME - FRAME_OVERHEAD];
    let mut wire = vec![0_u8; MAX_FRAME + MAX_FRAME / 254 + 8];
    let len =
        encode_message(FrameHeader::new(kind::REFUSAL, 3), &payload, &mut wire).expect("cobs");
    let frames = host.read(&wire[..len]);
    assert_eq!(frames.len(), 1, "the largest frame it said it takes");
    assert_eq!(frames[0].view().payload(), &payload[..]);

    let over = vec![0x5a_u8; MAX_FRAME - FRAME_OVERHEAD + 1];
    let len = encode_message(FrameHeader::new(kind::REFUSAL, 4), &over, &mut wire).expect("cobs");
    assert!(host.read(&wire[..len]).is_empty(), "one byte over");
}
