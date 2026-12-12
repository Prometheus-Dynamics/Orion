//! What the server says of its clients on topics of its own: here, who subscribes to a topic.
//!
//! A server publishes `$sub$<topic>` for each topic: a MessagePack array with one map per
//! subscription that takes in the topic, `{client, subuid, options}`. A subscription by a
//! prefix the topic starts with is one of them. One with `options.topicsonly` set takes the
//! topic's announcements and none of its values.

use crate::msgpack::{self, Bad};

/// What the name of a topic's subscriptions starts with.
pub const SUBSCRIBERS_OF: &str = "$sub$";

/// How deep the maps of a subscription may go: options are a map in a map in the array.
const DEPTH: u8 = 4;

/// The topic of `topic`'s subscriptions.
#[must_use]
pub fn subscribers_topic(topic: &str) -> String {
    format!("{SUBSCRIBERS_OF}{topic}")
}

/// How many of the subscriptions in a `$sub$` value take the topic's values: all but those
/// with `options.topicsonly`.
///
/// # Errors
///
/// What is wrong with the value, if it is not an array of maps.
pub fn wanting_values(meta: &[u8]) -> Result<usize, Bad> {
    let mut bytes = meta;
    let subscriptions = msgpack::read_array_len(&mut bytes)?;
    let mut wanting = 0;
    for _ in 0..subscriptions {
        let mut topics_only = false;
        for _ in 0..msgpack::read_map_len(&mut bytes)? {
            if msgpack::read_str(&mut bytes)? != "options" {
                msgpack::skip(&mut bytes, DEPTH)?;
                continue;
            }
            for _ in 0..msgpack::read_map_len(&mut bytes)? {
                if msgpack::read_str(&mut bytes)? == "topicsonly" {
                    topics_only = msgpack::read_bool(&mut bytes)?;
                } else {
                    msgpack::skip(&mut bytes, DEPTH)?;
                }
            }
        }
        if !topics_only {
            wanting += 1;
        }
    }
    Ok(wanting)
}

#[cfg(test)]
mod tests {
    use super::*;

    // As the reference server sent them (ntcore 2027.0.0-alpha-8).
    const NOBODY: &[u8] = &[0x90];
    // [{client: "robot@2", subuid: 1, options: {}}]
    const ROBOT: &[u8] = &[
        0x91, 0x83, 0xa6, b'c', b'l', b'i', b'e', b'n', b't', 0xa7, b'r', b'o', b'b', b'o', b't',
        b'@', b'2', 0xa6, b's', b'u', b'b', b'u', b'i', b'd', 0x01, 0xa7, b'o', b'p', b't', b'i',
        b'o', b'n', b's', 0x80,
    ];
    // [{client: "dashboard@3", subuid: 1, options: {prefix: true}}]
    const PREFIX: &[u8] = &[
        0x91, 0x83, 0xa6, b'c', b'l', b'i', b'e', b'n', b't', 0xab, b'd', b'a', b's', b'h', b'b',
        b'o', b'a', b'r', b'd', b'@', b'3', 0xa6, b's', b'u', b'b', b'u', b'i', b'd', 0x01, 0xa7,
        b'o', b'p', b't', b'i', b'o', b'n', b's', 0x81, 0xa6, b'p', b'r', b'e', b'f', b'i', b'x',
        0xc3,
    ];

    #[test]
    fn the_reference_servers_lists_are_counted() {
        assert_eq!(wanting_values(NOBODY), Ok(0));
        assert_eq!(wanting_values(ROBOT), Ok(1));
        assert_eq!(wanting_values(PREFIX), Ok(1));
        assert_eq!(subscribers_topic("/limelight/json"), "$sub$/limelight/json");
    }

    #[test]
    fn a_subscription_to_announcements_only_wants_no_values() {
        // [{client: "a", subuid: 2, options: {topicsonly: true, periodic: 0.1}},
        //  {client: "b", subuid: -3, options: {topicsonly: false}}]
        let mut two = vec![0x92];
        two.extend_from_slice(&[0x83, 0xa6]);
        two.extend_from_slice(b"client");
        two.extend_from_slice(&[0xa1, b'a', 0xa6]);
        two.extend_from_slice(b"subuid");
        two.extend_from_slice(&[0x02, 0xa7]);
        two.extend_from_slice(b"options");
        two.extend_from_slice(&[0x82, 0xaa]);
        two.extend_from_slice(b"topicsonly");
        two.extend_from_slice(&[0xc3, 0xa8]);
        two.extend_from_slice(b"periodic");
        two.extend_from_slice(&[0xcb]);
        two.extend_from_slice(&0.1_f64.to_be_bytes());
        two.extend_from_slice(&[0x83, 0xa6]);
        two.extend_from_slice(b"client");
        two.extend_from_slice(&[0xa1, b'b', 0xa6]);
        two.extend_from_slice(b"subuid");
        two.extend_from_slice(&[0xfd, 0xa7]);
        two.extend_from_slice(b"options");
        two.extend_from_slice(&[0x81, 0xaa]);
        two.extend_from_slice(b"topicsonly");
        two.push(0xc2);
        assert_eq!(wanting_values(&two), Ok(1));
    }

    #[test]
    fn what_is_not_a_list_of_subscriptions_is_refused() {
        assert!(wanting_values(&[]).is_err());
        assert!(wanting_values(&[0x91]).is_err());
        assert!(wanting_values(&[0x91, 0x81, 0x01, 0x02]).is_err());
        assert!(wanting_values(&ROBOT[..ROBOT.len() - 1]).is_err());
        // Nested past any real list.
        let deep = [0x91, 0x81, 0xa1, b'x', 0x91, 0x91, 0x91, 0x91, 0x91, 0x00];
        assert!(wanting_values(&deep).is_err());
    }
}
