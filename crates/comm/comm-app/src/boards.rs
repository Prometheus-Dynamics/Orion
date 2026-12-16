//! The other boards heard on the local network, as `orion/boards` says them: what each
//! announces of itself, and how far this board's keys know it.
//!
//! One line a board: its name, its addresses (a link-local IPv6 one with the interface it was
//! heard on, `fe80::1%eth0`, for a reader on this board alone: that interface is this board's,
//! and means nothing elsewhere), its port, its key's fingerprint, its cluster,
//! what it is doing, its security switch, its clock, how this board's keys know it, and how
//! long ago it was last heard. A value it does not say is `-`.
//!
//! **How the keys know it**, when this board's security is on: `enrolled`, its key is the one
//! pinned for its name; `key-mismatch`, another key is; `revoked`, its key was revoked here;
//! `discovered`, the keys do not know it. With security off the keys are not asked: `open`.
//! A board that speaks another wire is `incompatible`, and one whose announcement cannot be
//! read is `unreadable`.
//!
//! **Through this board** (`via`): `pass` when this board passes a connection on to that
//! board, so a computer that reaches this board and not that one opens a session with it as
//! `orion+tcp://<this board>/<name>`; `-` when it does not (its security is on, or it has no
//! network way in). The session is the far board's end to end: its key is proven to the
//! computer, not by this board.
//!
//! **Nothing here is proven, and nothing connects to anything.** Anyone on the network can
//! announce any name and any key: `enrolled` says the announcement names a pinned key, and
//! the key is checked when something connects.

use std::fmt::Write as _;
#[cfg(any(feature = "tcp", test))]
use std::net::{IpAddr, SocketAddr, SocketAddrV6};
use std::time::Instant;

use orion_keys::SharedKeys;
use orion_mdns::{Boards, Found, Known};

/// The first line.
pub(crate) const HEADER: &str =
    "# name addresses port key cluster state security clock trust heard_ms_ago via\n";

/// The value of `key` in TXT strings: the first there is.
fn value<'a>(txt: &'a [Vec<u8>], key: &str) -> Option<&'a str> {
    txt.iter().find_map(|string| {
        let (name, value) = std::str::from_utf8(string).ok()?.split_once('=')?;
        name.eq_ignore_ascii_case(key).then_some(value)
    })
}

/// The key TXT strings say, if they say one.
fn key(txt: &[Vec<u8>]) -> Option<[u8; 32]> {
    let text = value(txt, "pk")?;
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut key = [0_u8; 32];
    for (byte, pair) in key.iter_mut().zip(text.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(key)
}

/// How this board's keys know the board that says `txt`.
fn trust(keys: &SharedKeys, secured: bool, txt: &[Vec<u8>]) -> &'static str {
    let (Some(node), Some(key)) = (value(txt, "id").and_then(|id| id.parse().ok()), key(txt))
    else {
        return "unreadable";
    };
    let mut ver = core::fmt::NumBuffer::new();
    if value(txt, "wv") != Some(orion_wire::PROTOCOL_VERSION.format_into(&mut ver)) {
        return "incompatible";
    }
    if !secured {
        return "open";
    }
    let keys = keys.lock();
    if keys.is_revoked(&key) {
        return "revoked";
    }
    match keys.peer_key(&node) {
        Some(pinned) if *pinned == key => "enrolled",
        Some(_) => "key-mismatch",
        None => "discovered",
    }
}

/// Which announcements are of a board the keys pin: those always have a place in the list.
pub(crate) fn known(keys: SharedKeys, secured: bool) -> Known {
    Box::new(move |txt| trust(&keys, secured, txt) == "enrolled")
}

/// A value as one word of a line.
fn word(value: Option<&str>) -> String {
    match value {
        Some(value) if !value.is_empty() => value
            .chars()
            .map(|c| {
                if c.is_whitespace() || c.is_control() {
                    '_'
                } else {
                    c
                }
            })
            .collect(),
        _ => "-".to_owned(),
    }
}

fn line(
    text: &mut String,
    found: &Found,
    keys: &SharedKeys,
    secured: bool,
    passes: bool,
    local: bool,
    now: Instant,
) {
    let txt = found.txt.as_slice();
    // A zone is this board's interface: never said to a reader elsewhere.
    let addresses: Vec<String> = found
        .addresses
        .iter()
        .map(|at| {
            if local {
                at.to_string()
            } else {
                at.ip.to_string()
            }
        })
        .collect();
    let listed = name(found);
    let passes = passes && can_pass(found, &listed);
    let fingerprint = key(txt).map(|key| orion_keys::fingerprint(&key));
    let _ = writeln!(
        text,
        "{} {} {} {} {} {} {} {} {} {} {}",
        listed,
        word(Some(&addresses.join(","))),
        found.port,
        word(fingerprint.as_deref()),
        word(value(txt, "cl")),
        word(value(txt, "state")),
        word(value(txt, "security")),
        word(value(txt, "clock")),
        trust(keys, secured, txt),
        now.saturating_duration_since(found.heard).as_millis(),
        if passes { "pass" } else { "-" },
    );
}

/// The name a board is listed by: its `id`, or its instance name if it says none.
fn name(found: &Found) -> String {
    word(value(&found.txt, "id").or(Some(&found.instance)))
}

/// Do not offer a path that cannot be opened, or let an announcement point back at a
/// controller-local service. Only addresses that can belong to a peer count.
fn peer(ip: std::net::IpAddr) -> bool {
    let ip = ip.to_canonical();
    !ip.is_loopback()
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && !matches!(ip, std::net::IpAddr::V4(v4) if v4.is_broadcast())
}

fn can_pass(found: &Found, listed: &str) -> bool {
    found.port != 0
        && (1..=63).contains(&listed.len())
        && !listed.contains(['/', '#'])
        && found.addresses.iter().any(|at| peer(at.ip))
}

/// Where the board listed as `name` was heard, at the port it announces: what a connection
/// passed through to it dials. Its IPv4 addresses first, then the others; a link-local IPv6
/// address on the interface it was heard on. None for a name not heard.
#[cfg(feature = "tcp")]
pub(crate) fn heard_at(boards: &Boards, name: &str) -> Vec<SocketAddr> {
    at(&boards.found(), name)
}

/// The same, among `found`.
#[cfg(any(feature = "tcp", test))]
fn at(found: &[Found], name: &str) -> Vec<SocketAddr> {
    let mut at: Vec<SocketAddr> = found
        .iter()
        .filter(|found| self::name(found) == name && can_pass(found, name))
        .flat_map(|found| {
            found
                .addresses
                .iter()
                .filter(|heard| peer(heard.ip))
                .filter_map(|heard| match heard.ip {
                    IpAddr::V4(ip) => Some(SocketAddr::from((ip, found.port))),
                    IpAddr::V6(ip) => {
                        let scope = match &heard.zone {
                            Some(zone) => zone_index(zone)?,
                            None => 0,
                        };
                        Some(SocketAddrV6::new(ip, found.port, 0, scope).into())
                    }
                })
        })
        .collect();
    at.sort_by_key(|addr| addr.is_ipv6());
    at
}

/// The index of the interface named `zone` here, if there is one.
#[cfg(any(feature = "tcp", test))]
fn zone_index(zone: &str) -> Option<u32> {
    let probe = rustix::net::socket(
        rustix::net::AddressFamily::INET,
        rustix::net::SocketType::DGRAM,
        None,
    )
    .ok()?;
    rustix::net::netdevice::name_to_index(&probe, zone).ok()
}

/// What `orion/boards` says at `now`; `passes` when this board passes connections on to the
/// boards it hears.
pub(crate) fn text(
    boards: &Boards,
    keys: &SharedKeys,
    secured: bool,
    passes: bool,
    local: bool,
    now: Instant,
) -> String {
    said(
        boards.found(),
        boards.refused(),
        keys,
        (secured, passes),
        local,
        now,
    )
}

/// The same, of what was `found`, with `refused` announcements not kept.
fn said(
    found: Vec<Found>,
    refused: u64,
    keys: &SharedKeys,
    (secured, passes): (bool, bool),
    local: bool,
    now: Instant,
) -> String {
    let mut text = String::from(HEADER);
    for found in &found {
        line(&mut text, found, keys, secured, passes, local, now);
    }
    if refused > 0 {
        let _ = writeln!(
            text,
            "not listed: {refused} announcements of boards past the {} kept",
            orion_mdns::MOST
        );
    }
    text
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use orion_keys::{Keys, KeysConfig};

    use super::*;

    const KEY: [u8; 32] = [0xab; 32];

    fn keys() -> SharedKeys {
        let config = KeysConfig::in_memory("lab");
        SharedKeys::new(Keys::open(config, orion_config::Security::On).expect("keys"))
    }

    fn hex(key: &[u8; 32]) -> String {
        key.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// What a board named `id` with `key` announces, speaking wire `wire`.
    fn txt(id: &str, key: &[u8; 32], wire: u8) -> Vec<Vec<u8>> {
        [
            "v=2".to_owned(),
            format!("id={id}"),
            format!("pk={}", hex(key)),
            format!("wv={wire}"),
            "cl=lab".to_owned(),
            "state=running".to_owned(),
            "security=on".to_owned(),
        ]
        .into_iter()
        .map(String::into_bytes)
        .collect()
    }

    const WIRE: u8 = orion_wire::PROTOCOL_VERSION;

    #[test]
    fn how_the_keys_know_a_board_is_said_in_one_word() {
        let keys = keys();
        let cam = txt("cam", &KEY, WIRE);
        let pinned = known(keys.clone(), true);
        assert_eq!(trust(&keys, true, &cam), "discovered");
        assert!(!pinned(&cam));
        // With security off the keys are not asked, whatever they hold.
        assert_eq!(trust(&keys, false, &cam), "open");

        let name = "cam".parse().expect("a name");
        assert!(keys.lock().trust_peer(&name, KEY).expect("kept"));
        assert_eq!(trust(&keys, true, &cam), "enrolled");
        assert!(pinned(&cam), "a pinned board has a place");
        assert!(
            !known(keys.clone(), false)(&cam),
            "none is known with security off"
        );
        assert_eq!(trust(&keys, false, &cam), "open");
        // The name with another key.
        let other = txt("cam", &[0xcd; 32], WIRE);
        assert_eq!(trust(&keys, true, &other), "key-mismatch");
        assert!(!pinned(&other));
        // Another wire, before anything the keys say.
        assert_eq!(
            trust(&keys, true, &txt("cam", &KEY, WIRE + 1)),
            "incompatible"
        );
        assert_eq!(
            trust(&keys, false, &txt("cam", &KEY, WIRE + 1)),
            "incompatible"
        );

        keys.lock().revoke(KEY).expect("kept");
        assert_eq!(trust(&keys, true, &cam), "revoked");
        assert!(!pinned(&cam));

        // No name, no key, a key that is not one, a name that is not one.
        for broken in [
            vec![b"v=2".to_vec()],
            vec![b"id=cam".to_vec()],
            vec![b"id=cam".to_vec(), b"pk=abcd".to_vec()],
            vec![b"id=".to_vec(), format!("pk={}", hex(&KEY)).into_bytes()],
            vec![vec![0xff, 0xfe]],
        ] {
            assert_eq!(trust(&keys, true, &broken), "unreadable", "{broken:?}");
            assert_eq!(trust(&keys, false, &broken), "unreadable", "{broken:?}");
        }
    }

    #[test]
    fn the_file_is_one_line_a_board_each_value_one_word() {
        let keys = keys();
        let now = Instant::now();
        let found = |instance: &str, txt: Vec<Vec<u8>>, addresses: &[&str], ago: u64| Found {
            instance: instance.to_owned(),
            port: 9200,
            addresses: addresses
                .iter()
                .map(|a| {
                    let (ip, zone) = a
                        .split_once('%')
                        .map_or((*a, None), |(ip, zone)| (ip, Some(zone.to_owned())));
                    orion_mdns::At {
                        ip: ip.parse().expect("an address"),
                        zone,
                    }
                })
                .collect(),
            txt,
            heard: now.checked_sub(Duration::from_millis(ago)).expect("then"),
        };
        let mut odd = txt("has space", &KEY, WIRE);
        odd.retain(|string| !string.starts_with(b"cl=") && !string.starts_with(b"id="));
        odd.push(b"cl=two words\tand a tab".to_vec());
        odd.push(b"clock=".to_vec());
        let mut timed = txt("arm", &KEY, WIRE);
        timed.push(b"clock=synced".to_vec());
        let text = said(
            vec![
                found("arm", timed, &["10.0.0.3", "fe80::1%usb0"], 1200),
                found("zed instance", odd, &[], 7),
            ],
            0,
            &keys,
            (true, false),
            true,
            now,
        );
        let fingerprint = orion_keys::fingerprint(&KEY);
        let expected = |arm: &str| {
            format!(
                "{HEADER}\
                 arm {arm} 9200 {fingerprint} lab running on synced discovered 1200 -\n\
                 zed_instance - 9200 {fingerprint} two_words_and_a_tab running on - unreadable 7 -\n"
            )
        };
        assert_eq!(text, expected("10.0.0.3,fe80::1%usb0"));
        // To a reader elsewhere, the zone, this board's interface, is not said.
        let mut arm = txt("arm", &KEY, WIRE);
        arm.push(b"clock=synced".to_vec());
        let mut zed = txt("has space", &KEY, WIRE);
        zed.retain(|string| !string.starts_with(b"cl=") && !string.starts_with(b"id="));
        zed.push(b"cl=two words\tand a tab".to_vec());
        zed.push(b"clock=".to_vec());
        let elsewhere = said(
            vec![
                found("arm", arm, &["10.0.0.3", "fe80::1%usb0"], 1200),
                found("zed instance", zed, &[], 7),
            ],
            0,
            &keys,
            (true, false),
            false,
            now,
        );
        assert_eq!(elsewhere, expected("10.0.0.3,fe80::1"));
        // Announcements of boards past those kept: said after the boards.
        let text = said(Vec::new(), 3, &keys, (true, false), true, now);
        assert_eq!(
            text,
            format!("{HEADER}not listed: 3 announcements of boards past the 64 kept\n")
        );
    }

    #[test]
    fn a_board_passed_to_is_found_by_its_listed_name_at_its_ipv4_address_first() {
        let now = Instant::now();
        let heard = |instance: &str, txt, addresses: &[orion_mdns::At]| Found {
            instance: instance.to_owned(),
            port: 9300,
            addresses: addresses.to_vec(),
            txt,
            heard: now,
        };
        let sensor = heard(
            "sensor instance",
            txt("sensor-e5", &KEY, WIRE),
            &[
                orion_mdns::At {
                    ip: "fe80::7".parse().expect("ip"),
                    zone: Some("orion-no-such-interface".into()),
                },
                orion_mdns::At {
                    ip: "2001:db8::7".parse().expect("ip"),
                    zone: None,
                },
                orion_mdns::At {
                    ip: "172.31.209.217".parse().expect("ip"),
                    zone: None,
                },
            ],
        );
        let mut nameless = txt("x", &KEY, WIRE);
        nameless.retain(|string| !string.starts_with(b"id="));
        let unnamed = heard("cam two", nameless, &[]);
        let found = [sensor, unnamed];
        // By the name it is listed by; a zone that names no interface here is left out.
        assert_eq!(
            at(&found, "sensor-e5"),
            [
                "172.31.209.217:9300".parse::<SocketAddr>().expect("v4"),
                "[2001:db8::7]:9300".parse().expect("v6"),
            ]
        );
        assert!(at(&found, "sensor instance").is_empty(), "listed by its id");
        // A board that says no id is listed, and found, by its instance name as one word.
        assert!(
            at(&found, "cam_two").is_empty(),
            "it was heard at no address"
        );
        assert!(at(&found, "elsewhere").is_empty());
        // A missing address cannot be used as a path. Nor can an address on loopback.
        let local = heard(
            "local",
            vec![],
            &[orion_mdns::At {
                ip: "127.0.0.1".parse().expect("ip"),
                zone: None,
            }],
        );
        assert!(at(&[local], "local").is_empty());
        let keys = keys();
        let open = said(found.to_vec(), 0, &keys, (false, true), true, now);
        assert!(
            open.lines().nth(1).expect("sensor").ends_with(" pass"),
            "{open}"
        );
        assert!(
            open.lines().nth(2).expect("no address").ends_with(" -"),
            "{open}"
        );
    }
}
