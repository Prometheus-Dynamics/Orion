//! The other boards a board hears on its local network: what each announces of itself, and
//! how far the board's keys know it. Read from the board's own file `orion/boards`.
//!
//! A board the board that was asked passes connections on to ([`HeardBoard::passes`]) is
//! reached through it, from a computer that does not reach the board itself:
//! [`HeardBoard::through`] gives the address.
//!
//! **Nothing here is proven.** Anyone on that network can announce any name and any key. A
//! board is checked when something connects to it.

use std::fmt;
use std::net::IpAddr;

/// How the keys of the board that was asked know a board it hears.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Trust {
    /// It announces the key pinned for its name.
    Enrolled,
    /// The keys do not know it.
    Discovered,
    /// The key it announces was revoked.
    Revoked,
    /// It announces another key than the one pinned for its name: a board with a new key,
    /// or something pretending to be it.
    KeyMismatch,
    /// It speaks another wire.
    Incompatible,
    /// The board that was asked has security off: its keys are not asked.
    Open,
    /// Its announcement could not be read.
    Unreadable,
    /// A word this build does not know, as it was said.
    Other(String),
}

/// An address a board was heard at. A link-local one has its zone: the interface of the board
/// that was asked it was heard on, given only to a reader on that board, since an interface
/// is its own machine's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeardAt {
    /// The address.
    pub ip: IpAddr,
    /// The interface it was heard on, for a link-local address read on the board itself.
    pub zone: Option<String>,
}

impl From<IpAddr> for HeardAt {
    fn from(ip: IpAddr) -> Self {
        Self { ip, zone: None }
    }
}

impl fmt::Display for HeardAt {
    /// `10.0.0.3`, `fe80::2`, or `fe80::2%eth0`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.zone {
            Some(zone) => write!(f, "{}%{zone}", self.ip),
            None => write!(f, "{}", self.ip),
        }
    }
}

impl HeardAt {
    /// Where a session is opened to it on `port`: `orion+tcp://10.0.0.3:9200`, or
    /// `orion+tcp://[fe80::2%eth0]:9200` with its zone.
    #[must_use]
    pub fn url(&self, port: u16) -> String {
        match self.ip {
            IpAddr::V4(_) => format!("orion+tcp://{self}:{port}"),
            IpAddr::V6(_) => format!("orion+tcp://[{self}]:{port}"),
        }
    }

    fn read(text: &str) -> Option<Self> {
        let (ip, zone) = match text.split_once('%') {
            Some((ip, zone)) if !zone.is_empty() => (ip, Some(zone.to_owned())),
            Some(_) => return None,
            None => (text, None),
        };
        Some(Self {
            ip: ip.parse().ok()?,
            zone,
        })
    }
}

/// A board heard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeardBoard {
    /// Its name.
    pub name: String,
    /// Its addresses on the network it was heard on.
    pub addresses: Vec<HeardAt>,
    /// Where it takes connections.
    pub port: u16,
    /// The fingerprint of the key it announces.
    pub key: Option<String>,
    /// Its cluster.
    pub cluster: Option<String>,
    /// What it is doing: `running` or `flasher`.
    pub state: Option<String>,
    /// Its security switch: `on`, `off` or `damaged`.
    pub security: Option<String>,
    /// Its clock, if it measures it: `synced` or `unset`.
    pub clock: Option<String>,
    /// How the keys of the board that was asked know it.
    pub trust: Trust,
    /// How long before the answer it was last heard, in milliseconds. A board is dropped
    /// when it says goodbye, or 150 seconds after it was last heard.
    pub heard_ms_ago: u64,
    /// The board that was asked passes a connection on to it (`via` is `pass`): it has
    /// security off and a network way in. A board from before this was said is `false`.
    pub passes: bool,
}

impl HeardBoard {
    /// Where this board is through the board that was asked, reached at `asked`: its address
    /// with this board's name after it, `orion+tcp://<asked>/<name>`. None when the board
    /// that was asked does not pass connections on to it, or `asked` is not a network address.
    /// The address has no pin. Check the far board's identity as for a direct session.
    /// A pin on the controller must never be used as the far board's key.
    #[must_use]
    pub fn through(&self, asked: &crate::Address) -> Option<crate::Address> {
        let crate::Address::Network { host, .. } = asked else {
            return None;
        };
        self.passes.then(|| crate::Address::Through {
            host: host.clone(),
            board: self.name.clone(),
            key: None,
        })
    }
}

/// The boards a board hears.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeardBoards {
    /// The boards, by name.
    pub boards: Vec<HeardBoard>,
    /// How many announcements were of boards past the most the board keeps: not zero, there
    /// are more boards than are listed.
    pub not_listed: u64,
}

fn said(word: &str) -> Option<String> {
    (word != "-").then(|| word.to_owned())
}

fn board(line: &str) -> Option<HeardBoard> {
    let mut words = line.split(' ');
    let mut next = || words.next();
    Some(HeardBoard {
        name: next()?.to_owned(),
        addresses: next()?.split(',').filter_map(HeardAt::read).collect(),
        port: next()?.parse().ok()?,
        key: said(next()?),
        cluster: said(next()?),
        state: said(next()?),
        security: said(next()?),
        clock: said(next()?),
        trust: match next()? {
            "enrolled" => Trust::Enrolled,
            "discovered" => Trust::Discovered,
            "revoked" => Trust::Revoked,
            "key-mismatch" => Trust::KeyMismatch,
            "incompatible" => Trust::Incompatible,
            "open" => Trust::Open,
            "unreadable" => Trust::Unreadable,
            other => Trust::Other(other.to_owned()),
        },
        heard_ms_ago: next()?.parse().ok()?,
        passes: next() == Some("pass"),
    })
}

/// What `orion/boards` says. A line this build cannot read is left out.
#[must_use]
pub fn read(text: &str) -> HeardBoards {
    let mut heard = HeardBoards::default();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("not listed: ") {
            heard.not_listed = rest
                .split(' ')
                .next()
                .and_then(|count| count.parse().ok())
                .unwrap_or(0);
        } else if !line.starts_with('#')
            && let Some(board) = board(line)
        {
            heard.boards.push(board);
        }
    }
    heard
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_boards_file_is_read_line_by_line_and_what_cannot_be_read_is_left_out() {
        let heard = read(
            "# name addresses port key cluster state security clock trust heard_ms_ago\n\
             arm 10.0.0.3,fe80::1,fe80::2%eth0,fe80::3%12,fe80::4% 9200 sha256:ab12 lab running on synced enrolled 1200\n\
             cam - 9201 - - - - - unreadable 7\n\
             new 10.0.0.4 9200 sha256:cd34 lab flasher off - later-word 9 and more\n\
             half 10.0.0.5 9200\n\
             not listed: 3 announcements of boards past the 64 kept\n",
        );
        assert_eq!(heard.not_listed, 3);
        assert_eq!(heard.boards.len(), 3, "{heard:?}");
        assert_eq!(
            heard.boards[0],
            HeardBoard {
                name: "arm".into(),
                addresses: vec![
                    HeardAt::from("10.0.0.3".parse::<IpAddr>().expect("v4")),
                    HeardAt::from("fe80::1".parse::<IpAddr>().expect("v6")),
                    HeardAt {
                        ip: "fe80::2".parse().expect("v6"),
                        zone: Some("eth0".into())
                    },
                    HeardAt {
                        ip: "fe80::3".parse().expect("v6"),
                        zone: Some("12".into())
                    },
                ],
                port: 9200,
                key: Some("sha256:ab12".into()),
                cluster: Some("lab".into()),
                state: Some("running".into()),
                security: Some("on".into()),
                clock: Some("synced".into()),
                trust: Trust::Enrolled,
                heard_ms_ago: 1200,
                passes: false,
            }
        );
        let cam = &heard.boards[1];
        assert_eq!(
            (cam.addresses.len(), &cam.key, &cam.clock),
            (0, &None, &None)
        );
        assert_eq!(cam.trust, Trust::Unreadable);
        assert_eq!(heard.boards[2].trust, Trust::Other("later-word".into()));
        assert_eq!(read("").boards, Vec::new());
        let urls: Vec<String> = heard.boards[0]
            .addresses
            .iter()
            .map(|at| at.url(9200))
            .collect();
        assert_eq!(
            urls,
            [
                "orion+tcp://10.0.0.3:9200",
                "orion+tcp://[fe80::1]:9200",
                "orion+tcp://[fe80::2%eth0]:9200",
                "orion+tcp://[fe80::3%12]:9200",
            ]
        );
    }

    #[test]
    fn a_board_passed_to_is_reached_through_the_board_that_hears_it() {
        let heard = read(
            "# name addresses port key cluster state security clock trust heard_ms_ago via\n\
             sensor-e5 172.31.209.217 9200 sha256:6a2c lab running off - open 300 pass\n\
             arm 10.0.0.3 9200 sha256:ab12 lab running on - enrolled 9 -\n",
        );
        let controller = crate::Address::Network {
            host: "172.27.0.1:9200".into(),
            key: Some([1; 32]),
        };
        let sensor = &heard.boards[0];
        assert!(sensor.passes);
        assert_eq!(
            sensor.through(&controller).map(|at| at.to_string()),
            Some("orion+tcp://172.27.0.1:9200/sensor-e5".to_owned())
        );
        // Not passed to, and not through a board's own socket.
        assert_eq!(heard.boards[1].through(&controller), None);
        assert_eq!(sensor.through(&crate::Address::default()), None);
    }
}
