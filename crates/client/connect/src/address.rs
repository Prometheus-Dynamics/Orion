//! Where a comm core is.

use std::fmt;
use std::io;
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6, ToSocketAddrs};
use std::path::PathBuf;
use std::str::FromStr;

/// The board's socket, unless told otherwise.
pub const DEFAULT_SOCKET: &str = "/run/orion/orion.sock";
/// The port of `orion+tcp`, unless told otherwise.
pub const DEFAULT_PORT: u16 = 9200;

/// Where a comm core is. The same calls work on every transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Address {
    /// The socket of a comm core on this board: `/run/orion/orion.sock`, or `unix:<path>`.
    Local(PathBuf),
    /// A comm core on the network: `orion+tcp://host[:port]`, with `#<key in hex>` at the end
    /// to accept only the node that holds that key. A link-local IPv6 address keeps its zone,
    /// as this machine names the interface it is heard on: `orion+tcp://[fe80::2%eth0]`, or
    /// by the interface's number, `orion+tcp://[fe80::2%12]`, as Windows writes it.
    Network {
        /// `host:port`, a zone kept as it was written.
        host: String,
        /// The key the node must prove it holds.
        key: Option<[u8; 32]>,
    },
    /// A board's comm core reached through a node that hears it on a link of its own, as a
    /// board plugged into a controller is reached from a computer plugged into the same
    /// controller: `orion+tcp://host[:port]/<board>[#key]`. `host` is the node's; `board` is
    /// the board's name as the node's `orion/boards` lists it; the key is the board's. The
    /// node passes the connection on as it is, and the session is the board's end to end.
    Through {
        /// The node in between: `host:port`, as in [`Address::Network`].
        host: String,
        /// The board's name, as the node lists it.
        board: String,
        /// The key the board must prove it holds.
        key: Option<[u8; 32]>,
    },
    /// A comm core at the other end of a serial line: `serial:<path>[@baud][#key]`.
    Serial {
        /// The port.
        path: PathBuf,
        /// Bits per second.
        baud: u32,
        /// The key the board must prove it holds, on a signed session.
        key: Option<[u8; 32]>,
    },
}

impl Default for Address {
    fn default() -> Self {
        Self::Local(PathBuf::from(DEFAULT_SOCKET))
    }
}

fn key_from_hex(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut key = [0_u8; 32];
    for (byte, pair) in key.iter_mut().zip(text.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(key)
}

impl FromStr for Address {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let text = text.trim();
        if let Some(rest) = text.strip_prefix("orion+tcp://") {
            let (host, key) = match rest.split_once('#') {
                Some((host, key)) => (
                    host,
                    Some(key_from_hex(key).ok_or("the key after # is not 64 hex digits")?),
                ),
                None => (rest, None),
            };
            // A board behind the node: the one name after the first `/`.
            let (host, board) = match host.split_once('/') {
                Some((host, board)) => {
                    let board = board.trim_end_matches('/');
                    if board.is_empty() || board.contains('/') || board.len() > 63 {
                        return Err(
                            "after the node's host, /<board> names one board, 1 to 63 bytes".into(),
                        );
                    }
                    (host, Some(board.to_owned()))
                }
                None => (host, None),
            };
            if host.is_empty() {
                return Err("orion+tcp:// needs a host".into());
            }
            // A port is the digits after the last colon, unless that colon is inside an IPv6
            // address in brackets.
            let has_port = host.rsplit_once(':').is_some_and(|(name, port)| {
                !name.ends_with(':') && !port.contains(']') && port.parse::<u16>().is_ok()
            });
            let host = if has_port {
                host.to_owned()
            } else {
                format!("{host}:{DEFAULT_PORT}")
            };
            if let Some(board) = board {
                return Ok(Self::Through { host, board, key });
            }
            return Ok(Self::Network { host, key });
        }
        if let Some(rest) = text.strip_prefix("serial:") {
            let (rest, key) = match rest.rsplit_once('#') {
                Some((rest, key)) => (
                    rest,
                    Some(key_from_hex(key).ok_or("the key after # is not 64 hex digits")?),
                ),
                None => (rest, None),
            };
            let (path, baud) = match rest.rsplit_once('@') {
                Some((path, baud)) => (
                    path,
                    baud.parse()
                        .map_err(|_| format!("{baud:?} is not a baud rate"))?,
                ),
                None => (rest, 115_200),
            };
            if path.is_empty() {
                return Err("serial: needs a port".into());
            }
            return Ok(Self::Serial {
                path: PathBuf::from(path),
                baud,
                key,
            });
        }
        let path = text.strip_prefix("unix:").unwrap_or(text);
        if path.starts_with('/') {
            return Ok(Self::Local(PathBuf::from(path)));
        }
        Err(format!(
            "{text:?} is not an address: a socket path, unix:<path>, orion+tcp://host[:port][/board] or serial:<path>[@baud]"
        ))
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(path) => write!(f, "unix:{}", path.display()),
            Self::Network { host, key: None } => write!(f, "orion+tcp://{host}"),
            Self::Network {
                host,
                key: Some(key),
            } => {
                write!(f, "orion+tcp://{host}#")?;
                key.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
            }
            Self::Through { host, board, key } => {
                write!(f, "orion+tcp://{host}/{board}")?;
                if let Some(key) = key {
                    f.write_str("#")?;
                    key.iter().try_for_each(|byte| write!(f, "{byte:02x}"))?;
                }
                Ok(())
            }
            Self::Serial { path, baud, key } => {
                write!(f, "serial:{}@{baud}", path.display())?;
                if let Some(key) = key {
                    f.write_str("#")?;
                    key.iter().try_for_each(|byte| write!(f, "{byte:02x}"))?;
                }
                Ok(())
            }
        }
    }
}

/// The addresses `host` is at: `host:port`, as [`Address::Network`] holds it. A scoped IPv6
/// address, `[fe80::2%eth0]:9200`, is at that address on the interface its zone names: by
/// name, or by number (`%12`) on every system.
///
/// # Errors
///
/// A name that is not found, or a zone that names no interface here.
pub fn socket_addrs(host: &str) -> io::Result<Vec<SocketAddr>> {
    match scoped(host) {
        Some((ip, zone, port)) => {
            let ip: Ipv6Addr = ip.parse().map_err(|_| unreadable())?;
            let port = port.parse().map_err(|_| unreadable())?;
            let scope = zone_index(zone)?;
            Ok(vec![SocketAddrV6::new(ip, port, 0, scope).into()])
        }
        None => Ok(host.to_socket_addrs()?.collect()),
    }
}

/// `[ip%zone]:port`, in its three parts, if `host` is written so.
fn scoped(host: &str) -> Option<(&str, &str, &str)> {
    let (inside, port) = host.strip_prefix('[')?.split_once("]:")?;
    let (ip, zone) = inside.split_once('%')?;
    Some((ip, zone, port))
}

fn unreadable() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "not an IPv6 address with its zone, as [fe80::2%eth0]:9200",
    )
}

/// The index of the interface `zone` names: its number as it is written, or the interface of
/// that name on this machine.
///
/// # Errors
///
/// No interface here has that name.
pub fn zone_index(zone: &str) -> io::Result<u32> {
    if let Ok(index) = zone.parse::<u32>() {
        return Ok(index);
    }
    by_name(zone)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "the zone names no network interface here",
        )
    })
}

/// The index of the interface named `zone`, asked of the kernel: none if there is no such
/// interface.
#[cfg(target_os = "linux")]
fn by_name(zone: &str) -> io::Result<Option<u32>> {
    use rustix::net::{AddressFamily, SocketType, netdevice};
    let probe = rustix::net::socket(AddressFamily::INET, SocketType::DGRAM, None)?;
    match netdevice::name_to_index(&probe, zone) {
        Ok(index) => Ok(Some(index)),
        Err(rustix::io::Errno::NODEV) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The index of the interface named `zone`, as the system lists it: none if there is no such
/// interface. Only an interface with an address is listed, and a link-local one is: an
/// interface that has none cannot reach a link-local address either.
#[cfg(not(target_os = "linux"))]
fn by_name(zone: &str) -> io::Result<Option<u32>> {
    let interfaces = if_addrs::get_if_addrs()?;
    Ok(interfaces
        .iter()
        .find(|interface| interface.name == zone)
        .and_then(|interface| interface.index))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_reads_back_as_it_is_written() {
        let key = "ab".repeat(32);
        for (written, shown) in [
            ("/run/orion/orion.sock", "unix:/run/orion/orion.sock"),
            ("unix:/tmp/o.sock", "unix:/tmp/o.sock"),
            ("orion+tcp://board.local", "orion+tcp://board.local:9200"),
            ("orion+tcp://10.0.0.2:9300", "orion+tcp://10.0.0.2:9300"),
            ("orion+tcp://[fe80::1]", "orion+tcp://[fe80::1]:9200"),
            (
                "orion+tcp://[fe80::1%eth0]",
                "orion+tcp://[fe80::1%eth0]:9200",
            ),
            ("orion+tcp://[fe80::1%12]:77", "orion+tcp://[fe80::1%12]:77"),
            (
                "orion+tcp://[2001:db8::2]:77",
                "orion+tcp://[2001:db8::2]:77",
            ),
            (
                "orion+tcp://172.27.0.1/sensor-e5",
                "orion+tcp://172.27.0.1:9200/sensor-e5",
            ),
            (
                "orion+tcp://[fe80::1%usb0]:77/cam/",
                "orion+tcp://[fe80::1%usb0]:77/cam",
            ),
            ("serial:/dev/ttyACM0", "serial:/dev/ttyACM0@115200"),
            ("serial:/dev/ttyUSB1@921600", "serial:/dev/ttyUSB1@921600"),
        ] {
            let address: Address = written.parse().expect(written);
            assert_eq!(address.to_string(), shown);
            assert_eq!(shown.parse::<Address>(), Ok(address));
        }
        let pinned: Address = format!("orion+tcp://board:1#{key}")
            .parse()
            .expect("pinned");
        assert_eq!(
            pinned,
            Address::Network {
                host: "board:1".into(),
                key: Some([0xAB; 32])
            }
        );
        assert_eq!(pinned.to_string(), format!("orion+tcp://board:1#{key}"));
        let behind: Address = format!("orion+tcp://controller/sensor#{key}")
            .parse()
            .expect("behind");
        assert_eq!(
            behind,
            Address::Through {
                host: "controller:9200".into(),
                board: "sensor".into(),
                key: Some([0xAB; 32])
            }
        );
        assert_eq!(
            behind.to_string(),
            format!("orion+tcp://controller:9200/sensor#{key}")
        );
        assert_eq!(Address::default().to_string(), "unix:/run/orion/orion.sock");
    }

    #[test]
    fn a_zone_by_number_is_read_on_every_system() {
        let at = socket_addrs("[fe80::2%12]:9200").expect("by number");
        assert_eq!(
            at,
            [SocketAddr::from(SocketAddrV6::new(
                "fe80::2".parse().expect("ip"),
                9200,
                0,
                12
            ))]
        );
        let unscoped = socket_addrs("[fe80::2]:9200").expect("no zone");
        std::assert_matches!(unscoped[..], [SocketAddr::V6(at)] if at.scope_id() == 0);
        assert!(socket_addrs("[fe80::zz%12]:9200").is_err());
    }

    #[test]
    fn a_zone_by_name_is_the_interface_of_that_name_here() {
        let named = if_addrs::get_if_addrs()
            .expect("interfaces")
            .into_iter()
            .find_map(|interface| Some((interface.index?, interface.name)));
        // A machine with no interface with an address has none to name.
        if let Some((index, name)) = named {
            assert_eq!(zone_index(&name).expect(&name), index);
            let at = socket_addrs(&format!("[fe80::2%{name}]:9")).expect("by name");
            std::assert_matches!(at[..], [SocketAddr::V6(at)] if at.scope_id() == index);
        }
        let error = zone_index("orion-no-such-interface").expect_err("none");
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn what_is_not_an_address_says_what_one_is() {
        for wrong in [
            "",
            "board.local",
            "orion+tcp://",
            "orion+tcp://board#abcd",
            "orion+tcp:///sensor",
            "orion+tcp://controller/",
            "orion+tcp://controller/a/b",
            "serial:",
            "serial:/dev/x@fast",
            "http://x",
        ] {
            assert!(wrong.parse::<Address>().is_err(), "{wrong:?}");
        }
        assert!(
            "relative/path"
                .parse::<Address>()
                .expect_err("refused")
                .contains("orion+tcp://")
        );
    }
}
