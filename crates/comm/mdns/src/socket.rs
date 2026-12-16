//! The sockets on each interface, and which interfaces there are.
//!
//! An interface with an IPv4 address has an IPv4 socket, in the group `224.0.0.251`; one with an
//! IPv6 address, its link-local one too, has an IPv6 socket, in `ff02::fb`. So a link with no
//! IPv4 at all, as a direct cable with no DHCP has, is answered and browsed on all the same.
//! Each socket takes port 5353 with others (the board may run another responder), joins its
//! group on its interface by index, sends to the group through it, and is kept to it by name,
//! so it hears only what came in on it. An interface that goes, or is made again under its
//! name with another index, or gains or loses its addresses of a family, is seen at the next
//! look and its sockets opened again.

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use rustix::net::{AddressFamily, SocketType, ipproto, sockopt};
use tokio::net::UdpSocket;

use crate::respond::{Interface, PORT};

/// The mDNS group, IPv4.
pub const GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
/// The mDNS group, IPv6: on the link only.
pub const GROUP_V6: Ipv6Addr = Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 0xfb);

/// The interfaces that are up, not loopback, with an address: of those `only` names, if it
/// names any. Link-local IPv6 addresses are among them, in every build: this crate turns on
/// `if-addrs`' `link-local` itself, so what the board announces does not hang on what else is
/// built with it.
///
/// # Errors
///
/// If they could not be read.
pub fn interfaces(only: &[String]) -> io::Result<Vec<Interface>> {
    let mut seen: Vec<Interface> = Vec::new();
    for each in if_addrs::get_if_addrs()? {
        let Some(index) = each.index else { continue };
        if each.is_loopback()
            || each.oper_status == if_addrs::IfOperStatus::Down
            || (!only.is_empty() && !only.contains(&each.name))
        {
            continue;
        }
        let at = match seen
            .iter()
            .position(|s| s.index == index && s.name == each.name)
        {
            Some(at) => at,
            None => {
                seen.push(Interface {
                    name: each.name.clone(),
                    index,
                    v4: Vec::new(),
                    v6: Vec::new(),
                });
                seen.len() - 1
            }
        };
        match each.ip() {
            std::net::IpAddr::V4(ip) => seen[at].v4.push(ip),
            std::net::IpAddr::V6(ip) => seen[at].v6.push(ip),
        }
    }
    seen.retain(|interface| !interface.v4.is_empty() || !interface.v6.is_empty());
    Ok(seen)
}

/// An IPv4 socket on interface `name`, whose index is `index`.
///
/// # Errors
///
/// What making it failed with.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "android")),
    allow(unused_variables)
)]
pub fn open(name: &str, index: u32) -> io::Result<UdpSocket> {
    let fd = rustix::net::socket(AddressFamily::INET, SocketType::DGRAM, Some(ipproto::UDP))?;
    sockopt::set_socket_reuseaddr(&fd, true)?;
    #[cfg(not(windows))]
    sockopt::set_socket_reuseport(&fd, true)?;
    rustix::net::bind(&fd, &SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, PORT))?;
    #[cfg(not(windows))]
    {
        sockopt::set_ip_add_membership_with_ifindex(&fd, &GROUP, &Ipv4Addr::UNSPECIFIED, index)?;
        sockopt::set_ip_multicast_if_with_ifindex(&fd, &GROUP, &Ipv4Addr::UNSPECIFIED, index)?;
    }
    #[cfg(windows)]
    {
        // Winsock selects an interface by index when given 0.0.0.<ifindex> in network byte order.
        let iface = Ipv4Addr::from(index);
        sockopt::set_ip_add_membership(&fd, &GROUP, &iface)?;
        sockopt::set_ip_multicast_if(&fd, &iface)?;
    }
    // RFC 6762 §11: 255, so a receiver can tell it came from the link.
    sockopt::set_ip_multicast_ttl(&fd, 255)?;
    sockopt::set_ip_multicast_loop(&fd, true)?;
    let socket = std::net::UdpSocket::from(fd);
    socket.set_nonblocking(true)?;
    let socket = UdpSocket::from_std(socket)?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket.bind_device(Some(name.as_bytes()))?;
    Ok(socket)
}

/// An IPv6 socket on interface `name`, whose index is `index`: IPv6 alone, in `ff02::fb` there.
///
/// # Errors
///
/// What making it failed with.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "android")),
    allow(unused_variables)
)]
pub fn open_v6(name: &str, index: u32) -> io::Result<UdpSocket> {
    let fd = rustix::net::socket(AddressFamily::INET6, SocketType::DGRAM, Some(ipproto::UDP))?;
    sockopt::set_ipv6_v6only(&fd, true)?;
    sockopt::set_socket_reuseaddr(&fd, true)?;
    #[cfg(not(windows))]
    sockopt::set_socket_reuseport(&fd, true)?;
    rustix::net::bind(&fd, &SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, PORT, 0, 0))?;
    sockopt::set_ipv6_add_membership(&fd, &GROUP_V6, index)?;
    sockopt::set_ipv6_multicast_if(&fd, index)?;
    // RFC 6762 §11: 255, so a receiver can tell it came from the link.
    sockopt::set_ipv6_multicast_hops(&fd, 255)?;
    sockopt::set_ipv6_multicast_loop(&fd, true)?;
    let socket = std::net::UdpSocket::from(fd);
    socket.set_nonblocking(true)?;
    let socket = UdpSocket::from_std(socket)?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket.bind_device(Some(name.as_bytes()))?;
    Ok(socket)
}

/// Where a message to the group goes, IPv4.
#[must_use]
pub fn group() -> SocketAddr {
    SocketAddr::V4(SocketAddrV4::new(GROUP, PORT))
}

/// Where a message to the group goes, IPv6, through the interface whose index is `index`.
#[must_use]
pub fn group_v6(index: u32) -> SocketAddr {
    SocketAddr::V6(SocketAddrV6::new(GROUP_V6, PORT, 0, index))
}

/// `to`, an address heard on the interface whose index is `index`: a link-local IPv6 one with
/// no scope is given that interface's, or it could not be reached.
#[must_use]
pub fn scoped(to: SocketAddr, index: u32) -> SocketAddr {
    match to {
        SocketAddr::V6(v6) if v6.ip().is_unicast_link_local() && v6.scope_id() == 0 => {
            SocketAddr::V6(SocketAddrV6::new(*v6.ip(), v6.port(), v6.flowinfo(), index))
        }
        other => other,
    }
}
