//! A way in that cannot open yet: tried again, with the rest of the comm core running.

use std::fmt::Display;
use std::io;
use std::net::{Ipv6Addr, SocketAddr};
use std::time::Duration;

/// How often a way in that cannot open is tried again: `first`, doubling to `most`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retry {
    /// The first wait.
    pub first: Duration,
    /// The longest wait.
    pub most: Duration,
}

impl Default for Retry {
    /// 5 seconds, then 10.
    fn default() -> Self {
        Self {
            first: Duration::from_secs(5),
            most: Duration::from_secs(10),
        }
    }
}

/// Whether `error`, from opening a listening socket, is one that may clear by itself: the
/// address is taken or not on this machine yet, the interface is not there yet, or a port
/// that needs a capability. Anything else, such as settings that cannot work, is not.
#[must_use]
pub fn may_clear(error: &io::Error) -> bool {
    // ENODEV: an interface named for the socket that is not there.
    const NO_DEVICE: i32 = 19;
    matches!(
        error.kind(),
        io::ErrorKind::AddrInUse
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::PermissionDenied
    ) || error.raw_os_error() == Some(NO_DEVICE)
}

/// Where a way in at `addr` listens beside it: every IPv6 address (`[::]`) at `port`, when
/// `addr` is every IPv4 address (`0.0.0.0`). A host that hears a board only at its link-local
/// IPv6 address, on a cable with no DHCP, reaches it there. Any other address is listened on
/// alone, as it was given.
#[must_use]
pub fn beside_on_ipv6(addr: SocketAddr, port: u16) -> Option<SocketAddr> {
    match addr {
        SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
            Some(SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)))
        }
        _ => None,
    }
}

/// Whether `error`, from making a socket, is a machine with no IPv6 at all: the way in beside
/// `0.0.0.0` is then left out, and said so.
#[must_use]
pub fn no_ipv6(error: &io::Error) -> bool {
    // EAFNOSUPPORT: a kernel built, or booted, without IPv6.
    const NO_FAMILY: i32 = 97;
    error.raw_os_error() == Some(NO_FAMILY)
}

/// Says once that `way` is not listened on at `at`, beside `0.0.0.0`: this machine has no IPv6.
pub fn left_out(way: &str, at: SocketAddr) {
    tracing::info!("{way}: no IPv6 on this machine: {at} left out");
}

/// Opens `way` at `at` with `open`, waiting as `retry` says between tries until it opens. Says
/// so once when it cannot, and once when it opens after that.
///
/// `open` is a closure that gives a future, not an async closure: the future of an async
/// closure held across an `.await` is not seen to be `Send` for every lifetime, and a way in
/// that is tried again in a task of its own needs it to be.
pub async fn open_retrying<T, F: Future<Output = io::Result<T>>>(
    way: &str,
    at: &(dyn Display + Sync),
    retry: Retry,
    mut open: impl FnMut() -> F,
) -> T {
    let mut tries = Tries {
        way,
        at,
        retry,
        wait: retry.first,
        warned: false,
    };
    loop {
        match open().await {
            Ok(opened) => {
                tries.opened();
                return opened;
            }
            Err(error) => tries.failed(&error).await,
        }
    }
}

/// The waiting and the words of [`open_retrying`], kept out of it so that each kind of way in
/// does not carry its own copy.
struct Tries<'a> {
    way: &'a str,
    at: &'a (dyn Display + Sync),
    retry: Retry,
    wait: Duration,
    warned: bool,
}

impl Tries<'_> {
    fn opened(&self) {
        if self.warned {
            tracing::info!("{} is open on {}", self.way, self.at);
        }
    }

    async fn failed(&mut self, error: &io::Error) {
        if !self.warned {
            tracing::warn!(
                "{} cannot open on {}: {error}; trying again every {}-{} s, and the rest of the \
                 comm core runs meanwhile",
                self.way,
                self.at,
                self.retry.first.as_secs(),
                self.retry.most.as_secs()
            );
            self.warned = true;
        }
        tokio::time::sleep(self.wait).await;
        self.wait = (self.wait * 2).min(self.retry.most);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_may_clear_by_itself_is_tried_again() {
        for kind in [
            io::ErrorKind::AddrInUse,
            io::ErrorKind::AddrNotAvailable,
            io::ErrorKind::PermissionDenied,
        ] {
            assert!(may_clear(&io::Error::from(kind)), "{kind:?}");
        }
        assert!(may_clear(&io::Error::from_raw_os_error(19)), "ENODEV");
        for kind in [
            io::ErrorKind::Other,
            io::ErrorKind::InvalidInput,
            io::ErrorKind::NotFound,
        ] {
            assert!(!may_clear(&io::Error::from(kind)), "{kind:?}");
        }
        assert!(!may_clear(&io::Error::from_raw_os_error(22)), "EINVAL");
    }
}
