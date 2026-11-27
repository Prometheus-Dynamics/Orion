//! `no_std` `embedded-io` and `embedded-io-async` zero-copy pump/adapter helpers for
//! [`SocketDevice`].
//!
//! Reads directly into [`SocketDevice`]'s internal prefix and frame buffers and writes directly
//! from [`Link`]'s queued frame slice — zero stack bounce buffer, zero double-copy, and zero
//! heap allocation.

use core::fmt;

use crate::SocketError;

#[cfg(feature = "embedded-io-async")]
mod asynchronous;
#[cfg(feature = "embedded-io")]
mod blocking;

#[cfg(feature = "embedded-io-async")]
pub use asynchronous::AsyncSocketPort;
#[cfg(feature = "embedded-io")]
pub use blocking::SocketPort;

/// Maximum RX iterations per `pump_until_idle` call so a peer flood cannot starve the main loop.
#[cfg(feature = "embedded-io")]
pub(super) const MAX_IDLE_ROUNDS: usize = 32;

/// Error returned by [`SocketDevice`] / [`SocketPort`] / [`AsyncSocketPort`] I/O helpers.
///
/// On any variant, the caller should close and reconnect the underlying TCP socket and call
/// `reset()` (or `replace_socket(...)`) before continuing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SocketIoError<E> {
    /// The underlying socket returned an I/O error.
    Io(E),
    /// The peer closed the connection (`read` returned 0 bytes).
    Closed,
    /// An unrecoverable preamble or length-prefix error on the wire.
    Protocol(SocketError),
}

impl<E: fmt::Display> fmt::Display for SocketIoError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "socket I/O error: {error}"),
            Self::Closed => f.write_str("socket closed by peer"),
            Self::Protocol(SocketError::PreambleRefused(status)) => {
                write!(f, "orion+tcp plain preamble refused (status {status})")
            }
            Self::Protocol(SocketError::TooLarge { len, max }) => {
                write!(f, "frame of {len} bytes exceeds RX buffer limit {max}")
            }
        }
    }
}

impl<E: fmt::Debug + fmt::Display> core::error::Error for SocketIoError<E> {}
