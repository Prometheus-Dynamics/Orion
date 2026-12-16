//! What a carrier gives the server: connections that move whole frames.

use std::future::Future;
use std::io;

use orion_check::Principal;
use orion_msg_session::Roles;

use crate::fd::{FdSet, OwnedFd};

/// The reading half of a connection.
pub trait FrameRead {
    /// Reads one whole frame (header to CRC, without any framing the carrier adds) into `buf`
    /// and returns its length, with any descriptors that came with it in `fds`. `None` when the
    /// other side has closed.
    ///
    /// A frame longer than `buf` is an error: the carrier must refuse it without buffering it.
    /// The future may be dropped only when the connection is being closed.
    fn recv(
        &mut self,
        buf: &mut [u8],
        fds: &mut FdSet,
    ) -> impl Future<Output = io::Result<Option<usize>>>;

    /// Whether frames returned by [`FrameRead::recv`] have already passed wire CRC-32C
    /// validation inside the carrier. When `true`, the server skips a redundant second CRC pass.
    fn validates_frames(&self) -> bool {
        false
    }
}

/// The writing half of a connection.
pub trait FrameWrite {
    /// Sends one whole frame, with `fds` attached if the carrier can pass descriptors.
    fn send(&mut self, frame: &[u8], fds: &[OwnedFd]) -> impl Future<Output = io::Result<()>>;

    /// Sends one whole frame, with `more` indicating whether another frame is already waiting
    /// immediately behind it in the session's outbox. Buffered carriers (such as TCP) coalesce
    /// frames while `more` is `true` and flush when `more` is `false` or their buffer fills.
    fn send_more(
        &mut self,
        frame: &[u8],
        fds: &[OwnedFd],
        _more: bool,
    ) -> impl Future<Output = io::Result<()>> {
        self.send(frame, fds)
    }
}

/// One connection, before it has said hello.
pub trait Connection {
    /// Its reading half.
    type Read: FrameRead + 'static;
    /// Its writing half.
    type Write: FrameWrite + 'static;

    /// Who the carrier knows the other end to be: socket credentials, a verified key, a link's
    /// device. `Anonymous` if it knows nothing.
    fn principal(&self) -> Principal;

    /// The roles a connection on this carrier may ask for.
    fn offers(&self) -> Roles;

    /// Whether descriptors can travel with frames.
    fn passes_descriptors(&self) -> bool;

    /// Whether the other end is a program on this board, over a socket that says so the
    /// moment every holder of it has closed it. Such a session is not ended for being quiet:
    /// a hang-up, the write deadline or a damaged frame end it. Anything else (a network, a
    /// link) can lose the other end without a word, and is ended at the idle deadline.
    ///
    /// No default: a type that wraps another connection says what its inner one says, and
    /// the compiler is what makes sure it does.
    fn local(&self) -> bool;

    /// The largest frame the carrier can take to the other end, if it has a limit of its own:
    /// a link's. A session on it is never sent a larger one; an answer that would be is
    /// refused instead, so the caller hears why. `None` for a carrier that takes any frame
    /// the server sends. No default, for the reason [`Connection::local`] has none.
    fn max_frame(&self) -> Option<u32>;

    /// Splits into the two halves, which are driven by separate tasks.
    fn split(self) -> (Self::Read, Self::Write);
}

/// A source of connections.
pub trait Carrier {
    /// What it accepts.
    type Connection: Connection + 'static;

    /// Waits for the next connection. An error is retried: a carrier is a way in, and ways in
    /// never give up.
    fn accept(&mut self) -> impl Future<Output = io::Result<Self::Connection>>;
}
