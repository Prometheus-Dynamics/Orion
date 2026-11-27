//! `no_std` `embedded-io` and `embedded-io-async` zero-copy pump/adapter helpers for
//! [`SocketDevice`].
//!
//! Reads directly into [`SocketDevice`]'s internal prefix and frame buffers and writes directly
//! from [`Link`]'s queued frame slice — zero stack bounce buffer, zero double-copy, and zero
//! heap allocation.

use core::fmt;

use orion_wire::FrameView;
use orion_wire::socket::LENGTH_LEN;

use crate::socket::{RxTarget, TxPhase};
use crate::{DeviceConfig, Event, Link, PLAIN_PREAMBLE, SocketDevice, SocketError};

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

#[cfg(feature = "embedded-io")]
mod blocking {
    use embedded_io::{Read, ReadReady, Write};

    use super::{
        DeviceConfig, Event, FrameView, LENGTH_LEN, Link, PLAIN_PREAMBLE, RxTarget, SocketDevice,
        SocketIoError, TxPhase,
    };

    impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
        /// Reads all currently-ready bytes directly into this device's internal prefix and
        /// frame buffers (zero stack bounce buffer, zero double-copy), dispatching complete
        /// non-session frames to `up`.
        ///
        /// Never blocks waiting for data when `reader.read_ready()` is `false`. Returns
        /// [`SocketIoError::Closed`] if `read` reports EOF (`0` bytes).
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub fn pump_read<R>(
            &mut self,
            reader: &mut R,
            mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<R::Error>>
        where
            R: Read + ReadReady,
        {
            let mut total = 0;
            while reader.read_ready().map_err(SocketIoError::Io)? {
                match self.next_rx_target().map_err(SocketIoError::Protocol)? {
                    RxTarget::Preamble => {
                        let mut status = [0_u8; 1];
                        let n = reader.read(&mut status).map_err(SocketIoError::Io)?;
                        if n == 0 {
                            return Err(SocketIoError::Closed);
                        }
                        total += n;
                        self.finish_rx_preamble(status[0])
                            .map_err(SocketIoError::Protocol)?;
                    }
                    RxTarget::Prefix(dst) => {
                        let n = reader.read(dst).map_err(SocketIoError::Io)?;
                        if n == 0 {
                            return Err(SocketIoError::Closed);
                        }
                        total += n;
                        self.finish_rx_prefix(n).map_err(SocketIoError::Protocol)?;
                    }
                    RxTarget::Body(dst) => {
                        let n = reader.read(dst).map_err(SocketIoError::Io)?;
                        if n == 0 {
                            return Err(SocketIoError::Closed);
                        }
                        total += n;
                        self.finish_rx_body(n, &mut up);
                    }
                }
            }
            Ok(total)
        }

        /// Writes all queued preamble and frame bytes directly from this device's internal
        /// buffers to `writer` (zero stack bounce buffer, zero double-copy) and flushes it.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub fn pump_write<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
        where
            W: Write,
        {
            match self.tx_phase() {
                TxPhase::Blocked => Ok(0),
                TxPhase::Preamble(sent) => {
                    let rest = PLAIN_PREAMBLE.get(sent..).unwrap_or_default();
                    writer.write_all(rest)?;
                    writer.flush()?;
                    self.mark_preamble_sent();
                    Ok(rest.len())
                }
                TxPhase::Frames => {
                    let mut total = 0;
                    while let Some((own, prefix, body, at)) = self.link.socket_tx_slices() {
                        if at < LENGTH_LEN {
                            let head = prefix.get(at..LENGTH_LEN).unwrap_or_default();
                            writer.write_all(head)?;
                            writer.write_all(body)?;
                            total += head.len() + body.len();
                        } else {
                            let rest = body.get(at - LENGTH_LEN..).unwrap_or_default();
                            writer.write_all(rest)?;
                            total += rest.len();
                        }
                        self.link.socket_tx_done(own);
                    }
                    if total > 0 {
                        writer.flush()?;
                    }
                    Ok(total)
                }
            }
        }

        /// Polls the session and `on_poll` at `now_ms`, then writes all queued preamble and frame
        /// bytes directly to `writer` and flushes it.
        ///
        /// Pair with [`SocketDevice::pump_read`] in a main loop so read-side and poll-side
        /// closures can borrow the same firmware state without conflicting mutable borrows.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub fn poll_and_write<W>(
            &mut self,
            writer: &mut W,
            now_ms: u32,
            mut on_poll: impl FnMut(&mut Link<TX>, u32),
        ) -> Result<usize, W::Error>
        where
            W: Write,
        {
            self.link.poll(now_ms);
            on_poll(&mut self.link, now_ms);
            self.pump_write(writer)
        }
    }

    /// A [`SocketDevice`] paired with a blocking `embedded-io` socket.
    ///
    /// Reads and writes directly from/to [`SocketDevice`]'s buffers with zero stack bounce
    /// buffer and zero double-copy.
    #[derive(Debug)]
    pub struct SocketPort<S, const RX: usize, const TX: usize> {
        socket: S,
        device: SocketDevice<RX, TX>,
    }

    impl<S, const RX: usize, const TX: usize> SocketPort<S, RX, TX> {
        /// A port on a raw `[u32 LE len][frame]` socket, with no preamble.
        #[must_use]
        pub const fn new(socket: S, config: DeviceConfig) -> Self {
            Self {
                socket,
                device: SocketDevice::new(config),
            }
        }

        /// A port speaking plain `orion+tcp` (`"ORTC\0\x01"` preamble + `[0x00]` status, then
        /// length-prefixed frames).
        #[must_use]
        pub const fn orion_tcp(socket: S, config: DeviceConfig) -> Self {
            Self {
                socket,
                device: SocketDevice::orion_tcp(config),
            }
        }

        /// Convenience constructor for a plain `orion+tcp` client asking for `Roles::CLIENT`.
        #[must_use]
        pub const fn client(socket: S, name: &'static str) -> Self {
            Self::orion_tcp(socket, DeviceConfig::client(name))
        }

        /// Resets receive/preamble buffers and session state for a reconnected socket.
        pub fn reset(&mut self) {
            self.device.reset();
        }

        /// Replaces the underlying socket with a newly connected one and resets session/preamble
        /// state, returning the previous socket.
        pub fn replace_socket(&mut self, socket: S) -> S {
            self.device.reset();
            core::mem::replace(&mut self.socket, socket)
        }

        /// The next session event the firmware should know of.
        pub fn next_event(&mut self) -> Option<Event> {
            self.device.link.next_event()
        }

        /// The session link, to publish samples or finish actions outside poll callbacks.
        pub fn link(&mut self) -> &mut Link<TX> {
            &mut self.device.link
        }

        /// The underlying [`SocketDevice`].
        #[must_use]
        pub const fn device(&self) -> &SocketDevice<RX, TX> {
            &self.device
        }

        /// Mutable access to the underlying [`SocketDevice`].
        pub fn device_mut(&mut self) -> &mut SocketDevice<RX, TX> {
            &mut self.device
        }

        /// Mutable access to the underlying socket.
        pub fn socket_mut(&mut self) -> &mut S {
            &mut self.socket
        }

        /// Consumes the port and returns the underlying socket.
        pub fn into_inner(self) -> S {
            self.socket
        }
    }

    impl<S: Read + ReadReady, const RX: usize, const TX: usize> SocketPort<S, RX, TX> {
        /// Reads all currently-ready bytes directly from the socket and dispatches any complete
        /// non-session frames to `on_frame`. Never blocks when no bytes are ready.
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub fn pump_read(
            &mut self,
            on_frame: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<S::Error>> {
            self.device.pump_read(&mut self.socket, on_frame)
        }
    }

    impl<S: Write, const RX: usize, const TX: usize> SocketPort<S, RX, TX> {
        /// Flushes all queued outbound preamble and frame bytes directly to the socket.
        ///
        /// # Errors
        ///
        /// Any error returned by the socket.
        pub fn pump_write(&mut self) -> Result<usize, S::Error> {
            self.device.pump_write(&mut self.socket)
        }

        /// Polls the session and `on_poll` at `now_ms`, then flushes all queued outbound bytes.
        ///
        /// # Errors
        ///
        /// Any error returned by the socket.
        pub fn poll_and_write(
            &mut self,
            now_ms: u32,
            on_poll: impl FnMut(&mut Link<TX>, u32),
        ) -> Result<usize, S::Error> {
            self.device
                .poll_and_write(&mut self.socket, now_ms, on_poll)
        }
    }
}

#[cfg(feature = "embedded-io-async")]
mod asynchronous {
    use embedded_io_async::{Read, Write};

    use super::{
        DeviceConfig, Event, FrameView, LENGTH_LEN, Link, PLAIN_PREAMBLE, RxTarget, SocketDevice,
        SocketIoError, TxPhase,
    };

    impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
        /// Awaits one direct read into this device's internal prefix or frame buffer (zero stack
        /// bounce buffer, zero double-copy) and dispatches any completed non-session frame to `up`.
        ///
        /// Cancel-safe whenever `reader.read` is cancel-safe, so callers can `select` it against
        /// a periodic poll timer. Returns [`SocketIoError::Closed`] on EOF (`0` bytes).
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub async fn read_once_async<R>(
            &mut self,
            reader: &mut R,
            mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<R::Error>>
        where
            R: Read,
        {
            match self.next_rx_target().map_err(SocketIoError::Protocol)? {
                RxTarget::Preamble => {
                    let mut status = [0_u8; 1];
                    let n = reader.read(&mut status).await.map_err(SocketIoError::Io)?;
                    if n == 0 {
                        return Err(SocketIoError::Closed);
                    }
                    self.finish_rx_preamble(status[0])
                        .map_err(SocketIoError::Protocol)?;
                    Ok(n)
                }
                RxTarget::Prefix(dst) => {
                    let n = reader.read(dst).await.map_err(SocketIoError::Io)?;
                    if n == 0 {
                        return Err(SocketIoError::Closed);
                    }
                    self.finish_rx_prefix(n).map_err(SocketIoError::Protocol)?;
                    Ok(n)
                }
                RxTarget::Body(dst) => {
                    let n = reader.read(dst).await.map_err(SocketIoError::Io)?;
                    if n == 0 {
                        return Err(SocketIoError::Closed);
                    }
                    self.finish_rx_body(n, &mut up);
                    Ok(n)
                }
            }
        }

        /// Writes all queued preamble and frame bytes directly from this device's internal
        /// buffers to `writer` (zero stack bounce buffer, zero double-copy) and flushes it.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub async fn flush_tx_async<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
        where
            W: Write,
        {
            match self.tx_phase() {
                TxPhase::Blocked => Ok(0),
                TxPhase::Preamble(sent) => {
                    let rest = PLAIN_PREAMBLE.get(sent..).unwrap_or_default();
                    writer.write_all(rest).await?;
                    writer.flush().await?;
                    self.mark_preamble_sent();
                    Ok(rest.len())
                }
                TxPhase::Frames => {
                    let mut total = 0;
                    while let Some((own, prefix, body, at)) = self.link.socket_tx_slices() {
                        if at < LENGTH_LEN {
                            let head = prefix.get(at..LENGTH_LEN).unwrap_or_default();
                            writer.write_all(head).await?;
                            writer.write_all(body).await?;
                            total += head.len() + body.len();
                        } else {
                            let rest = body.get(at - LENGTH_LEN..).unwrap_or_default();
                            writer.write_all(rest).await?;
                            total += rest.len();
                        }
                        self.link.socket_tx_done(own);
                    }
                    if total > 0 {
                        writer.flush().await?;
                    }
                    Ok(total)
                }
            }
        }
    }

    /// A [`SocketDevice`] paired with an `embedded-io-async` socket (for example an async TCP
    /// socket in a `no_std` executor).
    #[derive(Debug)]
    pub struct AsyncSocketPort<S, const RX: usize, const TX: usize> {
        socket: S,
        device: SocketDevice<RX, TX>,
    }

    impl<S, const RX: usize, const TX: usize> AsyncSocketPort<S, RX, TX> {
        /// A port on a raw `[u32 LE len][frame]` async socket, with no preamble.
        #[must_use]
        pub const fn new(socket: S, config: DeviceConfig) -> Self {
            Self {
                socket,
                device: SocketDevice::new(config),
            }
        }

        /// A port speaking plain `orion+tcp` (`"ORTC\0\x01"` preamble + `[0x00]` status, then
        /// length-prefixed frames).
        #[must_use]
        pub const fn orion_tcp(socket: S, config: DeviceConfig) -> Self {
            Self {
                socket,
                device: SocketDevice::orion_tcp(config),
            }
        }

        /// Convenience constructor for a plain `orion+tcp` client asking for `Roles::CLIENT`.
        #[must_use]
        pub const fn client(socket: S, name: &'static str) -> Self {
            Self::orion_tcp(socket, DeviceConfig::client(name))
        }

        /// Resets receive/preamble buffers and session state for a reconnected socket.
        pub fn reset(&mut self) {
            self.device.reset();
        }

        /// Replaces the underlying socket with a newly connected one and resets session/preamble
        /// state, returning the previous socket.
        pub fn replace_socket(&mut self, socket: S) -> S {
            self.device.reset();
            core::mem::replace(&mut self.socket, socket)
        }

        /// The next session event the firmware should know of.
        pub fn next_event(&mut self) -> Option<Event> {
            self.device.link.next_event()
        }

        /// The session link.
        pub fn link(&mut self) -> &mut Link<TX> {
            &mut self.device.link
        }

        /// The underlying [`SocketDevice`].
        #[must_use]
        pub const fn device(&self) -> &SocketDevice<RX, TX> {
            &self.device
        }

        /// Mutable access to the underlying [`SocketDevice`].
        pub fn device_mut(&mut self) -> &mut SocketDevice<RX, TX> {
            &mut self.device
        }

        /// Mutable access to the underlying socket.
        pub fn socket_mut(&mut self) -> &mut S {
            &mut self.socket
        }

        /// Consumes the port and returns the underlying socket.
        pub fn into_inner(self) -> S {
            self.socket
        }
    }

    impl<S: Read + Write, const RX: usize, const TX: usize> AsyncSocketPort<S, RX, TX> {
        /// Awaits one direct read from the socket and dispatches any complete non-session frame
        /// to `up`.
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub async fn read_once(
            &mut self,
            up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<S::Error>> {
            self.device.read_once_async(&mut self.socket, up).await
        }

        /// Flushes all queued outbound preamble and frame bytes directly to the socket.
        ///
        /// # Errors
        ///
        /// Any error returned by the socket.
        pub async fn flush_tx(&mut self) -> Result<usize, S::Error> {
            self.device.flush_tx_async(&mut self.socket).await
        }

        /// Polls the session and `on_poll` at `now_ms`, then flushes all queued outbound bytes.
        ///
        /// # Errors
        ///
        /// Any error returned by the socket.
        pub async fn poll_and_flush(
            &mut self,
            now_ms: u32,
            mut on_poll: impl FnMut(&mut Link<TX>, u32),
        ) -> Result<usize, S::Error> {
            self.device.link.poll(now_ms);
            on_poll(&mut self.device.link, now_ms);
            self.flush_tx().await
        }
    }
}

#[cfg(feature = "embedded-io-async")]
pub use asynchronous::AsyncSocketPort;
#[cfg(feature = "embedded-io")]
pub use blocking::SocketPort;
