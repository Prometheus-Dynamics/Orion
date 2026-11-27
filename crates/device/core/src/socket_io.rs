//! `no_std` `embedded-io` and `embedded-io-async` pump/adapter helpers for [`SocketDevice`].
//!
//! Mirrors the `UartPort` pattern for byte-stream TCP sockets (`smoltcp`, `embassy-net`, or any
//! `embedded-io` / `embedded-io-async` socket): reads available bytes into [`SocketDevice`],
//! drives [`Link::poll`] and upper-layer polling, and flushes pending preamble and framed bytes
//! back out to the socket without heap allocation.

use core::fmt;

use orion_wire::FrameView;

use crate::{DeviceConfig, Event, Link, SocketDevice, SocketError};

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

    use super::{DeviceConfig, Event, FrameView, Link, SocketDevice, SocketIoError};

    /// Default stack chunk size (bytes) moved per socket read/write call.
    const DEFAULT_CHUNK: usize = 64;

    impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
        /// Reads all currently-ready bytes from `reader` and feeds them into
        /// [`SocketDevice::receive`], returning the total number of bytes read.
        ///
        /// Never blocks waiting for data when `reader.read_ready()` is `false`. Returns
        /// [`SocketIoError::Closed`] if `read` reports EOF (`0` bytes).
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub fn pump_read<R, const BUF: usize>(
            &mut self,
            reader: &mut R,
            mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<R::Error>>
        where
            R: Read + ReadReady,
        {
            let mut total = 0;
            let mut buf = [0_u8; BUF];
            while reader.read_ready().map_err(SocketIoError::Io)? {
                let n = reader.read(&mut buf).map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                total += n;
                self.receive(buf.get(..n).unwrap_or_default(), &mut up)
                    .map_err(SocketIoError::Protocol)?;
            }
            Ok(total)
        }

        /// Writes all queued preamble and frame bytes from [`SocketDevice::transmit`] to `writer`
        /// and flushes it, returning the total number of bytes written.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub fn pump_write<W, const BUF: usize>(&mut self, writer: &mut W) -> Result<usize, W::Error>
        where
            W: Write,
        {
            let mut total = 0;
            let mut buf = [0_u8; BUF];
            loop {
                let n = self.transmit(&mut buf);
                if n == 0 {
                    break;
                }
                writer.write_all(buf.get(..n).unwrap_or_default())?;
                total += n;
            }
            if total > 0 {
                writer.flush()?;
            }
            Ok(total)
        }

        /// Polls the session and `on_poll` at `now_ms`, then writes all queued preamble and frame
        /// bytes to `writer` and flushes it.
        ///
        /// Pair with [`SocketDevice::pump_read`] in a main loop so read-side and poll-side
        /// closures can borrow the same firmware state without conflicting mutable borrows.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub fn poll_and_write<W, const BUF: usize>(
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
            self.pump_write::<W, BUF>(writer)
        }
    }

    /// A [`SocketDevice`] paired with a blocking `embedded-io` socket.
    ///
    /// Mirrors `UartPort` for TCP/Wi-Fi/Ethernet sockets implementing
    /// `embedded_io::{Read, ReadReady, Write}`.
    #[derive(Debug)]
    pub struct SocketPort<S, const RX: usize, const TX: usize, const CHUNK: usize = DEFAULT_CHUNK> {
        socket: S,
        device: SocketDevice<RX, TX>,
    }

    impl<S, const RX: usize, const TX: usize, const CHUNK: usize> SocketPort<S, RX, TX, CHUNK> {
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

    impl<S: Read + ReadReady, const RX: usize, const TX: usize, const CHUNK: usize>
        SocketPort<S, RX, TX, CHUNK>
    {
        /// Reads all currently-ready bytes from the socket and dispatches any complete
        /// non-session frames to `on_frame`. Never blocks when no bytes are ready.
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub fn pump_read(
            &mut self,
            on_frame: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<S::Error>> {
            self.device
                .pump_read::<S, CHUNK>(&mut self.socket, on_frame)
        }
    }

    impl<S: Write, const RX: usize, const TX: usize, const CHUNK: usize> SocketPort<S, RX, TX, CHUNK> {
        /// Flushes all queued outbound preamble and frame bytes to the socket.
        ///
        /// # Errors
        ///
        /// Any error returned by the socket.
        pub fn pump_write(&mut self) -> Result<usize, S::Error> {
            self.device.pump_write::<S, CHUNK>(&mut self.socket)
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
                .poll_and_write::<S, CHUNK>(&mut self.socket, now_ms, on_poll)
        }
    }
}

#[cfg(feature = "embedded-io-async")]
mod asynchronous {
    use embedded_io_async::{Read, Write};

    use super::{DeviceConfig, Event, FrameView, Link, SocketDevice, SocketIoError};

    /// Default stack chunk size (bytes) moved per async socket read/write call.
    const DEFAULT_CHUNK: usize = 64;

    impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
        /// Awaits one chunk from `reader` and feeds it into [`SocketDevice::receive`], returning
        /// the number of bytes read.
        ///
        /// Cancel-safe whenever `reader.read` is cancel-safe, so callers can `select` it against
        /// a periodic poll timer. Returns [`SocketIoError::Closed`] on EOF (`0` bytes).
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub async fn read_once_async<R, const BUF: usize>(
            &mut self,
            reader: &mut R,
            up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<R::Error>>
        where
            R: Read,
        {
            let mut buf = [0_u8; BUF];
            let n = reader.read(&mut buf).await.map_err(SocketIoError::Io)?;
            if n == 0 {
                return Err(SocketIoError::Closed);
            }
            self.receive(buf.get(..n).unwrap_or_default(), up)
                .map_err(SocketIoError::Protocol)?;
            Ok(n)
        }

        /// Writes all queued preamble and frame bytes from [`SocketDevice::transmit`] to `writer`
        /// and flushes it, returning the total number of bytes written.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub async fn flush_tx_async<W, const BUF: usize>(
            &mut self,
            writer: &mut W,
        ) -> Result<usize, W::Error>
        where
            W: Write,
        {
            let mut total = 0;
            let mut buf = [0_u8; BUF];
            loop {
                let n = self.transmit(&mut buf);
                if n == 0 {
                    break;
                }
                writer.write_all(buf.get(..n).unwrap_or_default()).await?;
                total += n;
            }
            if total > 0 {
                writer.flush().await?;
            }
            Ok(total)
        }
    }

    /// A [`SocketDevice`] paired with an `embedded-io-async` socket (for example an async TCP
    /// socket in a `no_std` executor).
    #[derive(Debug)]
    pub struct AsyncSocketPort<
        S,
        const RX: usize,
        const TX: usize,
        const CHUNK: usize = DEFAULT_CHUNK,
    > {
        socket: S,
        device: SocketDevice<RX, TX>,
    }

    impl<S, const RX: usize, const TX: usize, const CHUNK: usize> AsyncSocketPort<S, RX, TX, CHUNK> {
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

    impl<S: Read + Write, const RX: usize, const TX: usize, const CHUNK: usize>
        AsyncSocketPort<S, RX, TX, CHUNK>
    {
        /// Awaits one chunk from the socket and dispatches any complete non-session frames to `up`.
        ///
        /// # Errors
        ///
        /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
        pub async fn read_once(
            &mut self,
            up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, SocketIoError<S::Error>> {
            self.device
                .read_once_async::<S, CHUNK>(&mut self.socket, up)
                .await
        }

        /// Flushes all queued outbound preamble and frame bytes to the socket.
        ///
        /// # Errors
        ///
        /// Any error returned by the socket.
        pub async fn flush_tx(&mut self) -> Result<usize, S::Error> {
            self.device
                .flush_tx_async::<S, CHUNK>(&mut self.socket)
                .await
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
