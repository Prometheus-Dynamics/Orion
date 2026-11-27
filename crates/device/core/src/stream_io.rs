//! `no_std` `embedded-io` and `embedded-io-async` zero-copy TX and bulk-chunk RX adapters for
//! [`StreamDevice`] (UART, RS-485, USB-Serial-JTAG, USB-CDC).
//!
//! TX emits COBS data runs directly from [`Link`]'s internal frame slice without bouncing
//! multi-kilobyte payloads through an intermediate buffer, while coalescing tiny runs (`< 32`
//! bytes) into a small stack staging buffer so dense-zero payloads never spam 1-byte writes.
//! RX reads bulk chunks (`RX_BUF`, default 256 bytes) straight into [`StreamDevice::receive`].

use core::fmt;

use orion_wire::FrameView;

use crate::{DeviceConfig, Event, Link, StreamDevice};

/// Default stack chunk size (bytes) for bulk RX reads on [`StreamPort`] / [`AsyncStreamPort`].
const DEFAULT_RX_BUF: usize = 256;
/// Longest COBS run: 254 non-zero data bytes behind a `0xFF` code byte.
const MAX_RUN: usize = 254;
/// Runs at or above this length are written zero-copy directly from `Link`'s buffer; shorter
/// runs are coalesced into [`COALESCE_BUF`] so dense-zero payloads avoid tiny writes.
const DIRECT_MIN: usize = 32;
/// Stack staging buffer for coalescing COBS code bytes, delimiters, and short runs.
const COALESCE_BUF: usize = 64;

/// Error returned by [`StreamDevice`] / [`StreamPort`] / [`AsyncStreamPort`] I/O helpers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamIoError<E> {
    /// The underlying serial/stream port returned an I/O error.
    Io(E),
    /// The port reached EOF (`read` returned 0 bytes, for example USB host disconnect).
    Closed,
}

impl<E: fmt::Display> fmt::Display for StreamIoError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "stream I/O error: {error}"),
            Self::Closed => f.write_str("stream closed (EOF)"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> core::error::Error for StreamIoError<E> {}

/// Word-at-a-time SWAR zero-byte search (4 bytes/iter on 32-bit MCUs, 8 bytes/iter on 64-bit
/// hosts), zero `unsafe`, zero extra RAM.
#[inline]
fn find_zero(bytes: &[u8]) -> Option<usize> {
    const W: usize = core::mem::size_of::<usize>();
    const LO: usize = usize::from_ne_bytes([0x01; W]);
    const HI: usize = usize::from_ne_bytes([0x80; W]);

    let (chunks, remainder) = bytes.as_chunks::<W>();
    let mut offset = 0;
    for &arr in chunks {
        let word = usize::from_ne_bytes(arr);
        let mask = word.wrapping_sub(LO) & !word & HI;
        if mask != 0 {
            #[cfg(target_endian = "little")]
            {
                return Some(offset + (mask.trailing_zeros() >> 3) as usize);
            }
            #[cfg(not(target_endian = "little"))]
            {
                for (i, &b) in arr.iter().enumerate() {
                    if b == 0 {
                        return Some(offset + i);
                    }
                }
            }
        }
        offset += W;
    }
    for &byte in remainder {
        if byte == 0 {
            return Some(offset);
        }
        offset += 1;
    }
    None
}

/// Yields `(code_byte, non_zero_data_slice)` COBS blocks directly referencing `bytes`.
struct CobsBlocks<'a> {
    bytes: &'a [u8],
    pos: usize,
    done: bool,
}

impl<'a> CobsBlocks<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            pos: 0,
            done: false,
        }
    }
}

impl<'a> Iterator for CobsBlocks<'a> {
    type Item = (u8, &'a [u8]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let rem = self.bytes.get(self.pos..).unwrap_or_default();
        let limit = rem.len().min(MAX_RUN);
        let window = rem.get(..limit).unwrap_or_default();
        if let Some(run) = find_zero(window) {
            let data = window.get(..run).unwrap_or_default();
            self.pos += run + 1;
            Some(((run as u8).wrapping_add(1), data))
        } else {
            self.pos += limit;
            if limit < MAX_RUN || self.pos >= self.bytes.len() {
                self.done = true;
            }
            Some(((limit as u8).wrapping_add(1), window))
        }
    }
}

#[cfg(feature = "embedded-io")]
mod blocking {
    use embedded_io::{Read, ReadReady, Write};

    use super::{
        COALESCE_BUF, CobsBlocks, DEFAULT_RX_BUF, DIRECT_MIN, DeviceConfig, Event, FrameView, Link,
        StreamDevice, StreamIoError,
    };

    /// Writes one complete frame in COBS format directly from `bytes` (zero copy for runs
    /// `>= DIRECT_MIN`, coalesced via a small stack buffer for shorter runs) and returns
    /// total wire bytes written.
    fn write_cobs_direct<W: Write>(writer: &mut W, bytes: &[u8]) -> Result<usize, W::Error> {
        let mut small = [0_u8; COALESCE_BUF];
        let mut small_len = 0_usize;
        let mut total = 0_usize;

        for (code, data) in CobsBlocks::new(bytes) {
            if data.len() >= DIRECT_MIN {
                if small_len == COALESCE_BUF {
                    writer.write_all(&small)?;
                    total += small_len;
                    small_len = 0;
                }
                if let Some(slot) = small.get_mut(small_len) {
                    *slot = code;
                    small_len += 1;
                }
                writer.write_all(small.get(..small_len).unwrap_or_default())?;
                total += small_len;
                small_len = 0;
                // Zero-copy write of the non-zero run directly out of `Link`'s frame buffer.
                writer.write_all(data)?;
                total += data.len();
            } else {
                let need = 1 + data.len();
                if small_len + need > COALESCE_BUF {
                    writer.write_all(small.get(..small_len).unwrap_or_default())?;
                    total += small_len;
                    small_len = 0;
                }
                if let Some(slot) = small.get_mut(small_len) {
                    *slot = code;
                    small_len += 1;
                }
                if let Some(dst) = small.get_mut(small_len..small_len + data.len()) {
                    for (to, from) in dst.iter_mut().zip(data) {
                        *to = *from;
                    }
                    small_len += data.len();
                }
            }
        }

        if small_len == COALESCE_BUF {
            writer.write_all(&small)?;
            total += small_len;
            small_len = 0;
        }
        if let Some(slot) = small.get_mut(small_len) {
            *slot = 0;
            small_len += 1;
        }
        writer.write_all(small.get(..small_len).unwrap_or_default())?;
        total += small_len;
        Ok(total)
    }

    impl<const RX: usize, const TX: usize> StreamDevice<RX, TX> {
        /// Reads all currently-ready bytes from `reader` in `RX_BUF`-sized chunks and feeds them
        /// into [`StreamDevice::receive`], returning the total number of bytes read.
        ///
        /// Never blocks when `reader.read_ready()` is `false`. Returns [`StreamIoError::Closed`]
        /// if `read` reports EOF (`0` bytes).
        ///
        /// # Errors
        ///
        /// [`StreamIoError::Io`] or [`StreamIoError::Closed`].
        pub fn pump_read<R, const RX_BUF: usize>(
            &mut self,
            reader: &mut R,
            mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, StreamIoError<R::Error>>
        where
            R: Read + ReadReady,
        {
            let mut total = 0;
            let mut buf = [0_u8; RX_BUF];
            while reader.read_ready().map_err(StreamIoError::Io)? {
                let n = reader.read(&mut buf).map_err(StreamIoError::Io)?;
                if n == 0 {
                    return Err(StreamIoError::Closed);
                }
                total += n;
                self.receive(buf.get(..n).unwrap_or_default(), &mut up);
            }
            Ok(total)
        }

        /// Writes all queued frames in COBS format directly from `Link`'s buffers to `writer`
        /// (zero bounce copy for `>= 32`-byte runs) and flushes it, returning total wire bytes
        /// written.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub fn pump_write<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
        where
            W: Write,
        {
            let mut total = 0;
            // If an earlier `StreamDevice::transmit` call left a frame half-encoded, drain it
            // first so the stream stays properly framed.
            if self.link.stream_tx_in_flight() {
                let mut buf = [0_u8; COALESCE_BUF];
                while self.link.stream_tx_in_flight() {
                    let n = self.transmit(&mut buf);
                    if n == 0 {
                        break;
                    }
                    writer.write_all(buf.get(..n).unwrap_or_default())?;
                    total += n;
                }
            }
            while let Some((own, bytes)) = self.link.stream_tx_whole() {
                total += write_cobs_direct(writer, bytes)?;
                self.link.stream_tx_done(own);
            }
            if total > 0 {
                writer.flush()?;
            }
            Ok(total)
        }

        /// Polls the session and `on_poll` at `now_ms`, then writes all queued frames directly to
        /// `writer` and flushes it.
        ///
        /// Pair with [`StreamDevice::pump_read`] so read-side and poll-side closures can borrow
        /// the same firmware state without conflicting mutable borrows.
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

    /// A [`StreamDevice`] paired with a blocking `embedded-io` serial/byte-stream port
    /// (UART, RS-485, USB-Serial-JTAG, USB-CDC).
    ///
    /// Mirrors [`crate::SocketPort`]: zero-copy direct COBS TX out of `Link`'s buffers and
    /// bulk `RX_BUF`-chunked RX straight into `StreamDecoder`.
    #[derive(Debug)]
    pub struct StreamPort<S, const RX: usize, const TX: usize, const RX_BUF: usize = DEFAULT_RX_BUF> {
        port: S,
        device: StreamDevice<RX, TX>,
    }

    impl<S, const RX: usize, const TX: usize, const RX_BUF: usize> StreamPort<S, RX, TX, RX_BUF> {
        /// A port for device `name` using default [`DeviceConfig::new`].
        #[must_use]
        pub const fn new(port: S, name: &'static str) -> Self {
            Self::with_config(port, DeviceConfig::new(name))
        }

        /// A port with custom [`DeviceConfig`].
        #[must_use]
        pub const fn with_config(port: S, config: DeviceConfig) -> Self {
            Self {
                port,
                device: StreamDevice::new(config),
            }
        }

        /// Resets the COBS decoder and session state.
        pub fn reset(&mut self) {
            self.device.reset();
        }

        /// Replaces the underlying port and resets decoder/session state, returning the previous
        /// port.
        pub fn replace_port(&mut self, port: S) -> S {
            self.device.reset();
            core::mem::replace(&mut self.port, port)
        }

        /// The next session event the firmware should know of.
        pub fn next_event(&mut self) -> Option<Event> {
            self.device.link.next_event()
        }

        /// The session link.
        pub fn link(&mut self) -> &mut Link<TX> {
            &mut self.device.link
        }

        /// The underlying [`StreamDevice`].
        #[must_use]
        pub const fn device(&self) -> &StreamDevice<RX, TX> {
            &self.device
        }

        /// Mutable access to the underlying [`StreamDevice`].
        pub fn device_mut(&mut self) -> &mut StreamDevice<RX, TX> {
            &mut self.device
        }

        /// Mutable access to the underlying port.
        pub fn port_mut(&mut self) -> &mut S {
            &mut self.port
        }

        /// Consumes the adapter and returns the underlying port.
        pub fn into_inner(self) -> S {
            self.port
        }
    }

    impl<S: Read + ReadReady, const RX: usize, const TX: usize, const RX_BUF: usize>
        StreamPort<S, RX, TX, RX_BUF>
    {
        /// Reads all currently-ready bytes from the port in `RX_BUF`-sized chunks and dispatches
        /// complete non-session frames to `on_frame`. Never blocks when no bytes are ready.
        ///
        /// # Errors
        ///
        /// [`StreamIoError::Io`] or [`StreamIoError::Closed`].
        pub fn pump_read(
            &mut self,
            on_frame: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, StreamIoError<S::Error>> {
            self.device.pump_read::<S, RX_BUF>(&mut self.port, on_frame)
        }
    }

    impl<S: Write, const RX: usize, const TX: usize, const RX_BUF: usize>
        StreamPort<S, RX, TX, RX_BUF>
    {
        /// Flushes all queued outbound frames in COBS format directly to the port.
        ///
        /// # Errors
        ///
        /// Any error returned by the port.
        pub fn pump_write(&mut self) -> Result<usize, S::Error> {
            self.device.pump_write(&mut self.port)
        }

        /// Polls the session and `on_poll` at `now_ms`, then flushes all queued outbound frames.
        ///
        /// # Errors
        ///
        /// Any error returned by the port.
        pub fn poll_and_write(
            &mut self,
            now_ms: u32,
            on_poll: impl FnMut(&mut Link<TX>, u32),
        ) -> Result<usize, S::Error> {
            self.device.poll_and_write(&mut self.port, now_ms, on_poll)
        }
    }
}

#[cfg(feature = "embedded-io-async")]
mod asynchronous {
    use embedded_io_async::{Read, Write};

    use super::{
        COALESCE_BUF, CobsBlocks, DEFAULT_RX_BUF, DIRECT_MIN, DeviceConfig, Event, FrameView, Link,
        StreamDevice, StreamIoError,
    };

    async fn write_cobs_direct_async<W: Write>(
        writer: &mut W,
        bytes: &[u8],
    ) -> Result<usize, W::Error> {
        let mut small = [0_u8; COALESCE_BUF];
        let mut small_len = 0_usize;
        let mut total = 0_usize;

        for (code, data) in CobsBlocks::new(bytes) {
            if data.len() >= DIRECT_MIN {
                if small_len == COALESCE_BUF {
                    writer.write_all(&small).await?;
                    total += small_len;
                    small_len = 0;
                }
                if let Some(slot) = small.get_mut(small_len) {
                    *slot = code;
                    small_len += 1;
                }
                writer
                    .write_all(small.get(..small_len).unwrap_or_default())
                    .await?;
                total += small_len;
                small_len = 0;
                writer.write_all(data).await?;
                total += data.len();
            } else {
                let need = 1 + data.len();
                if small_len + need > COALESCE_BUF {
                    writer
                        .write_all(small.get(..small_len).unwrap_or_default())
                        .await?;
                    total += small_len;
                    small_len = 0;
                }
                if let Some(slot) = small.get_mut(small_len) {
                    *slot = code;
                    small_len += 1;
                }
                if let Some(dst) = small.get_mut(small_len..small_len + data.len()) {
                    for (to, from) in dst.iter_mut().zip(data) {
                        *to = *from;
                    }
                    small_len += data.len();
                }
            }
        }

        if small_len == COALESCE_BUF {
            writer.write_all(&small).await?;
            total += small_len;
            small_len = 0;
        }
        if let Some(slot) = small.get_mut(small_len) {
            *slot = 0;
            small_len += 1;
        }
        writer
            .write_all(small.get(..small_len).unwrap_or_default())
            .await?;
        total += small_len;
        Ok(total)
    }

    impl<const RX: usize, const TX: usize> StreamDevice<RX, TX> {
        /// Awaits one bulk read (`RX_BUF` bytes) from `reader` and feeds it into
        /// [`StreamDevice::receive`], returning the number of bytes read.
        ///
        /// Cancel-safe whenever `reader.read` is cancel-safe, so callers can `select` it against
        /// a periodic poll timer. Returns [`StreamIoError::Closed`] on EOF (`0` bytes).
        ///
        /// # Errors
        ///
        /// [`StreamIoError::Io`] or [`StreamIoError::Closed`].
        pub async fn read_once_async<R, const RX_BUF: usize>(
            &mut self,
            reader: &mut R,
            up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, StreamIoError<R::Error>>
        where
            R: Read,
        {
            let mut buf = [0_u8; RX_BUF];
            let n = reader.read(&mut buf).await.map_err(StreamIoError::Io)?;
            if n == 0 {
                return Err(StreamIoError::Closed);
            }
            self.receive(buf.get(..n).unwrap_or_default(), up);
            Ok(n)
        }

        /// Writes all queued frames in COBS format directly from `Link`'s buffers to `writer`
        /// and flushes it, returning total wire bytes written.
        ///
        /// # Errors
        ///
        /// Any error returned by `writer`.
        pub async fn flush_tx_async<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
        where
            W: Write,
        {
            let mut total = 0;
            if self.link.stream_tx_in_flight() {
                let mut buf = [0_u8; COALESCE_BUF];
                while self.link.stream_tx_in_flight() {
                    let n = self.transmit(&mut buf);
                    if n == 0 {
                        break;
                    }
                    writer.write_all(buf.get(..n).unwrap_or_default()).await?;
                    total += n;
                }
            }
            while let Some((own, bytes)) = self.link.stream_tx_whole() {
                total += write_cobs_direct_async(writer, bytes).await?;
                self.link.stream_tx_done(own);
            }
            if total > 0 {
                writer.flush().await?;
            }
            Ok(total)
        }
    }

    /// A [`StreamDevice`] paired with an `embedded-io-async` serial/byte-stream port
    /// (for example async USB-Serial-JTAG or UART in a `no_std` executor).
    #[derive(Debug)]
    pub struct AsyncStreamPort<
        S,
        const RX: usize,
        const TX: usize,
        const RX_BUF: usize = DEFAULT_RX_BUF,
    > {
        port: S,
        device: StreamDevice<RX, TX>,
    }

    impl<S, const RX: usize, const TX: usize, const RX_BUF: usize> AsyncStreamPort<S, RX, TX, RX_BUF> {
        /// A port for device `name` using default [`DeviceConfig::new`].
        #[must_use]
        pub const fn new(port: S, name: &'static str) -> Self {
            Self::with_config(port, DeviceConfig::new(name))
        }

        /// A port with custom [`DeviceConfig`].
        #[must_use]
        pub const fn with_config(port: S, config: DeviceConfig) -> Self {
            Self {
                port,
                device: StreamDevice::new(config),
            }
        }

        /// Resets the COBS decoder and session state.
        pub fn reset(&mut self) {
            self.device.reset();
        }

        /// Replaces the underlying port and resets decoder/session state, returning the previous
        /// port.
        pub fn replace_port(&mut self, port: S) -> S {
            self.device.reset();
            core::mem::replace(&mut self.port, port)
        }

        /// The next session event the firmware should know of.
        pub fn next_event(&mut self) -> Option<Event> {
            self.device.link.next_event()
        }

        /// The session link.
        pub fn link(&mut self) -> &mut Link<TX> {
            &mut self.device.link
        }

        /// The underlying [`StreamDevice`].
        #[must_use]
        pub const fn device(&self) -> &StreamDevice<RX, TX> {
            &self.device
        }

        /// Mutable access to the underlying [`StreamDevice`].
        pub fn device_mut(&mut self) -> &mut StreamDevice<RX, TX> {
            &mut self.device
        }

        /// Mutable access to the underlying port.
        pub fn port_mut(&mut self) -> &mut S {
            &mut self.port
        }

        /// Consumes the adapter and returns the underlying port.
        pub fn into_inner(self) -> S {
            self.port
        }
    }

    impl<S: Read + Write, const RX: usize, const TX: usize, const RX_BUF: usize>
        AsyncStreamPort<S, RX, TX, RX_BUF>
    {
        /// Awaits one bulk chunk from the port and dispatches any complete non-session frames to
        /// `up`.
        ///
        /// # Errors
        ///
        /// [`StreamIoError::Io`] or [`StreamIoError::Closed`].
        pub async fn read_once(
            &mut self,
            up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
        ) -> Result<usize, StreamIoError<S::Error>> {
            self.device
                .read_once_async::<S, RX_BUF>(&mut self.port, up)
                .await
        }

        /// Flushes all queued outbound frames in COBS format directly to the port.
        ///
        /// # Errors
        ///
        /// Any error returned by the port.
        pub async fn flush_tx(&mut self) -> Result<usize, S::Error> {
            self.device.flush_tx_async(&mut self.port).await
        }

        /// Polls the session and `on_poll` at `now_ms`, then flushes all queued outbound frames.
        ///
        /// # Errors
        ///
        /// Any error returned by the port.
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
pub use asynchronous::AsyncStreamPort;
#[cfg(feature = "embedded-io")]
pub use blocking::StreamPort;
