use embedded_io_async::{Read, Write};
use orion_wire::FrameView;
use orion_wire::socket::LENGTH_LEN;

use super::SocketIoError;
use crate::link_io::SocketTx;
use crate::socket::{RxCounts, RxTarget, TxPhase};
use crate::{
    BurstError, BurstSlice, DeviceConfig, Event, Link, PLAIN_PREAMBLE, PortStats, SocketDevice,
};

impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
    async fn read_one_async_counted<R>(
        &mut self,
        reader: &mut R,
        up: &mut impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<(usize, RxCounts), SocketIoError<R::Error>>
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
                Ok((n, RxCounts::default()))
            }
            RxTarget::Prefix(dst) => {
                let n = reader.read(dst).await.map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                self.finish_rx_prefix(n).map_err(SocketIoError::Protocol)?;
                Ok((n, RxCounts::default()))
            }
            RxTarget::Body(dst) => {
                let n = reader.read(dst).await.map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                let counts = self.finish_rx_body(n, up);
                Ok((n, counts))
            }
            RxTarget::Bulk(dst) => {
                let n = reader.read(dst).await.map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                let counts = self
                    .finish_rx_bulk(n, up)
                    .map_err(SocketIoError::Protocol)?;
                Ok((n, counts))
            }
        }
    }

    async fn write_pending_async_counted<W>(
        &mut self,
        writer: &mut W,
    ) -> Result<(usize, u32), W::Error>
    where
        W: Write,
    {
        match self.tx_phase() {
            TxPhase::Blocked => Ok((0, 0)),
            TxPhase::Preamble(sent) => {
                let rest = PLAIN_PREAMBLE.get(sent..).unwrap_or_default();
                writer.write_all(rest).await?;
                self.mark_preamble_sent();
                Ok((rest.len(), 0))
            }
            TxPhase::Frames => {
                let mut total = 0;
                let mut frames = 0_u32;
                while let Some(tx) = self.link.socket_tx_next() {
                    let own = match tx {
                        SocketTx::Contiguous { own, bytes } => {
                            writer.write_all(bytes).await?;
                            total += bytes.len();
                            own
                        }
                        SocketTx::Split {
                            own,
                            prefix,
                            body,
                            at,
                        } => {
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
                            own
                        }
                    };
                    self.link.socket_tx_done(own);
                    frames = frames.wrapping_add(1);
                }
                Ok((total, frames))
            }
        }
    }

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
        self.read_one_async_counted(reader, &mut up)
            .await
            .map(|(n, _)| n)
    }

    /// Writes all queued preamble and frame bytes directly from this device's internal
    /// buffers to `writer` without awaiting `writer.flush()`.
    ///
    /// # Errors
    ///
    /// Any error returned by `writer`.
    pub async fn write_pending_async<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
    where
        W: Write,
    {
        self.write_pending_async_counted(writer)
            .await
            .map(|(n, _)| n)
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
        let total = self.write_pending_async(writer).await?;
        if total > 0 {
            writer.flush().await?;
        }
        Ok(total)
    }

    /// Pipelines a burst of outbound frames over an async `writer` with a single
    /// `writer.flush().await` at the end, avoiding per-chunk flush/RTT stalls.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub async fn send_burst_async<W, U>(
        &mut self,
        writer: &mut W,
        produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<usize, BurstError<W::Error, U>>
    where
        W: Write,
    {
        self.send_burst_async_n(writer, usize::MAX, produce)
            .await
            .map(|slice| slice.bytes)
    }

    /// Pipelines up to `max_frames` outbound frames over an async `writer` with a single
    /// `writer.flush().await` at the end, yielding cleanly between slices.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub async fn send_burst_async_n<W, U>(
        &mut self,
        writer: &mut W,
        max_frames: usize,
        mut produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<BurstSlice, BurstError<W::Error, U>>
    where
        W: Write,
    {
        let mut bytes = self
            .write_pending_async(writer)
            .await
            .map_err(BurstError::Io)?;
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.link) {
                Ok(true) => {
                    bytes += self
                        .write_pending_async(writer)
                        .await
                        .map_err(BurstError::Io)?;
                    frames += 1;
                    if frames == max_frames {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(err) => {
                    if bytes > 0 {
                        writer.flush().await.map_err(BurstError::Io)?;
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        if bytes > 0 {
            writer.flush().await.map_err(BurstError::Io)?;
        }
        Ok(BurstSlice {
            bytes,
            frames,
            more,
        })
    }
}

/// A [`SocketDevice`] paired with an `embedded-io-async` socket (for example an async TCP
/// socket in a `no_std` executor).
#[derive(Debug)]
pub struct AsyncSocketPort<S, const RX: usize, const TX: usize> {
    socket: S,
    device: SocketDevice<RX, TX>,
    stats: PortStats,
}

impl<S, const RX: usize, const TX: usize> AsyncSocketPort<S, RX, TX> {
    /// A port on a raw `[u32 LE len][frame]` async socket, with no preamble.
    #[must_use]
    pub const fn new(socket: S, config: DeviceConfig) -> Self {
        Self {
            socket,
            device: SocketDevice::new(config),
            stats: PortStats::new(),
        }
    }

    /// A port speaking plain `orion+tcp` (`"ORTC\0\x01"` preamble + `[0x00]` status, then
    /// length-prefixed frames).
    #[must_use]
    pub const fn orion_tcp(socket: S, config: DeviceConfig) -> Self {
        Self {
            socket,
            device: SocketDevice::orion_tcp(config),
            stats: PortStats::new(),
        }
    }

    /// Convenience constructor for a plain `orion+tcp` client asking for `Roles::CLIENT`.
    #[must_use]
    pub const fn client(socket: S, name: &'static str) -> Self {
        Self::orion_tcp(socket, DeviceConfig::client(name))
    }

    /// Snapshot of cumulative transport health and throughput counters.
    #[must_use]
    pub const fn stats(&self) -> PortStats {
        PortStats {
            busy_drops: self.device.link.busy_drops(),
            ..self.stats
        }
    }

    /// Zeroes all transport health and throughput counters.
    pub fn reset_stats(&mut self) {
        self.stats = PortStats::new();
        self.device.link.reset_busy_drops();
    }

    /// Resets receive/preamble buffers and session state for a reconnected socket.
    pub fn reset(&mut self) {
        self.device.reset();
    }

    /// Replaces the underlying socket with a newly connected one and resets session/preamble
    /// state, returning the previous socket.
    pub fn replace_socket(&mut self, socket: S) -> S {
        self.device.reset();
        self.stats.reconnects = self.stats.reconnects.wrapping_add(1);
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
        mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<usize, SocketIoError<S::Error>> {
        match self
            .device
            .read_one_async_counted(&mut self.socket, &mut up)
            .await
        {
            Ok((n, counts)) => {
                self.stats.rx_bytes = self.stats.rx_bytes.wrapping_add(n as u64);
                self.stats.rx_frames = self.stats.rx_frames.wrapping_add(counts.frames);
                self.stats.rx_errors = self.stats.rx_errors.wrapping_add(counts.bad);
                Ok(n)
            }
            Err(err) => {
                if matches!(err, SocketIoError::Protocol(_) | SocketIoError::Io(_)) {
                    self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                }
                Err(err)
            }
        }
    }

    /// Writes all queued outbound preamble and frame bytes directly without flushing.
    ///
    /// # Errors
    ///
    /// Any error returned by the socket.
    pub async fn write_pending(&mut self) -> Result<usize, S::Error> {
        match self
            .device
            .write_pending_async_counted(&mut self.socket)
            .await
        {
            Ok((n, frames)) => {
                self.stats.tx_bytes = self.stats.tx_bytes.wrapping_add(n as u64);
                self.stats.tx_frames = self.stats.tx_frames.wrapping_add(frames);
                Ok(n)
            }
            Err(err) => {
                self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                Err(err)
            }
        }
    }

    /// Flushes all queued outbound preamble and frame bytes directly to the socket.
    ///
    /// # Errors
    ///
    /// Any error returned by the socket.
    pub async fn flush_tx(&mut self) -> Result<usize, S::Error> {
        let total = self.write_pending().await?;
        if total > 0
            && let Err(err) = self.socket.flush().await
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(err);
        }
        Ok(total)
    }

    /// Pipelines a multi-frame burst produced by `produce` over the async socket with a
    /// single `flush().await` at the end. See [`SocketDevice::send_burst_async`].
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub async fn send_burst<U>(
        &mut self,
        produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<usize, BurstError<S::Error, U>> {
        self.send_burst_n(usize::MAX, produce)
            .await
            .map(|slice| slice.bytes)
    }

    /// Pipelines up to `max_frames` frames produced by `produce` over the async socket with a
    /// single `flush().await` at the end so async tasks can service RX cleanly between slices.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub async fn send_burst_n<U>(
        &mut self,
        max_frames: usize,
        mut produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<BurstSlice, BurstError<S::Error, U>> {
        let mut bytes = self.write_pending().await.map_err(BurstError::Io)?;
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.device.link) {
                Ok(true) => {
                    bytes += self.write_pending().await.map_err(BurstError::Io)?;
                    frames += 1;
                    if frames == max_frames {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(err) => {
                    if bytes > 0
                        && let Err(io) = self.socket.flush().await
                    {
                        self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                        return Err(BurstError::Io(io));
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        if bytes > 0
            && let Err(io) = self.socket.flush().await
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(BurstError::Io(io));
        }
        Ok(BurstSlice {
            bytes,
            frames,
            more,
        })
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
