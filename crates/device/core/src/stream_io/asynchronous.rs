use embedded_io_async::{Read, Write};
use orion_wire::FrameView;

use super::{COALESCE_BUF, CobsBlocks, DEFAULT_RX_BUF, DIRECT_MIN, StreamIoError};
use crate::{BurstError, DeviceConfig, Event, Link, StreamDevice};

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

    /// Writes all queued frames in COBS format directly without awaiting `writer.flush()`.
    ///
    /// # Errors
    ///
    /// Any error returned by `writer`.
    pub async fn write_pending_async<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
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
        Ok(total)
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
        let total = self.write_pending_async(writer).await?;
        if total > 0 {
            writer.flush().await?;
        }
        Ok(total)
    }

    /// Pipelines a burst of outbound frames over an async `writer` with a single
    /// `writer.flush().await` at the end.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub async fn send_burst_async<W, U>(
        &mut self,
        writer: &mut W,
        mut produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<usize, BurstError<W::Error, U>>
    where
        W: Write,
    {
        let mut total = self
            .write_pending_async(writer)
            .await
            .map_err(BurstError::Io)?;
        loop {
            match produce(&mut self.link) {
                Ok(true) => {
                    total += self
                        .write_pending_async(writer)
                        .await
                        .map_err(BurstError::Io)?;
                }
                Ok(false) => break,
                Err(err) => {
                    if total > 0 {
                        writer.flush().await.map_err(BurstError::Io)?;
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        if total > 0 {
            writer.flush().await.map_err(BurstError::Io)?;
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

    /// Writes all queued outbound frames directly without flushing.
    ///
    /// # Errors
    ///
    /// Any error returned by the port.
    pub async fn write_pending(&mut self) -> Result<usize, S::Error> {
        self.device.write_pending_async(&mut self.port).await
    }

    /// Flushes all queued outbound frames in COBS format directly to the port.
    ///
    /// # Errors
    ///
    /// Any error returned by the port.
    pub async fn flush_tx(&mut self) -> Result<usize, S::Error> {
        self.device.flush_tx_async(&mut self.port).await
    }

    /// Pipelines a multi-frame burst produced by `produce` over the async port with a
    /// single `flush().await` at the end. See [`StreamDevice::send_burst_async`].
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub async fn send_burst<U>(
        &mut self,
        produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<usize, BurstError<S::Error, U>> {
        self.device.send_burst_async(&mut self.port, produce).await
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
