use embedded_io_async::{Read, Write};
use orion_wire::FrameView;

use super::{COALESCE_BUF, DEFAULT_RX_BUF, MAX_RUN, StreamIoError, copy_until_zero, find_zero};
use crate::{BurstError, BurstSlice, DeviceConfig, Event, Link, PortStats, StreamDevice};

async fn flush_stage_async<W: Write>(
    writer: &mut W,
    buf: &[u8; COALESCE_BUF],
    buf_len: &mut usize,
    total: &mut usize,
) -> Result<(), W::Error> {
    if *buf_len > 0 {
        writer
            .write_all(buf.get(..*buf_len).unwrap_or_default())
            .await?;
        *total += *buf_len;
        *buf_len = 0;
    }
    Ok(())
}

async fn write_cobs_buffered_async<W: Write>(
    writer: &mut W,
    buf: &mut [u8; COALESCE_BUF],
    buf_len: &mut usize,
    total: &mut usize,
    bytes: &[u8],
) -> Result<(), W::Error> {
    let mut pos = 0;
    loop {
        let rem = bytes.get(pos..).unwrap_or_default();
        let limit = rem.len().min(MAX_RUN);
        if COALESCE_BUF - *buf_len > limit {
            let code_at = *buf_len;
            let data_start = code_at + 1;
            let (run, zero) = match buf.get_mut(data_start..data_start + limit) {
                Some(dst) => copy_until_zero(rem, dst),
                None => (0, false),
            };
            if let Some(code) = buf.get_mut(code_at) {
                *code = (run as u8).wrapping_add(1);
            }
            *buf_len = data_start + run;
            if zero {
                pos += run + 1;
                continue;
            }
            pos += run;
            if run == MAX_RUN && pos < bytes.len() {
                continue;
            }
            break;
        }
        let window = rem.get(..limit).unwrap_or_default();
        let (code, mut data, done) = if let Some(run) = find_zero(window) {
            pos += run + 1;
            (
                (run as u8).wrapping_add(1),
                window.get(..run).unwrap_or_default(),
                false,
            )
        } else {
            pos += limit;
            let end = limit < MAX_RUN || pos >= bytes.len();
            ((limit as u8).wrapping_add(1), window, end)
        };
        if *buf_len == COALESCE_BUF {
            flush_stage_async(writer, buf, buf_len, total).await?;
        }
        if let Some(slot) = buf.get_mut(*buf_len) {
            *slot = code;
            *buf_len += 1;
        }
        while !data.is_empty() {
            if *buf_len == COALESCE_BUF {
                flush_stage_async(writer, buf, buf_len, total).await?;
            }
            let take = data.len().min(COALESCE_BUF - *buf_len);
            if let (Some(dst), Some(src)) =
                (buf.get_mut(*buf_len..*buf_len + take), data.get(..take))
            {
                dst.copy_from_slice(src);
                *buf_len += take;
            }
            data = data.get(take..).unwrap_or_default();
        }
        if done {
            break;
        }
    }
    if *buf_len == COALESCE_BUF {
        flush_stage_async(writer, buf, buf_len, total).await?;
    }
    if let Some(slot) = buf.get_mut(*buf_len) {
        *slot = 0;
        *buf_len += 1;
    }
    Ok(())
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

    async fn stage_pending_async<W: Write>(
        &mut self,
        writer: &mut W,
        buf: &mut [u8; COALESCE_BUF],
        buf_len: &mut usize,
        total: &mut usize,
        frames: &mut u32,
        led_pending: &mut bool,
    ) -> Result<(), W::Error> {
        if self.link.stream_tx_idle() {
            return Ok(());
        }
        if self.link.stream_tx_in_flight() {
            while self.link.stream_tx_in_flight() {
                let dst = buf.get_mut(*buf_len..).unwrap_or_default();
                let n = self.transmit(dst);
                if n == 0 {
                    break;
                }
                *buf_len += n;
                if *buf_len == COALESCE_BUF {
                    flush_stage_async(writer, buf, buf_len, total).await?;
                }
            }
            if !self.link.stream_tx_in_flight() {
                *frames = frames.wrapping_add(1);
            }
        }
        // The delimiter owed after a start, coalesced ahead of the first frame in `buf`.
        if !*led_pending && self.link.lead_due() {
            if *buf_len == COALESCE_BUF {
                flush_stage_async(writer, buf, buf_len, total).await?;
            }
            if let Some(slot) = buf.get_mut(*buf_len) {
                *slot = 0;
                *buf_len += 1;
            }
            *led_pending = true;
        }
        while let Some((own, bytes)) = self.link.stream_tx_whole() {
            let res = write_cobs_buffered_async(writer, buf, buf_len, total, bytes).await;
            if *led_pending && *total > 0 {
                self.link.led();
                *led_pending = false;
            }
            res?;
            self.link.stream_tx_done(own);
            *frames = frames.wrapping_add(1);
        }
        Ok(())
    }

    async fn write_pending_async_counted<W>(
        &mut self,
        writer: &mut W,
    ) -> Result<(usize, u32), W::Error>
    where
        W: Write,
    {
        if self.link.stream_tx_idle() {
            return Ok((0, 0));
        }
        let mut total = 0;
        let mut frames = 0_u32;
        let mut buf = [0_u8; COALESCE_BUF];
        let mut buf_len = 0_usize;
        let mut led_pending = false;
        self.stage_pending_async(
            writer,
            &mut buf,
            &mut buf_len,
            &mut total,
            &mut frames,
            &mut led_pending,
        )
        .await?;
        let res = flush_stage_async(writer, &buf, &mut buf_len, &mut total).await;
        if led_pending && total > 0 {
            self.link.led();
        }
        res?;
        Ok((total, frames))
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
        self.write_pending_async_counted(writer)
            .await
            .map(|(n, _)| n)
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
        let mut bytes = 0_usize;
        let mut tx_frames = 0_u32;
        let mut buf = [0_u8; COALESCE_BUF];
        let mut buf_len = 0_usize;
        let mut led_pending = false;
        self.stage_pending_async(
            writer,
            &mut buf,
            &mut buf_len,
            &mut bytes,
            &mut tx_frames,
            &mut led_pending,
        )
        .await
        .map_err(BurstError::Io)?;
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.link) {
                Ok(true) => {
                    self.stage_pending_async(
                        writer,
                        &mut buf,
                        &mut buf_len,
                        &mut bytes,
                        &mut tx_frames,
                        &mut led_pending,
                    )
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
                    let res = flush_stage_async(writer, &buf, &mut buf_len, &mut bytes).await;
                    if led_pending && bytes > 0 {
                        self.link.led();
                    }
                    res.map_err(BurstError::Io)?;
                    if bytes > 0 {
                        writer.flush().await.map_err(BurstError::Io)?;
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        let res = flush_stage_async(writer, &buf, &mut buf_len, &mut bytes).await;
        if led_pending && bytes > 0 {
            self.link.led();
        }
        res.map_err(BurstError::Io)?;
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
    stats: PortStats,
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
            stats: PortStats::new(),
        }
    }

    /// Snapshot of cumulative transport health and throughput counters (including COBS
    /// decoder frame and error counts).
    #[must_use]
    pub const fn stats(&self) -> PortStats {
        let rx = self.device.rx_stats();
        PortStats {
            rx_frames: rx.frames,
            rx_errors: rx.dropped().wrapping_add(self.stats.rx_errors),
            busy_drops: self.device.link.busy_drops(),
            ..self.stats
        }
    }

    /// Zeroes all transport health, COBS decoder, and throughput counters.
    pub fn reset_stats(&mut self) {
        self.stats = PortStats::new();
        self.device.reset_rx_stats();
        self.device.link.reset_busy_drops();
    }

    /// Resets the COBS decoder and session state.
    pub fn reset(&mut self) {
        self.device.reset();
    }

    /// Replaces the underlying port and resets decoder/session state, returning the previous
    /// port.
    pub fn replace_port(&mut self, port: S) -> S {
        self.device.reset();
        self.stats.reconnects = self.stats.reconnects.wrapping_add(1);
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
        match self
            .device
            .read_once_async::<S, RX_BUF>(&mut self.port, up)
            .await
        {
            Ok(n) => {
                self.stats.rx_bytes = self.stats.rx_bytes.wrapping_add(n as u64);
                Ok(n)
            }
            Err(err) => {
                if matches!(err, StreamIoError::Io(_)) {
                    self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                }
                Err(err)
            }
        }
    }

    /// Writes all queued outbound frames directly without flushing.
    ///
    /// # Errors
    ///
    /// Any error returned by the port.
    pub async fn write_pending(&mut self) -> Result<usize, S::Error> {
        match self
            .device
            .write_pending_async_counted(&mut self.port)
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

    /// Flushes all queued outbound frames in COBS format directly to the port.
    ///
    /// # Errors
    ///
    /// Any error returned by the port.
    pub async fn flush_tx(&mut self) -> Result<usize, S::Error> {
        let total = self.write_pending().await?;
        if total > 0
            && let Err(err) = self.port.flush().await
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(err);
        }
        Ok(total)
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
        self.send_burst_n(usize::MAX, produce)
            .await
            .map(|slice| slice.bytes)
    }

    /// Pipelines up to `max_frames` frames produced by `produce` over the async port with a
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
        let mut bytes = 0_usize;
        let mut tx_frames = 0_u32;
        let mut buf = [0_u8; COALESCE_BUF];
        let mut buf_len = 0_usize;
        let mut led_pending = false;
        if let Err(io) = self
            .device
            .stage_pending_async(
                &mut self.port,
                &mut buf,
                &mut buf_len,
                &mut bytes,
                &mut tx_frames,
                &mut led_pending,
            )
            .await
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(BurstError::Io(io));
        }
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.device.link) {
                Ok(true) => {
                    if let Err(io) = self
                        .device
                        .stage_pending_async(
                            &mut self.port,
                            &mut buf,
                            &mut buf_len,
                            &mut bytes,
                            &mut tx_frames,
                            &mut led_pending,
                        )
                        .await
                    {
                        self.stats.tx_bytes = self.stats.tx_bytes.wrapping_add(bytes as u64);
                        self.stats.tx_frames = self.stats.tx_frames.wrapping_add(tx_frames);
                        self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                        return Err(BurstError::Io(io));
                    }
                    frames += 1;
                    if frames == max_frames {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(err) => {
                    let res =
                        flush_stage_async(&mut self.port, &buf, &mut buf_len, &mut bytes).await;
                    if led_pending && bytes > 0 {
                        self.device.link.led();
                    }
                    self.stats.tx_bytes = self.stats.tx_bytes.wrapping_add(bytes as u64);
                    self.stats.tx_frames = self.stats.tx_frames.wrapping_add(tx_frames);
                    if let Err(io) = res {
                        self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                        return Err(BurstError::Io(io));
                    }
                    if bytes > 0
                        && let Err(io) = self.port.flush().await
                    {
                        self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                        return Err(BurstError::Io(io));
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        let res = flush_stage_async(&mut self.port, &buf, &mut buf_len, &mut bytes).await;
        if led_pending && bytes > 0 {
            self.device.link.led();
        }
        self.stats.tx_bytes = self.stats.tx_bytes.wrapping_add(bytes as u64);
        self.stats.tx_frames = self.stats.tx_frames.wrapping_add(tx_frames);
        if let Err(io) = res {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(BurstError::Io(io));
        }
        if bytes > 0
            && let Err(io) = self.port.flush().await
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
