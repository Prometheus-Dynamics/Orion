use embedded_io::{Read, ReadReady, Write};
use orion_wire::FrameView;

use super::{
    COALESCE_BUF, DEFAULT_RX_BUF, MAX_IDLE_ROUNDS, MAX_RUN, StreamIoError, copy_until_zero,
    find_zero,
};
use crate::{BurstError, BurstSlice, DeviceConfig, Event, Link, PortStats, StreamDevice};

fn flush_stage<W: Write>(
    writer: &mut W,
    buf: &[u8; COALESCE_BUF],
    buf_len: &mut usize,
    total: &mut usize,
) -> Result<(), W::Error> {
    if *buf_len > 0 {
        writer.write_all(buf.get(..*buf_len).unwrap_or_default())?;
        *total += *buf_len;
        *buf_len = 0;
    }
    Ok(())
}

/// Encodes one complete frame in COBS format into the staging buffer `buf`, flushing to
/// `writer` only when `buf` fills to [`COALESCE_BUF`] (256 bytes).
///
/// Uses single-pass SWAR `copy_until_zero` whenever `buf` has room for a full COBS block,
/// falling back to a split copy only across the 256-byte staging boundary.
fn write_cobs_buffered<W: Write>(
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
        // Boundary-straddling block: find zero first so code byte is known before splitting.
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
            flush_stage(writer, buf, buf_len, total)?;
        }
        if let Some(slot) = buf.get_mut(*buf_len) {
            *slot = code;
            *buf_len += 1;
        }
        while !data.is_empty() {
            if *buf_len == COALESCE_BUF {
                flush_stage(writer, buf, buf_len, total)?;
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
        flush_stage(writer, buf, buf_len, total)?;
    }
    if let Some(slot) = buf.get_mut(*buf_len) {
        *slot = 0;
        *buf_len += 1;
    }
    Ok(())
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
        if !reader.read_ready().map_err(StreamIoError::Io)? {
            return Ok(0);
        }
        let mut total = 0;
        let mut buf = [0_u8; RX_BUF];
        loop {
            let n = reader.read(&mut buf).map_err(StreamIoError::Io)?;
            if n == 0 {
                return Err(StreamIoError::Closed);
            }
            total += n;
            self.receive(buf.get(..n).unwrap_or_default(), &mut up);
            if !reader.read_ready().map_err(StreamIoError::Io)? {
                break;
            }
        }
        Ok(total)
    }

    /// Encodes all queued frames into the caller's staging buffer without flushing the trailing
    /// partial chunk, so multi-frame bursts coalesce across frame boundaries.
    fn stage_pending<W: Write>(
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
                    flush_stage(writer, buf, buf_len, total)?;
                }
            }
            if !self.link.stream_tx_in_flight() {
                *frames = frames.wrapping_add(1);
            }
        }
        // The delimiter owed after a start, coalesced ahead of the first frame in `buf`.
        if !*led_pending && self.link.lead_due() {
            if *buf_len == COALESCE_BUF {
                flush_stage(writer, buf, buf_len, total)?;
            }
            if let Some(slot) = buf.get_mut(*buf_len) {
                *slot = 0;
                *buf_len += 1;
            }
            *led_pending = true;
        }
        while let Some((own, bytes)) = self.link.stream_tx_whole() {
            let res = write_cobs_buffered(writer, buf, buf_len, total, bytes);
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

    fn write_pending_counted<W>(&mut self, writer: &mut W) -> Result<(usize, u32), W::Error>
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
        self.stage_pending(
            writer,
            &mut buf,
            &mut buf_len,
            &mut total,
            &mut frames,
            &mut led_pending,
        )?;
        let res = flush_stage(writer, &buf, &mut buf_len, &mut total);
        if led_pending && total > 0 {
            self.link.led();
        }
        res?;
        Ok((total, frames))
    }

    /// Writes all queued frames in COBS format directly from `Link`'s buffers to `writer`
    /// without calling `writer.flush()`.
    ///
    /// # Errors
    ///
    /// Any error returned by `writer`.
    pub fn write_pending<W>(&mut self, writer: &mut W) -> Result<usize, W::Error>
    where
        W: Write,
    {
        self.write_pending_counted(writer).map(|(n, _)| n)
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
        let total = self.write_pending(writer)?;
        if total > 0 {
            writer.flush()?;
        }
        Ok(total)
    }

    /// Pipelines a burst of outbound frames over `writer` with a single `flush()` at the end.
    ///
    /// Drains any already-queued frame first so `link.is_free()` holds before the first
    /// `produce` call, then calls `produce(&mut self.link)` until it returns `Ok(false)`,
    /// writing each staged frame immediately without intermediate flushes.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub fn pump_burst<W, U>(
        &mut self,
        writer: &mut W,
        produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<usize, BurstError<W::Error, U>>
    where
        W: Write,
    {
        self.pump_burst_n(writer, usize::MAX, produce)
            .map(|slice| slice.bytes)
    }

    /// Pipelines up to `max_frames` outbound frames over `writer` with a single `flush()` at
    /// the end so large bursts can yield to RX and session timers between slices.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub fn pump_burst_n<W, U>(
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
        self.stage_pending(
            writer,
            &mut buf,
            &mut buf_len,
            &mut bytes,
            &mut tx_frames,
            &mut led_pending,
        )
        .map_err(BurstError::Io)?;
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.link) {
                Ok(true) => {
                    self.stage_pending(
                        writer,
                        &mut buf,
                        &mut buf_len,
                        &mut bytes,
                        &mut tx_frames,
                        &mut led_pending,
                    )
                    .map_err(BurstError::Io)?;
                    frames += 1;
                    if frames == max_frames {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(err) => {
                    let res = flush_stage(writer, &buf, &mut buf_len, &mut bytes);
                    if led_pending && bytes > 0 {
                        self.link.led();
                    }
                    res.map_err(BurstError::Io)?;
                    if bytes > 0 {
                        writer.flush().map_err(BurstError::Io)?;
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        let res = flush_stage(writer, &buf, &mut buf_len, &mut bytes);
        if led_pending && bytes > 0 {
            self.link.led();
        }
        res.map_err(BurstError::Io)?;
        if bytes > 0 {
            writer.flush().map_err(BurstError::Io)?;
        }
        Ok(BurstSlice {
            bytes,
            frames,
            more,
        })
    }

    /// Drains queued TX, then pumps ready RX chunks and any replies queued by `up` until
    /// idle (bounded to avoid starving the main loop), flushing `port` once at the end.
    ///
    /// Returns `(rx_bytes, tx_bytes)`.
    ///
    /// # Errors
    ///
    /// [`StreamIoError::Io`] or [`StreamIoError::Closed`].
    pub fn pump_until_idle<S, const RX_BUF: usize>(
        &mut self,
        port: &mut S,
        mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<(usize, usize), StreamIoError<S::Error>>
    where
        S: Read + ReadReady + Write,
    {
        let mut tx_total = self.write_pending(port).map_err(StreamIoError::Io)?;
        if !port.read_ready().map_err(StreamIoError::Io)? {
            if tx_total > 0 {
                port.flush().map_err(StreamIoError::Io)?;
            }
            return Ok((0, tx_total));
        }
        let mut rx_total = 0;
        let mut buf = [0_u8; RX_BUF];
        for round in 0..MAX_IDLE_ROUNDS {
            if round > 0 && !port.read_ready().map_err(StreamIoError::Io)? {
                break;
            }
            let n = port.read(&mut buf).map_err(StreamIoError::Io)?;
            if n == 0 {
                return Err(StreamIoError::Closed);
            }
            rx_total += n;
            let mut rem = buf.get(..n).unwrap_or_default();
            while !rem.is_empty() {
                let (used, result) = self.rx.push_slice(rem);
                if let Ok(Some(frame)) = result
                    && !self.link.handle(&frame)
                {
                    up(&mut self.link, &frame);
                    if !self.link.is_free() {
                        tx_total += self.write_pending(port).map_err(StreamIoError::Io)?;
                    }
                }
                rem = rem.get(used.max(1)..).unwrap_or_default();
            }
            tx_total += self.write_pending(port).map_err(StreamIoError::Io)?;
        }
        if tx_total > 0 {
            port.flush().map_err(StreamIoError::Io)?;
        }
        Ok((rx_total, tx_total))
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
    stats: PortStats,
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
        match self.device.pump_read::<S, RX_BUF>(&mut self.port, on_frame) {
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
}

impl<S: Write, const RX: usize, const TX: usize, const RX_BUF: usize>
    StreamPort<S, RX, TX, RX_BUF>
{
    /// Writes all queued outbound frames directly without flushing.
    ///
    /// # Errors
    ///
    /// Any error returned by the port.
    pub fn write_pending(&mut self) -> Result<usize, S::Error> {
        match self.device.write_pending_counted(&mut self.port) {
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
    pub fn pump_write(&mut self) -> Result<usize, S::Error> {
        let total = self.write_pending()?;
        if total > 0
            && let Err(err) = self.port.flush()
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(err);
        }
        Ok(total)
    }

    /// Pipelines a multi-frame burst produced by `produce` over the port with a single
    /// `flush()` at the end. See [`StreamDevice::pump_burst`].
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub fn pump_burst<U>(
        &mut self,
        produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<usize, BurstError<S::Error, U>> {
        self.pump_burst_n(usize::MAX, produce)
            .map(|slice| slice.bytes)
    }

    /// Pipelines up to `max_frames` frames produced by `produce` over the port with a single
    /// `flush()` at the end so callers can interleave [`StreamPort::pump_until_idle`] and
    /// [`StreamPort::poll_and_write`] between slices.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub fn pump_burst_n<U>(
        &mut self,
        max_frames: usize,
        mut produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<BurstSlice, BurstError<S::Error, U>> {
        let mut bytes = 0_usize;
        let mut tx_frames = 0_u32;
        let mut buf = [0_u8; COALESCE_BUF];
        let mut buf_len = 0_usize;
        let mut led_pending = false;
        if let Err(io) = self.device.stage_pending(
            &mut self.port,
            &mut buf,
            &mut buf_len,
            &mut bytes,
            &mut tx_frames,
            &mut led_pending,
        ) {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(BurstError::Io(io));
        }
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.device.link) {
                Ok(true) => {
                    if let Err(io) = self.device.stage_pending(
                        &mut self.port,
                        &mut buf,
                        &mut buf_len,
                        &mut bytes,
                        &mut tx_frames,
                        &mut led_pending,
                    ) {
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
                    let res = flush_stage(&mut self.port, &buf, &mut buf_len, &mut bytes);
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
                        && let Err(io) = self.port.flush()
                    {
                        self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                        return Err(BurstError::Io(io));
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        let res = flush_stage(&mut self.port, &buf, &mut buf_len, &mut bytes);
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
            && let Err(io) = self.port.flush()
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
    pub fn poll_and_write(
        &mut self,
        now_ms: u32,
        mut on_poll: impl FnMut(&mut Link<TX>, u32),
    ) -> Result<usize, S::Error> {
        self.device.link.poll(now_ms);
        on_poll(&mut self.device.link, now_ms);
        self.pump_write()
    }
}

impl<S: Read + ReadReady + Write, const RX: usize, const TX: usize, const RX_BUF: usize>
    StreamPort<S, RX, TX, RX_BUF>
{
    /// Drains pending TX and ready RX (including replies staged by `on_frame`) until idle,
    /// flushing once at the end. Returns `(rx_bytes, tx_bytes)`.
    ///
    /// # Errors
    ///
    /// [`StreamIoError::Io`] or [`StreamIoError::Closed`].
    pub fn pump_until_idle(
        &mut self,
        mut on_frame: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<(usize, usize), StreamIoError<S::Error>> {
        let mut tx_total = self.write_pending().map_err(StreamIoError::Io)?;
        if !self.port.read_ready().map_err(|e| {
            self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
            StreamIoError::Io(e)
        })? {
            if tx_total > 0
                && let Err(io) = self.port.flush()
            {
                self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                return Err(StreamIoError::Io(io));
            }
            return Ok((0, tx_total));
        }
        let mut rx_total = 0;
        let mut buf = [0_u8; RX_BUF];
        for round in 0..MAX_IDLE_ROUNDS {
            if round > 0
                && !self.port.read_ready().map_err(|e| {
                    self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                    StreamIoError::Io(e)
                })?
            {
                break;
            }
            let n = self.port.read(&mut buf).map_err(|e| {
                self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                StreamIoError::Io(e)
            })?;
            if n == 0 {
                return Err(StreamIoError::Closed);
            }
            rx_total += n;
            self.stats.rx_bytes = self.stats.rx_bytes.wrapping_add(n as u64);
            let mut rem = buf.get(..n).unwrap_or_default();
            while !rem.is_empty() {
                let (used, result) = self.device.rx.push_slice(rem);
                if let Ok(Some(frame)) = result
                    && !self.device.link.handle(&frame)
                {
                    on_frame(&mut self.device.link, &frame);
                    if !self.device.link.is_free() {
                        tx_total += self.write_pending().map_err(StreamIoError::Io)?;
                    }
                }
                rem = rem.get(used.max(1)..).unwrap_or_default();
            }
            tx_total += self.write_pending().map_err(StreamIoError::Io)?;
        }
        if tx_total > 0
            && let Err(io) = self.port.flush()
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(StreamIoError::Io(io));
        }
        Ok((rx_total, tx_total))
    }
}
