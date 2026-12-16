use embedded_io::{Read, ReadReady, Write};
use orion_wire::FrameView;
use orion_wire::socket::LENGTH_LEN;

use super::{MAX_IDLE_ROUNDS, SocketIoError};
use crate::link_io::SocketTx;
use crate::socket::{RxCounts, RxTarget, TxPhase};
use crate::{
    BurstError, BurstSlice, DeviceConfig, Event, Link, PLAIN_PREAMBLE, PortStats, SocketDevice,
};

fn write_link_frames<W: Write, const TX: usize>(
    link: &mut Link<TX>,
    writer: &mut W,
) -> Result<(usize, u32), W::Error> {
    let mut total = 0;
    let mut frames = 0_u32;
    while let Some(tx) = link.socket_tx_next() {
        let own = match tx {
            SocketTx::Contiguous { own, bytes } => {
                writer.write_all(bytes)?;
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
                    writer.write_all(head)?;
                    writer.write_all(body)?;
                    total += head.len() + body.len();
                } else {
                    let rest = body.get(at - LENGTH_LEN..).unwrap_or_default();
                    writer.write_all(rest)?;
                    total += rest.len();
                }
                own
            }
        };
        link.socket_tx_done(own);
        frames = frames.wrapping_add(1);
    }
    Ok((total, frames))
}

impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
    fn read_one_ready<R>(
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
                let n = reader.read(&mut status).map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                self.finish_rx_preamble(status[0])
                    .map_err(SocketIoError::Protocol)?;
                Ok((n, RxCounts::default()))
            }
            RxTarget::Prefix(dst) => {
                let n = reader.read(dst).map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                self.finish_rx_prefix(n).map_err(SocketIoError::Protocol)?;
                Ok((n, RxCounts::default()))
            }
            RxTarget::Body(dst) => {
                let n = reader.read(dst).map_err(SocketIoError::Io)?;
                if n == 0 {
                    return Err(SocketIoError::Closed);
                }
                let counts = self.finish_rx_body(n, up);
                Ok((n, counts))
            }
            RxTarget::Bulk(dst) => {
                let n = reader.read(dst).map_err(SocketIoError::Io)?;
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

    fn write_pending_counted<W>(&mut self, writer: &mut W) -> Result<(usize, u32), W::Error>
    where
        W: Write,
    {
        match self.tx_phase() {
            TxPhase::Blocked => Ok((0, 0)),
            TxPhase::Preamble(sent) => {
                let rest = PLAIN_PREAMBLE.get(sent..).unwrap_or_default();
                writer.write_all(rest)?;
                self.mark_preamble_sent();
                Ok((rest.len(), 0))
            }
            TxPhase::Frames => write_link_frames(&mut self.link, writer),
        }
    }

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
        for _ in 0..MAX_IDLE_ROUNDS * 4 {
            if !reader.read_ready().map_err(SocketIoError::Io)? {
                break;
            }
            let (n, _) = self.read_one_ready(reader, &mut up)?;
            total += n;
        }
        Ok(total)
    }

    /// Writes all queued preamble and frame bytes directly from this device's internal
    /// buffers to `writer` without calling `writer.flush()`.
    ///
    /// Use this inside multi-frame loops and call `writer.flush()` once at the end, or use
    /// [`SocketDevice::pump_burst`].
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
    /// writing each staged frame immediately without intermediate flushes. If `produce`
    /// returns `Err(u)`, any bytes already written are flushed before returning
    /// [`BurstError::Produce`].
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] on write/flush failure, or [`BurstError::Produce`] if `produce` fails.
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
    /// [`BurstError::Io`] on write/flush failure, or [`BurstError::Produce`] if `produce` fails.
    pub fn pump_burst_n<W, U>(
        &mut self,
        writer: &mut W,
        max_frames: usize,
        mut produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<BurstSlice, BurstError<W::Error, U>>
    where
        W: Write,
    {
        let mut bytes = self.write_pending(writer).map_err(BurstError::Io)?;
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.link) {
                Ok(true) => {
                    bytes += self.write_pending(writer).map_err(BurstError::Io)?;
                    frames += 1;
                    if frames == max_frames {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(err) => {
                    if bytes > 0 {
                        writer.flush().map_err(BurstError::Io)?;
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        if bytes > 0 {
            writer.flush().map_err(BurstError::Io)?;
        }
        Ok(BurstSlice {
            bytes,
            frames,
            more,
        })
    }

    /// Drains queued TX, then pumps ready RX and any replies queued by `up` until idle
    /// (bounded to avoid starving the main loop), flushing `socket` once at the end.
    ///
    /// Returns `(rx_bytes, tx_bytes)`.
    ///
    /// # Errors
    ///
    /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
    pub fn pump_until_idle<S>(
        &mut self,
        socket: &mut S,
        mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<(usize, usize), SocketIoError<S::Error>>
    where
        S: Read + ReadReady + Write,
    {
        let mut rx_total = 0;
        let mut tx_total = self.write_pending(socket).map_err(SocketIoError::Io)?;
        for _ in 0..MAX_IDLE_ROUNDS {
            if !socket.read_ready().map_err(SocketIoError::Io)? {
                break;
            }
            let (n, _) = self.read_one_ready(socket, &mut up)?;
            rx_total += n;
            tx_total += self.write_pending(socket).map_err(SocketIoError::Io)?;
        }
        if tx_total > 0 {
            socket.flush().map_err(SocketIoError::Io)?;
        }
        Ok((rx_total, tx_total))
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
    stats: PortStats,
}

impl<S, const RX: usize, const TX: usize> SocketPort<S, RX, TX> {
    /// A port on a raw `[u32 LE len][frame]` socket, with no preamble.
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

    fn record_rx(&mut self, bytes: usize, counts: RxCounts) {
        self.stats.rx_bytes = self.stats.rx_bytes.wrapping_add(bytes as u64);
        self.stats.rx_frames = self.stats.rx_frames.wrapping_add(counts.frames);
        self.stats.rx_errors = self.stats.rx_errors.wrapping_add(counts.bad);
    }

    fn record_tx(&mut self, bytes: usize, frames: u32) {
        self.stats.tx_bytes = self.stats.tx_bytes.wrapping_add(bytes as u64);
        self.stats.tx_frames = self.stats.tx_frames.wrapping_add(frames);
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
        mut on_frame: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<usize, SocketIoError<S::Error>> {
        let mut total = 0;
        for _ in 0..MAX_IDLE_ROUNDS * 4 {
            let ready = match self.socket.read_ready() {
                Ok(ready) => ready,
                Err(err) => {
                    self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                    return Err(SocketIoError::Io(err));
                }
            };
            if !ready {
                break;
            }
            match self.device.read_one_ready(&mut self.socket, &mut on_frame) {
                Ok((n, outcome)) => {
                    total += n;
                    self.record_rx(n, outcome);
                }
                Err(err) => {
                    if matches!(err, SocketIoError::Protocol(_) | SocketIoError::Io(_)) {
                        self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                    }
                    return Err(err);
                }
            }
        }
        Ok(total)
    }
}

impl<S: Write, const RX: usize, const TX: usize> SocketPort<S, RX, TX> {
    /// Writes all queued outbound preamble and frame bytes directly without flushing.
    ///
    /// # Errors
    ///
    /// Any error returned by the socket.
    pub fn write_pending(&mut self) -> Result<usize, S::Error> {
        match self.device.write_pending_counted(&mut self.socket) {
            Ok((n, frames)) => {
                self.record_tx(n, frames);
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
    pub fn pump_write(&mut self) -> Result<usize, S::Error> {
        let total = self.write_pending()?;
        if total > 0
            && let Err(err) = self.socket.flush()
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(err);
        }
        Ok(total)
    }

    /// Pipelines a multi-frame burst produced by `produce` over the socket with a single
    /// `flush()` at the end. See [`SocketDevice::pump_burst`].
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

    /// Pipelines up to `max_frames` frames produced by `produce` over the socket with a single
    /// `flush()` at the end so callers can interleave [`SocketPort::pump_until_idle`] and
    /// [`SocketPort::poll_and_write`] between slices.
    ///
    /// # Errors
    ///
    /// [`BurstError::Io`] or [`BurstError::Produce`].
    pub fn pump_burst_n<U>(
        &mut self,
        max_frames: usize,
        mut produce: impl FnMut(&mut Link<TX>) -> Result<bool, U>,
    ) -> Result<BurstSlice, BurstError<S::Error, U>> {
        let mut bytes = self.write_pending().map_err(BurstError::Io)?;
        let mut frames = 0_usize;
        let mut more = false;
        while frames < max_frames {
            match produce(&mut self.device.link) {
                Ok(true) => {
                    bytes += self.write_pending().map_err(BurstError::Io)?;
                    frames += 1;
                    if frames == max_frames {
                        more = true;
                        break;
                    }
                }
                Ok(false) => break,
                Err(err) => {
                    if bytes > 0
                        && let Err(io) = self.socket.flush()
                    {
                        self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
                        return Err(BurstError::Io(io));
                    }
                    return Err(BurstError::Produce(err));
                }
            }
        }
        if bytes > 0
            && let Err(io) = self.socket.flush()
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

impl<S: Read + ReadReady + Write, const RX: usize, const TX: usize> SocketPort<S, RX, TX> {
    /// Drains pending TX and ready RX (including replies staged by `on_frame`) until idle,
    /// flushing once at the end. Returns `(rx_bytes, tx_bytes)`.
    ///
    /// # Errors
    ///
    /// [`SocketIoError::Io`], [`SocketIoError::Closed`], or [`SocketIoError::Protocol`].
    pub fn pump_until_idle(
        &mut self,
        mut on_frame: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<(usize, usize), SocketIoError<S::Error>> {
        let mut rx_total = 0;
        let mut tx_total = self.write_pending().map_err(SocketIoError::Io)?;
        for _ in 0..MAX_IDLE_ROUNDS {
            let ready = match self.socket.read_ready() {
                Ok(ready) => ready,
                Err(err) => {
                    self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                    return Err(SocketIoError::Io(err));
                }
            };
            if !ready {
                break;
            }
            let mut tx_err: Option<S::Error> = None;
            let res = {
                let target = self
                    .device
                    .next_rx_target()
                    .map_err(SocketIoError::Protocol);
                match target {
                    Err(err) => Err(err),
                    Ok(RxTarget::Preamble) => {
                        let mut status = [0_u8; 1];
                        match self.socket.read(&mut status) {
                            Ok(0) => Err(SocketIoError::Closed),
                            Ok(n) => self
                                .device
                                .finish_rx_preamble(status[0])
                                .map(|()| (n, RxCounts::default()))
                                .map_err(SocketIoError::Protocol),
                            Err(err) => Err(SocketIoError::Io(err)),
                        }
                    }
                    Ok(RxTarget::Prefix(dst)) => match self.socket.read(dst) {
                        Ok(0) => Err(SocketIoError::Closed),
                        Ok(n) => self
                            .device
                            .finish_rx_prefix(n)
                            .map(|()| (n, RxCounts::default()))
                            .map_err(SocketIoError::Protocol),
                        Err(err) => Err(SocketIoError::Io(err)),
                    },
                    Ok(RxTarget::Body(dst)) => match self.socket.read(dst) {
                        Ok(0) => Err(SocketIoError::Closed),
                        Ok(n) => Ok((n, self.device.finish_rx_body(n, &mut on_frame))),
                        Err(err) => Err(SocketIoError::Io(err)),
                    },
                    Ok(RxTarget::Bulk(dst)) => match self.socket.read(dst) {
                        Ok(0) => Err(SocketIoError::Closed),
                        Ok(n) => {
                            let socket = &mut self.socket;
                            let stats = &mut self.stats;
                            self.device
                                .finish_rx_bulk(n, &mut |link, frame| {
                                    if tx_err.is_some() {
                                        return;
                                    }
                                    on_frame(link, frame);
                                    if !link.is_free() {
                                        match write_link_frames(link, socket) {
                                            Ok((w, f)) => {
                                                tx_total += w;
                                                stats.tx_bytes =
                                                    stats.tx_bytes.wrapping_add(w as u64);
                                                stats.tx_frames = stats.tx_frames.wrapping_add(f);
                                            }
                                            Err(err) => {
                                                stats.tx_errors = stats.tx_errors.wrapping_add(1);
                                                tx_err = Some(err);
                                            }
                                        }
                                    }
                                })
                                .map(|counts| (n, counts))
                                .map_err(SocketIoError::Protocol)
                        }
                        Err(err) => Err(SocketIoError::Io(err)),
                    },
                }
            };
            match res {
                Ok((n, counts)) => {
                    rx_total += n;
                    self.record_rx(n, counts);
                }
                Err(err) => {
                    if matches!(err, SocketIoError::Protocol(_) | SocketIoError::Io(_)) {
                        self.stats.rx_errors = self.stats.rx_errors.wrapping_add(1);
                    }
                    return Err(err);
                }
            }
            if let Some(err) = tx_err {
                return Err(SocketIoError::Io(err));
            }
            tx_total += self.write_pending().map_err(SocketIoError::Io)?;
        }
        if tx_total > 0
            && let Err(io) = self.socket.flush()
        {
            self.stats.tx_errors = self.stats.tx_errors.wrapping_add(1);
            return Err(SocketIoError::Io(io));
        }
        Ok((rx_total, tx_total))
    }
}
