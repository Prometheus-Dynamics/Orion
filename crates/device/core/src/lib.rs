//! The device side of the wire, for a microcontroller.
//!
//! A device speaks the same frames as every other program: it says hello with the role
//! `device`, is welcomed, pings, and from then on sends and receives whatever the crates
//! above this one put on the link. This crate is the session and nothing more.
//!
//! - **No allocator, no clock, no I/O.** Buffers are part of the session and their sizes
//!   are the firmware's choice (`RX`, `TX`). The port moves bytes or CAN frames and passes
//!   a millisecond counter, which may wrap.
//! - **Three calls.** Feed what arrived ([`StreamDevice::receive`],
//!   [`CanDevice::receive_segment`]), which reads no clock and may run in an interrupt;
//!   call [`Link::poll`] with the counter; send what [`StreamDevice::transmit`] or
//!   [`CanDevice::next_segment`] hands out.
//! - **Never gives up, never slows down.** Hello is said again at the same pace until the
//!   host answers. A host that goes quiet for a few heartbeats is taken for gone and hello
//!   starts again. Only a host that says no is left alone for a while.
//! - **One frame out at a time.** [`Link::send_with`] takes a frame when the last one has been
//!   handed to the port, and says busy otherwise. The session's own frames (hello, ping,
//!   pong) have a small buffer of their own and go first.
//!
//! ```
//! use orion_device_core::{DeviceConfig, Event, StreamDevice};
//!
//! let mut device = StreamDevice::<128, 128>::new(DeviceConfig::new("imu-board"));
//! let mut out = [0_u8; 64];
//! for now_ms in 0..3_u32 {
//!     // device.receive(bytes_from_the_uart, |link, frame| { /* the layers above */ });
//!     device.link.poll(now_ms);
//!     while let Some(event) = device.link.next_event() {
//!         if let Event::Connected { .. } = event { /* declare topics, register actions */ }
//!     }
//!     let n = device.transmit(&mut out);
//!     // uart.write(&out[..n]);
//!     # let _ = n;
//! }
//! ```

#![cfg_attr(not(test), no_std)]

pub mod codec;
mod link;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
mod link_io;
mod pacer;
mod requests;
mod socket;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
mod socket_io;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
mod stream_io;

/// Summary of one bounded burst slice returned by `pump_burst_n` / `send_burst_n`.
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BurstSlice {
    /// Total wire bytes written in this slice (including any frame already queued on entry).
    pub bytes: usize,
    /// Number of frames produced and written in this slice.
    pub frames: usize,
    /// `true` when `max_frames` was reached before `produce` returned `Ok(false)`.
    pub more: bool,
}

/// Error returned by multi-frame burst helpers (`pump_burst`, `send_burst`).
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BurstError<E, U> {
    /// The underlying port returned an I/O error while writing or flushing.
    Io(E),
    /// The caller's frame producer returned an error after flushing any previously written frames.
    Produce(U),
}

#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
impl<E: core::fmt::Display, U: core::fmt::Display> core::fmt::Display for BurstError<E, U> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "burst I/O error: {err}"),
            Self::Produce(err) => write!(f, "burst producer error: {err}"),
        }
    }
}

#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
impl<E: core::fmt::Debug + core::fmt::Display, U: core::fmt::Debug + core::fmt::Display>
    core::error::Error for BurstError<E, U>
{
}

/// Zero-alloc transport health and throughput counters exposed by [`SocketPort`],
/// [`AsyncSocketPort`], [`StreamPort`], and [`AsyncStreamPort`]. All counters wrap on overflow.
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PortStats {
    /// Valid wire frames transmitted (including session control frames).
    pub tx_frames: u32,
    /// Valid wire frames received (including session control frames).
    pub rx_frames: u32,
    /// Wire bytes written to the underlying port.
    pub tx_bytes: u64,
    /// Wire bytes read from the underlying port.
    pub rx_bytes: u64,
    /// Corrupt, truncated, or oversized RX frames and stream resynchronizations.
    pub rx_errors: u32,
    /// Outbound `write` or `flush` I/O errors reported by the port.
    pub tx_errors: u32,
    /// Transport reconnects / port replacements (`replace_socket` / `replace_port`).
    pub reconnects: u32,
    /// Attempts to send while `Link`'s outbound slot was occupied (`SendError::Busy`).
    pub busy_drops: u32,
}

#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
impl PortStats {
    /// Zeroed counters, usable in `const` port constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            tx_frames: 0,
            rx_frames: 0,
            tx_bytes: 0,
            rx_bytes: 0,
            rx_errors: 0,
            tx_errors: 0,
            reconnects: 0,
            busy_drops: 0,
        }
    }
}

pub use link::{DeviceConfig, Event, Link, NAME_MAX, SendError, State};
pub use orion_msg_session::{RejectReason, Roles};
pub use orion_wire::packet::PacketStats;
pub use orion_wire::stream::StreamStats;
pub use orion_wire::{FrameView, INTERFACE_REVISION, SegmentMtu};
pub use pacer::{Lane, TxPacer};
pub use requests::{RETRY_MS, Request, Requests};
pub use socket::{PLAIN_PREAMBLE, SocketDevice, SocketError};
#[cfg(feature = "embedded-io-async")]
pub use socket_io::AsyncSocketPort;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
pub use socket_io::SocketIoError;
#[cfg(feature = "embedded-io")]
pub use socket_io::SocketPort;
#[cfg(feature = "embedded-io-async")]
pub use stream_io::AsyncStreamPort;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
pub use stream_io::StreamIoError;
#[cfg(feature = "embedded-io")]
pub use stream_io::StreamPort;

use orion_wire::{Reassembler, StreamDecoder};

/// A device on a byte stream: a UART, RS-485, USB serial. `RX` is the longest frame it
/// takes and `TX` the longest it sends.
#[derive(Debug)]
pub struct StreamDevice<const RX: usize, const TX: usize> {
    rx: StreamDecoder<RX>,
    /// The session, and what is waiting to be sent.
    pub link: Link<TX>,
}

impl<const RX: usize, const TX: usize> StreamDevice<RX, TX> {
    /// A device that is not connected yet.
    #[must_use]
    pub const fn new(config: DeviceConfig) -> Self {
        Self {
            rx: StreamDecoder::new(),
            link: Link::new(config, RX),
        }
    }

    /// Feeds bytes from the port. A whole frame that is not the session's own is given to
    /// `up`, with the link to answer on. Bytes that are not a frame are skipped to the next
    /// one. Reads no clock.
    pub fn receive(&mut self, mut bytes: &[u8], mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>)) {
        while !bytes.is_empty() {
            let (used, result) = self.rx.push_slice(bytes);
            if let Ok(Some(frame)) = result
                && !self.link.handle(&frame)
            {
                up(&mut self.link, &frame);
            }
            bytes = bytes.get(used.max(1)..).unwrap_or_default();
        }
    }

    /// Writes bytes for the port into `out` and says how many. Call it again when the port
    /// has room: a frame carries on where it stopped.
    pub fn transmit(&mut self, out: &mut [u8]) -> usize {
        self.link.transmit(out)
    }

    /// Resets the COBS decoder and session state (for example after reopening a serial port).
    pub fn reset(&mut self) {
        self.rx.reset();
        self.link.reset();
    }

    /// Receive framing and checksum counters kept by the COBS decoder.
    #[must_use]
    pub const fn rx_stats(&self) -> StreamStats {
        self.rx.stats()
    }

    /// Clears the COBS decoder's receive counters.
    pub fn reset_rx_stats(&mut self) {
        self.rx.reset_stats();
    }
}

/// A device on a CAN bus, classic or FD. `RX` is the longest frame it takes and `TX` the
/// longest it sends.
#[derive(Debug)]
pub struct CanDevice<const RX: usize, const TX: usize> {
    rx: Reassembler<RX>,
    mtu: SegmentMtu,
    /// The session, and what is waiting to be sent.
    pub link: Link<TX>,
}

impl<const RX: usize, const TX: usize> CanDevice<RX, TX> {
    /// A device that is not connected yet, on a bus whose frames are `mtu` long.
    #[must_use]
    pub const fn new(config: DeviceConfig, mtu: SegmentMtu) -> Self {
        Self {
            rx: Reassembler::new(),
            mtu,
            link: Link::new(config, RX),
        }
    }

    /// Feeds the data of one CAN frame addressed to this device. A whole frame that is not
    /// the session's own is given to `up`. Reads no clock.
    pub fn receive_segment(
        &mut self,
        segment: &[u8],
        up: impl FnOnce(&mut Link<TX>, &FrameView<'_>),
    ) {
        if let Ok(Some(frame)) = self.rx.push(segment)
            && !self.link.handle(&frame)
        {
            up(&mut self.link, &frame);
        }
    }

    /// Writes the data of the next CAN frame to send into `out`, which must hold a whole
    /// CAN frame's data, and says how long it is. `None` when there is nothing to send.
    pub fn next_segment(&mut self, out: &mut [u8]) -> Option<usize> {
        self.link.next_segment(self.mtu, out)
    }

    /// Resets the segment reassembler and session state (for example after bus-off recovery).
    pub fn reset(&mut self) {
        self.rx.reset();
        self.link.reset();
    }

    /// The segment MTU configured for this CAN bus.
    #[must_use]
    pub const fn mtu(&self) -> SegmentMtu {
        self.mtu
    }

    /// Receive framing, sequence, and checksum counters kept by the CAN segment reassembler.
    #[must_use]
    pub const fn rx_stats(&self) -> PacketStats {
        self.rx.stats()
    }

    /// Clears the CAN segment reassembler's receive counters.
    pub fn reset_rx_stats(&mut self) {
        self.rx.reset_stats();
    }
}
