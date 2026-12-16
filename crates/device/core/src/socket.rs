//! A device on a length-prefixed socket: raw `[u32 LE len][frame]` ([`orion_wire::socket`]),
//! or plain `orion+tcp` (`"ORTC\0\x01"` preamble + `[0x00]` server status, then frames).

use orion_wire::FrameView;
use orion_wire::frame;
use orion_wire::socket::LENGTH_LEN;

use crate::{DeviceConfig, Link};

/// The six-byte plain-session preamble of `orion+tcp`: `"ORTC"`, mode `0` (plain), version `1`.
pub const PLAIN_PREAMBLE: [u8; 6] = [b'O', b'R', b'T', b'C', 0, 1];
/// The server's one-byte status saying the plain session is accepted.
const STATUS_OK: u8 = 0;

/// Unrecoverable socket-stream errors. Close and reconnect the underlying socket, then call
/// [`SocketDevice::reset`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SocketError {
    /// The server refused the plain `orion+tcp` preamble with this status byte (for example `1`
    /// when the server requires a signed session).
    PreambleRefused(u8),
    /// A length prefix claimed `len` bytes, which exceeds this device's `RX` buffer `max`.
    /// The stream cannot be resynchronized.
    TooLarge {
        /// The claimed frame length.
        len: usize,
        /// The device's `RX` limit.
        max: usize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Preamble {
    /// No preamble: raw length-prefixed frames from byte zero.
    None,
    /// Plain `orion+tcp`: sending the 6-byte preamble (`sent` bytes written so far),
    /// waiting for the 1-byte server status.
    Pending { sent: usize },
    /// Plain `orion+tcp`: server replied OK, frames follow.
    Ready,
    /// Unrecoverable error on this connection; requires [`SocketDevice::reset`].
    Failed(SocketError),
}

/// A device on a length-prefixed socket (TCP, Wi-Fi, Ethernet, or a raw socket stream).
/// `RX` is the longest frame it takes and `TX` the longest it sends.
#[derive(Debug)]
pub struct SocketDevice<const RX: usize, const TX: usize> {
    use_preamble: bool,
    preamble: Preamble,
    prefix: [u8; LENGTH_LEN],
    prefix_len: usize,
    expected: usize,
    rx: [u8; RX],
    rx_len: usize,
    /// The session, and what is waiting to be sent.
    pub link: Link<TX>,
}

impl<const RX: usize, const TX: usize> SocketDevice<RX, TX> {
    /// A device on a raw `[u32 LE len][frame]` socket, with no preamble.
    #[must_use]
    pub const fn new(config: DeviceConfig) -> Self {
        Self::with_preamble(config, false)
    }

    /// A device speaking plain `orion+tcp`: sends [`PLAIN_PREAMBLE`], expects a `[0x00]`
    /// status byte, then exchanges `[u32 LE len][frame]` frames.
    ///
    /// Pass [`DeviceConfig::client`] (or `roles: Roles::CLIENT`) when connecting to a network
    /// listener that offers `CLIENT | PEER`.
    #[must_use]
    pub const fn orion_tcp(config: DeviceConfig) -> Self {
        Self::with_preamble(config, true)
    }

    const fn with_preamble(config: DeviceConfig, use_preamble: bool) -> Self {
        Self {
            use_preamble,
            preamble: if use_preamble {
                Preamble::Pending { sent: 0 }
            } else {
                Preamble::None
            },
            prefix: [0; LENGTH_LEN],
            prefix_len: 0,
            expected: 0,
            rx: [0; RX],
            rx_len: 0,
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            link: Link::new_socket(config, RX),
            #[cfg(not(any(feature = "embedded-io", feature = "embedded-io-async")))]
            link: Link::new(config, RX),
        }
    }

    /// Whether the transport preamble (if any) has completed and frames may flow.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        matches!(self.preamble, Preamble::None | Preamble::Ready)
    }

    /// Resets receive/preamble buffers and session state for a fresh socket connection.
    pub fn reset(&mut self) {
        self.preamble = if self.use_preamble {
            Preamble::Pending { sent: 0 }
        } else {
            Preamble::None
        };
        self.prefix_len = 0;
        self.expected = 0;
        self.rx_len = 0;
        self.link.reset();
    }

    /// Feeds bytes read from the socket. Whole frames that are not the session's own are given
    /// to `up`, with the link to answer on. Bad frames whose length fits `RX` are skipped; an
    /// oversized length prefix or refused preamble returns [`SocketError`]. Reads no clock.
    ///
    /// # Errors
    ///
    /// [`SocketError::PreambleRefused`] or [`SocketError::TooLarge`].
    pub fn receive(
        &mut self,
        mut bytes: &[u8],
        mut up: impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<(), SocketError> {
        if let Preamble::Failed(error) = self.preamble {
            return Err(error);
        }
        if matches!(self.preamble, Preamble::Pending { .. }) {
            let Some((&status, rest)) = bytes.split_first() else {
                return Ok(());
            };
            if status != STATUS_OK {
                let error = SocketError::PreambleRefused(status);
                self.preamble = Preamble::Failed(error);
                return Err(error);
            }
            self.preamble = Preamble::Ready;
            bytes = rest;
        }
        while !bytes.is_empty() {
            // Fast path: when no partial frame is buffered and a whole `[u32 LE len][frame]`
            // is already contiguous in `bytes`, decode straight from `bytes` with zero copy.
            if self.prefix_len == 0
                && let Some(prefix) = bytes.first_chunk::<LENGTH_LEN>()
            {
                let len = u32::from_le_bytes(*prefix) as usize;
                if len > RX {
                    let error = SocketError::TooLarge { len, max: RX };
                    self.preamble = Preamble::Failed(error);
                    return Err(error);
                }
                let consumed = LENGTH_LEN.saturating_add(len);
                if let Some(raw) = bytes.get(LENGTH_LEN..consumed) {
                    bytes = bytes.get(consumed..).unwrap_or_default();
                    if len > 0
                        && let Ok(frame) = frame::decode(raw)
                        && !self.link.handle(&frame)
                    {
                        up(&mut self.link, &frame);
                    }
                    continue;
                }
            }
            if self.prefix_len < LENGTH_LEN {
                let need = LENGTH_LEN - self.prefix_len;
                let n = need.min(bytes.len());
                if let (Some(dst), Some(src)) = (
                    self.prefix.get_mut(self.prefix_len..self.prefix_len + n),
                    bytes.get(..n),
                ) {
                    for (to, from) in dst.iter_mut().zip(src) {
                        *to = *from;
                    }
                }
                self.prefix_len += n;
                bytes = bytes.get(n..).unwrap_or_default();
                if self.prefix_len < LENGTH_LEN {
                    break;
                }
                let len = u32::from_le_bytes(self.prefix) as usize;
                if len > RX {
                    let error = SocketError::TooLarge { len, max: RX };
                    self.preamble = Preamble::Failed(error);
                    return Err(error);
                }
                self.expected = len;
                self.rx_len = 0;
            }
            let need = self.expected - self.rx_len;
            let n = need.min(bytes.len());
            if let (Some(dst), Some(src)) = (
                self.rx.get_mut(self.rx_len..self.rx_len + n),
                bytes.get(..n),
            ) {
                for (to, from) in dst.iter_mut().zip(src) {
                    *to = *from;
                }
            }
            self.rx_len += n;
            bytes = bytes.get(n..).unwrap_or_default();
            if self.rx_len < self.expected {
                break;
            }
            let len = self.expected;
            self.prefix_len = 0;
            self.expected = 0;
            self.rx_len = 0;
            if let Some(raw) = self.rx.get(..len)
                && let Ok(frame) = frame::decode(raw)
                && !self.link.handle(&frame)
            {
                up(&mut self.link, &frame);
            }
        }
        Ok(())
    }

    /// Writes bytes for the socket into `out` and says how many. For [`SocketDevice::orion_tcp`],
    /// writes [`PLAIN_PREAMBLE`] first and holds session frames until the server accepts it.
    pub fn transmit(&mut self, out: &mut [u8]) -> usize {
        match self.preamble {
            Preamble::Failed(_) => 0,
            Preamble::Pending { ref mut sent } => {
                if *sent >= PLAIN_PREAMBLE.len() {
                    return 0;
                }
                let n = (PLAIN_PREAMBLE.len() - *sent).min(out.len());
                if let (Some(dst), Some(src)) =
                    (out.get_mut(..n), PLAIN_PREAMBLE.get(*sent..*sent + n))
                {
                    for (to, from) in dst.iter_mut().zip(src) {
                        *to = *from;
                    }
                }
                *sent += n;
                n
            }
            Preamble::None | Preamble::Ready => self.link.transmit_socket(out),
        }
    }

    /// Returns the next uncopied destination slice inside this device for direct socket reads.
    /// In steady state (`expected == 0 && prefix_len == 0`) this returns the remaining `self.rx`
    /// buffer so `[u32 LE len][frame]` (or a burst of frames) arrives in a single `read()`.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn next_rx_target(&mut self) -> Result<RxTarget<'_>, SocketError> {
        if let Preamble::Failed(error) = self.preamble {
            return Err(error);
        }
        if matches!(self.preamble, Preamble::Pending { .. }) {
            return Ok(RxTarget::Preamble);
        }
        if self.expected > 0 {
            return Ok(RxTarget::Body(
                self.rx
                    .get_mut(self.rx_len..self.expected)
                    .unwrap_or_default(),
            ));
        }
        if self.prefix_len > 0 {
            return Ok(RxTarget::Prefix(
                self.prefix
                    .get_mut(self.prefix_len..LENGTH_LEN)
                    .unwrap_or_default(),
            ));
        }
        Ok(RxTarget::Bulk(
            self.rx.get_mut(self.rx_len..).unwrap_or_default(),
        ))
    }

    /// Completes a 1-byte preamble status read.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn finish_rx_preamble(&mut self, status: u8) -> Result<(), SocketError> {
        if status != STATUS_OK {
            let error = SocketError::PreambleRefused(status);
            self.preamble = Preamble::Failed(error);
            return Err(error);
        }
        self.preamble = Preamble::Ready;
        Ok(())
    }

    /// Advances prefix assembly after `n` bytes were read directly into `self.prefix`.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn finish_rx_prefix(&mut self, n: usize) -> Result<(), SocketError> {
        self.prefix_len += n;
        if self.prefix_len == LENGTH_LEN {
            let len = u32::from_le_bytes(self.prefix) as usize;
            if len > RX {
                let error = SocketError::TooLarge { len, max: RX };
                self.preamble = Preamble::Failed(error);
                return Err(error);
            }
            if len == 0 {
                // Skip zero-length frame without issuing a zero-byte body read.
                self.prefix_len = 0;
            } else {
                self.expected = len;
                self.rx_len = 0;
            }
        }
        Ok(())
    }

    /// Advances frame-body assembly after `n` bytes were read directly into `self.rx`,
    /// decoding and dispatching the frame in place once complete.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn finish_rx_body(
        &mut self,
        n: usize,
        up: &mut impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> RxCounts {
        self.rx_len += n;
        if self.rx_len == self.expected {
            let len = self.expected;
            self.prefix_len = 0;
            self.expected = 0;
            self.rx_len = 0;
            if let Some(raw) = self.rx.get(..len)
                && let Ok(frame) = frame::decode(raw)
            {
                if !self.link.handle(&frame) {
                    up(&mut self.link, &frame);
                }
                return RxCounts { frames: 1, bad: 0 };
            }
            return RxCounts { frames: 0, bad: 1 };
        }
        RxCounts::default()
    }

    /// Parses all complete `[u32 LE len][frame]` packets from `self.rx[..self.rx_len + n]`
    /// in place with zero copy, dispatching non-session frames to `up`.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn finish_rx_bulk(
        &mut self,
        n: usize,
        up: &mut impl FnMut(&mut Link<TX>, &FrameView<'_>),
    ) -> Result<RxCounts, SocketError> {
        self.rx_len += n;
        let mut pos = 0;
        let mut counts = RxCounts::default();
        while self.rx_len - pos >= LENGTH_LEN {
            let Some(prefix) = self
                .rx
                .get(pos..)
                .and_then(<[u8]>::first_chunk::<LENGTH_LEN>)
            else {
                break;
            };
            let len = u32::from_le_bytes(*prefix) as usize;
            if len > RX {
                let error = SocketError::TooLarge { len, max: RX };
                self.preamble = Preamble::Failed(error);
                return Err(error);
            }
            if len == 0 {
                counts.bad = counts.bad.wrapping_add(1);
                pos += LENGTH_LEN;
                continue;
            }
            let frame_end = pos + LENGTH_LEN + len;
            if frame_end <= self.rx_len {
                if let Some(raw) = self.rx.get(pos + LENGTH_LEN..frame_end)
                    && let Ok(frame) = frame::decode(raw)
                {
                    if !self.link.handle(&frame) {
                        up(&mut self.link, &frame);
                    }
                    counts.frames = counts.frames.wrapping_add(1);
                } else {
                    counts.bad = counts.bad.wrapping_add(1);
                }
                pos = frame_end;
                continue;
            }
            if LENGTH_LEN + len > RX {
                // Rare frame within 3 bytes of exact RX capacity: move already-read body bytes
                // to index 0 and complete with a targeted `RxTarget::Body` read.
                let body_start = pos + LENGTH_LEN;
                let have = self.rx_len - body_start;
                self.rx.copy_within(body_start..self.rx_len, 0);
                self.prefix_len = LENGTH_LEN;
                self.expected = len;
                self.rx_len = have;
                return Ok(counts);
            }
            break;
        }
        if pos == self.rx_len {
            self.rx_len = 0;
        } else if pos > 0 {
            self.rx.copy_within(pos..self.rx_len, 0);
            self.rx_len -= pos;
        }
        Ok(counts)
    }

    /// Returns the direct preamble slice still to send, or whether frames may now be sent.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn tx_phase(&self) -> TxPhase {
        match self.preamble {
            Preamble::Failed(_) => TxPhase::Blocked,
            Preamble::Pending { sent } if sent < PLAIN_PREAMBLE.len() => TxPhase::Preamble(sent),
            Preamble::Pending { .. } => TxPhase::Blocked,
            Preamble::None | Preamble::Ready => TxPhase::Frames,
        }
    }

    /// Marks the plain `orion+tcp` preamble fully transmitted.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) fn mark_preamble_sent(&mut self) {
        if let Preamble::Pending { ref mut sent } = self.preamble {
            *sent = PLAIN_PREAMBLE.len();
        }
    }
}

#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
pub(crate) enum RxTarget<'a> {
    Preamble,
    Prefix(&'a mut [u8]),
    Body(&'a mut [u8]),
    Bulk(&'a mut [u8]),
}

#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[derive(Clone, Copy, Default)]
pub(crate) struct RxCounts {
    pub(crate) frames: u32,
    pub(crate) bad: u32,
}

#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
pub(crate) enum TxPhase {
    Blocked,
    Preamble(usize),
    Frames,
}
