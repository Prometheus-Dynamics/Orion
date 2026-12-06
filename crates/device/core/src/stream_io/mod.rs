//! `no_std` `embedded-io` and `embedded-io-async` coalesced COBS TX and bulk-chunk RX adapters
//! for [`StreamDevice`] (UART, RS-485, USB-Serial-JTAG, USB-CDC).
//!
//! TX streams COBS code bytes, data runs, and delimiters through a single 256-byte stack staging
//! buffer (an exact 4×64-byte USB full-speed packet multiple) so frames never emit 1-byte writes
//! to USB/UART drivers. RX reads bulk chunks (`RX_BUF`, default 256 bytes) straight into
//! [`StreamDevice::receive`].

use core::fmt;

#[cfg(feature = "embedded-io-async")]
mod asynchronous;
#[cfg(feature = "embedded-io")]
mod blocking;

#[cfg(feature = "embedded-io-async")]
pub use asynchronous::AsyncStreamPort;
#[cfg(feature = "embedded-io")]
pub use blocking::StreamPort;

/// Default stack chunk size (bytes) for bulk RX reads on [`StreamPort`] / [`AsyncStreamPort`].
pub(super) const DEFAULT_RX_BUF: usize = 256;
/// Longest COBS run: 254 non-zero data bytes behind a `0xFF` code byte.
pub(super) const MAX_RUN: usize = 254;
/// Stack staging buffer for coalescing COBS TX writes (4 × 64-byte USB-FS packets).
pub(super) const COALESCE_BUF: usize = 256;
/// Maximum RX iterations per `pump_until_idle` call so a peer flood cannot starve the main loop.
#[cfg(feature = "embedded-io")]
pub(super) const MAX_IDLE_ROUNDS: usize = 32;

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
pub(super) fn find_zero(bytes: &[u8]) -> Option<usize> {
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

/// Single-pass SWAR copy-until-zero: reads each native word once, checks for any `0x00` byte,
/// and copies non-zero words directly into `dst`. Returns `(copied, found_zero)`.
#[inline]
pub(super) fn copy_until_zero(src: &[u8], dst: &mut [u8]) -> (usize, bool) {
    const W: usize = core::mem::size_of::<usize>();
    const LO: usize = usize::from_ne_bytes([0x01; W]);
    const HI: usize = usize::from_ne_bytes([0x80; W]);

    let limit = src.len().min(dst.len());
    let (Some(s), Some(d)) = (src.get(..limit), dst.get_mut(..limit)) else {
        return (0, false);
    };
    let (src_chunks, src_tail) = s.as_chunks::<W>();
    let (dst_chunks, dst_tail) = d.as_chunks_mut::<W>();
    let mut copied = 0;
    for (&chunk, out) in src_chunks.iter().zip(dst_chunks.iter_mut()) {
        let word = usize::from_ne_bytes(chunk);
        if (word.wrapping_sub(LO) & !word & HI) != 0 {
            for (&b, slot) in chunk.iter().zip(out.iter_mut()) {
                if b == 0 {
                    return (copied, true);
                }
                *slot = b;
                copied += 1;
            }
            return (copied, true);
        }
        *out = chunk;
        copied += W;
    }
    for (&b, slot) in src_tail.iter().zip(dst_tail.iter_mut()) {
        if b == 0 {
            return (copied, true);
        }
        *slot = b;
        copied += 1;
    }
    (copied, false)
}

/// Reusable COBS TX staging state shared by blocking and async stream helpers.
pub(super) struct TxStage {
    pub(super) buf: [u8; COALESCE_BUF],
    pub(super) len: usize,
    pub(super) total: usize,
    pub(super) frames: u32,
    pub(super) led_pending: bool,
}

impl TxStage {
    pub(super) const fn new() -> Self {
        Self {
            buf: [0; COALESCE_BUF],
            len: 0,
            total: 0,
            frames: 0,
            led_pending: false,
        }
    }
}
