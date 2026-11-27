//! `no_std` `embedded-io` and `embedded-io-async` zero-copy TX and bulk-chunk RX adapters for
//! [`StreamDevice`] (UART, RS-485, USB-Serial-JTAG, USB-CDC).
//!
//! TX emits COBS data runs directly from [`Link`]'s internal frame slice without bouncing
//! multi-kilobyte payloads through an intermediate buffer, while coalescing tiny runs (`< 32`
//! bytes) into a small stack staging buffer so dense-zero payloads never spam 1-byte writes.
//! RX reads bulk chunks (`RX_BUF`, default 256 bytes) straight into [`StreamDevice::receive`].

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
const MAX_RUN: usize = 254;
/// Runs at or above this length are written zero-copy directly from `Link`'s buffer; shorter
/// runs are coalesced into [`COALESCE_BUF`] so dense-zero payloads avoid tiny writes.
pub(super) const DIRECT_MIN: usize = 32;
/// Stack staging buffer for coalescing COBS code bytes, delimiters, and short runs.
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
pub(super) struct CobsBlocks<'a> {
    bytes: &'a [u8],
    pos: usize,
    done: bool,
}

impl<'a> CobsBlocks<'a> {
    pub(super) const fn new(bytes: &'a [u8]) -> Self {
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
