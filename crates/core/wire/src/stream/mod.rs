//! Byte-stream transport (UART, RS-485, USB-CDC, TCP for testing): frames are COBS-encoded and
//! terminated with `0x00`; receivers resynchronize at the next `0x00` after any error.

mod decode;
mod encode;

use core::fmt;

pub use decode::{StreamDecoder, StreamStats};
pub use encode::EncoderState;
pub use encode::{StreamEncoder, encode_frame, encode_message, max_encoded_len};

/// Finds the first `0x00` byte in `bytes`, scanning one machine word at a time (4 bytes on
/// 32-bit targets, 8 bytes on 64-bit targets) with zero extra RAM and no `unsafe`.
#[cfg(feature = "stream-fast")]
#[inline]
pub(crate) fn find_zero(bytes: &[u8]) -> Option<usize> {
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

/// Copies non-zero bytes from `src` into `dst` (equal length) one machine word at a time until
/// either all bytes are copied or a `0x00` byte is encountered. Returns how many non-zero bytes
/// were copied (single pass, zero extra RAM, no `unsafe`).
#[cfg(feature = "stream-fast")]
#[inline]
pub(crate) fn copy_until_zero(src: &[u8], dst: &mut [u8]) -> usize {
    const W: usize = core::mem::size_of::<usize>();
    const LO: usize = usize::from_ne_bytes([0x01; W]);
    const HI: usize = usize::from_ne_bytes([0x80; W]);

    let (src_chunks, src_rem) = src.as_chunks::<W>();
    let (dst_chunks, dst_rem) = dst.as_chunks_mut::<W>();
    let mut copied = 0;
    for (&arr, out) in src_chunks.iter().zip(dst_chunks.iter_mut()) {
        let word = usize::from_ne_bytes(arr);
        let mask = word.wrapping_sub(LO) & !word & HI;
        if mask != 0 {
            for (&b, d) in arr.iter().zip(out.iter_mut()) {
                if b == 0 {
                    return copied;
                }
                *d = b;
                copied += 1;
            }
            return copied;
        }
        *out = arr;
        copied += W;
    }
    for (&b, d) in src_rem.iter().zip(dst_rem.iter_mut()) {
        if b == 0 {
            return copied;
        }
        *d = b;
        copied += 1;
    }
    copied
}

use crate::frame::FrameError;

/// Byte-stream encode/decode failures. Each corrupt packet is reported once, at its delimiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamError {
    /// The output buffer cannot hold the encoded stream bytes.
    BufferTooSmall {
        /// Bytes that always suffice ([`max_encoded_len`]).
        needed: usize,
        /// Bytes available.
        available: usize,
    },
    /// The packet decoded to more bytes than the decoder's buffer holds; it was discarded.
    Overflow,
    /// The packet ended inside a COBS block, so it was truncated or corrupted.
    Cobs,
    /// The decoded packet is not a valid frame (too short or bad CRC).
    Frame(FrameError),
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BufferTooSmall { needed, available } => {
                write!(
                    f,
                    "stream buffer too small: need {needed} bytes, have {available}"
                )
            }
            Self::Overflow => f.write_str("stream packet exceeds decoder buffer"),
            Self::Cobs => f.write_str("malformed cobs packet"),
            Self::Frame(err) => write!(f, "invalid stream frame: {err}"),
        }
    }
}

impl core::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Frame(err) => Some(err),
            _ => None,
        }
    }
}

impl From<FrameError> for StreamError {
    fn from(err: FrameError) -> Self {
        Self::Frame(err)
    }
}
