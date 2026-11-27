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
