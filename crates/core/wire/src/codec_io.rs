//! Panic-free, zero-allocation byte read/write helpers for `orion-wire` codecs under
//! `#![deny(clippy::indexing_slicing)]` (I95).
//!
//! Uses `slice::get`, `slice::get_mut`, and Rust's stabilized `slice::as_array` so peer input
//! can never trigger an out-of-bounds panic on any target (MCU, ARM, RISC-V, x86_64).

#![allow(dead_code)]

use crate::crc32c;

/// Read a single `u8` at `off`, returning `None` if out of bounds.
#[inline]
pub(crate) fn rd_u8(buf: &[u8], off: usize) -> Option<u8> {
    buf.get(off).copied()
}

/// Read a single `i8` at `off`, returning `None` if out of bounds.
#[inline]
pub(crate) fn rd_i8(buf: &[u8], off: usize) -> Option<i8> {
    buf.get(off).map(|&b| b as i8)
}

/// Read a fixed-size byte array `[u8; N]` starting at `off`.
#[inline]
pub(crate) fn rd_array<const N: usize>(buf: &[u8], off: usize) -> Option<[u8; N]> {
    let end = off.checked_add(N)?;
    buf.get(off..end)?.as_array::<N>().copied()
}

/// Borrow a subslice `off..end` without panicking.
#[inline]
pub(crate) fn rd_slice(buf: &[u8], off: usize, end: usize) -> Option<&[u8]> {
    buf.get(off..end)
}

/// Read a little-endian `u16` at `off`.
#[inline]
pub(crate) fn rd_u16(buf: &[u8], off: usize) -> Option<u16> {
    rd_array::<2>(buf, off).map(u16::from_le_bytes)
}

/// Read a little-endian `i16` at `off`.
#[inline]
pub(crate) fn rd_i16(buf: &[u8], off: usize) -> Option<i16> {
    rd_array::<2>(buf, off).map(i16::from_le_bytes)
}

/// Read a little-endian `u32` at `off`.
#[inline]
pub(crate) fn rd_u32(buf: &[u8], off: usize) -> Option<u32> {
    rd_array::<4>(buf, off).map(u32::from_le_bytes)
}

/// Read a little-endian `i32` at `off`.
#[inline]
pub(crate) fn rd_i32(buf: &[u8], off: usize) -> Option<i32> {
    rd_array::<4>(buf, off).map(i32::from_le_bytes)
}

/// Read a little-endian `u64` at `off`.
#[inline]
pub(crate) fn rd_u64(buf: &[u8], off: usize) -> Option<u64> {
    rd_array::<8>(buf, off).map(u64::from_le_bytes)
}

/// Read a little-endian `i64` at `off`.
#[inline]
pub(crate) fn rd_i64(buf: &[u8], off: usize) -> Option<i64> {
    rd_array::<8>(buf, off).map(i64::from_le_bytes)
}

/// Write a single `u8` at `off`.
#[inline]
pub(crate) fn wr_u8(dst: &mut [u8], off: usize, val: u8) -> Option<()> {
    *dst.get_mut(off)? = val;
    Some(())
}

/// Copy `src` into `dst[off..off + src.len()]` without panicking.
#[inline]
pub(crate) fn wr_bytes(dst: &mut [u8], off: usize, src: &[u8]) -> Option<()> {
    let end = off.checked_add(src.len())?;
    dst.get_mut(off..end)?.copy_from_slice(src);
    Some(())
}

/// Write a little-endian `u16` at `off`.
#[inline]
pub(crate) fn wr_u16(dst: &mut [u8], off: usize, val: u16) -> Option<()> {
    wr_bytes(dst, off, &val.to_le_bytes())
}

/// Write a little-endian `i16` at `off`.
#[inline]
pub(crate) fn wr_i16(dst: &mut [u8], off: usize, val: i16) -> Option<()> {
    wr_bytes(dst, off, &val.to_le_bytes())
}

/// Write a little-endian `u32` at `off`.
#[inline]
pub(crate) fn wr_u32(dst: &mut [u8], off: usize, val: u32) -> Option<()> {
    wr_bytes(dst, off, &val.to_le_bytes())
}

/// Write a little-endian `i32` at `off`.
#[inline]
pub(crate) fn wr_i32(dst: &mut [u8], off: usize, val: i32) -> Option<()> {
    wr_bytes(dst, off, &val.to_le_bytes())
}

/// Write a little-endian `u64` at `off`.
#[inline]
pub(crate) fn wr_u64(dst: &mut [u8], off: usize, val: u64) -> Option<()> {
    wr_bytes(dst, off, &val.to_le_bytes())
}

/// Write a little-endian `i64` at `off`.
#[inline]
pub(crate) fn wr_i64(dst: &mut [u8], off: usize, val: i64) -> Option<()> {
    wr_bytes(dst, off, &val.to_le_bytes())
}

/// Verify trailing 4-byte little-endian Castagnoli CRC-32C covering `buf[..body_len]`.
#[inline]
pub(crate) fn verify_crc32c(buf: &[u8], body_len: usize) -> bool {
    let Some(body) = buf.get(..body_len) else {
        return false;
    };
    let Some(expected) = rd_u32(buf, body_len) else {
        return false;
    };
    crc32c(body) == expected
}

/// Compute Castagnoli CRC-32C over `dst[..body_len]` and write it at `body_len..body_len + 4`.
#[inline]
pub(crate) fn write_crc32c(dst: &mut [u8], body_len: usize) -> Option<()> {
    let crc = crc32c(dst.get(..body_len)?);
    wr_u32(dst, body_len, crc)
}

/// Check that the first two bytes of `buf` match `magic`.
#[inline]
pub(crate) fn has_magic(buf: &[u8], magic: [u8; 2]) -> bool {
    rd_array::<2>(buf, 0) == Some(magic)
}

/// Panic-free sequential byte reader over a borrowed slice.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WireReader<'a> {
    buf: &'a [u8],
}

impl<'a> WireReader<'a> {
    #[inline]
    pub(crate) const fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    #[inline]
    pub(crate) const fn remaining(&self) -> &'a [u8] {
        self.buf
    }

    #[inline]
    pub(crate) const fn len(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub(crate) fn u8(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }

    #[inline]
    pub(crate) fn i8(&mut self) -> Option<i8> {
        self.u8().map(|b| b as i8)
    }

    #[inline]
    pub(crate) fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (&arr, rest) = self.buf.split_first_chunk::<N>()?;
        self.buf = rest;
        Some(arr)
    }

    #[inline]
    pub(crate) fn slice(&mut self, len: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.buf.split_at_checked(len)?;
        self.buf = rest;
        Some(head)
    }

    #[inline]
    pub(crate) fn u16(&mut self) -> Option<u16> {
        self.array::<2>().map(u16::from_le_bytes)
    }

    #[inline]
    pub(crate) fn i16(&mut self) -> Option<i16> {
        self.array::<2>().map(i16::from_le_bytes)
    }

    #[inline]
    pub(crate) fn u32(&mut self) -> Option<u32> {
        self.array::<4>().map(u32::from_le_bytes)
    }

    #[inline]
    pub(crate) fn i32(&mut self) -> Option<i32> {
        self.array::<4>().map(i32::from_le_bytes)
    }

    #[inline]
    pub(crate) fn u64(&mut self) -> Option<u64> {
        self.array::<8>().map(u64::from_le_bytes)
    }

    #[inline]
    pub(crate) fn i64(&mut self) -> Option<i64> {
        self.array::<8>().map(i64::from_le_bytes)
    }
}

/// Panic-free sequential byte writer into a mutable slice.
pub(crate) struct WireWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> WireWriter<'a> {
    #[inline]
    pub(crate) fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub(crate) const fn written(&self) -> usize {
        self.pos
    }

    #[inline]
    pub(crate) fn u8(&mut self, val: u8) -> Option<()> {
        wr_u8(self.buf, self.pos, val)?;
        self.pos += 1;
        Some(())
    }

    #[inline]
    pub(crate) fn i8(&mut self, val: i8) -> Option<()> {
        self.u8(val as u8)
    }

    #[inline]
    pub(crate) fn bytes(&mut self, src: &[u8]) -> Option<()> {
        wr_bytes(self.buf, self.pos, src)?;
        self.pos = self.pos.checked_add(src.len())?;
        Some(())
    }

    #[inline]
    pub(crate) fn u16(&mut self, val: u16) -> Option<()> {
        self.bytes(&val.to_le_bytes())
    }

    #[inline]
    pub(crate) fn i16(&mut self, val: i16) -> Option<()> {
        self.bytes(&val.to_le_bytes())
    }

    #[inline]
    pub(crate) fn u32(&mut self, val: u32) -> Option<()> {
        self.bytes(&val.to_le_bytes())
    }

    #[inline]
    pub(crate) fn i32(&mut self, val: i32) -> Option<()> {
        self.bytes(&val.to_le_bytes())
    }

    #[inline]
    pub(crate) fn u64(&mut self, val: u64) -> Option<()> {
        self.bytes(&val.to_le_bytes())
    }

    #[inline]
    pub(crate) fn i64(&mut self, val: i64) -> Option<()> {
        self.bytes(&val.to_le_bytes())
    }

    #[inline]
    pub(crate) fn finish_crc32c(&mut self) -> Option<usize> {
        write_crc32c(self.buf, self.pos)?;
        self.pos = self.pos.checked_add(4)?;
        Some(self.pos)
    }
}
