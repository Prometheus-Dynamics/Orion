//! A frame's bytes viewed either as one encoded slice or as `header ‖ payload ‖ crc` parts, so the
//! transport encoders can emit a message without first assembling it in a second buffer.

use crate::crc::Crc32c;
use crate::frame::{CRC_LEN, FrameHeader, HEADER_LEN};

#[derive(Debug, Clone, Copy)]
pub(crate) struct FrameSource<'a> {
    head: [u8; HEADER_LEN],
    head_len: usize,
    body: &'a [u8],
    tail: [u8; CRC_LEN],
    tail_len: usize,
}

impl<'a> FrameSource<'a> {
    /// Bytes that are already a complete frame (or any opaque byte string).
    pub(crate) const fn raw(bytes: &'a [u8]) -> Self {
        Self {
            head: [0; HEADER_LEN],
            head_len: 0,
            body: bytes,
            tail: [0; CRC_LEN],
            tail_len: 0,
        }
    }

    /// A frame built on the fly from its header and payload; the CRC is computed here.
    pub(crate) fn message(header: FrameHeader, payload: &'a [u8]) -> Self {
        let head = header.to_bytes();
        let mut crc = Crc32c::new();
        crc.update(&head);
        crc.update(payload);
        Self {
            head,
            head_len: HEADER_LEN,
            body: payload,
            tail: crc.finish().to_le_bytes(),
            tail_len: CRC_LEN,
        }
    }

    pub(crate) const fn len(&self) -> usize {
        self.head_len
            .saturating_add(self.body.len())
            .saturating_add(self.tail_len)
    }

    /// The three parts in order, each as one slice.
    #[cfg(feature = "stream-fast")]
    fn parts(&self) -> [&[u8]; 3] {
        [
            self.head.get(..self.head_len).unwrap_or_default(),
            self.body,
            self.tail.get(..self.tail_len).unwrap_or_default(),
        ]
    }

    /// The contiguous bytes from `index` to the end of the part holding it (empty past the end).
    #[cfg(feature = "stream-fast")]
    pub(crate) fn run_at(&self, mut index: usize) -> &[u8] {
        for part in self.parts() {
            if index < part.len() {
                return part.get(index..).unwrap_or_default();
            }
            index -= part.len();
        }
        &[]
    }

    /// Copies the bytes from `index` into `out` as far as both reach; returns how many.
    #[cfg(feature = "stream-fast")]
    pub(crate) fn copy_to(&self, mut index: usize, out: &mut [u8]) -> usize {
        let mut written = 0;
        while written < out.len() {
            let run = self.run_at(index);
            if run.is_empty() {
                break;
            }
            let n = run.len().min(out.len() - written);
            if let (Some(to), Some(from)) = (out.get_mut(written..written + n), run.get(..n)) {
                for (d, s) in to.iter_mut().zip(from) {
                    *d = *s;
                }
            }
            written += n;
            index += n;
        }
        written
    }

    /// Copies nonzero bytes starting at `index` into `dst` in a single SWAR pass, stopping at the
    /// first `0x00` byte, the end of `dst`, or the end of the source. Returns `(copied, found_zero)`.
    #[cfg(feature = "stream-fast")]
    pub(crate) fn copy_nonzero_run(&self, mut index: usize, dst: &mut [u8]) -> (usize, bool) {
        let mut written = 0;
        while written < dst.len() {
            let part = self.run_at(index);
            if part.is_empty() {
                return (written, false);
            }
            let out = dst.get_mut(written..).unwrap_or_default();
            let (copied, zero) = copy_until_zero(part, out);
            written += copied;
            if zero {
                return (written, true);
            }
            index += copied;
        }
        (written, false)
    }

    /// From `index`, the number of nonzero bytes (at most `max`) and whether a zero follows them.
    #[cfg(feature = "stream-fast")]
    pub(crate) fn nonzero_run(&self, mut index: usize, max: usize) -> (usize, bool) {
        let mut run = 0;
        while run < max {
            let part = self.run_at(index);
            if part.is_empty() {
                return (run, false);
            }
            let part = part.get(..part.len().min(max - run)).unwrap_or_default();
            if let Some(zero) = crate::stream::find_zero(part) {
                return (run + zero, true);
            }
            run += part.len();
            index += part.len();
        }
        (run, false)
    }

    pub(crate) fn get(&self, index: usize) -> Option<u8> {
        if index < self.head_len {
            return self.head.get(index).copied();
        }
        let index = index - self.head_len;
        if index < self.body.len() {
            return self.body.get(index).copied();
        }
        let index = index - self.body.len();
        if index < self.tail_len {
            self.tail.get(index).copied()
        } else {
            None
        }
    }
}

/// Single-pass SWAR copy-until-zero: reads each native word once, checks for any `0x00` byte,
/// and copies non-zero words directly to `dst`.
#[cfg(feature = "stream-fast")]
#[inline]
fn copy_until_zero(src: &[u8], dst: &mut [u8]) -> (usize, bool) {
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
