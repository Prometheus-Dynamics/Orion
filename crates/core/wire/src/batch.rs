//! Zero-alloc, zero-copy batching of small telemetry records into a single wire payload.
//!
//! When a microcontroller produces high-rate small records (32–128 B sensor or health readings),
//! sending each as a separate wire frame multiplies COBS/TCP framing overhead, CRC-32C passes,
//! syscalls, and broker notifications. [`BatchWriter`] packs multiple tagged records into one
//! contiguous payload up to the link MTU, and [`BatchReader`] unpacks them zero-copy on any
//! host or device receiver.
//!
//! Format (little endian, `no_std`, no allocator):
//! ```text
//! Header (6 bytes):
//!   [0..2]  magic   = *b"OB"
//!   [2]     version = 1
//!   [3]     flags   = 0
//!   [4..6]  count   = u16 LE (number of packed records)
//!
//! Record (repeated `count` times):
//!   tag     varint(u16)
//!   dt_us   varint(u32)   (microseconds relative to batch base timestamp)
//!   len     varint(usize) (payload byte length)
//!   payload [u8; len]
//! ```

/// Magic bytes starting every encoded batch: `"OB"`.
pub const BATCH_MAGIC: [u8; 2] = *b"OB";

/// Current batch format version.
pub const BATCH_VERSION: u8 = 1;

/// Fixed byte length of the batch header.
pub const BATCH_HEADER_LEN: usize = 6;

/// Why encoding or decoding a batch failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchError {
    /// Not enough remaining room in the batch buffer for this record (caller may flush and retry).
    Full,
    /// Record or buffer cannot fit the batch format (buffer smaller than header or count overflow).
    TooLarge,
    /// Bad magic, unknown version, non-zero flags, truncated record, or trailing/missing bytes.
    Malformed,
}

/// One unpacked record borrowing its bytes straight from the batch payload (zero copy).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchRecord<'a> {
    /// Caller-chosen record / sensor / field identifier.
    pub tag: u16,
    /// Relative microsecond offset from the batch's base timestamp.
    pub dt_us: u32,
    /// Raw record bytes, borrowed directly from the batch slice.
    pub payload: &'a [u8],
}

/// Encodes a `u32` as unsigned LEB128 varint into `out`, returning bytes written or `None`.
#[inline]
pub(crate) fn put_varint_u32(mut v: u32, out: &mut [u8]) -> Option<usize> {
    let mut i = 0_usize;
    loop {
        let byte = (v & 0x7F) as u8;
        v >>= 7;
        let slot = out.get_mut(i)?;
        if v == 0 {
            *slot = byte;
            return Some(i + 1);
        }
        *slot = byte | 0x80;
        i += 1;
    }
}

/// Decodes an unsigned LEB128 varint `u32` from `input`, returning `(value, bytes_consumed)`.
#[inline]
pub(crate) fn take_varint_u32(input: &[u8]) -> Option<(u32, usize)> {
    let mut value = 0_u32;
    let mut shift = 0_u32;
    for (i, &byte) in input.iter().enumerate() {
        if shift >= 32 || (shift == 28 && (byte & 0xF0) != 0) {
            return None;
        }
        value |= u32::from(byte & 0x7F) << shift;
        if (byte & 0x80) == 0 {
            return Some((value, i + 1));
        }
        shift += 7;
    }
    None
}

/// Encodes one record into `buf` starting at `at`, returning the new length or `None` if full.
pub fn encode_record_into(
    buf: &mut [u8],
    at: usize,
    tag: u16,
    dt_us: u32,
    payload_len: usize,
    write: impl FnOnce(&mut [u8]) -> Option<()>,
) -> Option<usize> {
    let len_u32 = u32::try_from(payload_len).ok()?;
    let mut pos = at;
    pos += put_varint_u32(u32::from(tag), buf.get_mut(pos..)?)?;
    pos += put_varint_u32(dt_us, buf.get_mut(pos..)?)?;
    pos += put_varint_u32(len_u32, buf.get_mut(pos..)?)?;
    let end = pos.checked_add(payload_len)?;
    let dst = buf.get_mut(pos..end)?;
    write(dst)?;
    Some(end)
}

/// Writes the 6-byte batch header into the start of `buf`.
#[inline]
pub fn write_header(buf: &mut [u8], count: u16) -> Option<()> {
    let hdr = buf.get_mut(..BATCH_HEADER_LEN)?;
    let [lo, hi] = count.to_le_bytes();
    hdr[0] = BATCH_MAGIC[0];
    hdr[1] = BATCH_MAGIC[1];
    hdr[2] = BATCH_VERSION;
    hdr[3] = 0;
    hdr[4] = lo;
    hdr[5] = hi;
    Some(())
}

/// Zero-alloc batch writer borrowing a caller-provided byte slice.
#[derive(Debug)]
pub struct BatchWriter<'a> {
    buf: &'a mut [u8],
    len: usize,
    count: u16,
}

impl<'a> BatchWriter<'a> {
    /// Starts an empty batch inside `buf`.
    ///
    /// # Errors
    ///
    /// [`BatchError::TooLarge`] if `buf.len() < BATCH_HEADER_LEN`.
    pub fn new(buf: &'a mut [u8]) -> Result<Self, BatchError> {
        write_header(buf, 0).ok_or(BatchError::TooLarge)?;
        Ok(Self {
            buf,
            len: BATCH_HEADER_LEN,
            count: 0,
        })
    }

    /// Number of packed records.
    #[must_use]
    pub const fn count(&self) -> u16 {
        self.count
    }

    /// Whether zero records have been pushed.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Current encoded byte length (including the 6-byte header).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Free bytes remaining in the underlying buffer.
    #[must_use]
    pub const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.len)
    }

    /// Appends one record atomically. If it does not fit, leaves the batch unchanged and returns
    /// [`BatchError::Full`].
    ///
    /// # Errors
    ///
    /// [`BatchError::Full`] or [`BatchError::TooLarge`].
    pub fn push(&mut self, tag: u16, dt_us: u32, payload: &[u8]) -> Result<(), BatchError> {
        self.push_with(tag, dt_us, payload.len(), |dst| {
            // Same length by construction; zip avoids slice_len_mismatch panic formatting.
            for (to, from) in dst.iter_mut().zip(payload) {
                *to = *from;
            }
            Some(())
        })
    }

    /// Appends one record of length `payload_len`, letting `write` fill the exact slice straight
    /// inside the batch buffer with zero intermediate copy.
    ///
    /// # Errors
    ///
    /// [`BatchError::Full`] if it does not fit (or `write` returns `None`), or
    /// [`BatchError::TooLarge`] if `count == u16::MAX`.
    pub fn push_with(
        &mut self,
        tag: u16,
        dt_us: u32,
        payload_len: usize,
        write: impl FnOnce(&mut [u8]) -> Option<()>,
    ) -> Result<(), BatchError> {
        let next_count = self.count.checked_add(1).ok_or(BatchError::TooLarge)?;
        let Some(end) = encode_record_into(self.buf, self.len, tag, dt_us, payload_len, write)
        else {
            return Err(if self.count == 0 {
                BatchError::TooLarge
            } else {
                BatchError::Full
            });
        };
        self.len = end;
        self.count = next_count;
        let _ = write_header(self.buf, self.count);
        Ok(())
    }

    /// Resets the writer to empty, keeping the same backing slice.
    pub fn clear(&mut self) {
        self.len = BATCH_HEADER_LEN;
        self.count = 0;
        let _ = write_header(self.buf, 0);
    }

    /// Finalized encoded batch bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.buf.get(..self.len).unwrap_or_default()
    }

    /// Consumes the writer and returns the finalized encoded slice borrowing the original buffer.
    #[must_use]
    pub fn finish(self) -> &'a [u8] {
        self.buf.get(..self.len).unwrap_or_default()
    }
}

/// Zero-copy, zero-alloc fail-closed iterator over records packed by [`BatchWriter`].
#[derive(Clone, Debug)]
pub struct BatchReader<'a> {
    rest: &'a [u8],
    total: u16,
    remaining: u16,
    failed: bool,
}

impl<'a> BatchReader<'a> {
    /// Validates the batch header and prepares a zero-copy reader over `bytes`.
    ///
    /// # Errors
    ///
    /// [`BatchError::Malformed`] if magic, version, flags, or header length are invalid, or if
    /// an empty batch (`count == 0`) carries unexpected trailing bytes.
    pub fn new(bytes: &'a [u8]) -> Result<Self, BatchError> {
        let hdr = bytes.get(..BATCH_HEADER_LEN).ok_or(BatchError::Malformed)?;
        if hdr[0] != BATCH_MAGIC[0]
            || hdr[1] != BATCH_MAGIC[1]
            || hdr[2] != BATCH_VERSION
            || hdr[3] != 0
        {
            return Err(BatchError::Malformed);
        }
        let total = u16::from_le_bytes([hdr[4], hdr[5]]);
        let rest = bytes.get(BATCH_HEADER_LEN..).ok_or(BatchError::Malformed)?;
        if total == 0 && !rest.is_empty() {
            return Err(BatchError::Malformed);
        }
        Ok(Self {
            rest,
            total,
            remaining: total,
            failed: false,
        })
    }

    /// Total number of records declared in the batch header.
    #[must_use]
    pub const fn declared(&self) -> u16 {
        self.total
    }

    /// Records not yet yielded.
    #[must_use]
    pub const fn remaining(&self) -> u16 {
        self.remaining
    }
}

impl<'a> Iterator for BatchReader<'a> {
    type Item = Result<BatchRecord<'a>, BatchError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.remaining == 0 {
            return None;
        }
        let mut cur = self.rest;
        let Some((tag_u32, u1)) = take_varint_u32(cur) else {
            self.failed = true;
            return Some(Err(BatchError::Malformed));
        };
        let Ok(tag) = u16::try_from(tag_u32) else {
            self.failed = true;
            return Some(Err(BatchError::Malformed));
        };
        cur = cur.get(u1..).unwrap_or_default();
        let Some((dt_us, u2)) = take_varint_u32(cur) else {
            self.failed = true;
            return Some(Err(BatchError::Malformed));
        };
        cur = cur.get(u2..).unwrap_or_default();
        let Some((len_u32, u3)) = take_varint_u32(cur) else {
            self.failed = true;
            return Some(Err(BatchError::Malformed));
        };
        cur = cur.get(u3..).unwrap_or_default();
        let len = len_u32 as usize;
        let Some(payload) = cur.get(..len) else {
            self.failed = true;
            return Some(Err(BatchError::Malformed));
        };
        let tail = cur.get(len..).unwrap_or_default();
        self.remaining -= 1;
        // Fail closed if the final declared record leaves trailing garbage bytes.
        if self.remaining == 0 && !tail.is_empty() {
            self.failed = true;
            return Some(Err(BatchError::Malformed));
        }
        self.rest = tail;
        Some(Ok(BatchRecord {
            tag,
            dt_us,
            payload,
        }))
    }
}
