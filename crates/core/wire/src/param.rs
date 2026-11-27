//! Zero-alloc `#![no_std]` versioned parameter-update (`ParamSet`) and acknowledgement
//! (`ParamAck`) wire codec.
//!
//! Carries typed `i32`, `u32`, and `bool` parameter batches with a monotonic `revision: u32`
//! inside any Orion topic sample or action payload. Zero floating-point operations and zero
//! 64-bit divisions are used anywhere in the codec.
//!
//! Wire layouts (little-endian, fail-closed):
//! ```text
//! ParamSet header (10 bytes):
//!   [0..2]  magic    = *b"OP"
//!   [2]     version  = 1
//!   [3]     flags    = bit 0: PARAM_FLAG_SNAPSHOT (bits 1..7 = 0)
//!   [4..8]  revision = u32 LE
//!   [8..10] count    = u16 LE
//!
//! Entry (repeated `count` times):
//!   id     u16 LE
//!   ty     u8 (1 = I32, 2 = U32, 3 = Bool)
//!   value  4 bytes LE for I32/U32, or 1 byte (0 or 1) for Bool
//!
//! ParamAck (16 bytes):
//!   [0..2]   magic            = *b"OA"
//!   [2]      version          = 1
//!   [3]      status           = ParamStatus as u8
//!   [4..8]   request_revision = u32 LE
//!   [8..12]  current_revision = u32 LE
//!   [12..14] rejected_id      = u16 LE (0 when Applied)
//!   [14..16] applied_count    = u16 LE
//! ```

/// Magic bytes starting every encoded `ParamSet`: `"OP"`.
pub const PARAM_SET_MAGIC: [u8; 2] = *b"OP";

/// Magic bytes starting every encoded [`ParamAck`]: `"OA"`.
pub const PARAM_ACK_MAGIC: [u8; 2] = *b"OA";

/// Current parameter wire format version.
pub const PARAM_VERSION: u8 = 1;

/// Flag bit indicating a full table snapshot rather than a partial delta update.
pub const PARAM_FLAG_SNAPSHOT: u8 = 0x01;

/// Mask of all defined `ParamSet` header flag bits.
const PARAM_FLAGS_MASK: u8 = PARAM_FLAG_SNAPSHOT;

/// Fixed byte length of the `ParamSet` header.
pub const PARAM_HEADER_LEN: usize = 10;

/// Fixed byte length of an encoded [`ParamAck`].
pub const PARAM_ACK_LEN: usize = 16;

/// Maximum wire bytes occupied by a single encoded [`ParamEntry`].
pub const PARAM_ENTRY_MAX_LEN: usize = 7;

/// Supported parameter value types (integer & boolean only; zero soft-float on bare-metal MCUs).
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamType {
    /// Signed 32-bit integer.
    I32 = 1,
    /// Unsigned 32-bit integer.
    U32 = 2,
    /// Boolean (`0` or `1`).
    Bool = 3,
}

impl ParamType {
    /// Decodes a wire type tag, failing closed on unknown values.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(Self::I32),
            2 => Some(Self::U32),
            3 => Some(Self::Bool),
            _ => None,
        }
    }
}

/// Typed parameter value carried inside a [`ParamEntry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamValue {
    /// Signed 32-bit integer.
    I32(i32),
    /// Unsigned 32-bit integer.
    U32(u32),
    /// Boolean value.
    Bool(bool),
}

impl ParamValue {
    /// Wire type tag of this value.
    #[must_use]
    pub const fn ty(self) -> ParamType {
        match self {
            Self::I32(_) => ParamType::I32,
            Self::U32(_) => ParamType::U32,
            Self::Bool(_) => ParamType::Bool,
        }
    }

    /// Encoded wire byte length of an entry holding this value (`id + ty + payload`).
    #[must_use]
    pub const fn entry_len(self) -> usize {
        match self {
            Self::I32(_) | Self::U32(_) => 7,
            Self::Bool(_) => 4,
        }
    }

    /// Extracts an `i32` if this is [`ParamValue::I32`].
    #[must_use]
    pub const fn as_i32(self) -> Option<i32> {
        match self {
            Self::I32(v) => Some(v),
            _ => None,
        }
    }

    /// Extracts a `u32` if this is [`ParamValue::U32`].
    #[must_use]
    pub const fn as_u32(self) -> Option<u32> {
        match self {
            Self::U32(v) => Some(v),
            _ => None,
        }
    }

    /// Extracts a `bool` if this is [`ParamValue::Bool`].
    #[must_use]
    pub const fn as_bool(self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(v),
            _ => None,
        }
    }
}

/// One `(id, value)` entry inside a `ParamSet`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParamEntry {
    /// Caller-assigned parameter identifier.
    pub id: u16,
    /// Typed parameter value.
    pub value: ParamValue,
}

/// Why encoding or decoding a `ParamSet` or `ParamAck` failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamError {
    /// Not enough room in the backing buffer.
    BufferTooSmall,
    /// Entry count exceeded `u16::MAX` or flags were invalid.
    TooLarge,
    /// Bad magic, unknown version/type/status, non-zero reserved flags, or truncated/trailing data.
    Malformed,
}

/// Outcome of validating and atomically applying a `ParamSet` against a parameter table.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamStatus {
    /// All entries validated and applied atomically; revision advanced.
    Applied = 0,
    /// Request revision was zero or not strictly newer than the current revision.
    StaleRevision = 1,
    /// An entry referenced an unknown parameter `id`.
    UnknownParam = 2,
    /// An entry's type did not match the table specification for `id`.
    TypeMismatch = 3,
    /// An entry's value fell outside `[min, max]` under a fail-closed refusal policy.
    OutOfRange = 4,
    /// The `ParamSet` payload failed wire decoding.
    Malformed = 5,
}

impl ParamStatus {
    /// Decodes a wire status byte, failing closed on unknown values.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::Applied),
            1 => Some(Self::StaleRevision),
            2 => Some(Self::UnknownParam),
            3 => Some(Self::TypeMismatch),
            4 => Some(Self::OutOfRange),
            5 => Some(Self::Malformed),
            _ => None,
        }
    }
}

/// Compact 16-byte reply acknowledging or rejecting an atomic `ParamSet`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParamAck {
    /// Apply or refusal outcome.
    pub status: ParamStatus,
    /// Revision carried by the incoming `ParamSet` (`0` if undecodable).
    pub request_revision: u32,
    /// Table's authoritative monotonic revision after handling the request.
    pub current_revision: u32,
    /// Offending parameter `id` when refused, or `0` on [`ParamStatus::Applied`].
    pub rejected_id: u16,
    /// Number of entries committed (`0` on refusal).
    pub applied_count: u16,
}

impl ParamAck {
    /// Encodes this acknowledgement into `out`, returning [`PARAM_ACK_LEN`] or `None` if too small.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        let dst = out.get_mut(..PARAM_ACK_LEN)?;
        dst[0] = PARAM_ACK_MAGIC[0];
        dst[1] = PARAM_ACK_MAGIC[1];
        dst[2] = PARAM_VERSION;
        dst[3] = self.status as u8;
        put_u32_le(dst, 4, self.request_revision)?;
        put_u32_le(dst, 8, self.current_revision)?;
        put_u16_le(dst, 12, self.rejected_id)?;
        put_u16_le(dst, 14, self.applied_count)?;
        Some(PARAM_ACK_LEN)
    }

    /// Decodes and validates a 16-byte [`ParamAck`] from `input`.
    ///
    /// # Errors
    ///
    /// [`ParamError::Malformed`] if magic, version, status, or exact length fail validation.
    pub fn decode(input: &[u8]) -> Result<Self, ParamError> {
        if input.len() != PARAM_ACK_LEN {
            return Err(ParamError::Malformed);
        }
        if input[0] != PARAM_ACK_MAGIC[0]
            || input[1] != PARAM_ACK_MAGIC[1]
            || input[2] != PARAM_VERSION
        {
            return Err(ParamError::Malformed);
        }
        let status = ParamStatus::from_u8(input[3]).ok_or(ParamError::Malformed)?;
        Ok(Self {
            status,
            request_revision: get_u32_le(input, 4).ok_or(ParamError::Malformed)?,
            current_revision: get_u32_le(input, 8).ok_or(ParamError::Malformed)?,
            rejected_id: get_u16_le(input, 12).ok_or(ParamError::Malformed)?,
            applied_count: get_u16_le(input, 14).ok_or(ParamError::Malformed)?,
        })
    }
}

#[inline]
fn put_u16_le(dst: &mut [u8], at: usize, v: u16) -> Option<()> {
    let [b0, b1] = v.to_le_bytes();
    let s = dst.get_mut(at..at + 2)?;
    s[0] = b0;
    s[1] = b1;
    Some(())
}

#[inline]
fn put_u32_le(dst: &mut [u8], at: usize, v: u32) -> Option<()> {
    let [b0, b1, b2, b3] = v.to_le_bytes();
    let s = dst.get_mut(at..at + 4)?;
    s[0] = b0;
    s[1] = b1;
    s[2] = b2;
    s[3] = b3;
    Some(())
}

#[inline]
fn get_u16_le(src: &[u8], at: usize) -> Option<u16> {
    let s = src.get(at..at + 2)?;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn get_u32_le(src: &[u8], at: usize) -> Option<u32> {
    let s = src.get(at..at + 4)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn write_set_header(buf: &mut [u8], flags: u8, revision: u32, count: u16) -> Option<()> {
    let hdr = buf.get_mut(..PARAM_HEADER_LEN)?;
    hdr[0] = PARAM_SET_MAGIC[0];
    hdr[1] = PARAM_SET_MAGIC[1];
    hdr[2] = PARAM_VERSION;
    hdr[3] = flags;
    put_u32_le(hdr, 4, revision)?;
    put_u16_le(hdr, 8, count)?;
    Some(())
}

/// Zero-alloc writer building a `ParamSet` inside a caller-owned byte slice.
#[derive(Debug)]
pub struct ParamSetWriter<'a> {
    buf: &'a mut [u8],
    flags: u8,
    revision: u32,
    len: usize,
    count: u16,
}

impl<'a> ParamSetWriter<'a> {
    /// Starts an empty update `ParamSet` at `revision` inside `buf`.
    ///
    /// # Errors
    ///
    /// [`ParamError::BufferTooSmall`] if `buf.len() < PARAM_HEADER_LEN`.
    pub fn new(buf: &'a mut [u8], revision: u32) -> Result<Self, ParamError> {
        Self::new_with_flags(buf, revision, 0)
    }

    /// Starts an empty `ParamSet` with explicit header `flags` (for example
    /// [`PARAM_FLAG_SNAPSHOT`]).
    ///
    /// # Errors
    ///
    /// [`ParamError::Malformed`] if undefined flag bits are set, or
    /// [`ParamError::BufferTooSmall`] if `buf.len() < PARAM_HEADER_LEN`.
    pub fn new_with_flags(buf: &'a mut [u8], revision: u32, flags: u8) -> Result<Self, ParamError> {
        if (flags & !PARAM_FLAGS_MASK) != 0 {
            return Err(ParamError::Malformed);
        }
        write_set_header(buf, flags, revision, 0).ok_or(ParamError::BufferTooSmall)?;
        Ok(Self {
            buf,
            flags,
            revision,
            len: PARAM_HEADER_LEN,
            count: 0,
        })
    }

    /// Number of entries appended so far.
    #[must_use]
    pub const fn count(&self) -> u16 {
        self.count
    }

    /// Current encoded byte length (including the 10-byte header).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether zero entries have been appended.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Appends one typed entry. Leaves the buffer unchanged on error.
    ///
    /// # Errors
    ///
    /// [`ParamError::TooLarge`] if `count == u16::MAX`, or [`ParamError::BufferTooSmall`] if
    /// the remaining buffer cannot hold the entry.
    pub fn push(&mut self, id: u16, value: ParamValue) -> Result<(), ParamError> {
        let next_count = self.count.checked_add(1).ok_or(ParamError::TooLarge)?;
        let need = value.entry_len();
        let end = self
            .len
            .checked_add(need)
            .ok_or(ParamError::BufferTooSmall)?;
        let slot = self
            .buf
            .get_mut(self.len..end)
            .ok_or(ParamError::BufferTooSmall)?;
        put_u16_le(slot, 0, id).ok_or(ParamError::BufferTooSmall)?;
        slot[2] = value.ty() as u8;
        match value {
            ParamValue::I32(v) => {
                put_u32_le(slot, 3, v.cast_unsigned()).ok_or(ParamError::BufferTooSmall)?;
            }
            ParamValue::U32(v) => {
                put_u32_le(slot, 3, v).ok_or(ParamError::BufferTooSmall)?;
            }
            ParamValue::Bool(v) => {
                slot[3] = u8::from(v);
            }
        }
        self.len = end;
        self.count = next_count;
        let _ = write_set_header(self.buf, self.flags, self.revision, self.count);
        Ok(())
    }

    /// Convenience helper appending an `i32` parameter entry.
    ///
    /// # Errors
    ///
    /// [`ParamError`].
    pub fn push_i32(&mut self, id: u16, value: i32) -> Result<(), ParamError> {
        self.push(id, ParamValue::I32(value))
    }

    /// Convenience helper appending a `u32` parameter entry.
    ///
    /// # Errors
    ///
    /// [`ParamError`].
    pub fn push_u32(&mut self, id: u16, value: u32) -> Result<(), ParamError> {
        self.push(id, ParamValue::U32(value))
    }

    /// Convenience helper appending a `bool` parameter entry.
    ///
    /// # Errors
    ///
    /// [`ParamError`].
    pub fn push_bool(&mut self, id: u16, value: bool) -> Result<(), ParamError> {
        self.push(id, ParamValue::Bool(value))
    }

    /// Finalized encoded bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.buf.get(..self.len).unwrap_or_default()
    }

    /// Consumes the writer and returns the finalized slice borrowing the original buffer.
    #[must_use]
    pub fn finish(self) -> &'a [u8] {
        self.buf.get(..self.len).unwrap_or_default()
    }
}

/// Zero-copy, fail-closed iterator over entries inside an encoded `ParamSet`.
#[derive(Clone, Debug)]
pub struct ParamSetReader<'a> {
    rest: &'a [u8],
    flags: u8,
    revision: u32,
    total: u16,
    remaining: u16,
    failed: bool,
}

impl<'a> ParamSetReader<'a> {
    /// Validates the 10-byte `ParamSet` header and prepares an entry iterator over `bytes`.
    ///
    /// # Errors
    ///
    /// [`ParamError::Malformed`] if magic, version, flags, or header length are invalid, or if
    /// an empty set (`count == 0`) carries trailing bytes.
    pub fn new(bytes: &'a [u8]) -> Result<Self, ParamError> {
        let hdr = bytes.get(..PARAM_HEADER_LEN).ok_or(ParamError::Malformed)?;
        if hdr[0] != PARAM_SET_MAGIC[0]
            || hdr[1] != PARAM_SET_MAGIC[1]
            || hdr[2] != PARAM_VERSION
            || (hdr[3] & !PARAM_FLAGS_MASK) != 0
        {
            return Err(ParamError::Malformed);
        }
        let flags = hdr[3];
        let revision = get_u32_le(hdr, 4).ok_or(ParamError::Malformed)?;
        let total = get_u16_le(hdr, 8).ok_or(ParamError::Malformed)?;
        let rest = bytes.get(PARAM_HEADER_LEN..).ok_or(ParamError::Malformed)?;
        if total == 0 && !rest.is_empty() {
            return Err(ParamError::Malformed);
        }
        Ok(Self {
            rest,
            flags,
            revision,
            total,
            remaining: total,
            failed: false,
        })
    }

    /// Monotonic revision number carried by this `ParamSet`.
    #[must_use]
    pub const fn revision(&self) -> u32 {
        self.revision
    }

    /// Header flags byte.
    #[must_use]
    pub const fn flags(&self) -> u8 {
        self.flags
    }

    /// Whether [`PARAM_FLAG_SNAPSHOT`] is set.
    #[must_use]
    pub const fn is_snapshot(&self) -> bool {
        (self.flags & PARAM_FLAG_SNAPSHOT) != 0
    }

    /// Total declared entry count.
    #[must_use]
    pub const fn declared(&self) -> u16 {
        self.total
    }

    /// Entries not yet yielded.
    #[must_use]
    pub const fn remaining(&self) -> u16 {
        self.remaining
    }
}

impl Iterator for ParamSetReader<'_> {
    type Item = Result<ParamEntry, ParamError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.remaining == 0 {
            return None;
        }
        let Some(id) = get_u16_le(self.rest, 0) else {
            self.failed = true;
            return Some(Err(ParamError::Malformed));
        };
        let Some(&raw_ty) = self.rest.get(2) else {
            self.failed = true;
            return Some(Err(ParamError::Malformed));
        };
        let Some(ty) = ParamType::from_u8(raw_ty) else {
            self.failed = true;
            return Some(Err(ParamError::Malformed));
        };
        let (value, used) = match ty {
            ParamType::I32 => {
                let Some(raw) = get_u32_le(self.rest, 3) else {
                    self.failed = true;
                    return Some(Err(ParamError::Malformed));
                };
                (ParamValue::I32(raw.cast_signed()), 7_usize)
            }
            ParamType::U32 => {
                let Some(raw) = get_u32_le(self.rest, 3) else {
                    self.failed = true;
                    return Some(Err(ParamError::Malformed));
                };
                (ParamValue::U32(raw), 7_usize)
            }
            ParamType::Bool => {
                let Some(&b) = self.rest.get(3) else {
                    self.failed = true;
                    return Some(Err(ParamError::Malformed));
                };
                if b > 1 {
                    self.failed = true;
                    return Some(Err(ParamError::Malformed));
                }
                (ParamValue::Bool(b == 1), 4_usize)
            }
        };
        let tail = self.rest.get(used..).unwrap_or_default();
        self.remaining -= 1;
        if self.remaining == 0 && !tail.is_empty() {
            self.failed = true;
            return Some(Err(ParamError::Malformed));
        }
        self.rest = tail;
        Some(Ok(ParamEntry { id, value }))
    }
}
