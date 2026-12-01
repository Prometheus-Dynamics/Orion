//! Zero-alloc `#![no_std]` structured diagnostic event stream, batch framing, and bounded ring.
//!
//! Designed so microcontrollers can record boot faults, link errors, thermal trips, or firmware
//! rollbacks while disconnected from the host and burst-flush them in exact ascending sequence
//! order once a session reconnects.
//!
//! ## Wire formats (all little-endian)
//!
//! **Single [`EventRecord`] (20 bytes exact, [`EVENT_RECORD_LEN`]):**
//!
//! | Offset | Size | Field | Meaning |
//! |--------|------|-------|---------|
//! | 0      | 4    | `seq` | Monotonic emitter sequence number (`>= 1`, wraps skipping `0`) |
//! | 4      | 8    | `ts_us` | Timestamp in microseconds |
//! | 12     | 1    | `severity` | [`event_severity`] (`0..=5`) |
//! | 13     | 1    | `subsystem` | [`event_subsystem`] (or user code `>= 10`) |
//! | 14     | 2    | `code` | Subsystem-specific event/fault code |
//! | 16     | 4    | `arg0` | Structured integer detail argument |
//!
//! **Event batch sample (`8 + count * 20` bytes):**
//!
//! | Offset | Size | Field | Meaning |
//! |--------|------|-------|---------|
//! | 0      | 2    | `magic` | `b"OE"` ([`EVENT_BATCH_MAGIC`]) |
//! | 2      | 1    | `version` | `1` ([`EVENT_BATCH_VERSION`]) |
//! | 3      | 1    | `count` | Number of 20-byte records (`0..=255`) |
//! | 4      | 4    | `dropped_when_full` | Cumulative records overwritten when ring was full |
//! | 8..    | `20*N` | `records` | Packed [`EventRecord`]s in ascending `seq` order |
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use crate::codec_io::{WireReader, WireWriter, has_magic, rd_slice, rd_u8, rd_u32, wr_u8};

/// Exact encoded byte length of one [`EventRecord`].
pub const EVENT_RECORD_LEN: usize = 20;

/// Magic bytes starting every encoded event batch payload.
pub const EVENT_BATCH_MAGIC: [u8; 2] = *b"OE";

/// Current wire version of the event batch framing.
pub const EVENT_BATCH_VERSION: u8 = 1;

/// Fixed byte length of the event batch header preceding packed records.
pub const EVENT_BATCH_HEADER_LEN: usize = 8;

/// Maximum number of records that fit in a single event batch header's `u8` count.
pub const EVENT_BATCH_MAX_RECORDS: usize = u8::MAX as usize;

/// Standard event severity levels (`0..=5`).
pub mod event_severity {
    /// Fine-grained trace event.
    pub const TRACE: u8 = 0;
    /// Debug diagnostic event.
    pub const DEBUG: u8 = 1;
    /// Informational lifecycle event (boot, ready, reconnect).
    pub const INFO: u8 = 2;
    /// Recoverable warning (thermal limit, retry, buffer pressure).
    pub const WARN: u8 = 3;
    /// Subsystem error (bus timeout, checksum failure, dropped frame).
    pub const ERROR: u8 = 4;
    /// Fatal fault (watchdog reset, panic, firmware rollback).
    pub const FATAL: u8 = 5;
    /// Highest valid severity value.
    pub const MAX: u8 = FATAL;

    /// Human-readable lowercase name for a severity code.
    #[must_use]
    pub const fn name(severity: u8) -> &'static str {
        match severity {
            TRACE => "trace",
            DEBUG => "debug",
            INFO => "info",
            WARN => "warn",
            ERROR => "error",
            FATAL => "fatal",
            _ => "invalid",
        }
    }
}

/// Generic subsystem identifiers (`0..=9` reserved; `>= 10` available for firmware).
pub mod event_subsystem {
    /// Boot, reset, watchdog, or panic subsystem.
    pub const SYSTEM: u8 = 0;
    /// Host link, serial, USB, or transport subsystem.
    pub const LINK: u8 = 1;
    /// Flash, filesystem, or non-volatile storage subsystem.
    pub const STORAGE: u8 = 2;
    /// Sensor, bus, or capture interface subsystem.
    pub const SENSOR: u8 = 3;
    /// Display or touch interface subsystem.
    pub const DISPLAY: u8 = 4;
    /// Firmware update or rollback subsystem.
    pub const OTA: u8 = 5;
    /// Power, battery, brownout, or thermal subsystem.
    pub const POWER: u8 = 6;
    /// Clock synchronization subsystem.
    pub const CLOCK: u8 = 7;
    /// Live parameter subsystem.
    pub const PARAMS: u8 = 8;
    /// Application or user-defined diagnostic subsystem.
    pub const USER: u8 = 9;

    /// Human-readable lowercase name for a subsystem code.
    #[must_use]
    pub const fn name(subsystem: u8) -> &'static str {
        match subsystem {
            SYSTEM => "system",
            LINK => "link",
            STORAGE => "storage",
            SENSOR => "sensor",
            DISPLAY => "display",
            OTA => "ota",
            POWER => "power",
            CLOCK => "clock",
            PARAMS => "params",
            USER => "user",
            _ => "custom",
        }
    }
}

/// Errors produced when validating, encoding, or decoding diagnostic events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventError {
    /// Destination buffer is too small for the record or batch.
    BufferTooSmall,
    /// Input slice is shorter than required by the header or record size.
    Truncated,
    /// Event batch magic did not match `b"OE"`.
    BadMagic,
    /// Event batch version is unsupported.
    UnsupportedVersion,
    /// Severity value exceeds [`event_severity::MAX`].
    InvalidSeverity,
    /// Input slice contained unexpected trailing bytes.
    TrailingBytes,
    /// Batch already reached [`EVENT_BATCH_MAX_RECORDS`] (`255`).
    BatchFull,
}

/// Compact 20-byte structured diagnostic event record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventRecord {
    /// Monotonically increasing sequence number assigned by the emitter (`>= 1`).
    pub seq: u32,
    /// Event timestamp in microseconds.
    pub ts_us: u64,
    /// Severity code ([`event_severity`]).
    pub severity: u8,
    /// Subsystem code ([`event_subsystem`] or firmware-defined `>= 10`).
    pub subsystem: u8,
    /// Subsystem-defined event or fault code.
    pub code: u16,
    /// Structured 32-bit detail argument.
    pub arg0: u32,
}

impl EventRecord {
    /// Zeroed placeholder record used for `const` ring initialization.
    pub const EMPTY: Self = Self {
        seq: 0,
        ts_us: 0,
        severity: event_severity::TRACE,
        subsystem: event_subsystem::SYSTEM,
        code: 0,
        arg0: 0,
    };

    /// Constructs a new [`EventRecord`].
    #[must_use]
    pub const fn new(
        seq: u32,
        ts_us: u64,
        severity: u8,
        subsystem: u8,
        code: u16,
        arg0: u32,
    ) -> Self {
        Self {
            seq,
            ts_us,
            severity,
            subsystem,
            code,
            arg0,
        }
    }

    /// Validates all field invariants (fail-closed).
    ///
    /// # Errors
    ///
    /// [`EventError::InvalidSeverity`] if `severity > event_severity::MAX`.
    pub const fn validate(&self) -> Result<(), EventError> {
        if self.severity > event_severity::MAX {
            return Err(EventError::InvalidSeverity);
        }
        Ok(())
    }

    /// Encodes this record as exactly 20 little-endian bytes into `dst`.
    ///
    /// # Errors
    ///
    /// [`EventError::InvalidSeverity`] or [`EventError::BufferTooSmall`].
    pub fn encode(&self, dst: &mut [u8]) -> Result<usize, EventError> {
        self.validate()?;
        if dst.len() < EVENT_RECORD_LEN {
            return Err(EventError::BufferTooSmall);
        }
        let mut w = WireWriter::new(dst);
        w.u32(self.seq).ok_or(EventError::BufferTooSmall)?;
        w.u64(self.ts_us).ok_or(EventError::BufferTooSmall)?;
        w.u8(self.severity).ok_or(EventError::BufferTooSmall)?;
        w.u8(self.subsystem).ok_or(EventError::BufferTooSmall)?;
        w.u16(self.code).ok_or(EventError::BufferTooSmall)?;
        w.u32(self.arg0).ok_or(EventError::BufferTooSmall)?;
        Ok(EVENT_RECORD_LEN)
    }

    /// Decodes a standalone 20-byte little-endian [`EventRecord`].
    ///
    /// # Errors
    ///
    /// [`EventError::Truncated`], [`EventError::TrailingBytes`], or [`EventError::InvalidSeverity`].
    pub fn decode(src: &[u8]) -> Result<Self, EventError> {
        if src.len() < EVENT_RECORD_LEN {
            return Err(EventError::Truncated);
        }
        if src.len() > EVENT_RECORD_LEN {
            return Err(EventError::TrailingBytes);
        }
        Self::decode_prefix(src)
    }

    /// Decodes one 20-byte [`EventRecord`] from the prefix of `src`.
    ///
    /// # Errors
    ///
    /// [`EventError::Truncated`] or [`EventError::InvalidSeverity`].
    pub fn decode_prefix(src: &[u8]) -> Result<Self, EventError> {
        let mut r = WireReader::new(src);
        let rec = Self {
            seq: r.u32().ok_or(EventError::Truncated)?,
            ts_us: r.u64().ok_or(EventError::Truncated)?,
            severity: r.u8().ok_or(EventError::Truncated)?,
            subsystem: r.u8().ok_or(EventError::Truncated)?,
            code: r.u16().ok_or(EventError::Truncated)?,
            arg0: r.u32().ok_or(EventError::Truncated)?,
        };
        rec.validate()?;
        Ok(rec)
    }
}

/// Zero-alloc writer packing multiple [`EventRecord`]s into one wire batch payload.
pub struct EventBatchWriter<'a> {
    buf: &'a mut [u8],
    count: u8,
    pos: usize,
}

impl<'a> EventBatchWriter<'a> {
    /// Starts a new event batch in `buf` carrying cumulative `dropped_when_full`.
    ///
    /// # Errors
    ///
    /// [`EventError::BufferTooSmall`] if `buf.len() < EVENT_BATCH_HEADER_LEN`.
    pub fn new(buf: &'a mut [u8], dropped_when_full: u32) -> Result<Self, EventError> {
        if buf.len() < EVENT_BATCH_HEADER_LEN {
            return Err(EventError::BufferTooSmall);
        }
        let mut w = WireWriter::new(buf);
        w.bytes(&EVENT_BATCH_MAGIC)
            .ok_or(EventError::BufferTooSmall)?;
        w.u8(EVENT_BATCH_VERSION)
            .ok_or(EventError::BufferTooSmall)?;
        w.u8(0).ok_or(EventError::BufferTooSmall)?;
        w.u32(dropped_when_full).ok_or(EventError::BufferTooSmall)?;
        Ok(Self {
            buf,
            count: 0,
            pos: EVENT_BATCH_HEADER_LEN,
        })
    }

    /// Appends one [`EventRecord`] to the batch.
    ///
    /// # Errors
    ///
    /// [`EventError::BatchFull`], [`EventError::InvalidSeverity`], or [`EventError::BufferTooSmall`].
    pub fn push(&mut self, rec: &EventRecord) -> Result<(), EventError> {
        if self.count == u8::MAX {
            return Err(EventError::BatchFull);
        }
        let end = self
            .pos
            .checked_add(EVENT_RECORD_LEN)
            .ok_or(EventError::BufferTooSmall)?;
        let dst = self
            .buf
            .get_mut(self.pos..end)
            .ok_or(EventError::BufferTooSmall)?;
        rec.encode(dst)?;
        self.pos = end;
        self.count += 1;
        wr_u8(self.buf, 3, self.count).ok_or(EventError::BufferTooSmall)?;
        Ok(())
    }

    /// Number of records currently packed.
    #[must_use]
    pub const fn count(&self) -> u8 {
        self.count
    }

    /// Total encoded byte length written so far.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.pos
    }

    /// Whether zero records have been written.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Finishes the batch and returns the exact encoded byte slice.
    #[must_use]
    pub fn finish(self) -> &'a [u8] {
        self.buf.get(..self.pos).unwrap_or_default()
    }
}

/// Zero-alloc fail-closed reader for an encoded event batch payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventBatchReader<'a> {
    records: &'a [u8],
    offset: usize,
    total_count: u8,
    dropped_when_full: u32,
}

impl<'a> EventBatchReader<'a> {
    /// Validates the entire batch header, exact length, and every record's severity upfront.
    ///
    /// # Errors
    ///
    /// [`EventError`] if the header, length, or any record is invalid.
    pub fn new(bytes: &'a [u8]) -> Result<Self, EventError> {
        if bytes.len() < EVENT_BATCH_HEADER_LEN {
            return Err(EventError::Truncated);
        }
        if !has_magic(bytes, EVENT_BATCH_MAGIC) {
            return Err(EventError::BadMagic);
        }
        if rd_u8(bytes, 2) != Some(EVENT_BATCH_VERSION) {
            return Err(EventError::UnsupportedVersion);
        }
        let total_count = rd_u8(bytes, 3).ok_or(EventError::Truncated)?;
        let dropped_when_full = rd_u32(bytes, 4).ok_or(EventError::Truncated)?;
        let expected = EVENT_BATCH_HEADER_LEN + (usize::from(total_count) * EVENT_RECORD_LEN);
        if bytes.len() < expected {
            return Err(EventError::Truncated);
        }
        if bytes.len() > expected {
            return Err(EventError::TrailingBytes);
        }
        let records =
            rd_slice(bytes, EVENT_BATCH_HEADER_LEN, expected).ok_or(EventError::Truncated)?;
        let mut at = 0_usize;
        while at < records.len() {
            if rd_u8(records, at + 12).unwrap_or(u8::MAX) > event_severity::MAX {
                return Err(EventError::InvalidSeverity);
            }
            at += EVENT_RECORD_LEN;
        }
        Ok(Self {
            records,
            offset: 0,
            total_count,
            dropped_when_full,
        })
    }

    /// Cumulative `dropped_when_full` count reported by the emitter ring.
    #[must_use]
    pub const fn dropped_when_full(&self) -> u32 {
        self.dropped_when_full
    }

    /// Total number of records carried in this batch.
    #[must_use]
    pub const fn total_count(&self) -> u8 {
        self.total_count
    }

    /// Number of unread records remaining in this iterator.
    #[must_use]
    pub const fn remaining(&self) -> usize {
        // Avoid integer division: track via count - consumed? Even simpler:
        // `total_count` is <= 255; compute remaining bytes / 20 only if needed, or track count!
        let mut rem = 0_usize;
        let mut at = self.offset;
        while at < self.records.len() {
            rem += 1;
            at += EVENT_RECORD_LEN;
        }
        rem
    }
}

impl Iterator for EventBatchReader<'_> {
    type Item = EventRecord;

    fn next(&mut self) -> Option<Self::Item> {
        let end = self.offset.checked_add(EVENT_RECORD_LEN)?;
        let rec = EventRecord::decode_prefix(self.records.get(self.offset..end)?).ok()?;
        self.offset = end;
        Some(rec)
    }
}

#[inline]
const fn wrap_inc(idx: usize, cap: usize) -> usize {
    let next = idx + 1;
    if next >= cap { 0 } else { next }
}

#[inline]
const fn wrap_add(idx: usize, delta: usize, cap: usize) -> usize {
    let sum = idx + delta;
    if sum >= cap { sum - cap } else { sum }
}

/// Fixed-capacity `#![no_std]` overwrite-oldest diagnostic ring buffer.
///
/// Uses zero heap allocation, zero `unsafe`, and zero integer division (`%` is never used),
/// making it safe in early-boot or panic paths on RV32IMC targets before any link exists.
#[derive(Clone, Debug)]
pub struct EventRing<const CAP: usize> {
    buf: [EventRecord; CAP],
    head: usize,
    len: usize,
    next_seq: u32,
    dropped_when_full: u32,
}

impl<const CAP: usize> EventRing<CAP> {
    /// Creates an empty ring whose first assigned `seq` is `1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            buf: [EventRecord::EMPTY; CAP],
            head: 0,
            len: 0,
            next_seq: 1,
            dropped_when_full: 0,
        }
    }

    /// Fixed record capacity `CAP`.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        CAP
    }

    /// Number of buffered records waiting to be flushed.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether no records are buffered.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether the ring is currently at full capacity.
    #[must_use]
    pub const fn is_full(&self) -> bool {
        self.len == CAP
    }

    /// Cumulative count of oldest records overwritten because the ring was full.
    #[must_use]
    pub const fn dropped_when_full(&self) -> u32 {
        self.dropped_when_full
    }

    /// Next sequence number that [`Self::push`] will assign.
    #[must_use]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Records one structured event, assigning the next monotonic `seq` (`>= 1`).
    ///
    /// When the ring is full, the oldest buffered record is overwritten and
    /// [`Self::dropped_when_full`] increments by 1.
    ///
    /// # Errors
    ///
    /// [`EventError::InvalidSeverity`] if `severity > event_severity::MAX`.
    pub fn push(
        &mut self,
        ts_us: u64,
        severity: u8,
        subsystem: u8,
        code: u16,
        arg0: u32,
    ) -> Result<u32, EventError> {
        if severity > event_severity::MAX {
            return Err(EventError::InvalidSeverity);
        }
        let seq = self.next_seq;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.insert(EventRecord::new(
            seq, ts_us, severity, subsystem, code, arg0,
        ));
        Ok(seq)
    }

    /// Inserts a pre-built [`EventRecord`] (for example restored from retained boot RAM) without
    /// overwriting its `seq`. Advances `next_seq` past `rec.seq` if needed.
    ///
    /// # Errors
    ///
    /// [`EventError::InvalidSeverity`] if `rec.severity > event_severity::MAX`.
    pub fn push_record(&mut self, rec: EventRecord) -> Result<(), EventError> {
        rec.validate()?;
        if rec.seq != 0 && (rec.seq.wrapping_sub(self.next_seq) as i32) >= 0 {
            let next = rec.seq.wrapping_add(1);
            self.next_seq = if next == 0 { 1 } else { next };
        }
        self.insert(rec);
        Ok(())
    }

    fn insert(&mut self, rec: EventRecord) {
        if CAP == 0 {
            self.dropped_when_full = self.dropped_when_full.wrapping_add(1);
            return;
        }
        if self.len == CAP {
            if let Some(slot) = self.buf.get_mut(self.head) {
                *slot = rec;
            }
            self.head = wrap_inc(self.head, CAP);
            self.dropped_when_full = self.dropped_when_full.wrapping_add(1);
        } else {
            let tail = wrap_add(self.head, self.len, CAP);
            if let Some(slot) = self.buf.get_mut(tail) {
                *slot = rec;
            }
            self.len += 1;
        }
    }

    /// Peeks at the oldest buffered record without removing it.
    #[must_use]
    pub fn peek(&self) -> Option<EventRecord> {
        self.peek_at(0)
    }

    /// Peeks at the record at logical `offset` from oldest (`0` = oldest).
    #[must_use]
    pub fn peek_at(&self, offset: usize) -> Option<EventRecord> {
        if offset >= self.len || CAP == 0 {
            return None;
        }
        self.buf.get(wrap_add(self.head, offset, CAP)).copied()
    }

    /// Removes and returns the oldest buffered record.
    pub fn pop(&mut self) -> Option<EventRecord> {
        if self.len == 0 || CAP == 0 {
            return None;
        }
        let rec = *self.buf.get(self.head)?;
        self.head = wrap_inc(self.head, CAP);
        self.len -= 1;
        Some(rec)
    }

    /// Removes up to `n` oldest records, returning how many were removed.
    pub fn pop_n(&mut self, n: usize) -> usize {
        let take = if n < self.len { n } else { self.len };
        if take == 0 || CAP == 0 {
            return 0;
        }
        self.head = wrap_add(self.head, take, CAP);
        self.len -= take;
        take
    }

    /// Drops all buffered records without altering `next_seq` or `dropped_when_full`.
    pub fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    /// Counts how many oldest records fit into a batch of at most `max_records` and
    /// `max_payload_bytes` without performing any division.
    #[must_use]
    pub fn batch_plan(&self, max_records: usize, max_payload_bytes: usize) -> (usize, usize) {
        if self.len == 0 || max_records == 0 || max_payload_bytes < EVENT_BATCH_HEADER_LEN {
            return (0, 0);
        }
        let limit = self.len.min(max_records).min(EVENT_BATCH_MAX_RECORDS);
        let mut count = 0_usize;
        let mut bytes = EVENT_BATCH_HEADER_LEN;
        while count < limit && bytes + EVENT_RECORD_LEN <= max_payload_bytes {
            count += 1;
            bytes += EVENT_RECORD_LEN;
        }
        if count == 0 { (0, 0) } else { (count, bytes) }
    }

    /// Encodes the oldest `count` buffered records into `dst` as one wire batch without popping
    /// them (call [`Self::pop_n`] once transmission succeeds).
    ///
    /// # Errors
    ///
    /// [`EventError`] if `count` exceeds buffered length or `dst` is too small.
    pub fn encode_batch(&self, count: usize, dst: &mut [u8]) -> Result<usize, EventError> {
        if count > EVENT_BATCH_MAX_RECORDS {
            return Err(EventError::BatchFull);
        }
        let take = count.min(self.len);
        let mut w = EventBatchWriter::new(dst, self.dropped_when_full)?;
        for i in 0..take {
            if let Some(rec) = self.peek_at(i) {
                w.push(&rec)?;
            }
        }
        Ok(w.len())
    }
}

impl<const CAP: usize> Default for EventRing<CAP> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_record_round_trips_and_rejects_bad_inputs() {
        let rec = EventRecord::new(
            42,
            0x0102_0304_0506_0708,
            event_severity::FATAL,
            event_subsystem::OTA,
            0xBEEF,
            0xDEAD_C0DE,
        );
        let mut buf = [0_u8; EVENT_RECORD_LEN];
        assert_eq!(rec.encode(&mut buf), Ok(EVENT_RECORD_LEN));
        assert_eq!(EventRecord::decode(&buf), Ok(rec));

        // Truncated / trailing / bad severity fail closed.
        assert_eq!(EventRecord::decode(&buf[..19]), Err(EventError::Truncated));
        let mut extra = [0_u8; EVENT_RECORD_LEN + 1];
        extra[..EVENT_RECORD_LEN].copy_from_slice(&buf);
        assert_eq!(EventRecord::decode(&extra), Err(EventError::TrailingBytes));

        let mut bad = buf;
        bad[12] = event_severity::MAX + 1;
        assert_eq!(EventRecord::decode(&bad), Err(EventError::InvalidSeverity));
    }

    #[test]
    fn event_ring_buffers_overwrites_oldest_and_flushes_in_exact_seq_order() {
        let mut ring = EventRing::<4>::new();
        for i in 0..6_u32 {
            let seq = ring
                .push(
                    u64::from(i) * 1_000,
                    event_severity::ERROR,
                    event_subsystem::SENSOR,
                    (100 + i) as u16,
                    i * 10,
                )
                .unwrap();
            assert_eq!(seq, i + 1);
        }
        assert_eq!(ring.len(), 4);
        assert!(ring.is_full());
        assert_eq!(ring.dropped_when_full(), 2);

        // Plan & encode a 3-record batch, verify reader, pop, then flush remaining 1 record.
        let (cnt1, bytes1) = ring.batch_plan(3, 128);
        assert_eq!(
            (cnt1, bytes1),
            (3, EVENT_BATCH_HEADER_LEN + 3 * EVENT_RECORD_LEN)
        );
        let mut wire = [0_u8; 128];
        let written = ring.encode_batch(cnt1, &mut wire[..bytes1]).unwrap();
        assert_eq!(written, bytes1);

        let reader = EventBatchReader::new(&wire[..written]).unwrap();
        assert_eq!(reader.dropped_when_full(), 2);
        assert_eq!(reader.total_count(), 3);
        let seqs: [u32; 3] = {
            let mut it = reader;
            [
                it.next().unwrap().seq,
                it.next().unwrap().seq,
                it.next().unwrap().seq,
            ]
        };
        assert_eq!(seqs, [3, 4, 5]);
        assert_eq!(ring.pop_n(cnt1), 3);
        assert_eq!(ring.len(), 1);
        assert_eq!(ring.pop().unwrap().seq, 6);
        assert!(ring.is_empty());
    }

    #[test]
    fn batch_reader_rejects_corrupt_header_length_or_severity() {
        let mut wire = [0_u8; EVENT_BATCH_HEADER_LEN + EVENT_RECORD_LEN];
        let mut w = EventBatchWriter::new(&mut wire, 7).unwrap();
        w.push(&EventRecord::new(
            1,
            500,
            event_severity::WARN,
            event_subsystem::POWER,
            7,
            8500,
        ))
        .unwrap();
        let len = w.len();

        let mut bad_magic = wire;
        bad_magic[0] = b'X';
        assert_eq!(
            EventBatchReader::new(&bad_magic[..len]),
            Err(EventError::BadMagic)
        );

        let mut bad_ver = wire;
        bad_ver[2] = 9;
        assert_eq!(
            EventBatchReader::new(&bad_ver[..len]),
            Err(EventError::UnsupportedVersion)
        );

        assert_eq!(
            EventBatchReader::new(&wire[..len - 1]),
            Err(EventError::Truncated)
        );

        let mut bad_sev = wire;
        bad_sev[EVENT_BATCH_HEADER_LEN + 12] = 99;
        assert_eq!(
            EventBatchReader::new(&bad_sev[..len]),
            Err(EventError::InvalidSeverity)
        );
    }
}
