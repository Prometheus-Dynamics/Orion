//! Bounded, zero-alloc `#![no_std]` small-frame telemetry batcher.
//!
//! When a microcontroller streams high-rate small telemetry records (typically 32–128 B sensor,
//! encoder, or health frames), emitting each record in its own wire frame multiplies COBS/TCP
//! framing overhead, CRC-32C passes, syscalls, and broker wakeups. [`SampleBatch`] packs multiple
//! tagged records into a single fixed-capacity buffer using [`orion_wire::batch`], then flushes
//! the batch as one topic sample once full or on a periodic flush cadence.
//!
//! - **Zero heap allocation, `const fn new()`:** all storage lives inside `[u8; CAP]`.
//! - **Zero `busy_drops`:** [`SampleBatch::flush`] and [`SampleBatch::flush_wanted`] check
//!   [`Link::is_free`] before publishing so flushing into an occupied link never increments link
//!   `busy_drops`.
//! - **Zero-copy host unpack:** host or device receivers iterate records straight out of the
//!   received sample payload using [`orion_wire::BatchReader`].

use orion_device_core::{Link, SendError};
use orion_msg_topics::SampleFlags;
use orion_wire::batch::{
    BATCH_HEADER_LEN, BATCH_MAGIC, BATCH_VERSION, BatchError, encode_record_into, write_header,
};

use crate::{PublishError, TopicState, Topics};

/// Valid empty batch header returned by [`SampleBatch::as_bytes`] when no records are buffered.
const EMPTY_BATCH: [u8; BATCH_HEADER_LEN] =
    [BATCH_MAGIC[0], BATCH_MAGIC[1], BATCH_VERSION, 0, 0, 0];

/// Cumulative counters kept by a [`SampleBatch`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BatchStats {
    /// Total individual records appended into this batcher.
    pub records: u32,
    /// Total coalesced batch frames staged onto a [`Link`].
    pub batches_sent: u32,
    /// Records discarded via [`SampleBatch::flush_wanted`] (zero subscribers) or
    /// [`SampleBatch::discard`].
    pub dropped: u32,
}

impl BatchStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            records: 0,
            batches_sent: 0,
            dropped: 0,
        }
    }
}

/// Fixed-capacity `#![no_std]` telemetry batcher holding up to `CAP` encoded bytes.
///
/// Choose `CAP` so the batch payload plus the topic sample header fits comfortably inside your
/// `Link<TX>` frame capacity (for example `SampleBatch<1024>` with `Link<1100>` or
/// `SampleBatch<384>` with `Link<448>`).
#[derive(Debug)]
pub struct SampleBatch<const CAP: usize> {
    buf: [u8; CAP],
    len: usize,
    count: u16,
    stats: BatchStats,
}

impl<const CAP: usize> Default for SampleBatch<CAP> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CAP: usize> SampleBatch<CAP> {
    /// An empty batcher with zeroed counters.
    #[must_use]
    pub const fn new() -> Self {
        let len = if CAP >= BATCH_HEADER_LEN {
            BATCH_HEADER_LEN
        } else {
            CAP
        };
        Self {
            buf: [0; CAP],
            len,
            count: 0,
            stats: BatchStats::new(),
        }
    }

    /// Maximum encoded byte capacity (`CAP`).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        CAP
    }

    /// Number of packed records currently buffered.
    #[must_use]
    pub const fn count(&self) -> u16 {
        self.count
    }

    /// Whether zero records are currently buffered.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Current encoded byte length (including the 6-byte batch header).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Remaining free bytes in the batch buffer.
    #[must_use]
    pub const fn remaining(&self) -> usize {
        CAP.saturating_sub(self.len)
    }

    /// Cumulative record, batch-send, and drop counters.
    #[must_use]
    pub const fn stats(&self) -> BatchStats {
        self.stats
    }

    /// Resets the counters to zero without discarding buffered records.
    pub fn reset_stats(&mut self) {
        self.stats = BatchStats::new();
    }

    /// Empties the buffer without incrementing `stats.dropped` (for example after a reconnect).
    pub fn clear(&mut self) {
        self.count = 0;
        self.len = if CAP >= BATCH_HEADER_LEN {
            BATCH_HEADER_LEN
        } else {
            CAP
        };
    }

    /// Empties the buffer and adds any buffered record count to `stats.dropped`.
    pub fn discard(&mut self) {
        self.stats.dropped = self.stats.dropped.wrapping_add(u32::from(self.count));
        self.clear();
    }

    /// Finalized encoded batch bytes, ready to publish or pass to [`orion_wire::BatchReader`].
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        if self.count == 0 {
            &EMPTY_BATCH
        } else {
            self.buf.get(..self.len).unwrap_or(&EMPTY_BATCH)
        }
    }

    /// Appends one tagged record with relative microsecond offset `dt_us`.
    ///
    /// Returns [`BatchError::Full`] when the batch already holds records and cannot fit another
    /// (the caller should flush and retry), or [`BatchError::TooLarge`] when a single record can
    /// never fit in `CAP` (or `count == u16::MAX`).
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

    /// Appends one record of known length `payload_len`, letting `write` fill the exact slice
    /// straight inside the batch buffer with zero intermediate copy.
    ///
    /// # Errors
    ///
    /// [`BatchError::Full`] or [`BatchError::TooLarge`].
    pub fn push_with(
        &mut self,
        tag: u16,
        dt_us: u32,
        payload_len: usize,
        write: impl FnOnce(&mut [u8]) -> Option<()>,
    ) -> Result<(), BatchError> {
        if CAP < BATCH_HEADER_LEN {
            return Err(BatchError::TooLarge);
        }
        let next_count = self.count.checked_add(1).ok_or(BatchError::TooLarge)?;
        let Some(end) = encode_record_into(&mut self.buf, self.len, tag, dt_us, payload_len, write)
        else {
            return Err(if self.count == 0 {
                BatchError::TooLarge
            } else {
                BatchError::Full
            });
        };
        self.len = end;
        self.count = next_count;
        let _ = write_header(&mut self.buf, self.count);
        self.stats.records = self.stats.records.wrapping_add(1);
        Ok(())
    }

    /// Stages the buffered batch onto `link` as one sample of `(topic, field)` at `time_ns` if
    /// the batch is non-empty, `topic` is open, and `link.is_free()`.
    ///
    /// Returns `Ok(true)` when a batch frame was staged (clearing the buffer), or `Ok(false)`
    /// when the batch is empty, the topic is still declaring, or `link` is currently occupied
    /// (never incrementing `busy_drops`).
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is out of range, refused, or the batch exceeds `link`'s MTU.
    pub fn flush<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.flush_inner(
            topics,
            link,
            topic,
            field,
            (time_ns, SampleFlags::NONE),
            false,
        )
    }

    /// As [`SampleBatch::flush`], with explicit [`SampleFlags`].
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is out of range, refused, or the batch exceeds `link`'s MTU.
    pub fn flush_flagged<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
    ) -> Result<bool, PublishError> {
        self.flush_inner(topics, link, topic, field, (time_ns, flags), false)
    }

    /// Demand-aware flush: publishes only when `topic` has at least one subscriber
    /// (`subscribers > 0`). If `topic` is open with zero subscribers, discards the buffered
    /// records (counting them in `stats.dropped`) and returns `Ok(false)` without touching `link`.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is out of range, refused, or the batch exceeds `link`'s MTU.
    pub fn flush_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.flush_inner(
            topics,
            link,
            topic,
            field,
            (time_ns, SampleFlags::NONE),
            true,
        )
    }

    /// As [`SampleBatch::flush_wanted`], with explicit [`SampleFlags`].
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is out of range, refused, or the batch exceeds `link`'s MTU.
    pub fn flush_wanted_flagged<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
    ) -> Result<bool, PublishError> {
        self.flush_inner(topics, link, topic, field, (time_ns, flags), true)
    }

    fn flush_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        topic: usize,
        field: u16,
        (time_ns, flags): (u64, SampleFlags),
        only_wanted: bool,
    ) -> Result<bool, PublishError> {
        if self.count == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if only_wanted && subscribers == 0 {
                    self.discard();
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            return Ok(false);
        }
        let payload = self
            .buf
            .get(..self.len)
            .ok_or(PublishError::Link(SendError::TooLarge))?;
        match topics.publish_parts_flagged(link, topic, field, time_ns, flags, &[payload]) {
            Ok(_) => {
                self.clear();
                self.stats.batches_sent = self.stats.batches_sent.wrapping_add(1);
                Ok(true)
            }
            Err(err @ PublishError::Link(SendError::TooLarge)) => {
                // Drop permanently unsendable batch so it cannot wedge the caller.
                self.discard();
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}
