//! What of a ring's history a subscriber is sent, and how it is marked.
//!
//! A subscriber may ask for what was published before it subscribed: the last so many
//! milliseconds, the newest so many of each field, or what came after a cursor. The comm core
//! answers that for a subscriber sent samples as messages, and the client answers it for one
//! on the board that reads the ring itself. Both use this: the same ask gives the same samples
//! and the same marks, whichever way the subscriber came in.
//!
//! [`plan`] reads the ring from its oldest and picks what to send; [`Backfill::mark`] then says,
//! for each sample as the ring is read again in order, whether it is passed over, sent from
//! history (marked `HISTORY`, the first `TRUNCATED` when something asked for may be missing),
//! or the first one published since, after which the backfill is done.

#![no_std]

extern crate alloc;

use alloc::vec;
use alloc::vec::Vec;

use orion_msg_topics::SampleFlags;
use shm_ring::{Mem, Next, Reader, SampleTime};

/// What a subscriber asked of what was published before it subscribed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ask {
    /// Samples no older than this, in milliseconds. Zero for no such bound.
    pub back_ms: u32,
    /// At most this many of each field's. Zero for no count.
    pub count: u32,
    /// Its cursor: only samples after this time, less the first `after_n` at exactly it.
    pub after: SampleTime,
    /// How many samples at exactly `after` it already has.
    pub after_n: u32,
    /// The boot its cursor is from.
    pub boot: u64,
}

impl Ask {
    /// Whether it has a cursor.
    #[must_use]
    pub fn has_cursor(&self) -> bool {
        self.after != SampleTime::ZERO || self.after_n != 0
    }

    /// Whether it asked for anything from history at all.
    #[must_use]
    pub fn asked(&self) -> bool {
        self.back_ms != 0 || self.count != 0 || self.has_cursor()
    }
}

/// The samples from history a subscriber is sent, as the ring is read again from its oldest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backfill {
    /// Every sample before this one, in the order of publication, is history.
    end: u64,
    /// Those of them to send, in order.
    send: Vec<u64>,
    /// Whether the next one sent is marked `TRUNCATED`.
    truncated: bool,
}

/// What to do with one sample while a backfill lasts: [`Backfill::mark`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mark {
    /// History that was not picked: passed over.
    Pass,
    /// History that was picked: sent, with these flags added.
    History(u8),
    /// Published since: sent as it is, and the backfill is over.
    Live,
}

impl Backfill {
    /// What to do with the sample numbered `seq`, the next one read.
    pub fn mark(&mut self, seq: u64) -> Mark {
        if seq >= self.end {
            return Mark::Live;
        }
        if self.send.binary_search(&seq).is_err() {
            return Mark::Pass;
        }
        let mut marks = SampleFlags::HISTORY.0;
        if core::mem::take(&mut self.truncated) {
            marks |= SampleFlags::TRUNCATED.0;
        }
        Mark::History(marks)
    }
}

/// What a sample costs a subscriber's byte limit.
const fn cost(payload: usize) -> usize {
    payload + 32
}

/// Reads the history `reader`'s ring keeps from its oldest and picks what `ask` asks for and
/// `room` bytes allow, for a ring on the board of boot `boot`, at `now`. `None` when there is
/// nothing to send, with the reader left at what is published next; otherwise the reader is
/// back at the ring's oldest, for [`Backfill::mark`] to go through.
///
/// Not generic over the ring's memory: compiled once, here, rather than once in each crate
/// that calls it. Both callers read a ring on the board with the default reader.
#[inline(never)]
pub fn plan(
    reader: &mut Reader,
    ask: &Ask,
    boot: u64,
    now: SampleTime,
    room: usize,
) -> Option<Backfill> {
    plan_in(reader, ask, boot, now, room)
}

/// As [`plan`], for a reader over any [`Mem`] backing (for example a heap ring on platforms
/// without shared-memory mappings).
pub fn plan_in<M: Mem>(
    reader: &mut Reader<M>,
    ask: &Ask,
    boot: u64,
    now: SampleTime,
    room: usize,
) -> Option<Backfill> {
    // Another boot's cursor means nothing here: send as if there were none, and say so.
    let foreign = ask.has_cursor() && ask.boot != boot;
    let (after, mut after_n) = if foreign {
        (SampleTime::ZERO, 0)
    } else {
        (ask.after, ask.after_n)
    };
    let oldest = match ask.back_ms {
        0 => SampleTime::ZERO,
        back => SampleTime::from_nanos(now.as_nanos().saturating_sub(u64::from(back) * 1_000_000)),
    };
    let fields = reader.geometry().fields() as usize;
    // Each sample in the window: its number, its field and what it costs, oldest first.
    let mut kept: Vec<(u64, u16, usize)> = Vec::new();
    let (mut seen, mut first, mut end) = (0_u64, None, 0_u64);
    reader.rewind();
    loop {
        let sample = match reader.next() {
            Next::Empty => break,
            Next::Skipped(_) => continue,
            Next::Sample(sample) => sample,
        };
        seen += 1;
        end = sample.seq + 1;
        first.get_or_insert(sample.time);
        if sample.time < oldest || sample.time < after {
            continue;
        }
        if sample.time == after && after_n > 0 {
            after_n -= 1;
            continue;
        }
        kept.push((sample.seq, sample.field.0, cost(sample.payload.len())));
    }
    // Some were published that the ring no longer keeps.
    let gone = end > seen;
    let bound = oldest.max(after);
    let mut truncated = foreign || (gone && bound != SampleTime::ZERO && first > Some(bound));
    // The newest `count` of each field, and the newest that fit.
    let mut each = vec![0_u32; fields];
    let mut spent = 0_usize;
    let mut send = Vec::with_capacity(kept.len());
    for &(seq, field, cost) in kept.iter().rev() {
        let Some(had) = each.get_mut(usize::from(field)) else {
            continue;
        };
        if ask.count != 0 && *had >= ask.count {
            continue;
        }
        if spent + cost > room {
            truncated = true;
            break;
        }
        *had += 1;
        spent += cost;
        send.push(seq);
    }
    if ask.count != 0 && bound == SampleTime::ZERO && gone {
        // Only a count: a field short of it may have had more than the ring kept.
        truncated |= each.iter().any(|&had| had < ask.count);
    }
    if send.is_empty() {
        // Nothing to send: the reader stays where it is, at what is published next.
        return None;
    }
    send.reverse();
    // Read again from the oldest: what is sent from history and what came after, in order.
    reader.rewind();
    Some(Backfill {
        end,
        send,
        truncated,
    })
}
