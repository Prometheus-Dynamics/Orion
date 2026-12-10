//! A field marked `*`: every sample, in order, within its bound. Code of its own, out of the
//! way of a field that sends only its newest.

use std::time::{Duration, Instant};

use orion_broker::Topics;
use shm_ring::{FieldId, Mem, ReadMap, Reader};

use super::{Counters, Far, Out, convert};

/// A field marked `*`: its own reader of the ring's history, and how many more samples it may
/// send now, at [`crate::EVERY_MAX_HZ`] a second up to [`EVERY_BURST`], and when that was
/// counted.
pub(super) struct Every {
    pub(super) reader: Option<Reader<History>>,
    pub(super) budget: f64,
    pub(super) at: Instant,
}

/// A ring's memory, read for a field's history. The same mapping as a [`ReadMap`] under a type
/// of its own, so that reading history is code of its own: a field that sends only its newest
/// reads it as it always did, with nothing of this in its path.
#[derive(Debug)]
pub(super) struct History(pub(super) ReadMap);

impl Mem for History {
    #[inline]
    fn words(&self) -> usize {
        self.0.words()
    }

    #[inline]
    fn load(&self, index: usize, order: std::sync::atomic::Ordering) -> u64 {
        self.0.load(index, order)
    }

    #[inline]
    fn load_bytes(&self, start: usize, dst: &mut [u8]) {
        self.0.load_bytes(start, dst);
    }
}

/// The most samples of a field marked `*` sent at once after a pause: a tenth of a second's.
pub(super) const EVERY_BURST: f64 = crate::EVERY_MAX_HZ as f64 / 10.0;

impl Out {
    /// For a field marked `*`: when it next has a sample it may send. Now if it has one within
    /// its bound, when the bound next allows one if it is held, `None` if it has none.
    pub(super) fn due(&mut self, now: Instant, topics: &Topics) -> Option<Instant> {
        self.every.as_ref()?;
        self.attach(topics);
        let (field, _) = self.field?;
        let every = self.every.as_deref()?;
        let head = every.reader.as_ref()?.lane_head(field);
        if head == 0 || head == self.seen {
            return None;
        }
        let hz = f64::from(crate::EVERY_MAX_HZ);
        let budget = every.budget + now.duration_since(every.at).as_secs_f64() * hz;
        if budget >= 1.0 {
            return Some(now);
        }
        // A little after, so that the budget is whole by then.
        Some(now + Duration::from_secs_f64((1.0 - budget) / hz) + Duration::from_micros(10))
    }

    /// For a field marked `*`: sets the NT4 topic to each sample since the last turn, in order,
    /// each with its own time. Out of the way of a field that sends only its newest.
    #[inline(never)]
    pub(super) fn turn_every(
        &mut self,
        at: usize,
        now: Instant,
        far: &mut impl Far,
        counters: &mut Counters,
    ) {
        let Some((field, ty)) = self.field else {
            return;
        };
        let Some((from, head)) = self.fresh_every(field, now, counters) else {
            return;
        };
        self.seen = head;
        self.seen_at = now;
        for lane_seq in from..head {
            let Some(reader) = self
                .every
                .as_deref_mut()
                .and_then(|every| every.reader.as_mut())
            else {
                return;
            };
            let Some(sample) = reader.at(field, lane_seq) else {
                // Written over before it was read: the field publishes faster than its ring's
                // history holds between turns.
                counters.missed += 1;
                continue;
            };
            let at_ns = sample.time.as_nanos();
            let value = self
                .nt_type_id
                .and_then(|nt_id| convert::to_nt4_id(ty, sample.payload, nt_id));
            match value {
                Some(value) => {
                    if far.set_kept(at, &self.entry, value, at_ns, !self.live) {
                        self.live = true;
                        counters.sent += 1;
                    } else {
                        counters.refused += 1;
                    }
                }
                None => self.refused(ty, counters),
            }
        }
    }

    /// For a field marked `*`: the samples to send this turn, `from..head`, if it has any it
    /// has not sent: each since the last turn within the bound, over which the oldest are
    /// skipped and the newest always goes.
    #[inline(never)]
    fn fresh_every(
        &mut self,
        field: FieldId,
        now: Instant,
        counters: &mut Counters,
    ) -> Option<(u64, u64)> {
        let every = self.every.as_deref_mut()?;
        let head = every.reader.as_ref()?.lane_head(field);
        if head == 0 || head == self.seen {
            return None;
        }
        // After a new ring, only the newest.
        let first = if self.seen < head {
            self.seen
        } else {
            head - 1
        };
        let elapsed = now.duration_since(every.at).as_secs_f64();
        every.at = now;
        every.budget = (every.budget + elapsed * f64::from(crate::EVERY_MAX_HZ)).min(EVERY_BURST);
        // Below one whole sample, it waits for the bound to allow one: woken as samples come,
        // the bound holds however often that is.
        let send = (head - first).min(every.budget as u64);
        if send == 0 {
            return None;
        }
        every.budget -= send as f64;
        counters.skipped += head - first - send;
        Some((head - send, head))
    }
}
