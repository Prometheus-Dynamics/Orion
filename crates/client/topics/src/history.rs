//! What a subscriber asks of what was published before it subscribed, where it is in a topic,
//! and, on the board, how its reader passes over what it did not ask for.

use std::time::Duration;

use orion_msg_topics::SampleFlags;
use shm_ring::{Flags, Next, SampleTime};

use crate::mirror::RingReader;
use crate::state;

/// What a subscriber asks of what was published before it subscribed. The default asks for
/// nothing: samples from now on.
///
/// Off the board the comm core sends what matches first, oldest first, each marked
/// [`HISTORY`], then what is published from then on, with nothing lost or sent twice at the
/// seam. The first is also marked [`TRUNCATED`] if something asked for was no longer kept,
/// did not fit what may wait to be sent, or the cursor is from before the board last
/// started.
///
/// On the board the subscriber reads the ring itself, which keeps the same history: it starts
/// at the oldest sample the ring keeps that `within` and `after` allow. `count` is for samples
/// sent as messages; on the board [`Subscriber::latest`] and [`Subscriber::at_or_before`]
/// read each field's history directly.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Back {
    /// Samples published up to this long before subscribing. Zero for no such bound.
    pub within: Duration,
    /// At most this many of each field's. Zero for no count; with neither of the others, this
    /// many of each field's newest.
    pub count: u32,
    /// Carry on from where a subscriber was: [`Subscriber::cursor`].
    pub after: Option<Cursor>,
}

impl Back {
    /// Whether it asks for anything.
    #[must_use]
    pub fn asked(&self) -> bool {
        !self.within.is_zero() || self.count != 0 || self.after.is_some()
    }
}

/// Where a subscriber is in a topic: the newest time it has read, and how many samples at
/// exactly that time. It is good on the board whose start it names, and survives the
/// subscriber's reconnects; a subscriber that asked for history ([`Back`]) is given what it
/// missed while it was away.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    /// The newest time read.
    pub time: SampleTime,
    /// How many samples at exactly `time` were read.
    pub n: u32,
    /// The board's boot the time counts from.
    pub boot: u64,
}

/// On a sample sent from a topic's history: published before the subscriber asked.
pub const HISTORY: Flags = Flags(SampleFlags::HISTORY.0);
/// On the first sample sent from history, when something before it may be missing.
pub const TRUNCATED: Flags = Flags(SampleFlags::TRUNCATED.0);

/// On the board, after a ring moved back for history: passes over what `window` leaves out,
/// and copies the first sample after it into `held`, as the ring's copy cannot be kept while
/// reading on. `None` if there is nothing yet, `Err` with how many were lost on the way.
#[cold]
#[inline(never)]
pub(crate) fn first_after(
    reader: &mut RingReader,
    window: &mut state::Window,
    held: &mut Held,
) -> Option<Result<(), u64>> {
    loop {
        match reader.next() {
            Next::Empty => return None,
            Next::Skipped(lost) => return Some(Err(lost)),
            Next::Sample(sample) if window.passes_over(sample.time) => {}
            Next::Sample(sample) => {
                held.seq = sample.seq;
                held.field = sample.field.0;
                held.time = sample.time;
                held.flags = sample.flags.0;
                held.payload.clear();
                held.payload.extend_from_slice(sample.payload);
                return Some(Ok(()));
            }
        }
    }
}

/// A sample copied out of the ring.
#[derive(Default)]
pub(crate) struct Held {
    pub(crate) seq: u64,
    pub(crate) field: u16,
    pub(crate) time: SampleTime,
    pub(crate) flags: u8,
    pub(crate) payload: Vec<u8>,
}
