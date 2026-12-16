//! Comparing this board's clock with another's: a burst of probes each second, and of each
//! burst the probe that took the least time on the way.
//!
//! - **One probe at a time.** A probe is a `TimeRequest` on the link; the next goes when its
//!   answer is back, so no probe waits behind another.
//! - **The quickest probe is kept.** A probe held up anywhere (a busy core, a full queue)
//!   took longer, and how long it was held on one way and not the other is what its offset
//!   can be wrong by. The probe with the least delay is the one that can be wrong by least.
//! - **Nothing is rounded away.** Every comparison moves the offset, however small.
//! - **Each comparison says how sure it is**: the kept probe's delay, which bounds its error
//!   (at most half of it, whatever the two ways took), and the spread of the burst's
//!   offsets, which shows how unsteady the path was.

use std::time::Duration;

use orion_msg_peers::TimeReply;

/// How often the clocks are compared.
pub(crate) const EVERY: Duration = Duration::from_secs(1);

/// Probes in one comparison.
pub(crate) const BURST: usize = 8;

/// One probe: the other clock less this one, and the time it took on the way.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Probe {
    /// This board's clock less the other's: what is added to the other board's times.
    pub(crate) offset_ns: i64,
    /// The round trip less the time the other side held the request.
    pub(crate) delay_ns: u64,
}

/// What one comparison found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Compared {
    /// The kept probe's offset.
    pub(crate) offset_ns: i64,
    /// The kept probe's delay: its offset is wrong by at most half of it.
    pub(crate) delay_ns: u64,
    /// The largest offset of the burst less the smallest.
    pub(crate) spread_ns: u64,
    /// How many probes were answered.
    pub(crate) probes: u8,
}

/// A probe sent at `sent_ns` and answered with `reply`, heard at `arrived_ns`, all but the
/// reply's times on this board's clock.
pub(crate) fn probe(sent_ns: u64, reply: &TimeReply, arrived_ns: u64) -> Probe {
    let round = i128::from(arrived_ns) - i128::from(sent_ns);
    let held =
        (i128::from(reply.replied_ns) - i128::from(reply.received_ns)).clamp(0, round.max(0));
    let delay = (round - held).max(0);
    // The other clock read `replied_ns` when this one read `arrived_ns` less half the delay.
    let theirs_less_mine = i128::from(reply.replied_ns) - (i128::from(arrived_ns) - delay / 2);
    Probe {
        offset_ns: (-theirs_less_mine).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
        delay_ns: u64::try_from(delay).unwrap_or(u64::MAX),
    }
}

/// The probes of the comparison going on.
#[derive(Debug, Default)]
pub(crate) struct Burst {
    probes: [Probe; BURST],
    answered: usize,
    /// The probe out now: the time it was sent, which its answer carries back.
    pub(crate) out: Option<u64>,
}

impl Burst {
    /// A new comparison, its first probe sent at `sent_ns`. Whatever the last one had is
    /// given back first, if anything was answered.
    pub(crate) fn start(&mut self, sent_ns: u64) -> Option<Compared> {
        let last = self.compared();
        self.answered = 0;
        self.out = Some(sent_ns);
        last
    }

    /// The answer to the probe out now. `Ok(None)` if another probe is to go, `Ok(Some)` when
    /// the burst is complete; `Err` for an answer to some other probe.
    pub(crate) fn answered(
        &mut self,
        reply: &TimeReply,
        arrived_ns: u64,
    ) -> Result<Option<Compared>, ()> {
        let Some(sent_ns) = self.out.filter(|sent| *sent == reply.sent_ns) else {
            return Err(());
        };
        self.out = None;
        if let Some(slot) = self.probes.get_mut(self.answered) {
            *slot = probe(sent_ns, reply, arrived_ns);
            self.answered += 1;
        }
        if self.answered < BURST {
            return Ok(None);
        }
        let done = self.compared();
        self.answered = 0;
        Ok(done)
    }

    /// The next probe of this comparison goes, sent at `sent_ns`.
    pub(crate) fn sent(&mut self, sent_ns: u64) {
        self.out = Some(sent_ns);
    }

    /// The comparison so far: the probe with the least delay, and the spread of all.
    fn compared(&self) -> Option<Compared> {
        let answered = self.probes.get(..self.answered)?;
        let kept = answered.iter().min_by_key(|probe| probe.delay_ns)?;
        let (low, high) = answered
            .iter()
            .fold((i64::MAX, i64::MIN), |(low, high), probe| {
                (low.min(probe.offset_ns), high.max(probe.offset_ns))
            });
        Some(Compared {
            offset_ns: kept.offset_ns,
            delay_ns: kept.delay_ns,
            spread_ns: high.abs_diff(low),
            probes: u8::try_from(answered.len()).unwrap_or(u8::MAX),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    fn reply(sent_ns: u64, received_ns: u64, replied_ns: u64) -> TimeReply {
        TimeReply {
            sent_ns,
            received_ns,
            replied_ns,
        }
    }

    #[test]
    fn clocks_that_agree_measure_zero_and_a_small_difference_is_kept() {
        // Sent at 100 ms, a millisecond each way, answered at once: the other clock read
        // 101 ms when this one did.
        let agree = probe(100 * MS, &reply(0, 101 * MS, 101 * MS), 102 * MS);
        assert_eq!(
            agree,
            Probe {
                offset_ns: 0,
                delay_ns: 2 * MS
            }
        );
        // The other clock 150 us ahead, on a fast path: it is measured, not rounded to nothing.
        let ahead = probe(
            100 * MS,
            &reply(0, 100 * MS + 160_000, 100 * MS + 160_000),
            100 * MS + 20_000,
        );
        assert_eq!(ahead.offset_ns, -150_000);
    }

    #[test]
    fn a_clock_that_is_ahead_or_behind_is_measured() {
        // The other clock is five seconds behind this one.
        let behind = probe(10_000 * MS, &reply(0, 5_001 * MS, 5_001 * MS), 10_002 * MS);
        assert_eq!(behind.offset_ns, (5_000 * MS) as i64);
        // And five seconds ahead: its times are moved back.
        let ahead = probe(
            10_000 * MS,
            &reply(0, 15_001 * MS, 15_001 * MS),
            10_002 * MS,
        );
        assert_eq!(ahead.offset_ns, -((5_000 * MS) as i64));
        // The time the other node held the request is not part of the path.
        let held = probe(10_000 * MS, &reply(0, 5_001 * MS, 5_051 * MS), 10_052 * MS);
        assert_eq!(
            held,
            Probe {
                offset_ns: (5_000 * MS) as i64,
                delay_ns: 2 * MS
            }
        );
    }

    #[test]
    fn nonsense_does_not_overflow() {
        assert_eq!(probe(u64::MAX, &reply(0, 0, 0), 0).offset_ns, 0);
        assert!(probe(0, &reply(0, u64::MAX, u64::MAX), 1).offset_ns < 0);
        let _ = probe(5, &reply(0, 9, 3), 1);
    }

    #[test]
    fn of_a_burst_the_quickest_probe_is_kept_and_the_spread_is_told() {
        // The other clock is 1 ms behind. Each probe sent at `at`, heard `way` later; one
        // in eight is held up 4 ms on its way back alone.
        let mut burst = Burst::default();
        assert_eq!(burst.start(1_000 * MS), None);
        let mut done = None;
        for i in 0..BURST as u64 {
            let at = 1_000 * MS + i * 10 * MS;
            let back = if i == 5 { 50_000 } else { 4 * MS + 50_000 };
            let other = at + 50_000 - MS;
            if i > 0 {
                burst.sent(at);
            }
            done = burst
                .answered(&reply(at, other, other), at + 50_000 + back)
                .expect("its own");
            assert_eq!(done.is_some(), i + 1 == BURST as u64);
        }
        let done = done.expect("complete");
        // The probe held up on one way only is wrong by half the hold; the quick one is right.
        assert_eq!(done.delay_ns, 100_000);
        assert_eq!(done.offset_ns, MS as i64);
        assert_eq!(done.spread_ns, 2 * MS);
        assert_eq!(done.probes, BURST as u8);
    }

    #[test]
    fn an_answer_to_another_probe_is_not_taken() {
        let mut burst = Burst::default();
        let _ = burst.start(7);
        assert_eq!(burst.answered(&reply(8, 9, 9), 10), Err(()));
        assert_eq!(burst.answered(&reply(7, 9, 9), 10), Ok(None));
        // Answered once: the same answer again is not taken.
        assert_eq!(burst.answered(&reply(7, 9, 9), 10), Err(()));
    }

    #[test]
    fn a_burst_cut_short_gives_what_it_had() {
        let mut burst = Burst::default();
        let _ = burst.start(MS);
        assert_eq!(burst.answered(&reply(MS, 2 * MS, 2 * MS), 3 * MS), Ok(None));
        // The next second's comparison starts with the probe out still unanswered.
        burst.sent(4 * MS);
        let last = burst.start(EVERY.as_nanos() as u64).expect("one answered");
        assert_eq!(last.probes, 1);
        assert_eq!(last.delay_ns, 2 * MS);
        // Nothing answered: nothing to give.
        assert_eq!(burst.start(2 * EVERY.as_nanos() as u64), None);
    }
}
