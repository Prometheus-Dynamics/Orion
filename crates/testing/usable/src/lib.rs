//! A test's time bound counted in time it could use, not in time on the clock.
//!
//! On a shared machine a wall-clock bound measures everyone else's load too: a test that needs
//! 15 s of a processor and gets a twentieth of one fails its 90 s bound having done nothing
//! wrong (`docs/flakes.md`). A [`Bound`] counts wall time since it was made, less the longest
//! time any thread of this process, or of a process under it (a browser it started), spent
//! ready to run but not running, read from `/proc/<pid>/task/<tid>/schedstat`. That is the time
//! the test could have used.
//!
//! A thread blocked in the kernel, uninterruptible (state `D`: an `fsync` behind everyone else's
//! writes), waits as well, and that is taken off too. No file keeps that time, so it is seen:
//! a thread found blocked at two readings one after the other was blocked between them, and a
//! bound that is not waited on is read now and then by whoever holds it ([`Bound::usable`]).
//!
//! A test that never gets a processor at all would wait forever on that count, so a bound
//! also ends at ten times its limit of wall time. When it ends it says which it was:
//!
//! - **slow**: the usable time ran out while the test's threads were at work;
//! - **stalled**: the usable time ran out while they were idle, waiting on something;
//! - **starved**: ten times the limit went by on the clock with the usable time still short.
//!
//! Where there is no `/proc` every wait reads as nothing, and a bound is the wall-clock bound
//! it replaces.

use std::collections::HashMap;
use std::fmt;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// How often the threads' waits are read while waiting.
const EVERY: Duration = Duration::from_millis(100);
/// The wall time a bound allows, as a multiple of its limit, before it calls the test starved.
const WALL_TIMES: u32 = 10;
/// Below this share of the usable time spent running, summed over every thread, a test that
/// ran out of time was stalled, not slow.
const STALLED_BELOW: f64 = 0.05;

/// A time limit counted in usable time. See the crate's documentation.
#[derive(Debug)]
pub struct Bound {
    limit: Duration,
    start: Instant,
    /// Each thread's wait and run time, in nanoseconds, when it was first seen.
    first: HashMap<u32, (u64, u64)>,
    /// The longest any thread has waited since it was first seen.
    waited: Duration,
    /// Each thread's run time since it was first seen, its latest reading.
    ran: HashMap<u32, u64>,
    /// How long each thread was seen blocked in the kernel, and when it last was, if it was at
    /// its latest reading.
    blocked: HashMap<u32, (Duration, Option<Instant>)>,
}

/// How a bound ended without what was waited for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The usable time ran out while the threads were at work.
    Slow,
    /// The usable time ran out while the threads were idle.
    Stalled,
    /// Ten times the limit went by on the clock first.
    Starved,
    /// The other end of the channel was dropped.
    Gone,
}

/// What a bound measured when it ended.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Over {
    /// Which way it ended.
    pub kind: Kind,
    /// The limit, in usable time.
    pub limit: Duration,
    /// Wall time since the bound was made.
    pub wall: Duration,
    /// Wall time less the longest wait.
    pub usable: Duration,
    /// The longest any thread waited, ready to run or blocked in the kernel.
    pub waited: Duration,
    /// Processor time the threads used, all of them together.
    pub ran: Duration,
}

impl fmt::Display for Over {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.kind {
            Kind::Slow => "slow",
            Kind::Stalled => "stalled",
            Kind::Starved => "starved",
            Kind::Gone => "gone (the sender was dropped)",
        };
        write!(
            f,
            "{kind}: {:.1} s usable of a {:.1} s limit; {:.1} s on the clock, {:.1} s waiting \
             to run or on the disk, {:.1} s run",
            self.usable.as_secs_f64(),
            self.limit.as_secs_f64(),
            self.wall.as_secs_f64(),
            self.waited.as_secs_f64(),
            self.ran.as_secs_f64(),
        )
    }
}

impl Bound {
    /// A bound of `limit` usable time, counted from now.
    #[must_use]
    pub fn new(limit: Duration) -> Self {
        let mut bound = Self {
            limit,
            start: Instant::now(),
            first: HashMap::new(),
            waited: Duration::ZERO,
            ran: HashMap::new(),
            blocked: HashMap::new(),
        };
        bound.read();
        bound
    }

    /// Usable time so far: wall time less the longest wait. Reads the threads now.
    pub fn usable(&mut self) -> Duration {
        self.read();
        self.start.elapsed().saturating_sub(self.waited)
    }

    /// `None` while there is time left; how it ended once there is not. Reads the threads now.
    pub fn over(&mut self) -> Option<Over> {
        self.read();
        let wall = self.start.elapsed();
        let ran = Duration::from_nanos(self.ran.values().sum::<u64>());
        let kind = judge(self.limit, wall, self.waited, ran)?;
        Some(self.report(kind))
    }

    /// Waits on `receiver` until it sends or the bound ends.
    ///
    /// # Errors
    ///
    /// How the bound ended, if it did first, or [`Kind::Gone`] if the sender was dropped.
    pub fn recv<T>(&mut self, receiver: &Receiver<T>) -> Result<T, Over> {
        loop {
            match receiver.recv_timeout(EVERY) {
                Ok(value) => return Ok(value),
                Err(RecvTimeoutError::Disconnected) => return Err(self.report(Kind::Gone)),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if let Some(over) = self.over() {
                return Err(over);
            }
        }
    }

    fn report(&mut self, kind: Kind) -> Over {
        let usable = self.usable();
        Over {
            kind,
            limit: self.limit,
            wall: self.start.elapsed(),
            usable,
            waited: self.waited,
            ran: Duration::from_nanos(self.ran.values().sum::<u64>()),
        }
    }

    /// Reads every thread of this process and of the processes under it.
    fn read(&mut self) {
        let mut todo = vec![std::process::id()];
        while let Some(pid) = todo.pop() {
            let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
                continue;
            };
            for task in tasks.flatten() {
                let Some(tid) = task.file_name().to_str().and_then(|t| t.parse().ok()) else {
                    continue;
                };
                if let Ok(text) = std::fs::read_to_string(task.path().join("stat")) {
                    self.saw_blocked(tid, Instant::now(), blocked(&text));
                }
                let text = std::fs::read_to_string(task.path().join("schedstat"));
                if let Some(times) = text.ok().as_deref().and_then(schedstat) {
                    self.saw(tid, times);
                }
                if let Ok(children) = std::fs::read_to_string(task.path().join("children")) {
                    todo.extend(
                        children
                            .split_whitespace()
                            .filter_map(|c| c.parse::<u32>().ok()),
                    );
                }
            }
        }
    }

    /// Whether one thread was blocked in the kernel at `now`.
    fn saw_blocked(&mut self, tid: u32, now: Instant, blocked: bool) {
        let seen = self.blocked.entry(tid).or_default();
        if let (Some(since), true) = (seen.1, blocked) {
            seen.0 += now.saturating_duration_since(since);
        }
        seen.1 = blocked.then_some(now);
    }

    /// One thread's reading: `(run, wait)` in nanoseconds, since boot.
    fn saw(&mut self, tid: u32, (run, wait): (u64, u64)) {
        let (first_run, first_wait) = *self.first.entry(tid).or_insert((run, wait));
        let on_disk = self.blocked.get(&tid).map_or(Duration::ZERO, |seen| seen.0);
        let waited = Duration::from_nanos(wait.saturating_sub(first_wait)) + on_disk;
        self.waited = self.waited.max(waited);
        self.ran.insert(tid, run.saturating_sub(first_run));
    }
}

/// Whether a thread's `stat` line has it blocked in the kernel. The name before the state is in
/// brackets and may hold any character.
fn blocked(stat: &str) -> bool {
    stat.rsplit_once(')')
        .is_some_and(|(_, rest)| rest.trim_start().starts_with('D'))
}

/// How a bound of `limit` stands after `wall` on the clock, the longest wait `waited`, and
/// `ran` of processor time in all: `None` while it has time left.
fn judge(limit: Duration, wall: Duration, waited: Duration, ran: Duration) -> Option<Kind> {
    let usable = wall.saturating_sub(waited);
    if usable >= limit {
        if ran.as_secs_f64() < usable.as_secs_f64() * STALLED_BELOW {
            Some(Kind::Stalled)
        } else {
            Some(Kind::Slow)
        }
    } else if wall >= limit * WALL_TIMES {
        Some(Kind::Starved)
    } else {
        None
    }
}

/// A thread's run time and its time ready to run but not running, in nanoseconds: the first
/// two fields of its `schedstat`.
fn schedstat(text: &str) -> Option<(u64, u64)> {
    let mut fields = text.split_whitespace();
    Some((fields.next()?.parse().ok()?, fields.next()?.parse().ok()?))
}

#[cfg(test)]
mod tests;
