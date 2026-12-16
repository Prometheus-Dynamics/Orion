//! One round of the time sync: ask the sources in rank order, apply the rules, set the next
//! poll.

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use orion_measure::clock;
use orion_server::Comm;
use tracing::{debug, info, warn};

use crate::config::{GATEWAY_SOURCE, NT4_SOURCE, PEER_SCHEME, TCP_SCHEME, TimeConfig, TimeMode};
use crate::discipline::{Action, Clock, Discipline, EARLIEST_PLAUSIBLE_MS, NUDGE_NS, implausible};
use crate::operator::{OPERATOR_SOURCE, OperatorTime};
use crate::sntp::{self, ServedClock};

/// Polls this often until the first sample is in (and while a step waits for agreement).
pub(crate) const FIRST_POLL: Duration = Duration::from_secs(2);
/// An offset below this lets the poll interval grow.
const CALM_NS: i64 = 50_000_000;
pub(crate) const SAVED_TIME_FILE: &str = "time-sync.last";
/// A synchronized clock has lost its sources when this many polls in a row get no answer, as
/// NTP's reach register has a server gone after eight.
pub(crate) const LOST_AFTER: u32 = 8;

/// What the sync knows. Published as the topic `orion.time`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TimeStatus {
    /// `report` or `discipline` (`report` while timesyncd runs).
    pub mode: &'static str,
    /// The source of the last sample.
    pub source: Option<String>,
    /// Source time minus local time at the last sample.
    pub offset_ns: Option<i64>,
    /// The last sample's round trip.
    pub delay_ns: Option<i64>,
    /// The source's stratum.
    pub stratum: Option<u8>,
    /// This board has synchronized the clock.
    pub synced: bool,
    /// `stepped`, `slewed`, `would step`, `waiting for a second sample`, and so on.
    pub last_action: &'static str,
    /// Why the last poll gave no sample.
    pub error: Option<String>,
    /// The NT4 server's clock less this board's sample clock, and the round trip it was
    /// measured with, in microseconds, while the NT4 gateway is joined to a server.
    pub nt4: Option<(i64, i64)>,
    /// How many times the sync has moved the wall clock at once since it started.
    pub jumps: u32,
    /// The last of them.
    pub jump: Option<Jump>,
}

/// The wall clock was moved at once. Sample times are not: they are on the monotonic clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Jump {
    /// How far, in nanoseconds.
    pub by_ns: i64,
    /// When, on the sample clock: every sample whose time is before this was taken before it.
    pub at_ns: u64,
}

/// The served clock as one byte: 0 unsynchronized, 1 to 15 synchronized at that stratum.
#[derive(Clone, Debug, Default)]
pub(crate) struct ServedState(Rc<Cell<u8>>);

impl ServedState {
    fn set_synced(&self, stratum: u8) {
        self.0.set(stratum.clamp(1, 15));
    }

    fn set_unsynced(&self) {
        self.0.set(0);
    }

    pub(crate) fn served(&self, authority: bool) -> ServedClock {
        match self.0.get() {
            0 if authority => ServedClock::Authority,
            // A clock this board does not discipline is served as synchronized when the
            // kernel says so (another daemon keeps it), at a stratum that admits it is second
            // hand.
            0 if clock::synchronized() == Some(true) => ServedClock::Synced(3),
            0 => ServedClock::Unsynced,
            stratum => ServedClock::Synced(stratum.saturating_add(1)),
        }
    }
}

pub(crate) fn remove_synced_file(path: Option<&Path>) {
    if let Some(path) = path
        && let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        warn!(%error, path = %path.display(), "could not remove the time-synced file");
    }
}

/// The default route's gateway in `routes`, the kernel's IPv4 route table as
/// `/proc/net/route` gives it: of the routes to everywhere through a gateway, the one with the
/// lowest metric.
pub(crate) fn gateway_in(routes: &str) -> Option<std::net::Ipv4Addr> {
    /// The route goes through a gateway.
    const RTF_GATEWAY: u32 = 2;
    routes
        .lines()
        .skip(1)
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let hex = |at: usize| u32::from_str_radix(fields.get(at)?, 16).ok();
            let (destination, gateway, flags) = (hex(1)?, hex(2)?, hex(3)?);
            let metric: u32 = fields.get(6)?.parse().ok()?;
            (destination == 0 && flags & RTF_GATEWAY != 0 && gateway != 0)
                // Written as the bytes are in memory: the first byte of the address is last.
                .then(|| (metric, std::net::Ipv4Addr::from(gateway.swap_bytes())))
        })
        .min_by_key(|(metric, _)| *metric)
        .map(|(_, gateway)| gateway)
}

/// The decimal number a file holds, if it holds one.
fn number_in(path: &Path) -> Option<i64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// The time a sample says it is, in unix milliseconds.
fn sample_time_ms(sample: &sntp::Sample) -> i64 {
    let ns = sntp::unix_now_ns() + i128::from(sample.offset_ns);
    i64::try_from(ns / 1_000_000).unwrap_or(i64::MAX)
}

/// The first source, in rank order, with an answer that is not obviously wrong, and that answer.
/// A `tcp://` source is asked over TCP. `but` is a source left out this round: the one whose
/// word alone is not enough, so that another is heard.
pub(crate) async fn best_sample(
    servers: &[String],
    operator: &OperatorTime,
    comm: Option<&Comm>,
    saved_ms: Option<i64>,
    but: Option<&str>,
    nt4_host: Option<&str>,
) -> Result<(String, sntp::Sample), String> {
    let mut last_error = String::from("no server answered");
    for server in servers.iter().filter(|server| Some(server.as_str()) != but) {
        if server == OPERATOR_SOURCE {
            let asked = match comm {
                Some(comm) => operator.ask(comm).await,
                None => Err("no operator is offering its clock"),
            };
            match asked {
                // Held to the build's date as every source is: a computer's clock can be wrong.
                Ok((sample, who)) => match implausible(sample_time_ms(&sample), saved_ms, false) {
                    Some(why) => last_error = format!("{who}: {why}"),
                    None => return Ok((who, sample)),
                },
                Err(why) => last_error = format!("{server}: {why}"),
            }
            continue;
        }
        // Found each time it is asked: the network a board is on changes under it.
        let named = match server.as_str() {
            GATEWAY_SOURCE => {
                let routes = std::fs::read_to_string("/proc/net/route").unwrap_or_default();
                match gateway_in(&routes) {
                    Some(gateway) => Some(format!("{gateway}:123")),
                    None => {
                        last_error = format!("{server}: there is no default route");
                        continue;
                    }
                }
            }
            NT4_SOURCE => match nt4_host {
                Some(host) => Some(host.to_owned()),
                None => continue,
            },
            _ => None,
        };
        let (carrier, host, fleet_peer) = match (
            server.strip_prefix(TCP_SCHEME),
            server.strip_prefix(PEER_SCHEME),
            &named,
        ) {
            (Some(host), ..) => (sntp::Carrier::Tcp, host, true),
            (_, Some(host), _) => (sntp::Carrier::Udp, host, true),
            (_, _, Some(host)) => (sntp::Carrier::Udp, host.as_str(), false),
            _ => (sntp::Carrier::Udp, server.as_str(), false),
        };
        let addrs = match tokio::net::lookup_host(host).await {
            Ok(addrs) => addrs,
            Err(error) => {
                last_error = format!("{server}: {error}");
                continue;
            }
        };
        for addr in addrs {
            match sntp::query_over(carrier, addr).await {
                Ok(sample) => {
                    debug!(%server, %addr, offset_ms = sample.offset_ns / 1_000_000, delay_ms = sample.delay_ns / 1_000_000, stratum = sample.stratum, "time sample");
                    if let Some(why) = implausible(sample_time_ms(&sample), saved_ms, fleet_peer) {
                        warn!(%server, %why, "ignoring a time source");
                        last_error = format!("{server}: {why}");
                        continue;
                    }
                    return Ok((server.clone(), sample));
                }
                Err(error) => last_error = format!("{server} ({addr}): {error}"),
            }
        }
    }
    Err(last_error)
}

/// The sync's state, kept between rounds.
pub(crate) struct Syncer {
    pub(crate) config: TimeConfig,
    pub(crate) disciplining: bool,
    pub(crate) discipline: Discipline,
    pub(crate) clock: Rc<dyn Clock>,
    pub(crate) served: ServedState,
    pub(crate) saved_time: Option<PathBuf>,
    /// The last synchronized time, the anchor for telling a wrong source from a right one.
    pub(crate) saved_ms: Option<i64>,
    pub(crate) status: TimeStatus,
    pub(crate) poll: Duration,
    /// The source left out of the next round: a step waits for another's word.
    pub(crate) but: Option<String>,
    synced_file_up: bool,
    /// Polls in a row with no answer.
    failures: u32,
    /// What is left of the offset being slewed.
    left_ns: i64,
    /// How far off the clock may be once it is.
    error_ns: i64,
}

impl Syncer {
    pub(crate) fn new(
        config: TimeConfig,
        clock: Rc<dyn Clock>,
        served: ServedState,
        saved_time: Option<PathBuf>,
        timesyncd: bool,
    ) -> Self {
        let disciplining = config.mode == TimeMode::Discipline && !timesyncd;
        if config.mode == TimeMode::Discipline && timesyncd {
            warn!("systemd-timesyncd is running; time sync only reports until it is stopped");
        }
        let status = TimeStatus {
            mode: if disciplining { "discipline" } else { "report" },
            last_action: "none",
            ..TimeStatus::default()
        };
        Self {
            config,
            disciplining,
            discipline: Discipline::default(),
            clock,
            served,
            saved_time,
            saved_ms: None,
            status,
            poll: FIRST_POLL,
            but: None,
            synced_file_up: false,
            failures: 0,
            left_ns: 0,
            error_ns: 0,
        }
    }

    /// At start: a clock behind the last synchronized time, or behind the hardware clock, moves
    /// forward to the later of them. Disciplining, the kernel is then told the clock is not
    /// synchronized: neither floor vouches for it, and nothing may copy it to the hardware clock
    /// until a source does.
    pub(crate) fn restore_saved_time(&mut self) {
        self.saved_ms = self.saved_time.as_deref().and_then(number_in);
        if !self.disciplining {
            return;
        }
        // A hardware clock with no battery reads 1970 after power-up: no floor at all.
        let rtc_ms = self
            .config
            .rtc
            .as_deref()
            .and_then(number_in)
            .map(|seconds| seconds.saturating_mul(1000))
            .filter(|ms| *ms >= EARLIEST_PLAUSIBLE_MS);
        let floor = match (self.saved_ms, rtc_ms) {
            (Some(saved), Some(rtc)) if rtc > saved => Some((rtc, "the hardware clock")),
            (Some(saved), _) => Some((saved, "the last synchronized time")),
            (None, Some(rtc)) => Some((rtc, "the hardware clock")),
            (None, None) => None,
        };
        let now_ms = (sntp::unix_now_ns() / 1_000_000) as i64;
        if let Some((floor_ms, from)) = floor
            && floor_ms > now_ms
        {
            let ahead_ns = (floor_ms - now_ms).saturating_mul(1_000_000);
            match self.step(ahead_ns) {
                Ok(()) => {
                    info!(
                        ahead_ms = floor_ms - now_ms,
                        "clock moved forward to {from}"
                    );
                    self.status.last_action = "restored";
                }
                Err(error) => warn!(%error, "could not move the clock forward to {from}"),
            }
        }
        // Left synchronized by a run before this one, or by the step.
        if let Err(error) = self.clock.unsync() {
            warn!(%error, "could not tell the kernel the clock is not synchronized");
        }
    }

    /// Moves the wall clock by `offset_ns` at once, and notes it.
    fn step(&mut self, offset_ns: i64) -> std::io::Result<()> {
        self.left_ns = 0;
        self.clock.step(offset_ns)?;
        self.status.jumps += 1;
        self.status.jump = Some(Jump {
            by_ns: offset_ns,
            at_ns: shm_ring::SampleTime::now().as_nanos(),
        });
        Ok(())
    }

    /// A slew is under way: [`Syncer::nudge`] is due.
    pub(crate) const fn slewing(&self) -> bool {
        self.left_ns != 0
    }

    /// One move of the slew, saying so if the clock could not be moved.
    pub(crate) fn nudge(&mut self) {
        if let Err(error) = self.move_on() {
            self.could_not(&error);
        }
    }

    /// Moves the wall clock by what is left to slew, or as much of it as is moved at once.
    fn move_on(&mut self) -> std::io::Result<()> {
        let by_ns = self.left_ns.clamp(-NUDGE_NS, NUDGE_NS);
        let left_ns = self.left_ns - by_ns;
        // One that fails ends the slew; the next sample begins another.
        self.left_ns = 0;
        let error_ns = i64::try_from(left_ns.unsigned_abs()).unwrap_or(i64::MAX);
        self.clock
            .nudge(by_ns, self.error_ns.saturating_add(error_ns))?;
        self.left_ns = left_ns;
        Ok(())
    }

    fn could_not(&mut self, error: &std::io::Error) {
        self.status.error = Some(format!("adjusting the clock: {error}"));
        self.status.last_action = "failed";
    }

    /// Once synchronized, [`LOST_AFTER`] polls in a row with no answer: the clock is no longer
    /// said to be synchronized, here, to the kernel, or to those it serves. The rules for a
    /// synchronized clock stay: it is still not stepped backwards.
    fn lose_sources(&mut self) {
        info!(
            polls = self.failures,
            "the time sources stopped answering: the clock is no longer synchronized"
        );
        // A move of the clock would mark it synchronized.
        self.left_ns = 0;
        self.status.synced = false;
        self.status.last_action = "lost its sources";
        self.set_synced_file(false);
        self.served.set_unsynced();
        if self.disciplining
            && let Err(error) = self.clock.unsync()
        {
            warn!(%error, "could not tell the kernel the clock is not synchronized");
        }
    }

    /// Applies one sample (or the failure to get one) and sets the next poll.
    pub(crate) fn apply(&mut self, result: Result<(String, sntp::Sample), String>) {
        // Every other round asks them all again: the source that was left out may have come
        // round, and then nothing waits.
        let left_out = self.but.take();
        let (source, sample) = match result {
            Ok(found) => found,
            Err(error) => {
                self.status.error = Some(match (left_out, self.discipline.pending_from()) {
                    (Some(but), Some(_)) => format!(
                        "{but} says the clock is over an hour behind, and no other source \
                         agrees ({error}): not stepped without a second source or an operator"
                    ),
                    _ => error,
                });
                self.failures = self.failures.saturating_add(1);
                if self.status.synced && self.failures >= LOST_AFTER {
                    self.lose_sources();
                }
                self.poll = if self.discipline.synced() {
                    self.config.min_poll
                } else {
                    FIRST_POLL
                        .max(self.poll.saturating_mul(2))
                        .min(self.config.min_poll)
                };
                return;
            }
        };
        self.status.error = None;
        self.failures = 0;
        self.status.stratum = Some(sample.stratum);
        self.status.delay_ns = Some(sample.delay_ns);
        self.status.offset_ns = Some(sample.offset_ns);
        // An operator's clock is named `operator <name>`; no server's name has a space.
        let operator = source
            .strip_prefix(OPERATOR_SOURCE)
            .is_some_and(|rest| rest.starts_with(' '));
        let action =
            self.discipline
                .on_sample(sample.offset_ns, sample.delay_ns, &source, operator);
        if action == Action::Second && left_out.is_none() {
            self.but = Some(source.clone());
        }
        let applied = if self.disciplining {
            match action {
                Action::Step(offset) => self.step(offset).map(|()| "stepped"),
                Action::Slew(offset) => {
                    // In place of what was left of the slew before: this is measured anew.
                    self.left_ns = offset;
                    self.error_ns = sample.delay_ns / 2;
                    self.move_on().map(|()| "slewed")
                }
                Action::Wait => Ok("waiting for a second sample"),
                Action::Second => Ok("waiting for a second source"),
                Action::Refuse(_) => Ok("refused a backward step"),
                Action::Discard => Ok("discarded a slow answer"),
            }
        } else {
            Ok(match action {
                Action::Step(_) => "would step",
                Action::Slew(_) => "would slew",
                Action::Wait => "waiting for a second sample",
                Action::Second => "waiting for a second source",
                Action::Refuse(_) => "would refuse a backward step",
                Action::Discard => "discarded a slow answer",
            })
        };
        let stepped = matches!(action, Action::Step(_)) && applied.is_ok();
        match applied {
            Ok(what) => self.status.last_action = what,
            Err(error) => {
                warn!(%error, ?action, "could not adjust the clock");
                self.could_not(&error);
            }
        }
        if stepped {
            info!(%source, offset_ms = sample.offset_ns / 1_000_000, "clock step");
        }
        self.status.source = Some(source);
        let synced_now =
            self.disciplining && self.discipline.synced() && self.status.error.is_none();
        self.status.synced = synced_now;
        self.set_synced_file(synced_now);
        if synced_now {
            self.served.set_synced(sample.stratum);
            if let Some(path) = &self.saved_time {
                let now_ms = sntp::unix_now_ns() / 1_000_000;
                let mut num = core::fmt::NumBuffer::new();
                match std::fs::write(path, now_ms.format_into(&mut num)) {
                    Ok(()) => self.saved_ms = i64::try_from(now_ms).ok(),
                    Err(error) => {
                        warn!(%error, path = %path.display(), "could not save the synchronized time");
                    }
                }
            }
        }
        self.poll = if matches!(action, Action::Wait | Action::Second) || !self.discipline.synced()
        {
            FIRST_POLL
        } else if sample.offset_ns.unsigned_abs() < CALM_NS.unsigned_abs() {
            self.poll
                .max(self.config.min_poll)
                .saturating_mul(2)
                .min(self.config.max_poll)
        } else {
            self.config.min_poll
        };
    }

    /// Touches the file only when the state changes, so a steady clock writes nothing.
    pub(crate) fn set_synced_file(&mut self, up: bool) {
        if up == self.synced_file_up {
            return;
        }
        self.synced_file_up = up;
        if !up {
            remove_synced_file(self.config.synced_file.as_deref());
        } else if let Some(path) = &self.config.synced_file
            && let Err(error) = std::fs::write(path, b"")
        {
            warn!(%error, path = %path.display(), "could not write the time-synced file");
        }
    }
}
