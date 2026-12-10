//! Names the board also answers to, as the image declares them (`camera.local` beside its own).
//!
//! Each is claimed apart from the board's own name, as RFC 6762 §8 says: probed three times
//! 250 ms apart, then announced, answered and defended. Unlike the board's own name, an alias
//! another board answers for is never renamed: it is not held, and the board's own name still
//! answers. It is tried again when the other lets it go: at once on its goodbye, or when a
//! question for it, asked every [`ASK_AGAIN`] while it is not held, goes unanswered for a second.
//!
//! A kept alias, the name a renamed board had from its image, is probed the same way and never
//! given up: that name is the board's alone, so another answering for it is not believed.

use std::time::{Duration, Instant};

use super::{CONFLICT_WINDOW, HOST_TTL, PROBE, Responder, SECOND, Send, local};
use crate::packet::{A, ANY, Data, FLUSH, IN, Message, Name, Question, Record, UNICAST};

/// How often an alias another board holds is asked for, to find it let go without a goodbye.
pub const ASK_AGAIN: Duration = Duration::from_secs(60);

/// Where an alias is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// Being probed for.
    Probing,
    /// Answered by this board.
    Held,
    /// Answered by another board: not claimed, and asked for again.
    Taken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Probing(u8),
    Held,
    /// Taken; asked for at the instant given, if a question is out.
    Taken(Option<Instant>),
}

/// One alias and where it is.
#[derive(Debug)]
pub(super) struct Alias {
    pub(super) label: String,
    step: Step,
    pub(super) next: Instant,
    /// Never given up: held whoever else answers.
    pub(super) kept: bool,
}

impl Alias {
    pub(super) fn new(label: String, next: Instant) -> Self {
        Self {
            label,
            step: Step::Probing(0),
            next,
            kept: false,
        }
    }

    /// An alias that is never given up.
    pub(super) fn kept(label: String, next: Instant) -> Self {
        Self {
            kept: true,
            ..Self::new(label, next)
        }
    }

    fn host(&self) -> Name {
        local().under(self.label.as_bytes()).unwrap_or_default()
    }
}

impl Responder {
    /// Each alias, and where it is.
    #[must_use]
    pub fn aliases(&self) -> Vec<(String, Claim)> {
        self.aliases
            .iter()
            .map(|alias| {
                let claim = match alias.step {
                    Step::Probing(_) => Claim::Probing,
                    Step::Held => Claim::Held,
                    Step::Taken(_) => Claim::Taken,
                };
                (alias.label.clone(), claim)
            })
            .collect()
    }

    /// The records of the aliases held, with the addresses of `interface`, or of all.
    pub(super) fn alias_records(&self, interface: Option<u32>) -> Vec<Record> {
        let mut records = Vec::new();
        for alias in self.aliases.iter().filter(|a| a.step == Step::Held) {
            records.extend(self.host_records(&alias.host(), interface));
        }
        records
    }

    /// `host`'s address records, with the addresses of `interface`, or of all.
    pub(super) fn host_records(&self, host: &Name, interface: Option<u32>) -> Vec<Record> {
        let mut records = Vec::new();
        for each in self
            .interfaces
            .iter()
            .filter(|each| interface.is_none_or(|index| index == each.index))
        {
            let record = |data| Record {
                name: host.clone(),
                class: IN | FLUSH,
                ttl: HOST_TTL,
                data,
            };
            records.extend(each.v4.iter().map(|v4| record(Data::A(v4.octets()))));
            records.extend(each.v6.iter().map(|v6| record(Data::Aaaa(v6.octets()))));
        }
        records
    }

    /// When an alias next has something to do.
    pub(super) fn alias_due(&self) -> Option<Instant> {
        self.aliases
            .iter()
            .filter(|alias| alias.step != Step::Held)
            .map(|alias| alias.next)
            .min()
    }

    /// What the aliases send now.
    pub(super) fn poll_aliases(&mut self, now: Instant, out: &mut Vec<Send>) {
        let mut announce = false;
        for at in 0..self.aliases.len() {
            let (step, next, host) = {
                let alias = &self.aliases[at];
                (alias.step, alias.next, alias.host())
            };
            if step == Step::Held || now < next {
                continue;
            }
            match step {
                Step::Probing(3) => {
                    self.aliases[at].step = Step::Held;
                    announce = true;
                }
                Step::Probing(sent) => {
                    let class = if sent == 0 { IN | UNICAST } else { IN };
                    for each in &self.interfaces {
                        let authority = self.host_records(&host, Some(each.index));
                        out.push(ask(each.index, &host, ANY, class, authority));
                    }
                    self.aliases[at].step = Step::Probing(sent + 1);
                    self.aliases[at].next = now + PROBE;
                }
                // Asked, and a second without an answer: let go, so it is probed for.
                Step::Taken(Some(_)) => self.probe_alias(at, now, Duration::ZERO),
                Step::Taken(None) => {
                    for each in &self.interfaces {
                        out.push(ask(each.index, &host, A, IN, Vec::new()));
                    }
                    self.aliases[at].step = Step::Taken(Some(now));
                    self.aliases[at].next = now + SECOND;
                }
                Step::Held => {}
            }
        }
        if announce && self.up() {
            let all: Vec<u32> = self.interfaces.iter().map(|i| i.index).collect();
            for index in all {
                self.announce_on(index, now);
            }
        }
    }

    /// Probes for alias `at` from after `wait`, or later after many conflicts (§8.1).
    fn probe_alias(&mut self, at: usize, now: Instant, wait: Duration) {
        self.conflicts
            .retain(|then| now.duration_since(*then) < CONFLICT_WINDOW);
        let wait = if self.conflicts.len() >= super::CONFLICTS {
            super::CONFLICT_WAIT
        } else {
            wait
        };
        let jitter = self.jitter(0, 250);
        let alias = &mut self.aliases[at];
        alias.step = Step::Probing(0);
        alias.next = now + wait + jitter;
    }

    /// What the aliases make of a message from another.
    pub(super) fn alias_heard(&mut self, message: &Message, now: Instant) {
        let ours: Vec<Record> = self
            .aliases
            .iter()
            .flat_map(|alias| self.host_records(&alias.host(), None))
            .collect();
        for at in 0..self.aliases.len() {
            let host = self.aliases[at].host();
            if message.response {
                let said: Vec<&Record> = message
                    .answers
                    .iter()
                    .chain(&message.additional)
                    .filter(|r| r.name == host)
                    .collect();
                let gone = !said.is_empty() && said.iter().all(|r| r.ttl == 0);
                let rival = said.iter().any(|r| {
                    r.ttl != 0
                        && !ours
                            .iter()
                            .any(|own| own.name == r.name && own.data == r.data)
                });
                match self.aliases[at].step {
                    Step::Taken(_) if gone => self.probe_alias(at, now, Duration::ZERO),
                    Step::Taken(_) if rival => {
                        // Still answered: asked again later.
                        self.aliases[at].step = Step::Taken(None);
                        self.aliases[at].next = now + ASK_AGAIN;
                    }
                    Step::Probing(_) | Step::Held if rival && !self.aliases[at].kept => {
                        self.conflicts.push(now);
                        self.aliases[at].step = Step::Taken(None);
                        self.aliases[at].next = now + ASK_AGAIN;
                    }
                    _ => {}
                }
            } else if let Step::Probing(_) = self.aliases[at].step {
                // Another probing for it now (§8.2): the lesser records wait a second.
                let theirs = super::keyed(&mut message.authority.iter(), &host);
                let mine = super::keyed(&mut ours.iter(), &host);
                if !theirs.is_empty() && mine < theirs {
                    self.probe_alias(at, now, SECOND);
                }
            }
        }
    }
}

/// A question for `host` to the group on `interface`.
fn ask(interface: u32, host: &Name, kind: u16, class: u16, authority: Vec<Record>) -> Send {
    Send {
        interface,
        to: None,
        message: Message {
            questions: vec![Question {
                name: host.clone(),
                kind,
                class,
            }],
            authority,
            ..Message::default()
        },
    }
}
