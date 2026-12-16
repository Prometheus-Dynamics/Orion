//! What the image and the board's add-ons declare, changed while the responder runs: the
//! services beside its own, and the names it also answers to. The services of the comm core's
//! own types ([`ORION`], [`SSH`], [`SFTP`]) stay as they are, their TXT strings as last told.
//!
//! What stays is not given up: a record that is the same after is not said goodbye to, and an
//! alias still declared keeps its claim. What went goes with a goodbye (RFC 6762 §10.1); what
//! is new or changed is announced, and a new alias is claimed from the start.

use std::time::Instant;

use super::{Responder, Send, Service, alias, host_label};
use crate::packet::{Message, Record};
use crate::{ORION, SFTP, SSH};

impl Responder {
    /// Announces `services` in place of the declared services it had, and answers to
    /// `aliases` in place of the declared aliases it had (a kept one stays, `alias.rs`). Gives
    /// the goodbye for each record that is no longer, to be sent first. A service of one of
    /// the comm core's own types among `services` is not taken.
    pub fn declare(
        &mut self,
        services: Vec<Service>,
        aliases: Vec<String>,
        now: Instant,
    ) -> Vec<Send> {
        let before: Vec<(u32, Vec<Record>)> = if self.up() {
            let on: Vec<u32> = self.interfaces.iter().map(|each| each.index).collect();
            on.into_iter()
                .map(|index| (index, self.records(Some(index))))
                .collect()
        } else {
            Vec::new()
        };
        let wanted: Vec<String> = aliases.iter().map(|alias| host_label(alias)).collect();
        let own = |service: &Service| [ORION, SSH, SFTP].contains(&&*service.kind);
        self.announce.services.retain(own);
        self.announce
            .services
            .extend(services.into_iter().filter(|service| !own(service)));
        self.announce.aliases = aliases;
        self.aliases
            .retain(|alias| alias.kept || wanted.contains(&alias.label));
        for label in wanted {
            if !self.aliases.iter().any(|alias| alias.label == label) {
                let next = now + self.jitter(0, 250);
                self.aliases.push(alias::Alias::new(label, next));
            }
        }
        let goodbye = before
            .into_iter()
            .filter_map(|(interface, old)| {
                let after = self.records(Some(interface));
                let answers: Vec<Record> = old
                    .into_iter()
                    .filter(|record| {
                        !after
                            .iter()
                            .any(|kept| kept.name == record.name && kept.data == record.data)
                    })
                    .map(|mut record| {
                        record.ttl = 0;
                        record
                    })
                    .collect();
                (!answers.is_empty()).then(|| Send {
                    interface,
                    to: None,
                    message: Message {
                        response: true,
                        answers,
                        ..Message::default()
                    },
                })
            })
            .collect();
        if self.up() {
            let on: Vec<u32> = self.interfaces.iter().map(|each| each.index).collect();
            for interface in on {
                self.announce_on(interface, now);
            }
        }
        goodbye
    }
}
