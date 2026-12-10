//! The names and services declared for the board's responder, read again: what an add-on's
//! installer calls once it has written or removed its file in `/run/orion/mdns.d`.

use std::cell::RefCell;
use std::rc::Rc;

use orion_connect::{Client, ClientError};
use orion_msg_peers::{MdnsDeclared, MdnsDeclaredReload, PrecheckLine};
use orion_wire::List;

use super::State;
use crate::{Error, Orion};

/// What the declared files say now, as [`Orion::reload_mdns_declared`] found it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MdnsDeclaredNow {
    /// The names the board also answers to, `NAME` each (`NAME.local`).
    pub aliases: Vec<String>,
    /// The services announced beside the comm core's own, `TYPE PORT` each.
    pub services: Vec<String>,
    /// Each file not taken, with why: `PATH: WHY; skipped`.
    pub skipped: Vec<String>,
}

fn lines(list: &List<'_, PrecheckLine<'_>>) -> Vec<String> {
    list.iter().flatten().map(|l| l.line.to_owned()).collect()
}

pub(super) fn answered(answer: &MdnsDeclared<'_>) -> (u16, MdnsDeclaredNow) {
    let now = MdnsDeclaredNow {
        aliases: lines(&answer.aliases),
        services: lines(&answer.services),
        skipped: lines(&answer.skipped),
    };
    (answer.request_seq, now)
}

fn reload(client: &Client, state: &Rc<RefCell<State>>) -> Result<MdnsDeclaredNow, ClientError> {
    client.needs(orion_connect::Feature::MdnsDeclared)?;
    state.borrow_mut().declared = None;
    let seq = client.send(&MdnsDeclaredReload {})?;
    client.answered(seq, || {
        let answered = state.borrow().declared.as_ref().map(|(seq, _)| *seq);
        answered == Some(seq)
    })?;
    let (_, now) = state
        .borrow_mut()
        .declared
        .take()
        .ok_or(ClientError::Lost)?;
    Ok(now)
}

impl Orion {
    /// Has the comm core read again the names and services declared for its responder
    /// (`mdns.declared`, `/etc/orion/mdns.d`, and `mdns.declared_runtime`, `/run/orion/mdns.d`)
    /// and announce what they say now. A record that went is said goodbye to; what stays is
    /// not touched, and an alias still declared keeps its claim. The answer says what is
    /// declared, and each file skipped (not root's, open to others, or not read) with why.
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::MdnsDeclared`]'s level, and nothing is sent. `denied` from a
    /// program that is not on the board, or, with security on, not root's. `unsupported` from
    /// a board that announces nothing (`mdns` off).
    pub fn reload_mdns_declared(&self) -> Result<MdnsDeclaredNow, Error> {
        Ok(reload(&self.client, &self.node)?)
    }
}
