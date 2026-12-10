//! A mapping fragment: NT4 rules this program holds beside the board's own mapping, for as long
//! as its session lasts.

use std::cell::RefCell;
use std::rc::Rc;

use orion_connect::{Client, ClientError};
use orion_msg_peers::{Nt4Fragment, Nt4FragmentState, Nt4FragmentStatus, Nt4Rule};
use orion_wire::List;

use super::State;
use crate::{Error, Orion};

/// What became of a fragment this program sent, as [`Orion::set_nt4_fragment`] returned it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4FragmentNow {
    /// The fragment's name.
    pub owner: String,
    /// `"active"`, `"refused"`, `"set aside"`, or `"removed"`.
    pub state: String,
    /// For `"refused"` and `"set aside"`: why, naming the first clash.
    pub reason: String,
}

/// One fragment held on the board, as its NT4 status shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4FragmentInfo {
    /// The name it was sent under.
    pub owner: String,
    /// `"active"` or `"set aside"`.
    pub state: String,
    /// Why it is set aside, or empty.
    pub reason: String,
    /// How many rules send to NT4.
    pub publish: u32,
    /// How many rules take from NT4.
    pub accept: u32,
}

pub(super) fn answered(answer: Nt4FragmentState<'_>) -> (u16, Nt4FragmentNow) {
    let now = Nt4FragmentNow {
        owner: answer.owner.to_owned(),
        state: answer.state.to_owned(),
        reason: answer.reason.to_owned(),
    };
    (answer.request_seq, now)
}

pub(super) fn infos(list: &List<'_, Nt4FragmentStatus<'_>>) -> Vec<Nt4FragmentInfo> {
    list.iter()
        .flatten()
        .map(|f| Nt4FragmentInfo {
            owner: f.owner.to_owned(),
            state: f.state.to_owned(),
            reason: f.reason.to_owned(),
            publish: f.publish,
            accept: f.accept,
        })
        .collect()
}

fn send(
    client: &Client,
    state: &Rc<RefCell<State>>,
    owner: &str,
    publish: &[&str],
    accept: &[&str],
) -> Result<Nt4FragmentNow, ClientError> {
    client.needs(orion_connect::Feature::Nt4Fragment)?;
    state.borrow_mut().fragment = None;
    let publish: Vec<Nt4Rule<'_>> = publish.iter().map(|entry| Nt4Rule { entry }).collect();
    let accept: Vec<Nt4Rule<'_>> = accept.iter().map(|entry| Nt4Rule { entry }).collect();
    let seq = client.send(&Nt4Fragment {
        owner,
        publish: List::new(&publish),
        accept: List::new(&accept),
    })?;
    client.answered(seq, || {
        let answered = state.borrow().fragment.as_ref().map(|(seq, _)| *seq);
        answered == Some(seq)
    })?;
    let (_, now) = state
        .borrow_mut()
        .fragment
        .take()
        .ok_or(ClientError::Lost)?;
    Ok(now)
}

impl Orion {
    /// Sets this program's NT4 mapping fragment `owner`: rules (`topic:field=type@name`, `*`
    /// first for every sample) held beside the board's own mapping, which they never change.
    /// Sending it again replaces it; with no rules it is removed. It lasts as long as this
    /// handle's session, and nothing keeps it across a restart of the comm core: send it again
    /// when the session is new.
    ///
    /// The answer says whether it is `active`, or `refused` because it clashes with the board's
    /// mapping or another program's fragment, naming the first clash. A board mapping changed
    /// later to clash with it sets it `set aside` until the clash is gone
    /// ([`Orion::nt4_config`] shows each fragment's state).
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::Nt4Fragment`]'s level, and nothing is sent. `denied` from a
    /// program that is not on the board, or, with security on, not root's and not of a user
    /// `nt4.uids` lists. `malformed` for a rule that does not parse.
    pub fn set_nt4_fragment(
        &self,
        owner: &str,
        publish: &[&str],
        accept: &[&str],
    ) -> Result<Nt4FragmentNow, Error> {
        Ok(send(&self.client, &self.node, owner, publish, accept)?)
    }
}
