//! Mapping fragments over a session (`Nt4Fragment`, answered `Nt4FragmentState`, level 13): NT4
//! rules a program on the board holds beside the board's own mapping, for as long as its
//! session lasts.
//!
//! - **Who may**: programs on the board only. With security on, root's and those of the users
//!   `nt4.uids` lists, as for the board's own mapping.
//! - **Never the board's mapping**: a fragment that clashes with it or with another active
//!   fragment is refused whole, naming the first clash. A later board mapping that clashes with
//!   a fragment sets the fragment aside; it comes back once the clash is gone.
//! - **Kept nowhere**: a fragment goes with its session, and a restart starts with none. Its
//!   program sends it again when it starts.
//! - **The board's NT4 topics stay**: only the fragment's own fields are announced or withdrawn.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use orion_msg_peers::{Nt4Fragment, Nt4FragmentState};
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Service, SessionId, Sessions, What,
};
use orion_wire::{FrameView, kind};
use tracing::{info, warn};

#[cfg(feature = "nt4-client")]
use orion_nt4_client_gateway::Mapping;
#[cfg(all(feature = "nt4", not(feature = "nt4-client")))]
use orion_nt4_gateway::Mapping;

use crate::nt4_control::{Fragments, Nt4Runtime, io_to_refusal, parse_entries};

/// What a fragment's sender runs, as the check names it.
const NT4_FRAGMENT: &str = "nt4.fragment";

impl Nt4Runtime {
    /// The board's own mapping as it is in force, or `None` with no gateway running.
    ///
    /// # Errors
    ///
    /// `busy` while the server form's gateway is still opening.
    fn board_now(&self) -> Result<Option<Mapping>, (Error, String)> {
        #[cfg(feature = "nt4")]
        if self.boot_server.is_some() {
            let Some(gateway) = self.server.borrow().clone() else {
                return Err((
                    Error::Busy,
                    "nt4.listen gateway is still opening".to_owned(),
                ));
            };
            return Ok(Some(self.fragments.board(&gateway.mapping())));
        }
        #[cfg(feature = "nt4-client")]
        if let Some(gateway) = &self.client
            && let Some(config) = gateway.config()
        {
            return Ok(Some(self.fragments.board(&config.mapping)));
        }
        Ok(None)
    }

    /// Puts `fragments` in force beside the board's mapping, settled against it, and keeps them
    /// if that works.
    fn put(
        &mut self,
        fragments: Fragments,
        sessions: &mut Sessions,
    ) -> Result<(), (Error, String)> {
        let Some(board) = self.board_now()? else {
            self.fragments = fragments;
            return Ok(());
        };
        let settled = fragments.settled(&board);
        let union = settled.union(&board);
        #[cfg(feature = "nt4")]
        if let Some(gateway) = self.server.borrow().clone() {
            gateway
                .reconfigure_telling(union, sessions)
                .map_err(io_to_refusal)?;
            self.fragments = settled;
            return Ok(());
        }
        #[cfg(feature = "nt4-client")]
        if let Some(gateway) = &self.client
            && let Some(mut config) = gateway.config()
        {
            config.mapping = union;
            gateway
                .reconfigure_telling(config, sessions)
                .map_err(io_to_refusal)?;
        }
        #[cfg(not(feature = "nt4-client"))]
        let _ = (union, sessions);
        self.fragments = settled;
        Ok(())
    }

    /// Sets, replaces or removes the fragment `asked` for `session`: what became of it, and why.
    fn fragment(
        &mut self,
        asked: &Nt4Fragment<'_>,
        session: SessionId,
        sessions: &mut Sessions,
    ) -> Result<(&'static str, String), (Error, String)> {
        let publish = parse_entries(&asked.publish, "nt4.publish")?;
        let accept = parse_entries(&asked.accept, "nt4.accept")?;
        let board = self.board_now()?.unwrap_or_else(|| Mapping {
            period: Duration::from_millis(20),
            publish: Vec::new(),
            accept: Vec::new(),
            max_payload: 1024,
        });
        let owner = asked.owner;
        let (next, outcome) = match self.fragments.with(&board, session, owner, publish, accept) {
            Ok(next) => next,
            Err(why) => {
                info!("nt4: fragment {owner} refused: {why}");
                return Ok(("refused", why));
            }
        };
        if let Err((error, why)) = self.put(next, sessions) {
            if error == Error::Internal || error == Error::Busy {
                return Err((error, why));
            }
            info!("nt4: fragment {owner} refused: {why}");
            return Ok(("refused", why));
        }
        info!("nt4: fragment {owner} {}", outcome.as_str());
        Ok(match self.fragments.aside(owner) {
            Some(why) => ("set aside", why.to_owned()),
            None => (outcome.as_str(), String::new()),
        })
    }
}

/// Handles `Nt4Fragment` over Orion sessions, and takes a session's fragments away when it
/// goes.
#[derive(Clone, Debug)]
pub(crate) struct Nt4Fragments(pub(crate) Rc<RefCell<Nt4Runtime>>);

impl Service for Nt4Fragments {
    fn kinds(&self) -> &'static [u8] {
        &[kind::NT4_FRAGMENT_SET]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((What::Run(NT4_FRAGMENT), Policy::new(Admits::LOCAL)))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let request = request.into_inner();
        let asked: Nt4Fragment<'_> = request.body()?;
        let mut runtime = self.0.borrow_mut();
        if let Some(why) = runtime.not_listed(cx) {
            return cx.refuse(Error::Denied, &why);
        }
        let session = cx.caller().id;
        match runtime.fragment(&asked, session, cx.sessions()) {
            Ok((state, reason)) => cx.reply(&Nt4FragmentState {
                request_seq: cx.request_seq(),
                owner: asked.owner,
                state,
                reason: &reason,
            }),
            Err((error, why)) => cx.refuse(error, &why),
        }
    }

    fn closed(&mut self, session: SessionId, sessions: &mut Sessions) {
        let mut runtime = self.0.borrow_mut();
        let Some(next) = runtime.fragments.without_session(session) else {
            return;
        };
        if let Err((_, why)) = runtime.put(next, sessions) {
            warn!("nt4: a gone program's fragments are still mapped: {why}");
        }
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
