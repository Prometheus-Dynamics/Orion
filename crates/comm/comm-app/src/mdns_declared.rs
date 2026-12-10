//! The declared names and services read again while the board runs (`MdnsDeclaredReload`,
//! level 13): an add-on's installer writes or removes its file in `mdns.declared_runtime` and
//! asks, as root on the board. Both directories are read again, with the same rule (root's
//! files, written by no one else), and the responder told: what went is said goodbye to, and
//! what stays is not touched.

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;

use orion_mdns::Named;
use orion_msg_peers::{MdnsDeclared, MdnsDeclaredReload, PrecheckLine};
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Principal, Security, Service, SessionId,
    Sessions, What,
};
use orion_wire::{FrameView, List, kind};
use tracing::{info, warn};

use super::declared;

/// What a caller runs: the name it is checked under.
const RELOAD: &str = "mdns.declared.reload";

/// Answers `MdnsDeclaredReload`.
#[derive(Debug)]
pub(crate) struct Reload {
    /// `mdns.declared`, then `mdns.declared_runtime`.
    pub(crate) dirs: [PathBuf; 2],
    /// The running responder; none when nothing is announced.
    pub(crate) named: Option<Named>,
    /// The files skipped when they were last read, for `orion/state`.
    pub(crate) skipped: Rc<RefCell<Vec<String>>>,
    pub(crate) security: Security,
}

impl Service for Reload {
    fn kinds(&self) -> &'static [u8] {
        &[kind::MDNS_DECLARED_RELOAD]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((What::Run(RELOAD), Policy::new(Admits::LOCAL)))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let _: MdnsDeclaredReload = request.into_inner().body()?;
        if self.security != Security::Off
            && let Principal::Local { uid, .. } = cx.caller().principal
            && uid != 0
        {
            return cx.refuse(
                Error::Denied,
                &format!("user {uid} may not read the declared names again: only root may"),
            );
        }
        let Some(named) = &self.named else {
            return cx.refuse(Error::Unsupported, "mDNS is off: nothing is announced");
        };
        let [image, runtime] = &self.dirs;
        let declared = declared::read_all(&[image, runtime], 0);
        for why in &declared.skipped {
            warn!("mDNS: {why}");
        }
        named.declare(declared.announced(), declared.aliases.clone());
        info!(
            "mDNS: declared read again: {} aliases, {} services, {} files skipped",
            declared.aliases.len(),
            declared.services.len(),
            declared.skipped.len()
        );
        self.skipped.borrow_mut().clone_from(&declared.skipped);
        let services: Vec<String> = declared
            .services
            .iter()
            .map(|(kind, port, _)| format!("{kind} {port}"))
            .collect();
        let (aliases, services, skipped) = (
            lines(&declared.aliases),
            lines(&services),
            lines(&declared.skipped),
        );
        cx.reply(&MdnsDeclared {
            request_seq: cx.request_seq(),
            aliases: List::new(&aliases),
            services: List::new(&services),
            skipped: List::new(&skipped),
        })
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}

/// Each of `all` as a line of the answer.
fn lines(all: &[String]) -> Vec<PrecheckLine<'_>> {
    all.iter().map(|line| PrecheckLine { line }).collect()
}
