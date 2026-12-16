//! The board's host name, kept in memory: set, asked and set back as the comm core does it
//! (`HostNameSet`, `HostNameAsk`, answered `HostName`), with no kernel, no announcement and
//! nothing kept on disk. Anyone may ask or set it.

use orion_msg_peers::{HostName, HostNameAsk, HostNameSet};
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Service, SessionId, Sessions, What,
};
use orion_wire::{FrameView, kind};

/// The name a stub board has from its image.
pub const DEFAULT: &str = "stub-board";
/// What a stub board says it did not do, with every answer.
pub const SAID: &str = "hostname not set: a stub board";

/// The host name, set or not.
#[derive(Debug, Default)]
pub struct HostNames {
    set: Option<String>,
}

/// One DNS label: 1 to 63 of `a-z`, `0-9` and `-`, not at either end.
fn label(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

impl Service for HostNames {
    fn kinds(&self) -> &'static [u8] {
        &[kind::HOST_NAME_SET, kind::HOST_NAME_ASK]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((
            What::Read("name"),
            Policy::new(Admits::ANYONE).without_grant(),
        ))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let request = request.into_inner();
        if request.kind() == kind::HOST_NAME_SET {
            let asked: HostNameSet<'_> = request.body()?;
            let name = asked.name.to_ascii_lowercase();
            if name.is_empty() {
                self.set = None;
            } else if label(&name) {
                self.set = Some(name);
            } else {
                return cx.refuse(
                    Error::InvalidName,
                    &format!(
                        "{} is not a host name: one label of a-z, 0-9 and -",
                        asked.name
                    ),
                );
            }
        } else {
            let _: HostNameAsk = request.body()?;
        }
        cx.reply(&HostName {
            request_seq: cx.request_seq(),
            name: self.set.as_deref().unwrap_or(DEFAULT),
            default: DEFAULT,
            said: SAID,
        })
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
