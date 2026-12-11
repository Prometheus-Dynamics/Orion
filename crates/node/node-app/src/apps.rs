//! What node logic takes from an app: a program on the board that is not trusted as the rest of
//! it is (`orion_check::Principal::App`). The comm core's door lets an app ask some kinds; which
//! of what they say an app may say is decided here.

use std::collections::BTreeSet;

use orion_msg_actions::{Register, Target};
use orion_msg_records::{Put, RecordClass};
use orion_reply::Asked;
use orion_resources::Resources;
use orion_types::Error;
use orion_wire::kind;

/// The resources that are not an app's to offer.
#[derive(Debug, Default)]
pub(crate) struct Apps {
    /// Those another program has offered since node logic started: an app does not take one
    /// on while its program is away.
    others: BTreeSet<String>,
}

impl Apps {
    /// Refuses what an app may not ask. An app offers resources of its own, with actions on
    /// them, and that is all it writes: it holds no lease, names no node and runs no workload.
    ///
    /// # Errors
    ///
    /// [`Error::Denied`]; [`Error::Malformed`] for a body that does not decode.
    pub(crate) fn allowed(
        &mut self,
        asked: &Asked<'_>,
        resources: &Resources,
    ) -> Result<(), Error> {
        match asked.kind {
            kind::PUT => {
                let put: Put<'_> = asked.body()?;
                for entry in put.records.iter() {
                    let entry = entry?;
                    let resource = entry.class == RecordClass::Resource;
                    if asked.app() {
                        let provider = resources.provider(entry.key);
                        // Not yet offered by anyone, it has nothing to take away.
                        let its_own = provider == Some(asked.session)
                            || (provider.is_none()
                                && !entry.deleted
                                && !self.others.contains(entry.key));
                        if !resource || !its_own {
                            return Err(Error::Denied);
                        }
                    } else if resource && !entry.deleted && !self.others.contains(entry.key) {
                        self.others.insert(entry.key.to_owned());
                    }
                }
            }
            kind::ACTION_REGISTER if asked.app() => {
                let register: Register<'_> = asked.body()?;
                let Target::Resource(name) = &register.target else {
                    return Err(Error::Denied);
                };
                // Nobody's yet is taken: an action is asked for before its resource is
                // offered.
                let its_own = match resources.provider(name.as_str()) {
                    Some(provider) => provider == asked.session,
                    None => !self.others.contains(name.as_str()),
                };
                if !its_own {
                    return Err(Error::Denied);
                }
            }
            _ => {}
        }
        Ok(())
    }
}
