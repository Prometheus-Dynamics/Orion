//! The responder's declared names and services: `orion mdns reload`, which an add-on's
//! installer runs, as root on the board, once it has written or removed its file in
//! `/run/orion/mdns.d`.

use std::io::Write;

use orion::Orion;

use crate::Done;
use crate::args::Args;

pub(crate) fn reload(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    args.done()?;
    let now = orion.reload_mdns_declared()?;
    for alias in &now.aliases {
        writeln!(out, "alias       {alias}.local")?;
    }
    for service in &now.services {
        writeln!(out, "service     {service}")?;
    }
    for skipped in &now.skipped {
        writeln!(out, "skipped     {skipped}")?;
    }
    Ok(())
}
