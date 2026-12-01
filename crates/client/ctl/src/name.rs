//! The board's host name: `orion name set NAME`, `clear` and `show`. The host name is the
//! kernel's and `<name>.local`; the node's name, which `node show` gives, is not changed.

use std::io::Write;

use orion::Orion;

use crate::Done;
use crate::args::Args;

/// What the board answered, as a person reads it.
fn told(now: &orion::node::HostNameNow, out: &mut dyn Write) -> Done {
    writeln!(out, "host name   {}", now.name)?;
    writeln!(out, "from image  {} (still answered)", now.default)?;
    if !now.said.is_empty() {
        writeln!(out, "not done    {}", now.said)?;
    }
    Ok(())
}

pub(crate) fn set(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    let name = args.word("the host name")?;
    args.done()?;
    told(&orion.set_host_name(Some(&name))?, out)
}

pub(crate) fn clear(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    args.done()?;
    told(&orion.set_host_name(None)?, out)
}

/// The board's own word on it: the `host name` line of `orion/state`.
pub(crate) fn show(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    args.done()?;
    let mut text = std::io::Cursor::new(Vec::new());
    let into: &mut dyn orion::files::Target = &mut text;
    orion
        .files()
        .start_fetch("orion/state", into, 0)?
        .finish(|_, _| {})?;
    let text = String::from_utf8_lossy(text.get_ref());
    match text.lines().find(|line| line.starts_with("host name: ")) {
        Some(line) => writeln!(out, "{line}")?,
        None => writeln!(out, "the board does not say: it sets no host name")?,
    }
    Ok(())
}
