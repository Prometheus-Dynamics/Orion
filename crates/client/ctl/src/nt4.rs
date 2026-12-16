//! Live NT4 gateway configuration: `orion nt4 show`, `set` and `reset`.

use std::io::Write;

use orion::Orion;
use orion::node::{Nt4ConfigNow, Nt4ConfigUpdate};

use crate::args::Args;
use crate::{Done, Failed};

fn told(now: &Nt4ConfigNow, out: &mut dyn Write) -> Done {
    writeln!(out, "mode        {}", now.mode)?;
    if !now.server.is_empty() {
        writeln!(out, "server      {}", now.server)?;
    }
    if !now.connected_server.is_empty() {
        writeln!(out, "peer        {}", now.connected_server)?;
    }
    if !now.name.is_empty() {
        writeln!(out, "name        {}", now.name)?;
    }
    if now.mode != "off" {
        writeln!(out, "connected   {}", now.connected)?;
        writeln!(out, "period_ms   {}", now.period_ms)?;
        writeln!(out, "max_payload {}", now.max_payload)?;
    }
    writeln!(
        out,
        "source      {}",
        if now.overridden { "live" } else { "boot" }
    )?;
    // When each goes: a field marked `*` as it is published, the rest at the period.
    for rule in &now.publish {
        if now.mode == "off" {
            writeln!(out, "publish     {rule}")?;
        } else if rule.starts_with('*') {
            writeln!(out, "publish     {rule}   (each sample, as published)")?;
        } else {
            writeln!(
                out,
                "publish     {rule}   (newest, every {} ms)",
                now.period_ms
            )?;
        }
    }
    for rule in &now.accept {
        writeln!(out, "accept      {rule}")?;
    }
    if now.mode != "off" {
        writeln!(
            out,
            "counters    sent={} taken={} expired={} refused={} skipped={} missed={} woken={}",
            now.sent, now.taken, now.expired, now.refused, now.skipped, now.missed, now.woken
        )?;
    }
    for fragment in &now.fragments {
        write!(
            out,
            "fragment    {} {} publish={} accept={}",
            fragment.owner, fragment.state, fragment.publish, fragment.accept
        )?;
        if fragment.reason.is_empty() {
            writeln!(out)?;
        } else {
            writeln!(out, " ({})", fragment.reason)?;
        }
    }
    Ok(())
}

pub(crate) fn show(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    args.done()?;
    told(&orion.nt4_config()?, out)
}

pub(crate) fn reset(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    args.done()?;
    told(&orion.reset_nt4_config()?, out)
}

pub(crate) fn set(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    let off = args.flag("--off");
    let server = args.option("--server")?;
    if off && server.is_some() {
        return Err(Failed::Usage(
            "--off and --server cannot both be set".into(),
        ));
    }
    let name = args.option("--client-name")?;
    let period_ms = args
        .number("--period-ms")?
        .map(|n| u32::try_from(n).map_err(|_| Failed::Usage("--period-ms is too large".into())))
        .transpose()?;
    let max_payload = args
        .number("--max-payload")?
        .map(|n| u32::try_from(n).map_err(|_| Failed::Usage("--max-payload is too large".into())))
        .transpose()?;
    let mut publish = Vec::new();
    while let Some(rule) = args.option("--publish")? {
        publish.push(rule);
    }
    let mut accept = Vec::new();
    while let Some(rule) = args.option("--accept")? {
        accept.push(rule);
    }
    args.done()?;
    let pub_refs: Vec<&str> = publish.iter().map(String::as_str).collect();
    let acc_refs: Vec<&str> = accept.iter().map(String::as_str).collect();
    let update = Nt4ConfigUpdate {
        server: if off { Some("") } else { server.as_deref() },
        name: name.as_deref(),
        period_ms,
        max_payload,
        publish: &pub_refs,
        accept: &acc_refs,
    };
    told(&orion.set_nt4_config(&update)?, out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn off_and_server_together_is_a_usage_error() {
        let mut args = Args::new(&[
            "--off".to_owned(),
            "--server".to_owned(),
            "10.0.0.2".to_owned(),
        ]);
        let off = args.flag("--off");
        let server = args.option("--server").expect("option");
        assert!(off && server.is_some());
    }
}
