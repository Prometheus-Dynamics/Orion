//! The workload verbs: put, stop, start and remove, each followed until it is where it was
//! asked to be.

use std::io::Write;
use std::time::{Duration, Instant};

use orion::Orion;
use orion::workloads::{RestartPolicy, Workload, WorkloadState};

use crate::args::Args;
use crate::{Done, Failed, wait_option};

/// Prints where a workload is as it changes, until it is `want` or `wait` has passed.
fn track(
    orion: &Orion,
    name: &str,
    wait: Duration,
    out: &mut dyn Write,
    want: WorkloadState,
) -> Done {
    let deadline = Instant::now() + wait;
    let mut last = None;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let next = orion
            .workloads()
            .wait(name, left, |tracked| Some(tracked.state) != last)?;
        let Some(tracked) = next else {
            writeln!(out, "{name} did not get there in time")?;
            return Err(Failed::Unsuccessful);
        };
        let place = tracked
            .node
            .as_deref()
            .map(|node| format!(" on {node}"))
            .unwrap_or_default();
        let why = if tracked.detail.is_empty() {
            String::new()
        } else {
            format!(": {}", tracked.detail)
        };
        writeln!(out, "{name} is {}{place}{why}", state_word(tracked.state))?;
        if tracked.state == want {
            return Ok(());
        }
        if matches!(tracked.state, WorkloadState::Failed | WorkloadState::Lost) {
            return Err(Failed::Unsuccessful);
        }
        last = Some(tracked.state);
    }
}

/// A workload's state in words: its name, or for one a newer node has and this tool does not
/// know, that and its number.
fn state_word(state: WorkloadState) -> String {
    match state {
        WorkloadState::Unknown(code) => format!("in a state this tool does not know ({code})"),
        known => format!("{known:?}"),
    }
}

pub(crate) fn put(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    let name = args.word("a workload's name")?;
    let kind = args
        .option("--kind")?
        .ok_or_else(|| Failed::Usage("missing --kind".into()))?;
    let spec = match (args.option("--spec")?, args.option("--spec-file")?) {
        (Some(_), Some(_)) => {
            return Err(Failed::Usage(
                "--spec and --spec-file are one or the other".into(),
            ));
        }
        (Some(text), None) => text.into_bytes(),
        (None, Some(path)) => {
            std::fs::read(&path).map_err(|error| Failed::Usage(format!("{path}: {error}")))?
        }
        (None, None) => Vec::new(),
    };
    let node = args.option("--node")?;
    let restart = match args.option("--restart")?.as_deref() {
        None | Some("on-failure") => RestartPolicy::OnFailure,
        Some("always") => RestartPolicy::Always,
        Some("never") => RestartPolicy::Never,
        Some(other) => {
            return Err(Failed::Usage(format!(
                "--restart is always, on-failure or never, not {other:?}"
            )));
        }
    };
    let stopped = args.flag("--stopped");
    let wait = wait_option(args, 10_000)?;
    args.done()?;
    let workload = Workload {
        name: &name,
        kind: &kind,
        spec: &spec,
        node: node.as_deref(),
        restart,
    };
    if stopped {
        orion.workloads().put_stopped(&workload, &[])?;
        return track(orion, &name, wait, out, WorkloadState::Stopped);
    }
    orion.workloads().put(&workload)?;
    track(orion, &name, wait, out, WorkloadState::Running)
}

pub(crate) fn stop(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    set_stopped(orion, args, out, true)
}

pub(crate) fn start(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    set_stopped(orion, args, out, false)
}

/// `workload stop` and `workload start`: one body.
fn set_stopped(orion: &Orion, args: &mut Args, out: &mut dyn Write, stopped: bool) -> Done {
    let name = args.word("a workload's name")?;
    let wait = wait_option(args, 10_000)?;
    args.done()?;
    let want = if stopped {
        orion.workloads().stop(&name)?;
        WorkloadState::Stopped
    } else {
        orion.workloads().start(&name)?;
        WorkloadState::Running
    };
    track(orion, &name, wait, out, want)
}

pub(crate) fn remove(orion: &Orion, args: &mut Args, out: &mut dyn Write) -> Done {
    let name = args.word("a workload's name")?;
    let force = args.flag("--force");
    let wait = wait_option(args, 10_000)?;
    args.done()?;
    orion.workloads().remove(&name, force)?;
    track(orion, &name, wait, out, WorkloadState::Gone)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_state_this_tool_does_not_know_is_said_plainly() {
        assert_eq!(state_word(WorkloadState::Stopped), "Stopped");
        assert_eq!(
            state_word(WorkloadState::Unknown(42)),
            "in a state this tool does not know (42)"
        );
    }
}
