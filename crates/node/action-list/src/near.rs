//! A run of an action that is not listed, one step from one that is: the words that name the
//! form that would work.

use std::fmt::Write;

use orion_msg_actions::{Run, Target};
use orion_types::Error;

use crate::Actions;

/// How many forms are named: an action of many resources is not listed whole.
const NAMED: usize = 3;

impl Actions {
    /// The refusal of `run`, which names no action here, in the words for it if there are any.
    pub(crate) fn unlisted(&mut self, run: &Run<'_>) -> Error {
        self.said = self.near(run);
        Error::NotFound
    }

    /// What to say of `run`, which names no action here, if it is one step from one that is:
    /// the name listed against another target, or the name without its resource's own in front
    /// of it.
    fn near(&self, run: &Run<'_>) -> Option<String> {
        let full = match &run.target {
            Target::Resource(resource) => Some(format!("{resource}.{}", run.name)),
            Target::Node(_) => None,
        };
        let found: Vec<_> = self
            .listed
            .iter()
            .filter(|listed| {
                listed.name == run.name || full.as_deref() == Some(listed.name.as_str())
            })
            .collect();
        if found.is_empty() {
            return None;
        }
        let mut words = format!("there is no action {} on {}", run.name, on(&run.target));
        for (i, listed) in found.iter().take(NAMED).enumerate() {
            let before = if i == 0 { ": run" } else { ", or" };
            let (flag, target) = match &listed.target {
                Target::Node(node) => ("--node", node.as_str()),
                Target::Resource(resource) => ("--resource", resource.as_str()),
            };
            let _ = write!(words, "{before} {} with {flag} {target}", listed.name);
        }
        if found.len() > NAMED {
            let _ = write!(words, ", and {} more", found.len() - NAMED);
        }
        Some(words)
    }
}

fn on(target: &Target) -> String {
    match target {
        Target::Node(node) => format!("node {node}"),
        Target::Resource(resource) => format!("resource {resource}"),
    }
}
