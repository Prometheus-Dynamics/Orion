//! A run one step from an action that is listed: the words that name the form that works.

use crate::common;

use common::{Bench, CALLER, OWNER, fan};
use orion_msg_actions::{Run, Target};
use orion_types::Error;
use orion_wire::Bytes;

fn run(name: &str, target: Target) -> Run<'static> {
    Run {
        call: 1,
        name: name.parse().expect("name"),
        target,
        args: Bytes(b""),
        deadline_ms: 0,
        detached: false,
        on_behalf: 0,
    }
}

/// The words `name` run on `target` is refused with.
fn refused(bench: &mut Bench, name: &str, target: Target) -> Option<String> {
    assert_eq!(bench.ask(CALLER, &run(name, target)), Err(Error::NotFound));
    bench.actions.take_said()
}

fn board() -> Target {
    Target::Node("board".parse().expect("name"))
}

fn of(resource: &str) -> Target {
    Target::Resource(resource.parse().expect("name"))
}

/// What is said of `name` run on `target`, with `fan.left.set` listed for the left fan and
/// `reboot` for the node.
fn said(name: &str, target: Target) -> Option<String> {
    let mut bench = Bench::new();
    bench
        .register(OWNER, "fan.left.set", fan())
        .expect("register");
    bench.register(OWNER, "reboot", board()).expect("register");
    refused(&mut bench, name, target)
}

#[test]
fn a_name_without_its_resources_prefix_is_told_the_whole_name() {
    assert_eq!(
        said("set", fan()).as_deref(),
        Some(
            "there is no action set on resource fan.left: run fan.left.set with --resource fan.left"
        )
    );
}

#[test]
fn a_whole_name_run_on_the_node_is_told_the_resource_it_needs() {
    assert_eq!(
        said("fan.left.set", board()).as_deref(),
        Some(
            "there is no action fan.left.set on node board: run fan.left.set with --resource fan.left"
        )
    );
    // The other way round: a node's action asked of a resource.
    assert_eq!(
        said("reboot", fan()).as_deref(),
        Some("there is no action reboot on resource fan.left: run reboot with --node board")
    );
}

#[test]
fn a_name_that_is_near_nothing_is_told_nothing() {
    assert_eq!(said("fly", fan()), None);
    // Short, and the resource is not said: it could be anyone's.
    assert_eq!(said("set", board()), None);
    // Another resource's prefix is not this one's.
    assert_eq!(said("set", of("fan.right")), None);
}

#[test]
fn an_action_of_many_resources_names_a_few() {
    let mut bench = Bench::new();
    for i in 0..5 {
        bench
            .register(OWNER, "spin", of(&format!("fan.{i}")))
            .expect("register");
    }
    assert_eq!(
        refused(&mut bench, "spin", board()).as_deref(),
        Some(
            "there is no action spin on node board: run spin with --resource fan.0, or spin with \
             --resource fan.1, or spin with --resource fan.2, and 2 more"
        )
    );
}
