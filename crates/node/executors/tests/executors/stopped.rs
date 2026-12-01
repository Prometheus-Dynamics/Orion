//! A workload kept and not run: put stopped, stopped while it runs, started again, and a put
//! that does not say (a writer below level 10), which keeps what the record says.

use super::{Bench, EXECUTOR, OPERATOR, WALL, me, name};
use orion_executors::{Everything, RestartConfig, Workloads};
use orion_msg_records::RecordClass;
use orion_msg_workloads::{WorkloadPut, WorkloadState};
use orion_wire::{Decode, kind};

/// What the workload's record says of whether it is stopped.
fn kept(bench: &Bench, workload: &str) -> Option<bool> {
    let version = bench
        .store
        .get(RecordClass::Workload, workload)
        .expect("a record");
    WorkloadPut::decode(&version.value).expect("put").stopped
}

fn state(bench: &Bench, workload: &str) -> WorkloadState {
    bench
        .workloads
        .tracker()
        .get(&name(workload))
        .expect("tracked")
        .state
}

/// A running workload `a`, with its executor.
fn running() -> Bench {
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.put(OPERATOR, "a", None).expect("put");
    bench
        .report(EXECUTOR, "a", WorkloadState::Running)
        .expect("report");
    bench.took(kind::EXECUTOR_START);
    bench.told(OPERATOR);
    bench
}

#[test]
fn a_workload_put_stopped_is_never_started() {
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.put_as(OPERATOR, "a", None, Some(true)).expect("put");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Stopped]);
    assert_eq!(kept(&bench, "a"), Some(true));
    // Not when an executor comes again, and not with time.
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench
        .workloads
        .tick(&mut bench.store, 1_000_000, WALL, &mut bench.sent);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    assert_eq!(state(&bench, "a"), WorkloadState::Stopped);
}

#[test]
fn a_running_workload_put_stopped_stops_and_is_kept_stopped() {
    let mut bench = running();
    bench.put_as(OPERATOR, "a", None, Some(true)).expect("stop");
    assert_eq!(bench.took(kind::EXECUTOR_STOP).len(), 1);
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Stopping]);
    bench
        .report(EXECUTOR, "a", WorkloadState::Gone)
        .expect("report");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Stopped]);
    assert_eq!(bench.kept(), 1);
    // Its restart policy (always) does not start it.
    bench
        .workloads
        .tick(&mut bench.store, 1_000_000, WALL, &mut bench.sent);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
}

#[test]
fn a_put_that_does_not_say_keeps_what_the_record_says() {
    // On a stopped record: it stays stopped, and the record still says so.
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.put_as(OPERATOR, "a", None, Some(true)).expect("put");
    bench.told(OPERATOR);
    bench.put_as(OPERATOR, "a", None, None).expect("put again");
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    assert_eq!(state(&bench, "a"), WorkloadState::Stopped);
    assert_eq!(kept(&bench, "a"), Some(true));
    // On no record: it runs, and the record says it is not stopped.
    bench.put_as(OPERATOR, "b", None, None).expect("put");
    assert_eq!(bench.took(kind::EXECUTOR_START).len(), 1);
    assert_eq!(kept(&bench, "b"), Some(false));
    // Said, it flips: the stopped one starts.
    bench
        .put_as(OPERATOR, "a", None, Some(false))
        .expect("start");
    assert_eq!(bench.took(kind::EXECUTOR_START).len(), 1);
    assert_eq!(state(&bench, "a"), WorkloadState::Starting);
    assert_eq!(kept(&bench, "a"), Some(false));
}

#[test]
fn a_run_of_a_stopped_workload_an_executor_has_is_stopped() {
    let mut bench = Bench::new();
    bench.put_as(OPERATOR, "a", None, Some(true)).expect("put");
    bench
        .executor(EXECUTOR, &[("a", WorkloadState::Running)])
        .expect("executor");
    assert_eq!(bench.took(kind::EXECUTOR_STOP).len(), 1);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    bench
        .report(EXECUTOR, "a", WorkloadState::Gone)
        .expect("report");
    assert_eq!(state(&bench, "a"), WorkloadState::Stopped);
}

#[test]
fn a_stopped_workload_removed_goes_at_once() {
    let mut bench = Bench::new();
    bench.put_as(OPERATOR, "a", None, Some(true)).expect("put");
    bench.told(OPERATOR);
    bench
        .ask(
            OPERATOR,
            &orion_msg_workloads::WorkloadRemove {
                name: name("a"),
                force: false,
                based_on: None,
            },
        )
        .expect("remove");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Gone]);
    assert_eq!(bench.kept(), 0);
}

#[test]
fn a_stopped_workload_is_still_stopped_after_node_logic_starts_again() {
    let mut bench = Bench::new();
    bench.put_as(OPERATOR, "a", None, Some(true)).expect("put");
    let mut again =
        Workloads::restored(me(), RestartConfig::default(), &bench.store, &Everything, 0);
    assert_eq!(
        again.tracker().get(&name("a")).expect("a").state,
        WorkloadState::Stopped
    );
    std::mem::swap(&mut bench.workloads, &mut again);
    bench.executor(EXECUTOR, &[]).expect("executor");
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
}
