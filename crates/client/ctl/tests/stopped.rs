//! `orion workload` keeping a workload stopped: put stopped from the first, stopped, and
//! started again.
#![cfg(target_os = "linux")]

use orion_stubs::Board;

use crate::verbs::{ctl, executor};

#[test]
fn workload_stop_start_and_put_stopped() {
    let board = Board::start("ctl-stopped");
    let _executor = executor(board.socket());
    let (code, out, err) = ctl(
        &board,
        "workload put nightly --kind script --spec tidy --restart never",
    );
    assert_eq!((code, err.as_str()), (0, ""), "{out}");

    // Stopped: kept, and not run; started again, it runs.
    let (code, out, err) = ctl(&board, "workload stop nightly");
    assert_eq!((code, err.as_str()), (0, ""), "{out}");
    assert_eq!(out.lines().last(), Some("nightly is Stopped on board"));
    let (code, out, err) = ctl(&board, "workload start nightly");
    assert_eq!((code, err.as_str()), (0, ""), "{out}");
    assert_eq!(out.lines().last(), Some("nightly is Running on board"));
    // Put stopped from the first: never started.
    let (code, out, err) = ctl(
        &board,
        "workload put staged --kind script --spec tidy --stopped",
    );
    assert_eq!((code, err.as_str()), (0, ""), "{out}");
    assert_eq!(out, "staged is Stopped on board\n");
    let (code, _, err) = ctl(&board, "workload stop missing");
    assert_eq!(code, 1);
    assert!(err.contains("there is no workload missing"), "{err}");
}
