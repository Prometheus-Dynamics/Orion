//! A run whose output does not fit a frame fails, alone and in words, and the program's session
//! goes on: its next run is handed to it and answered as ever.

#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use orion_actions::{
    ActionCall, ActionDecl, Actions, Admits, Outcome, Policy, Registration, Request, Target,
};
use orion_connect::{Address, Client, ClientError, Options, Session};
use orion_stubs::Board;

/// How long anything here may take. Each wait ends as soon as what it waits for comes.
const WAIT: Duration = Duration::from_secs(10);

fn connect(board: &Board, name: &str) -> Client {
    let session = Session::connect(
        &Address::Local(board.socket().to_owned()),
        name,
        Options::default(),
    )
    .expect("connect");
    Client::new(session)
}

/// Waits for the next run handed to the program.
fn next_run(runs: &mut Registration) -> u64 {
    let since = Instant::now();
    loop {
        assert!(since.elapsed() < WAIT, "never handed a run");
        if let Some(Request::Run { call, .. }) = runs.wait(Duration::from_millis(20)).expect("wait")
        {
            return call;
        }
    }
}

#[test]
fn an_output_too_large_fails_its_run_in_words_and_the_session_goes_on() {
    let board = Board::start("actions-too-large");
    let provider = connect(&board, "camera");
    let mut runs = Actions::new(&provider)
        .register(
            &ActionDecl {
                name: "camera.catalog",
                target: Target::Node("board".parse().expect("name")),
                description: "Lists every pipeline",
            },
            Policy::new(Admits::LOCAL),
        )
        .expect("register");
    let bound = runs.max_output("");
    assert!(bound > 1024 && bound < 64 * 1024, "{bound}");

    let caller = Actions::new(&connect(&board, "caller"));
    let catalog = ActionCall {
        name: "camera.catalog",
        target: Target::Node("board".parse().expect("name")),
        args: b"",
        deadline_ms: 0,
        detached: false,
    };
    let too_large = |runs: &mut Registration, call, size| -> usize {
        match runs.finish(call, Outcome::Succeeded, &vec![b'x'; size], "") {
            Err(ClientError::OutputTooLarge {
                action,
                size: said,
                limit,
            }) => {
                assert_eq!((action.as_str(), said), ("camera.catalog", size));
                limit
            }
            other => panic!("{other:?}"),
        }
    };

    // Far too much: the provider is told, the caller is told the same, nothing else ends.
    let mut run = caller.run(&catalog).expect("run");
    let call = next_run(&mut runs);
    let limit = too_large(&mut runs, call, 64 * 1024);
    // The bound holds for any action's name; this one's is short.
    assert!(bound <= limit && limit <= bound + 96, "{bound} {limit}");
    let failed = run.finish(WAIT).expect("the run ends");
    assert_eq!(failed.outcome, Outcome::Failed, "{failed:?}");
    assert_eq!(
        failed.detail,
        format!(
            "output of `camera.catalog` is {} bytes, over the {limit}-byte limit",
            64 * 1024
        )
    );
    assert!(failed.output.is_empty());

    // The session goes on: the next run comes to the same program. One byte over is too much.
    let mut run = caller.run(&catalog).expect("run");
    let call = next_run(&mut runs);
    assert_eq!(too_large(&mut runs, call, limit + 1), limit);
    assert_eq!(
        run.finish(WAIT).expect("the run ends").outcome,
        Outcome::Failed
    );

    // The limit itself fits.
    let mut run = caller.run(&catalog).expect("run");
    let call = next_run(&mut runs);
    let output = vec![b'y'; limit];
    runs.finish(call, Outcome::Succeeded, &output, "")
        .expect("the most that fits");
    let finished = run.finish(WAIT).expect("the run ends");
    assert_eq!(finished.outcome, Outcome::Succeeded, "{finished:?}");
    assert_eq!(finished.output, output);

    // And a small answer, as ever.
    let mut run = caller.run(&catalog).expect("run");
    let call = next_run(&mut runs);
    runs.finish(call, Outcome::Succeeded, b"two pipelines", "")
        .expect("finish");
    let finished = run.finish(WAIT).expect("the run ends");
    assert_eq!(finished.output, b"two pipelines");
}

#[test]
fn a_result_too_large_for_its_caller_fails_its_run_in_words_and_the_provider_goes_on() {
    let board = Board::start("actions-too-large-caller");
    let provider = connect(&board, "camera");
    let mut runs = Actions::new(&provider)
        .register(
            &ActionDecl {
                name: "camera.catalog",
                target: Target::Node("board".parse().expect("name")),
                description: "Lists every pipeline",
            },
            Policy::new(Admits::LOCAL),
        )
        .expect("register");
    // A caller whose frames are a quarter of the provider's.
    let small = Session::connect(
        &Address::Local(board.socket().to_owned()),
        "caller",
        Options {
            max_frame: 16 * 1024,
            ..Options::default()
        },
    )
    .expect("connect");
    let caller = Actions::new(&Client::new(small));
    let catalog = ActionCall {
        name: "camera.catalog",
        target: Target::Node("board".parse().expect("name")),
        args: b"",
        deadline_ms: 0,
        detached: false,
    };

    let mut run = caller.run(&catalog).expect("run");
    let call = next_run(&mut runs);
    runs.finish(call, Outcome::Succeeded, &vec![b'x'; 20 * 1024], "")
        .expect("it fits the provider's frames");
    let failed = run.finish(WAIT).expect("the run ends");
    assert_eq!(failed.outcome, Outcome::Failed, "{failed:?}");
    let limit: usize = failed
        .detail
        .strip_prefix(&format!(
            "output of `camera.catalog` is {} bytes, over the ",
            20 * 1024
        ))
        .and_then(|rest| rest.strip_suffix("-byte limit"))
        .and_then(|limit| limit.parse().ok())
        .unwrap_or_else(|| panic!("{:?}", failed.detail));
    assert!(16 * 1024 - 128 < limit && limit < 16 * 1024, "{limit}");

    // What fits the caller reaches it, from the same provider.
    let mut run = caller.run(&catalog).expect("run");
    let call = next_run(&mut runs);
    let output = vec![b'y'; limit];
    runs.finish(call, Outcome::Succeeded, &output, "")
        .expect("finish");
    let finished = run.finish(WAIT).expect("the run ends");
    assert_eq!(
        (finished.outcome, finished.output.len()),
        (Outcome::Succeeded, limit)
    );
}
