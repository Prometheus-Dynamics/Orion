//! A result too large for a frame, through node logic as on a board: fails its run in words,
//! and every session goes on. Too large for the provider's own frames, the provider is told;
//! too large only for a caller's smaller frames, the comm core's door tells the caller.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use orion::actions::{ActionCall, ActionDecl, Actions, Admits, Outcome, Policy, Request, Target};
use orion::types::Error;
use orion::{Address, ClientError, Options, Orion, Session};
use orion_connect::Client;
use orion_msg_actions::ActionResult;
use orion_stubs::{Board, Security};
use orion_wire::Bytes;

use crate::actions::{Logic, dir, settings};

const WAIT: Duration = Duration::from_secs(10);

fn board() -> Target {
    Target::Node("board".parse().expect("name"))
}

/// The provider, in a thread: answers `huge` with more than any frame holds, `big` with 20
/// KiB, `<n>` with `n` bytes, and says what each finish returned. `raw` it answers past the
/// client's own check, with as much as its frames hold: too much once node logic has put the
/// run's handle and name to it and wrapped it for the comm core.
fn provider(address: Address, said: mpsc::Sender<String>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let session = Session::connect(&address, "camera", Options::default()).expect("connect");
        let client = Client::new(session);
        let actions = Actions::new(&client);
        let decl = ActionDecl {
            name: "catalog",
            target: board(),
            description: "Lists every pipeline",
        };
        let since = Instant::now();
        let mut runs = loop {
            match actions.register(&decl, Policy::new(Admits::LOCAL)) {
                Ok(runs) => break runs,
                Err(ClientError::Refused {
                    error: Error::Unavailable,
                    ..
                }) if since.elapsed() < WAIT => std::thread::sleep(Duration::from_millis(10)),
                Err(error) => panic!("register: {error}"),
            }
        };
        said.send("ready".to_owned()).expect("said");
        loop {
            let Some(Request::Run { call, args, .. }) = runs
                .wait(Duration::from_millis(50))
                .expect("the session goes on")
            else {
                continue;
            };
            let size = match args.as_slice() {
                b"quit" => return,
                b"raw" => {
                    // The most its own frames hold: a send too large sends nothing.
                    let mut room = client.session(|session| session.frame_limit());
                    let sent = loop {
                        let answer = ActionResult {
                            call,
                            outcome: Outcome::Succeeded,
                            output: Bytes(&vec![b'r'; room]),
                            detail: "",
                            code: 0,
                            instance: 0,
                            run: 0,
                            action: "",
                        };
                        match client.send(&answer) {
                            Err(ClientError::TooLarge { .. }) => room -= 1,
                            other => break other,
                        }
                    };
                    // Told why, by the door: a refusal of that answer.
                    let seq = sent.expect("sent");
                    let since = Instant::now();
                    let refused = loop {
                        client.drain().expect("the session goes on");
                        if let Some(refused) = client.refusal(seq) {
                            break refused.to_string();
                        }
                        assert!(since.elapsed() < WAIT, "never told");
                        std::thread::sleep(Duration::from_millis(5));
                    };
                    said.send(format!("raw {room} {refused}")).expect("said");
                    continue;
                }
                b"huge" => 100 * 1024,
                b"big" => 20 * 1024,
                n => std::str::from_utf8(n)
                    .ok()
                    .and_then(|n| n.parse().ok())
                    .expect("a size"),
            };
            let finished = runs.finish(call, Outcome::Succeeded, &vec![b'x'; size], "");
            said.send(format!("{finished:?}")).expect("said");
        }
    })
}

fn run(caller: &Orion, args: &'static [u8]) -> orion::actions::Finished {
    caller
        .run(&ActionCall {
            name: "catalog",
            target: board(),
            args,
            deadline_ms: 0,
            detached: false,
        })
        .expect("run")
        .finish(WAIT)
        .expect("the run ends")
}

/// The limit the words of a failed run name, for output of `size` bytes of `action`.
fn limit_in(finished: &orion::actions::Finished, action: &str, size: usize) -> usize {
    assert_eq!(finished.outcome, Outcome::Failed, "{finished:?}");
    finished
        .detail
        .strip_prefix(&format!("output of `{action}` is {size} bytes, over the "))
        .and_then(|rest| rest.strip_suffix("-byte limit"))
        .and_then(|limit| limit.parse().ok())
        .unwrap_or_else(|| panic!("{:?}", finished.detail))
}

#[test]
fn a_result_too_large_fails_its_run_in_words_through_node_logic_and_every_session_goes_on() {
    let dir = dir("too-large");
    let board_ = Board::start_for_node_with(&dir, Security::Off);
    let address = Address::Local(board_.socket().to_owned());
    let _logic = Logic::start(settings(&dir));
    let (said, hear) = mpsc::channel();
    let provider = provider(address.clone(), said);
    assert_eq!(hear.recv_timeout(WAIT).expect("ready"), "ready");

    // Too large for any frame: the provider is told, and so is the caller.
    let caller = Orion::connect(&address, "dashboard").expect("connect");
    let failed = run(&caller, b"huge");
    let limit = limit_in(&failed, "catalog", 100 * 1024);
    let told = hear.recv_timeout(WAIT).expect("told");
    assert!(
        told.contains("OutputTooLarge") && told.contains(&format!("limit: {limit}")),
        "{told}"
    );

    // The provider's session goes on: what fits comes back whole.
    let fits = run(&caller, b"1000");
    assert_eq!(
        (fits.outcome, fits.output.len()),
        (Outcome::Succeeded, 1000)
    );
    assert_eq!(hear.recv_timeout(WAIT).expect("told"), "Ok(())");

    // Too large only for a caller with smaller frames: that caller is told, by the door.
    let small = Orion::connect_with(
        &address,
        "phone",
        Options {
            max_frame: 16 * 1024,
            ..Options::default()
        },
    )
    .expect("connect");
    let failed = run(&small, b"big");
    let small_limit = limit_in(&failed, "catalog", 20 * 1024);
    assert!(small_limit < 16 * 1024, "{small_limit}");
    assert_eq!(hear.recv_timeout(WAIT).expect("told"), "Ok(())");
    let fits = run(&small, b"1000");
    assert_eq!(
        (fits.outcome, fits.output.len()),
        (Outcome::Succeeded, 1000)
    );
    assert_eq!(hear.recv_timeout(WAIT).expect("told"), "Ok(())");

    // Past the client's check, too large once node logic passes it on: node logic tells the
    // caller in words, and its own session and the provider's go on.
    let failed = run(&caller, b"raw");
    let told = hear.recv_timeout(WAIT).expect("told");
    let room: usize = told
        .strip_prefix("raw ")
        .and_then(|rest| rest.split(' ').next())
        .and_then(|room| room.parse().ok())
        .unwrap_or_else(|| panic!("{told}"));
    assert!(told.contains(&failed.detail), "{told}");
    // The comm core's door does not know the action's name: the result did not say it.
    assert!(limit_in(&failed, "the action", room) < room);
    let fits = run(&caller, b"1000");
    assert_eq!(
        (fits.outcome, fits.output.len()),
        (Outcome::Succeeded, 1000)
    );
    assert_eq!(hear.recv_timeout(WAIT).expect("told"), "Ok(())");

    // Arguments larger than the caller's frames: refused before they are sent, in one read.
    let limit = caller.client().session(|session| session.frame_limit());
    let refused = match caller.run(&ActionCall {
        name: "catalog",
        target: board(),
        args: &vec![b'a'; limit],
        deadline_ms: 0,
        detached: false,
    }) {
        Ok(_) => panic!("arguments of {limit} bytes were sent"),
        Err(error) => error.to_string(),
    };
    assert!(
        refused.starts_with("too large: ")
            && refused.contains(&format!(" bytes against a limit of {limit},")),
        "{refused}"
    );

    let _ = run(&caller, b"quit");
    provider.join().expect("the provider ends well");
}

/// A provider with frames of `max_frame` bytes, in a thread: answers every run `ok` and says
/// how many bytes of arguments it was given; `quit` ends it.
fn small_provider(
    address: Address,
    max_frame: u32,
    said: mpsc::Sender<usize>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let options = Options {
            max_frame,
            ..Options::default()
        };
        let session = Session::connect(&address, "camera", options).expect("connect");
        let client = Client::new(session);
        let actions = Actions::new(&client);
        let decl = ActionDecl {
            name: "catalog",
            target: board(),
            description: "Lists every pipeline",
        };
        let since = Instant::now();
        let mut runs = loop {
            match actions.register(&decl, Policy::new(Admits::LOCAL)) {
                Ok(runs) => break runs,
                Err(ClientError::Refused {
                    error: Error::Unavailable,
                    ..
                }) if since.elapsed() < WAIT => std::thread::sleep(Duration::from_millis(10)),
                Err(error) => panic!("register: {error}"),
            }
        };
        said.send(0).expect("said");
        loop {
            let Some(Request::Run { call, args, .. }) = runs
                .wait(Duration::from_millis(50))
                .expect("the session goes on")
            else {
                continue;
            };
            if args == b"quit" {
                return;
            }
            runs.finish(call, Outcome::Succeeded, b"ok", "")
                .expect("finish");
            said.send(args.len()).expect("said");
        }
    })
}

fn run_with(caller: &Orion, args: &[u8]) -> orion::actions::Finished {
    caller
        .run(&ActionCall {
            name: "catalog",
            target: board(),
            args,
            deadline_ms: 0,
            detached: false,
        })
        .expect("run")
        .finish(WAIT)
        .expect("the run ends, and is not waited out")
}

#[test]
fn arguments_too_large_for_the_provider_s_frames_fail_the_run_in_words_at_once() {
    for max_frame in [16 * 1024, 8 * 1024] {
        let dir = dir("too-large-args");
        let board_ = Board::start_for_node_with(&dir, Security::Off);
        let address = Address::Local(board_.socket().to_owned());
        let _logic = Logic::start(settings(&dir));
        let (said, heard) = mpsc::channel();
        let provider = small_provider(address.clone(), max_frame, said);
        assert_eq!(heard.recv_timeout(WAIT).expect("ready"), 0);
        // The caller's frames are 64 KiB: the arguments reach node logic, not the provider.
        let caller = Orion::connect(&address, "dashboard").expect("connect");
        let size = 2 * max_frame as usize;
        let failed = run_with(&caller, &vec![b'a'; size]);
        assert_eq!(failed.outcome, Outcome::Failed, "{failed:?}");
        let limit: usize = failed
            .detail
            .strip_prefix(&format!("arguments of {size} bytes, over the provider's "))
            .and_then(|rest| rest.strip_suffix("-byte limit"))
            .and_then(|limit| limit.parse().ok())
            .unwrap_or_else(|| panic!("{:?}", failed.detail));
        assert!(limit < max_frame as usize, "{limit}");
        // The limit it names is the limit: that many reach the provider, one more does not.
        let fits = run_with(&caller, &vec![b'a'; limit]);
        assert_eq!(fits.outcome, Outcome::Succeeded, "{fits:?}");
        assert_eq!(heard.recv_timeout(WAIT).expect("heard"), limit);
        let over = run_with(&caller, &vec![b'a'; limit + 1]);
        assert_eq!(
            (over.outcome, over.detail.as_str()),
            (
                Outcome::Failed,
                format!(
                    "arguments of {} bytes, over the provider's {limit}-byte limit",
                    limit + 1
                )
                .as_str()
            )
        );
        // Nothing reached the provider, and every session goes on.
        assert!(heard.try_recv().is_err());
        assert_eq!(run_with(&caller, b"small").outcome, Outcome::Succeeded);
        assert_eq!(heard.recv_timeout(WAIT).expect("heard"), 5);
        let _ = caller.run(&ActionCall {
            name: "catalog",
            target: board(),
            args: b"quit",
            deadline_ms: 0,
            detached: false,
        });
        provider.join().expect("the provider ends well");
    }
}
