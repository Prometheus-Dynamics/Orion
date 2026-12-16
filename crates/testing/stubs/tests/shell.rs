//! A shell on the stub board, when the test asks for one: a tool opens it as on a board, it
//! runs as the test's own account, and it ends with the session that opened it. A board
//! started without it has no shell, as before.

use std::path::Path;
use std::time::{Duration, Instant};

use orion::shell::Event;
use orion::{Address, Orion};
use orion_scratch::Scratch;
use orion_stubs::{Board, Options};

const WAIT: Duration = Duration::from_secs(10);

/// The test's own account name, from the account file.
fn me() -> String {
    use std::os::unix::fs::MetadataExt as _;
    let uid = std::fs::metadata("/proc/self").expect("/proc/self").uid();
    std::fs::read_to_string("/etc/passwd")
        .expect("passwd")
        .lines()
        .find_map(|line| {
            let mut parts = line.split(':');
            let name = parts.next()?;
            let found = parts.nth(1)?.parse::<u32>().ok()? == uid;
            found.then(|| name.to_owned())
        })
        .expect("the user running the tests has an account")
}

fn board(dir: &Path, shell: bool) -> (Board, Address) {
    let board = Board::start_with(
        dir,
        Options {
            shell: shell.then(|| env!("CARGO_BIN_EXE_orion-stub-shell-helper").into()),
            ..Options::default()
        },
    );
    let address = Address::Local(board.socket().to_owned());
    (board, address)
}

#[test]
fn a_tool_runs_a_command_in_a_shell_on_the_stub_board_and_it_ends_with_the_session() {
    let dir = Scratch::new("stub-shell");
    let (_board, address) = board(&dir, true);
    let orion = Orion::connect(&address, "test").expect("connect");

    // A command, its output and its code.
    let mut shell = orion
        .shell(&me(), Some(b"echo from the stub; exit 3"), None)
        .expect("a shell");
    shell.end_input().expect("end");
    let (mut out, began) = (Vec::new(), Instant::now());
    let code = loop {
        assert!(began.elapsed() < WAIT, "the shell never ended");
        match shell.next(Duration::from_millis(200)).expect("the session") {
            Some(Event::Output(bytes)) => out.extend(bytes),
            Some(Event::Exit(code)) => break code,
            Some(_) | None => {}
        }
    };
    assert_eq!(String::from_utf8_lossy(&out), "from the stub\n");
    assert_eq!(code, 3);

    // Another account is refused: the comm core here cannot become it.
    if me() != "root" {
        let refused = orion
            .shell("root", Some(b"true"), None)
            .expect_err("not this account");
        assert!(refused.to_string().contains("denied"), "{refused}");
    }

    // A shell still running when its session ends ends with it.
    let pid = dir.join("pid");
    let command = format!("echo $$ > {}; exec sleep 60", pid.display());
    let _running = orion
        .shell(&me(), Some(command.as_bytes()), None)
        .expect("a shell");
    let began = Instant::now();
    let pid = loop {
        assert!(began.elapsed() < WAIT, "the shell never started");
        if let Some(pid) = std::fs::read_to_string(&pid)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok())
        {
            break pid;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    drop(_running);
    drop(orion);
    let began = Instant::now();
    while Path::new(&format!("/proc/{pid}")).exists() {
        assert!(began.elapsed() < WAIT, "the shell outlived its session");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_stub_board_started_without_a_shell_has_none() {
    let dir = Scratch::new("stub-no-shell");
    let (_board, address) = board(&dir, false);
    let orion = Orion::connect(&address, "test").expect("connect");
    let refused = orion
        .shell(&me(), Some(b"true"), None)
        .expect_err("no shell");
    assert!(refused.to_string().contains("not supported"), "{refused}");
}
