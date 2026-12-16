//! A program whose topics come and go for as long as it runs: a withdrawn topic leaves nothing
//! open in it, and one that runs out of descriptors is told so.
//!
//! What a process has open is the whole process's, so each program here runs alone in one of
//! its own, on a board in the test's.

#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::Command;

use orion_connect::Address;
use orion_topics::Topics;

use crate::topics::{Board, decl, topics};

const SOCKET: &str = "ORION_TOPICS_TEST_SOCKET";

/// The program's end of the test `name`: in a process of its own that may have `files` open.
/// `None` in the test itself, once that process has passed.
fn program(name: &str, files: u32) -> Option<Topics> {
    if let Some(socket) = std::env::var_os(SOCKET) {
        return Some(topics(&Address::Local(PathBuf::from(socket)), "program"));
    }
    let board = Board::start(&format!("withdrawn-{name}"));
    let Address::Local(socket) = board.local() else {
        unreachable!("a board's own address is its socket");
    };
    let test = match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{name}"),
        None => name.to_owned(),
    };
    let ran = Command::new("sh")
        .args(["-c", "ulimit -n \"$1\" && shift && exec \"$@\"", "sh"])
        .arg(files.to_string())
        .arg(std::env::current_exe().expect("this test"))
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
        .env(SOCKET, socket)
        .output()
        .expect("runs");
    let said = String::from_utf8_lossy(&ran.stdout);
    assert!(
        ran.status.success() && said.contains("1 passed"),
        "{said}{}",
        String::from_utf8_lossy(&ran.stderr)
    );
    None
}

fn open_files() -> usize {
    std::fs::read_dir("/proc/self/fd").expect("files").count()
}

#[test]
fn a_withdrawn_topic_leaves_nothing_open() {
    let Some(program) = program("a_withdrawn_topic_leaves_nothing_open", 256) else {
        return;
    };
    let declare = |name| program.declare(&decl(name)).expect("declare");
    let before = open_files();
    for _ in 0..100 {
        declare("arm.left").withdraw().expect("withdraw");
        // By name: with the publisher dropped first, and with it still there.
        drop(declare("arm.right"));
        assert!(program.withdraw("arm.right").expect("withdraw"));
        let publisher = declare("arm.right");
        assert!(program.withdraw("arm.right").expect("withdraw"));
        assert!(publisher.withdrawn());
        // Declared again, which is the end of the one before.
        let replaced = declare("arm.top");
        let publisher = declare("arm.top");
        assert!(replaced.withdrawn());
        publisher.withdraw().expect("withdraw");
        assert_eq!(open_files(), before);
    }
}

/// The places of publishers that are gone are used again, and one still held keeps its own.
#[test]
fn a_publisher_kept_while_others_come_and_go_is_still_the_same_one() {
    let board = Board::start("withdrawn-kept");
    let program = topics(&board.local(), "program");
    let declare = |name| program.declare(&decl(name)).expect("declare");
    let withdrawn = declare("arm.left");
    assert!(program.withdraw("arm.left").expect("withdraw"));
    let kept = declare("arm.right");
    for _ in 0..3 {
        declare("arm.top").withdraw().expect("withdraw");
        let other = declare("arm.left");
        assert!(!other.withdrawn());
        assert!(withdrawn.withdrawn());
        assert!(!kept.withdrawn());
        assert_ne!(other.handle(), kept.handle());
    }
    kept.withdraw().expect("withdraw");
    assert!(program.withdraw("arm.left").expect("withdraw"));
    assert!(!program.withdraw("arm.right").expect("withdraw"));
}

#[test]
fn a_program_out_of_descriptors_is_told_so() {
    let Some(program) = program("a_program_out_of_descriptors_is_told_so", 64) else {
        return;
    };
    let mut all = Vec::new();
    while let Ok(file) = std::fs::File::open("/dev/null") {
        all.push(file);
    }
    let error = program
        .declare(&decl("arm.left"))
        .expect_err("no room for its ring");
    assert!(error.to_string().contains("too many files open"), "{error}");
}
