//! A C program publishes and subscribes, against the static library and the shared one.

#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::process::Command;

use orion_stubs::Board;

/// The functions the library exports, which must be exactly the header's.
const SURFACE: [&str; 23] = [
    "orion_check_version",
    "orion_last_error",
    "orion_connect",
    "orion_connect_once",
    "orion_reconnect",
    "orion_set_reply",
    "orion_silent_for_ms",
    "orion_pump",
    "orion_close",
    "orion_host_name",
    "orion_set_host_name",
    "orion_declare",
    "orion_publish",
    "orion_publisher_subscribers",
    "orion_publisher_free",
    "orion_subscribe",
    "orion_subscribe_back",
    "orion_flags",
    "orion_cursor",
    "orion_wait",
    "orion_next",
    "orion_latest",
    "orion_subscriber_free",
];

fn manifest() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Where cargo put a library: beside this test (`deps/`), in a sibling `<hash>/out/` under
/// `build/orion-capi/` (Rust 1.100+ fine-grained `build-dir` layout), or in an ancestor profile
/// directory (`target/<profile>`) when built on its own.
fn library(name: &str) -> PathBuf {
    let test = std::env::current_exe().expect("this test");
    let beside = test.parent().expect("a directory");
    if let Some(found) = [beside, beside.parent().expect("the target directory")]
        .iter()
        .map(|dir| dir.join(name))
        .find(|path| path.exists())
    {
        return found;
    }
    // Rust 1.100+ places test binaries in `build/orion-capi/<test-hash>/out/` and the crate's
    // staticlib/cdylib in a sibling `build/orion-capi/<lib-hash>/out/`. Pick the newest match.
    if let Some(pkg_dir) = beside.parent().and_then(Path::parent)
        && let Ok(entries) = std::fs::read_dir(pkg_dir)
    {
        let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
        for entry in entries.flatten() {
            let candidate = entry.path().join("out").join(name);
            if let Ok(meta) = std::fs::metadata(&candidate) {
                let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                if best.as_ref().is_none_or(|(t, _)| mtime > *t) {
                    best = Some((mtime, candidate));
                }
            }
        }
        if let Some((_, path)) = best {
            return path;
        }
    }
    beside
        .ancestors()
        .take(5)
        .map(|dir| dir.join(name))
        .find(|path| path.exists())
        .unwrap_or_else(|| panic!("{name} is not in or above {}", beside.display()))
}

fn compile(out: &Path, link: &[&str]) {
    compile_with("include", "pubsub.c", out, link);
}

/// Compiles `tests/c/<program>` against the header in `include` (under the crate).
fn compile_with(include: &str, program: &str, out: &Path, link: &[&str]) {
    let status = Command::new("cc")
        .args(["-std=c11", "-Wall", "-Wextra", "-Werror", "-O1"])
        .arg("-I")
        .arg(manifest().join(include))
        .arg(manifest().join("tests/c").join(program))
        .args(link)
        .arg("-o")
        .arg(out)
        .status()
        .expect("a C compiler");
    assert!(status.success(), "the C program does not build");
}

#[test]
fn the_header_and_the_library_have_the_same_surface() {
    let header = std::fs::read_to_string(manifest().join("include/orion.h")).expect("the header");
    for function in SURFACE {
        assert!(
            header.contains(&format!("{function}(")),
            "{function} is not in the header"
        );
    }
    // Every function the header declares is one the library has.
    let declared = header.matches("orion_").count();
    assert!(declared >= SURFACE.len());
    for line in header.lines().filter(|line| {
        line.contains("orion_") && line.contains('(') && !line.trim_start().starts_with(['*', '/'])
    }) {
        let name: String = line[line.find("orion_").expect("checked")..]
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        assert!(
            SURFACE.contains(&name.as_str()),
            "{name} is in the header and not in the library's list"
        );
    }
    assert!(header.contains(&format!("#define ORION_ABI_MAJOR {}", orion_c::ABI_MAJOR)));
    assert!(header.contains(&format!("#define ORION_ABI_MINOR {}", orion_c::ABI_MINOR)));
    for (name, value) in [
        ("ORION_E_ARGUMENT", orion_c::ORION_E_ARGUMENT),
        ("ORION_E_LOST", orion_c::ORION_E_LOST),
        ("ORION_E_REFUSED", orion_c::ORION_E_REFUSED),
        ("ORION_E_TIMEOUT", orion_c::ORION_E_TIMEOUT),
        ("ORION_E_BUFFER", orion_c::ORION_E_BUFFER),
        ("ORION_E_VERSION", orion_c::ORION_E_VERSION),
        ("ORION_E_INTERNAL", orion_c::ORION_E_INTERNAL),
    ] {
        assert!(
            header.contains(&format!("{name} = {value}")),
            "{name} is not {value} in the header"
        );
    }
}

#[test]
fn a_c_program_publishes_and_subscribes() {
    let (archive, shared) = (library("liborion_c.a"), library("liborion_c.so"));
    // What the shared library exports of Orion's is the header's list and nothing else.
    let symbols = Command::new("nm")
        .args(["-D", "--defined-only"])
        .arg(&shared)
        .output()
        .expect("nm");
    let mut exported: Vec<String> = String::from_utf8_lossy(&symbols.stdout)
        .lines()
        .filter_map(|line| line.split_whitespace().last().map(str::to_owned))
        .filter(|name| name.starts_with("orion_"))
        .collect();
    exported.sort();
    let mut listed: Vec<String> = SURFACE.iter().map(|name| (*name).to_owned()).collect();
    listed.sort();
    assert_eq!(exported, listed);

    let board = Board::start("capi");
    let dir = board.dir().to_owned();

    // The static form: the program carries the library.
    let with_archive = dir.join("pubsub-static");
    compile(
        &with_archive,
        &[archive.to_str().expect("path"), "-lpthread", "-ldl", "-lm"],
    );
    let ran = Command::new(&with_archive)
        .arg(board.socket())
        .output()
        .expect("the program runs");
    assert!(
        ran.status.success(),
        "static: {}",
        String::from_utf8_lossy(&ran.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&ran.stdout), "ok\n");

    // The shared form: the program names the library by its major version, and the loader
    // finds it under that name.
    let versioned = dir.join("liborion_c.so.1");
    std::fs::copy(&shared, &versioned).expect("copy");
    let with_shared = dir.join("pubsub-shared");
    compile(&with_shared, &[versioned.to_str().expect("path")]);
    let needs = Command::new("readelf")
        .arg("-d")
        .arg(&with_shared)
        .output()
        .expect("readelf");
    let needs = String::from_utf8_lossy(&needs.stdout);
    assert!(
        needs.contains("liborion_c.so.1"),
        "the program does not ask for the library by its major:\n{needs}"
    );
    let ran = Command::new(&with_shared)
        .arg(board.socket())
        .env("LD_LIBRARY_PATH", &dir)
        .output()
        .expect("the program runs");
    assert!(
        ran.status.success(),
        "shared: {}",
        String::from_utf8_lossy(&ran.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&ran.stdout), "ok\n");
    // Without the library it does not start at all.
    let lost = Command::new(&with_shared)
        .arg(board.socket())
        .env_remove("LD_LIBRARY_PATH")
        .output()
        .expect("spawn");
    assert!(!lost.status.success());
}

/// Runs `program` and checks that it said "ok".
fn ran_ok(what: &str, command: &mut Command) {
    let ran = command.output().expect("the program runs");
    assert!(
        ran.status.success(),
        "{what}: {}",
        String::from_utf8_lossy(&ran.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&ran.stdout), "ok\n", "{what}");
}

#[test]
fn a_c_program_asks_for_history_by_time_count_and_cursor() {
    let archive = library("liborion_c.a");
    let board = Board::start("capi-history");
    let program = board.dir().join("history");
    compile_with(
        "include",
        "history.c",
        &program,
        &[archive.to_str().expect("path"), "-lpthread", "-ldl", "-lm"],
    );
    let network = format!("orion+tcp://{}", board.network());
    ran_ok(
        "across the network",
        Command::new(&program)
            .arg(board.socket())
            .arg(&network)
            .arg("net"),
    );
    // Its own board, for the topic's name.
    let board = Board::start("capi-history-board");
    ran_ok(
        "on the board",
        Command::new(&program)
            .arg(board.socket())
            .arg(board.socket())
            .arg("board"),
    );
    // A board below history's level: not asked (ORION_E_VERSION).
    let old_dir = board.dir().join("old");
    std::fs::create_dir_all(&old_dir).expect("a directory for the old board");
    let old = Board::start_with(
        &old_dir,
        orion_stubs::Options {
            level: 7,
            ..orion_stubs::Options::default()
        },
    );
    ran_ok(
        "a level-7 board",
        Command::new(&program)
            .arg(old.socket())
            .arg(old.socket())
            .arg("old"),
    );
}

#[test]
fn a_c_program_asks_and_sets_the_host_name() {
    let archive = library("liborion_c.a");
    let board = Board::start("capi-host-name");
    let program = board.dir().join("host_name");
    compile_with(
        "include",
        "host_name.c",
        &program,
        &[archive.to_str().expect("path"), "-lpthread", "-ldl", "-lm"],
    );
    let (default, said) = (
        orion_stubs::host_name::DEFAULT,
        orion_stubs::host_name::SAID,
    );
    ran_ok(
        "a board at this level",
        Command::new(&program)
            .arg(board.socket())
            .args(["now", default, said]),
    );
    let old_dir = board.dir().join("old");
    std::fs::create_dir_all(&old_dir).expect("a directory for the old board");
    let old = orion_stubs::Board::start_with(
        &old_dir,
        orion_stubs::Options {
            level: 10,
            ..orion_stubs::Options::default()
        },
    );
    ran_ok(
        "a level-10 board",
        Command::new(&program)
            .arg(old.socket())
            .args(["old", default, said]),
    );
}

#[test]
fn a_program_built_against_the_first_header_runs_with_this_library() {
    let shared = library("liborion_c.so");
    let board = Board::start("capi-old");
    let dir = board.dir().to_owned();
    let versioned = dir.join("liborion_c.so.1");
    std::fs::copy(&shared, &versioned).expect("copy");
    let program = dir.join("pubsub-1.0");
    compile_with(
        "tests/c/1.0",
        "pubsub.c",
        &program,
        &[versioned.to_str().expect("path")],
    );
    ran_ok(
        "built against 1.0",
        Command::new(&program)
            .arg(board.socket())
            .env("LD_LIBRARY_PATH", &dir),
    );
}
