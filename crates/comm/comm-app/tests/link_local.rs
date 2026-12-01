//! A board reached at its link-local IPv6 address alone: two comm cores on the two ends of a
//! veth pair with no IPv4 anywhere, and no address but `fe80` ones. One lists the other in
//! `orion/boards` with the interface it heard it on, and a session is opened to it at that
//! address, its zone written by the interface's name and by its number. The way in is at
//! `0.0.0.0` as it is set, and takes the session at `[::]` beside it.
//!
//! It runs itself again in a network namespace of its own, as the boards' test does. Where
//! that cannot be done it says so and passes, unless `NAMESPACE_TESTS=required` is set, as the
//! gate sets it.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use orion::heard::{HeardAt, HeardBoards};
use orion::{Address, Options, Orion, Patience};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_scratch::Scratch;

const INSIDE: &str = "ORION_LINK_LOCAL_INSIDE";
const DONE: &str = "link-local: found by name, and a session opened at fe80 by name and number";

fn own_test(name: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{name}"),
        None => name.to_owned(),
    }
}

fn sh(line: &str) -> String {
    let out = Command::new("sh").args(["-c", line]).output().expect("sh");
    assert!(
        out.status.success(),
        "{line}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn settings(dir: &Path, name: &str, on: &str, port: u16) -> CommSettings {
    let view = dir.join("security");
    std::fs::write(&view, "off\ngeneration 1\n").expect("security record");
    let text = format!(
        "node.name = {name}\nsocket = {0}/orion.sock\nstate.dir = {0}/state\ncluster = bench\n\
         peer.listen = 0.0.0.0:{port}\nmdns.interface = {on}\n",
        dir.display()
    );
    let mut source = Source::parse(&text, Vec::new()).expect("source");
    let settings = CommSettings::from_source_with_view(&mut source, &view).expect("settings");
    assert!(source.warnings().is_empty(), "{:?}", source.warnings());
    settings
}

/// What `ask` says of a session opened to `address`, tried for up to ten seconds: a board
/// that never takes it fails the test, and does not hold it up.
async fn on<T: Send + 'static>(
    address: Address,
    ask: impl FnOnce(&Orion) -> T + Send + 'static,
) -> T {
    tokio::task::spawn_blocking(move || {
        let options = Options {
            patience: Patience::Within(Duration::from_secs(10)),
            ..Options::default()
        };
        let orion = Orion::connect_with(&address, "tool", options)
            .unwrap_or_else(|error| panic!("connect {address}: {error}"));
        ask(&orion)
    })
    .await
    .expect("asked")
}

async fn heard(socket: &Path, what: &str, wanted: impl Fn(&HeardBoards) -> bool) -> HeardBoards {
    let socket: PathBuf = socket.to_owned();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let address = Address::Local(socket.clone());
        let heard = on(address, |orion| orion.boards().expect("boards")).await;
        if wanted(&heard) {
            return heard;
        }
        assert!(Instant::now() < deadline, "never {what}: {heard:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn scenario() {
    // No IPv4 at all: the loopback is left down, and the pair has link-local IPv6 alone.
    sh("ip link add bda type veth peer name bdb");
    for end in ["bda", "bdb"] {
        sh(&format!("ip link set {end} addrgenmode none"));
    }
    sh("ip -6 addr add fe80::1/64 dev bda nodad && ip -6 addr add fe80::2/64 dev bdb nodad");
    sh("ip link set bda up && ip link set bdb up");
    let v4 = sh("ip -4 -o addr show");
    assert!(v4.trim().is_empty(), "no IPv4 address here: {v4}");

    let cam_dir = Scratch::new("link-local-cam");
    let cam = CommCore::start(settings(cam_dir.path(), "cam", "bda", 9200))
        .await
        .expect("start cam");
    let arm_dir = Scratch::new("link-local-arm");
    let arm = CommCore::start(settings(arm_dir.path(), "arm", "bdb", 9201))
        .await
        .expect("start arm");

    // Found by its name, on the board that heard it: its address with the interface it came in
    // on.
    let zoned = |heard: &HeardBoards| {
        heard
            .boards
            .iter()
            .find(|board| board.name == "arm")
            .and_then(|arm| arm.addresses.iter().find(|at| at.zone.is_some()))
            .cloned()
    };
    let found = heard(cam.socket(), "heard arm at fe80", |heard| {
        zoned(heard).is_some()
    })
    .await;
    let at = zoned(&found).expect("found");
    assert_eq!(
        at,
        HeardAt {
            ip: "fe80::2".parse().expect("ip"),
            zone: Some("bda".into())
        }
    );
    let port = found.boards[0].port;
    assert_eq!(port, 9201);

    // A session opened to it there, its zone by name and then by number, kept as written.
    let index = orion::zone_index("bda").expect("bda's index");
    for url in [
        at.url(port),
        format!("orion+tcp://[fe80::2%{index}]:{port}"),
    ] {
        let address: Address = url.parse().expect("an address");
        assert_eq!(address.to_string(), url);
        let name = on(address, |orion| orion.node().expect("node").name).await;
        assert_eq!(name, "arm", "{url}");
    }
    drop(arm);
    drop(cam);
    println!("{DONE}");
}

fn inside() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, scenario());
}

/// Why a network namespace with a veth pair cannot be made here, if it cannot.
fn cannot() -> Option<String> {
    let made = Command::new("unshare")
        .args(["--map-root-user", "--net", "--"])
        .args([
            "ip", "link", "add", "llcheck0", "type", "veth", "peer", "name", "llcheck1",
        ])
        .stdout(Stdio::null())
        .output();
    match made {
        Err(error) => Some(format!("unshare could not be run: {error}")),
        Ok(out) if !out.status.success() => Some(format!(
            "no network namespace with a veth pair here: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )),
        Ok(_) => None,
    }
}

#[test]
fn with_ipv4_off_a_board_found_by_name_is_reached_at_its_link_local_address() {
    if std::env::var_os(INSIDE).is_some() {
        inside();
        return;
    }
    if let Some(why) = cannot() {
        assert!(
            std::env::var_os("NAMESPACE_TESTS").is_none_or(|said| said != "required"),
            "this test must run here, and cannot: {why}"
        );
        println!("{why}: no board was reached");
        return;
    }
    let name = "with_ipv4_off_a_board_found_by_name_is_reached_at_its_link_local_address";
    let ran = Command::new("unshare")
        .args(["--map-root-user", "--net", "--"])
        .arg(std::env::current_exe().expect("this test"))
        .args(["--exact", own_test(name).as_str(), "--nocapture"])
        .env(INSIDE, "1")
        .output()
        .expect("the test again, inside");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
    assert!(ran.status.success(), "{said}");
    assert!(said.contains(DONE), "{said}");
}
