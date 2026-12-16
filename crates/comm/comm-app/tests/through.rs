//! A board behind a controller, reached from a computer that has no way to it but the
//! controller: the controller hears the board on a link of its own, lists it in
//! `orion/boards` as one it passes connections on to, and a session opened through the
//! controller is the board's, its key proven end to end. Nothing is configured for it.
//!
//! Two network namespaces: the controller and the board share one, joined by a veth pair; the
//! computer is in another, joined to the controller alone by a second pair, with no route to
//! the board. The test runs itself again in each, as the boards test does. Where that cannot
//! be done it says so and passes, unless `NAMESPACE_TESTS=required` is set, as the gate sets
//! it.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use orion::{Address, Options, Orion};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_scratch::Scratch;

const INSIDE: &str = "ORION_THROUGH_INSIDE";
const DONE: &str = "through: the board behind the controller was reached through it, and only so";
const NAME: &str =
    "a_board_heard_by_a_controller_is_reached_through_it_by_a_computer_with_no_way_to_it";

fn own_test() -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{NAME}"),
        None => NAME.to_owned(),
    }
}

fn sh(line: &str) {
    let status = Command::new("sh").args(["-c", line]).status().expect("sh");
    assert!(status.success(), "{line}");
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

/// The computer: in a namespace of its own, joined to the controller alone.
fn computer() {
    sh("ip link set lo up && ip addr add 10.81.2.2/24 dev tcb && ip link set tcb up");
    let controller: Address = "orion+tcp://10.81.2.1:9200".parse().expect("address");
    let deadline = Instant::now() + Duration::from_secs(30);
    // The default keeps retrying forever, including on the deliberately unreachable path.
    let once = |at: &Address| Orion::connect_once(at, "computer", Options::default());
    // The controller, once it hears the board and says it passes connections on to it.
    let (orion, sensor) = loop {
        assert!(
            Instant::now() < deadline,
            "the controller never listed sensor"
        );
        if let Ok(orion) = once(&controller)
            && let Ok(heard) = orion.boards()
            && let Some(sensor) = heard.boards.iter().find(|board| board.name == "sensor")
            && sensor.passes
            && !sensor.addresses.is_empty()
        {
            break (orion, sensor.clone());
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(orion.node().expect("controller").name, "controller");
    // The board is not reached at any address it was heard at: there is no way to it.
    for at in &sensor.addresses {
        let direct: Address = at.url(sensor.port).parse().expect("direct");
        assert!(
            once(&direct).is_err(),
            "{direct} was reached directly: the test proves nothing"
        );
    }
    // Through the controller it is: the board itself answers.
    let through = sensor.through(&controller).expect("passed to");
    assert_eq!(through.to_string(), "orion+tcp://10.81.2.1:9200/sensor");
    let board = once(&through).expect("through the controller");
    let node = board.node().expect("the board");
    assert_eq!(node.name, "sensor");
    assert_eq!(
        Some(node.fingerprint),
        sensor.key,
        "the key the controller heard"
    );
    // The session is the board's own: what is on it is the board's.
    loop {
        let peers = board.boards().expect("the board's list");
        if peers.boards.iter().any(|peer| peer.name == "controller") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the board never heard the controller"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    println!("{DONE}");
}

/// The controller and the board, and the computer started in its own namespace.
async fn bench() {
    sh("ip link set lo up");
    sh("ip link add tha type veth peer name thb");
    sh("ip addr add 10.81.1.1/24 dev tha && ip addr add 10.81.1.2/24 dev thb");
    sh("ip link set tha up && ip link set thb up");
    for interface in ["all", "tha", "thb"] {
        sh(&format!(
            "echo 1 > /proc/sys/net/ipv4/conf/{interface}/accept_local && \
             echo 0 > /proc/sys/net/ipv4/conf/{interface}/rp_filter"
        ));
    }
    let controller_dir = Scratch::new("through-controller");
    let _controller = CommCore::start(settings(controller_dir.path(), "controller", "tha", 9200))
        .await
        .expect("start the controller");
    let board_dir = Scratch::new("through-board");
    let _board = CommCore::start(settings(board_dir.path(), "sensor", "thb", 9201))
        .await
        .expect("start the board");

    // The computer's namespace, joined to the controller's by a second pair.
    sh("ip link add tca type veth peer name tcb");
    sh("ip addr add 10.81.2.1/24 dev tca && ip link set tca up");
    let mut computer = Command::new("unshare")
        .args(["--net", "--", "sh", "-c", "read go && exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().expect("this test"))
        .args(["--exact", own_test().as_str(), "--nocapture"])
        .env(INSIDE, "computer")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the computer");
    sh(&format!("ip link set tcb netns {}", computer.id()));
    computer
        .stdin
        .take()
        .expect("stdin")
        .write_all(b"go\n")
        .expect("go");
    let ran = tokio::task::spawn_blocking(move || computer.wait_with_output())
        .await
        .expect("the computer ran")
        .expect("the computer exited");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
    assert!(ran.status.success(), "{said}");
    assert!(said.contains(DONE), "{said}");
    println!("{DONE}");
}

/// Why a network namespace with a veth pair cannot be made here, if it cannot.
fn cannot() -> Option<String> {
    let made = Command::new("unshare")
        .args(["--map-root-user", "--net", "--"])
        .args([
            "ip", "link", "add", "thcheck0", "type", "veth", "peer", "name", "thcheck1",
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
fn a_board_heard_by_a_controller_is_reached_through_it_by_a_computer_with_no_way_to_it() {
    match std::env::var(INSIDE).as_deref() {
        Ok("computer") => return computer(),
        Ok(_) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            return tokio::task::LocalSet::new().block_on(&runtime, bench());
        }
        Err(_) => {}
    }
    if let Some(why) = cannot() {
        assert!(
            std::env::var_os("NAMESPACE_TESTS").is_none_or(|said| said != "required"),
            "this test must run here, and cannot: {why}"
        );
        println!("{why}: nothing was passed through");
        return;
    }
    let ran = Command::new("unshare")
        .args(["--map-root-user", "--net", "--"])
        .arg(std::env::current_exe().expect("this test"))
        .args(["--exact", own_test().as_str(), "--nocapture"])
        .env(INSIDE, "bench")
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
