//! The board announced by name (`mdns`): what the comm core says of itself, `_orion._tcp`
//! with its TXT record and `_ssh._tcp` and `_sftp-ssh._tcp` at the SSH way in; nothing with
//! `mdns = false`; and, with a cluster name no announcement can carry, the name and SSH still
//! announced and `_orion._tcp` not.
//!
//! It runs itself again in a network namespace of its own, as `orion-mdns`'s test does, with a
//! veth pair: the comm core on `ana`, asked through `anb`. Where that cannot be done it says
//! so and passes, unless `NAMESPACE_TESTS=required` is set, as the gate sets it.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_mdns::packet::{A, Data, IN, Message, Name, PTR, Question};
use orion_mdns::{GROUP, PORT};
use orion_scratch::Scratch;
use rustix::net::sockopt;
use tokio::net::UdpSocket;
use tokio::time::{Instant, sleep, timeout};

const INSIDE: &str = "ORION_ANNOUNCE_INSIDE";
const DONE: &str = "announce: said what it is, kept quiet, and withheld what it could not carry";

fn own_test(name: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{name}"),
        None => name.to_owned(),
    }
}

fn sh(line: &str) {
    let status = Command::new("sh").args(["-c", line]).status().expect("sh");
    assert!(status.success(), "{line}");
}

fn settings(dir: &Path, more: &str) -> CommSettings {
    let view = dir.join("security");
    std::fs::write(&view, "off\ngeneration 1\n").expect("security record");
    let text = format!(
        "node.name = cam\nsocket = {0}/orion.sock\nstate.dir = {0}/state\ncluster = lab\n\
         peer.listen = 0.0.0.0:9200\nssh.listen = 0.0.0.0:2222\nssh.sandbox = false\n\
         ssh.host_key = {0}/host_key\n{more}",
        dir.display()
    );
    let mut source = Source::parse(&text, Vec::new()).expect("source");
    let settings = CommSettings::from_source_with_view(&mut source, &view).expect("settings");
    assert!(source.warnings().is_empty(), "{:?}", source.warnings());
    settings
}

fn question(name: &str, kind: u16) -> Message {
    Message {
        questions: vec![Question {
            name: Name::dotted(name).expect("name"),
            kind,
            class: IN,
        }],
        ..Message::default()
    }
}

/// Asks the group through `anb`, from a port that is not mDNS's.
async fn ask(message: &Message) -> Option<Message> {
    let socket = UdpSocket::bind("0.0.0.0:0").await.expect("bind");
    let index = rustix::net::netdevice::name_to_index(&socket, "anb").expect("index");
    sockopt::set_ip_multicast_if_with_ifindex(&socket, &GROUP, &Ipv4Addr::UNSPECIFIED, index)
        .expect("multicast if");
    socket
        .send_to(&message.write(), SocketAddr::from((GROUP, PORT)))
        .await
        .expect("send");
    let mut buffer = vec![0; 9000];
    let (read, _) = timeout(Duration::from_millis(700), socket.recv_from(&mut buffer))
        .await
        .ok()?
        .ok()?;
    Message::read(&buffer[..read]).ok()
}

async fn answered(message: &Message) -> Message {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(answer) = ask(message).await {
            return answer;
        }
        assert!(Instant::now() < deadline, "no answer to {message:?}");
    }
}

/// Whether nothing answers `message` for as long as a claimed name would take to.
async fn unanswered(message: &Message) -> bool {
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if ask(message).await.is_some() {
            return false;
        }
    }
    true
}

async fn claimed(core: &CommCore, name: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while core.mdns_name().as_deref() != Some(name) {
        assert!(
            Instant::now() < deadline,
            "not {name}: {:?}",
            core.mdns_name()
        );
        sleep(Duration::from_millis(20)).await;
    }
}

/// The TXT strings of `instance` in `message`, as text.
fn txt(message: &Message, instance: &str) -> Vec<String> {
    let instance = Name::dotted(instance).expect("name");
    message
        .answers
        .iter()
        .chain(&message.additional)
        .find_map(|r| match &r.data {
            Data::Txt(strings) if r.name == instance => Some(
                strings
                    .iter()
                    .map(|s| String::from_utf8_lossy(s).into_owned())
                    .collect(),
            ),
            _ => None,
        })
        .unwrap_or_default()
}

fn port(message: &Message, instance: &str) -> Option<u16> {
    let instance = Name::dotted(instance).expect("name");
    message
        .answers
        .iter()
        .chain(&message.additional)
        .find_map(|r| match &r.data {
            Data::Srv { port, .. } if r.name == instance => Some(*port),
            _ => None,
        })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `orion/state`, fetched from the comm core on `socket`, on a thread that may block.
#[cfg(feature = "offers")]
async fn state(socket: &Path) -> String {
    use orion_connect::{Address, Client, Options, Session};
    let socket = socket.to_owned();
    tokio::task::spawn_blocking(move || {
        let session = Session::connect(&Address::Local(socket), "watcher", Options::default())
            .expect("connect");
        let files = orion_files::Files::new(&Client::new(session));
        let mut into = std::io::Cursor::new(Vec::new());
        files
            .fetch("orion/state", &mut into, 0, |_, _| {})
            .expect("orion/state");
        String::from_utf8(into.into_inner()).expect("text")
    })
    .await
    .expect("fetched")
}

async fn scenario() {
    sh("ip link set lo up");
    sh("ip link add ana type veth peer name anb");
    sh("ip addr add 10.79.1.1/24 dev ana && ip addr add 10.79.1.2/24 dev anb");
    sh("ip link set ana up && ip link set anb up");
    for interface in ["all", "ana", "anb"] {
        sh(&format!(
            "echo 1 > /proc/sys/net/ipv4/conf/{interface}/accept_local && \
             echo 0 > /proc/sys/net/ipv4/conf/{interface}/rp_filter"
        ));
    }
    let only = "mdns.interface = ana\n";

    // As it is: all it says of itself.
    let dir = Scratch::new("announce-on");
    let core = CommCore::start(settings(dir.path(), only))
        .await
        .expect("start");
    claimed(&core, "cam").await;
    let browse = answered(&question("_orion._tcp.local", PTR)).await;
    let key = hex(&core.keys().lock().identity().public());
    assert_eq!(
        txt(&browse, "cam._orion._tcp.local"),
        [
            "v=2".to_owned(),
            "id=cam".to_owned(),
            format!("pk={key}"),
            format!("wv={}", orion_wire::PROTOCOL_VERSION),
            format!("rev={}", orion_wire::INTERFACE_REVISION),
            "cl=lab".to_owned(),
            "tcp=9200".to_owned(),
            format!("level={}", orion_wire::INTERFACE_LEVEL),
            "state=running".to_owned(),
            "security=off".to_owned(),
        ]
    );
    assert_eq!(port(&browse, "cam._orion._tcp.local"), Some(9200));
    let ssh = answered(&question("_ssh._tcp.local", PTR)).await;
    assert_eq!(port(&ssh, "cam._ssh._tcp.local"), Some(2222));
    let sftp = answered(&question("_sftp-ssh._tcp.local", PTR)).await;
    assert_eq!(port(&sftp, "cam._sftp-ssh._tcp.local"), Some(2222));
    drop(core);
    sleep(Duration::from_millis(300)).await;

    // Measuring the time: whether the clock is set, here not, as nothing answers.
    let dir = Scratch::new("announce-clock");
    let timed = format!(
        "{only}time.sync = report\ntime.servers = 127.0.0.1:9\ntime.synced_file = off\n\
         time.rtc = off\n"
    );
    let core = CommCore::start(settings(dir.path(), &timed))
        .await
        .expect("start");
    claimed(&core, "cam").await;
    let browse = answered(&question("_orion._tcp.local", PTR)).await;
    let said = txt(&browse, "cam._orion._tcp.local");
    assert_eq!(
        said.last().map(String::as_str),
        Some("clock=unset"),
        "{said:?}"
    );
    drop(core);
    sleep(Duration::from_millis(300)).await;

    // Configured identity metadata (`hello.family`, `hello.serial`, `hello.model`, `hello.name`)
    // is carried in `_orion._tcp`'s TXT record.
    let dir = Scratch::new("announce-facts");
    let with_facts = format!(
        "{only}hello.family = controller\nhello.serial = CTRL-99\n\
         hello.model = rev2\nhello.name = bench-cam\n"
    );
    let core = CommCore::start(settings(dir.path(), &with_facts))
        .await
        .expect("start");
    claimed(&core, "cam").await;
    let browse = answered(&question("_orion._tcp.local", PTR)).await;
    let said = txt(&browse, "cam._orion._tcp.local");
    for expected in [
        "host=bench-cam",
        "family=controller",
        "serial=CTRL-99",
        "model=rev2",
    ] {
        assert!(
            said.iter().any(|entry| entry == expected),
            "expected {expected:?} in {said:?}"
        );
    }
    drop(core);
    sleep(Duration::from_millis(300)).await;

    // Names and services the image declares: `camera.local` beside `cam.local`, and a web
    // page under the board's own name. A file others may write is skipped and said.
    let dir = Scratch::new("announce-declared");
    let declared = dir.path().join("mdns.d");
    std::fs::create_dir(&declared).expect("mdns.d");
    std::fs::write(
        declared.join("camera.conf"),
        "# the camera\nalias camera\nservice _http._tcp 5800 path=/\n",
    )
    .expect("camera.conf");
    let open = declared.join("open.conf");
    std::fs::write(&open, "alias other\n").expect("open.conf");
    sh(&format!("chmod 666 {}", open.display()));
    let runtime = dir.path().join("run.d");
    let more = format!(
        "{only}mdns.declared = {}\nmdns.declared_runtime = {}\n",
        declared.display(),
        runtime.display()
    );
    let core = CommCore::start(settings(dir.path(), &more))
        .await
        .expect("start");
    claimed(&core, "cam").await;
    let host = answered(&question("camera.local", A)).await;
    assert!(
        host.answers
            .iter()
            .any(|r| r.data == Data::A([10, 79, 1, 1]))
    );
    let web = answered(&question("_http._tcp.local", PTR)).await;
    assert_eq!(port(&web, "cam._http._tcp.local"), Some(5800));
    assert_eq!(txt(&web, "cam._http._tcp.local"), ["path=/"]);
    assert!(unanswered(&question("other.local", A)).await);
    #[cfg(feature = "offers")]
    {
        let state = state(core.socket()).await;
        assert!(state.contains("mdns: alias camera.local held"), "{state}");
        assert!(
            state.contains("open.conf: it may be written by others than root (mode 666); skipped"),
            "{state}"
        );
    }

    // An add-on's installer writes its file while the board runs, the image's web page goes,
    // and the declared files are read again: `gauge.local` and its socket come, the web page
    // is said goodbye to, and `camera.local` and the board's own name stay.
    std::fs::create_dir(&runtime).expect("run.d");
    std::fs::write(
        runtime.join("addon-gauge.conf"),
        "alias gauge\nservice _ws._tcp 8000 v=1\n",
    )
    .expect("addon-gauge.conf");
    std::fs::write(declared.join("camera.conf"), "alias camera\n").expect("camera.conf");
    let socket = core.socket().to_owned();
    let now = tokio::task::spawn_blocking(move || {
        let orion =
            orion::Orion::connect(&orion::Address::Local(socket), "installer").expect("connect");
        orion.reload_mdns_declared().expect("reload")
    })
    .await
    .expect("reloaded");
    assert_eq!(now.aliases, ["camera", "gauge"]);
    assert_eq!(now.services, ["_ws._tcp 8000"]);
    assert_eq!(now.skipped.len(), 1, "{:?}", now.skipped);
    let gauge = answered(&question("gauge.local", A)).await;
    assert!(
        gauge
            .answers
            .iter()
            .any(|r| r.data == Data::A([10, 79, 1, 1]))
    );
    let socket = answered(&question("_ws._tcp.local", PTR)).await;
    assert_eq!(port(&socket, "cam._ws._tcp.local"), Some(8000));
    assert!(unanswered(&question("_http._tcp.local", PTR)).await);
    answered(&question("camera.local", A)).await;
    assert_eq!(core.mdns_name().as_deref(), Some("cam"));
    #[cfg(feature = "offers")]
    {
        let state = state(core.socket()).await;
        assert!(state.contains("mdns: alias gauge.local held"), "{state}");
        assert!(state.contains("mdns: alias camera.local held"), "{state}");
    }
    drop(core);
    sleep(Duration::from_millis(300)).await;

    // `mdns = false`: nothing.
    let dir = Scratch::new("announce-off");
    let core = CommCore::start(settings(dir.path(), "mdns = false\n"))
        .await
        .expect("start");
    assert!(unanswered(&question("cam.local", A)).await);
    assert_eq!(core.mdns_name(), None);
    drop(core);

    // A cluster name too long for an announcement: the name and SSH, not `_orion._tcp`.
    let dir = Scratch::new("announce-long");
    let long = format!(
        "{only}cluster = {}\n",
        "c".repeat(orion_mdns::MAX_CLUSTER + 1)
    );
    let core = CommCore::start(settings(dir.path(), &long))
        .await
        .expect("start");
    claimed(&core, "cam").await;
    let host = answered(&question("cam.local", A)).await;
    assert!(
        host.answers
            .iter()
            .any(|r| r.data == Data::A([10, 79, 1, 1]))
    );
    let ssh = answered(&question("_ssh._tcp.local", PTR)).await;
    assert_eq!(port(&ssh, "cam._ssh._tcp.local"), Some(2222));
    assert!(unanswered(&question("_orion._tcp.local", PTR)).await);
    drop(core);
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
            "ip", "link", "add", "ancheck0", "type", "veth", "peer", "name", "ancheck1",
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
fn the_board_says_what_it_is_keeps_quiet_when_told_and_withholds_what_it_cannot_carry() {
    if std::env::var_os(INSIDE).is_some() {
        inside();
        return;
    }
    if let Some(why) = cannot() {
        assert!(
            std::env::var_os("NAMESPACE_TESTS").is_none_or(|said| said != "required"),
            "this test must run here, and cannot: {why}"
        );
        println!("{why}: the announcement was not tried");
        return;
    }
    let name = "the_board_says_what_it_is_keeps_quiet_when_told_and_withholds_what_it_cannot_carry";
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

/// With security on, only root reads the declared names again: an add-on's installer runs as
/// root. Anyone else on the board is refused, and says so, before anything is read. Needs no
/// namespace: nothing is announced (`mdns = false`), and the refusal comes first.
#[test]
fn with_security_on_only_root_reads_the_declared_names_again() {
    if rustix::process::getuid().is_root() {
        eprintln!("run as root: a refusal to anyone else cannot be seen here");
        return;
    }
    let dir = Scratch::new("announce-root-only");
    let view = dir.join("security");
    std::fs::write(&view, "on\ngeneration 1\n").expect("security record");
    let text = format!(
        "node.name = cam\nsocket = {0}/orion.sock\nstate.dir = {0}/state\nmdns = false\n",
        dir.display()
    );
    let mut source = Source::parse(&text, Vec::new()).expect("source");
    let settings = CommSettings::from_source_with_view(&mut source, &view).expect("settings");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, async move {
        let core = CommCore::start(settings)
            .await
            .expect("the comm core starts");
        let socket = core.socket().to_owned();
        let refused = tokio::task::spawn_blocking(move || {
            let orion = orion::Orion::connect(&orion::Address::Local(socket), "installer")
                .expect("connect");
            orion.reload_mdns_declared().expect_err("not root")
        })
        .await
        .expect("asked");
        let said = refused.to_string();
        assert!(said.contains("only root may"), "{said}");
        assert!(said.contains("denied"), "{said}");
        drop(core);
    });
}
