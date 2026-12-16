//! A connection the board will not take is told why as SSH tells it: OpenSSH's `ssh` says
//! the reason and ends, and does not see a reset. Nothing the client sent is read.

use std::io::Read as _;
use std::net::TcpStream;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use orion_ssh_sandbox::SandboxConfig;

use crate::sandbox::{Server, config, installed, keygen, temp, text, trust, until};

/// `ssh` to `server`, saying what it is told (`LogLevel=INFO`), for `true`.
fn ssh(server: &Server) -> (Output, Duration) {
    let began = Instant::now();
    let output = Command::new("ssh")
        .args(["-F", "/dev/null", "-p", &server.addr.port().to_string()])
        .args(["-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes"])
        .args(["-o", "ConnectTimeout=10", "-o", "LogLevel=INFO"])
        .args(["-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none"])
        .arg("-o")
        .arg(format!(
            "UserKnownHostsFile={}",
            server.dir.join("known_hosts").display()
        ))
        .arg("-i")
        .arg(&server.key)
        .arg("nobody@127.0.0.1")
        .arg("true")
        .env_remove("SSH_AUTH_SOCK")
        .stdin(Stdio::null())
        .output()
        .expect("ssh");
    (output, began.elapsed())
}

/// `ssh` was told `code` and `reason`, said so, and ended at once, not by a reset.
fn told(server: &Server, code: u32, reason: &str) {
    let (output, took) = ssh(server);
    let said = text(&output.stderr);
    assert_eq!(output.status.code(), Some(255), "{said}");
    assert!(
        said.contains("Received disconnect") && said.contains(&format!("{code}: {reason}")),
        "not told {code}: {reason}: {said}"
    );
    assert!(!said.to_lowercase().contains("reset"), "{said}");
    assert!(took < Duration::from_secs(5), "{took:?}: {said}");
}

/// A client that sends nothing is sent the identification line and the DISCONNECT, then
/// the end of the connection: no reset.
fn raw(server: &Server, reason: &str) {
    let mut stream = TcpStream::connect(server.addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    let mut got = Vec::new();
    let ended = stream.read_to_end(&mut got);
    assert!(ended.is_ok(), "{ended:?} after {got:?}");
    assert!(got.starts_with(b"SSH-2.0-Orion\r\n"), "{got:?}");
    let packet = &got[b"SSH-2.0-Orion\r\n".len()..];
    let length = u32::from_be_bytes(packet[..4].try_into().expect("length")) as usize;
    assert_eq!((4 + length) % 8, 0, "not padded to 8");
    assert_eq!(packet.len(), 4 + length, "one packet");
    assert_eq!(packet[5], 1, "SSH_MSG_DISCONNECT");
    let said = &packet[14..14 + reason.len()];
    assert_eq!(said, reason.as_bytes());
}

#[test]
fn too_many_connections_is_said_and_not_a_reset() {
    if !installed() {
        return;
    }
    let dir = temp("refuse-full");
    let (key, public) = keygen(&dir, "admin");
    let server = Server::start_with(
        orion_ssh::SshConfig {
            max_connections: 1,
            ..config(&dir)
        },
        key,
        trust(public),
        SandboxConfig::default(),
    );
    // One connection takes the only place, and says nothing.
    let held = TcpStream::connect(server.addr).expect("connect");
    until("the held connection has its child", || {
        server.connections() == 1
    });
    told(&server, 12, "too many connections");
    raw(&server, "too many connections");
    drop(held);
}

/// The login helper refuses while the SSH way in is off: the comm core still listens, and
/// a client is told so, each time it tries.
#[cfg(feature = "login-helper")]
#[test]
fn a_way_in_that_is_off_is_said_and_not_a_reset() {
    use orion_keys::KeysConfig;
    use orion_ssh::login::{HelperConfig, RecoveryLogin, serve};

    if !installed() {
        return;
    }
    let dir = temp("refuse-off");
    let (key, public) = keygen(&dir, "admin");
    let socket = dir.join("login.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("listen");
    let helper = HelperConfig {
        ssh: None,
        shell: None,
        sandbox_user: crate::sandbox::me().name,
        keys: KeysConfig::in_memory("lab"),
        security_view: dir.join("security"),
        comm_uid: rustix::process::getuid().as_raw(),
        idle: Duration::from_secs(30),
        recovery: RecoveryLogin {
            ssh: config(&dir),
            keys_file: dir.join("no-recovery-keys"),
            trust: |_| None,
        },
    };
    std::thread::spawn(move || serve(&helper, &listener));
    let server = Server::start_with(
        config(&dir),
        key,
        trust(public),
        SandboxConfig {
            login_helper: Some(socket),
            ..SandboxConfig::default()
        },
    );
    for _ in 0..2 {
        told(&server, 7, "the SSH way in is off");
    }
    raw(&server, "the SSH way in is off");
    until("nothing is held", || {
        server.children().is_empty() && server.connections() == 0
    });
}
