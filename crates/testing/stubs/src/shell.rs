//! A shell on the test board, when [`crate::Options::shell`] names a session helper: the comm
//! core's own shell service, starting shells as a board's comm core does when it is not root.
//! The shell runs as the test's own account. Asked for another account, it is refused, as on
//! a board whose comm core cannot become that account.

use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use orion_keys::SharedKeys;
use orion_server::{Comm, Security};
use orion_shell::ShellService;
use orion_ssh::{Helper, Keeper, SshConfig};

/// The shell service, starting each shell through `helper`. Nothing listens for SSH.
pub(crate) fn service(
    comm: &Comm,
    security: Security,
    keys: SharedKeys,
    helper: PathBuf,
    dir: &Path,
) -> ShellService {
    let config = SshConfig {
        listen: "127.0.0.1:0".parse().expect("an address"),
        interfaces: Vec::new(),
        host_key: dir.join("ssh_host_ed25519_key"),
        helper: Helper {
            program: helper,
            args: Vec::new(),
        },
        subsystems: Vec::new(),
        forward: false,
        etc: "/etc".into(),
        recovery: false,
        max_connections: 0,
        max_unauthenticated: 0,
        login: Duration::from_secs(60),
    };
    let listen = config.listen;
    ShellService::new(comm, Rc::new(Keeper::new(config, security, keys, listen)))
}
