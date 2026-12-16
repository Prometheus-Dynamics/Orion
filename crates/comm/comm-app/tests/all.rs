//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[cfg(all(feature = "announce", feature = "ssh-sftp"))]
#[path = "announce.rs"]
mod announce;
#[cfg(all(feature = "announce", feature = "self-status", feature = "offers"))]
#[path = "boards.rs"]
mod boards;
#[path = "comm.rs"]
mod comm;
#[cfg(all(feature = "offers", feature = "recovery"))]
#[path = "configured.rs"]
mod configured;
#[cfg(all(feature = "announce", feature = "login-helper", feature = "offers"))]
#[path = "host_name.rs"]
mod host_name;
#[cfg(all(feature = "tcp", feature = "ssh"))]
#[path = "interfaces.rs"]
mod interfaces;
#[cfg(all(feature = "announce", feature = "self-status", feature = "offers"))]
#[path = "link_local.rs"]
mod link_local;
#[cfg(feature = "nt4-client")]
#[path = "nt4_cli.rs"]
mod nt4_cli;
#[cfg(all(feature = "offers", feature = "recovery"))]
#[path = "own_files.rs"]
mod own_files;
#[cfg(feature = "recovery")]
#[path = "precheck.rs"]
mod precheck;
#[cfg(all(
    feature = "recovery",
    feature = "ssh-sftp",
    feature = "ssh-sandbox",
    feature = "nt4"
))]
#[path = "recovery.rs"]
mod recovery;
#[cfg(all(feature = "shell", feature = "recovery"))]
#[path = "shell.rs"]
mod shell;
#[cfg(all(feature = "shell", feature = "recovery", feature = "link-usb"))]
#[path = "signed_link.rs"]
mod signed_link;
#[cfg(feature = "recovery")]
#[path = "switch.rs"]
mod switch;
#[cfg(all(feature = "announce", feature = "offers", feature = "tcp"))]
#[path = "through.rs"]
mod through;
#[cfg(all(feature = "ws", feature = "ssh", feature = "nt4"))]
#[path = "ways.rs"]
mod ways;
