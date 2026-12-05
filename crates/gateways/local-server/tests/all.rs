//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[cfg(all(feature = "devices", target_os = "linux"))]
#[path = "devices.rs"]
mod devices;
#[path = "local_server.rs"]
mod local_server;
