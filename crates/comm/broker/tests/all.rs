//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

// What several test files share, once for the binary.
mod common;

#[path = "apps.rs"]
mod apps;
#[path = "broker.rs"]
mod broker;
#[path = "holds.rs"]
mod holds;
#[path = "names.rs"]
mod names;
#[path = "processes.rs"]
mod processes;
#[path = "wakers.rs"]
mod wakers;
