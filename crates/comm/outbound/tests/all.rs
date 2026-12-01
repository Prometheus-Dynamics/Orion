//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[path = "history.rs"]
mod history;
#[path = "network.rs"]
mod network;
#[path = "outbound.rs"]
mod outbound;
