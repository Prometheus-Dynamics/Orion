//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[path = "alias.rs"]
mod alias;
#[path = "browse.rs"]
mod browse;
#[path = "declare.rs"]
mod declare;
#[cfg(target_os = "linux")]
#[path = "namespace.rs"]
mod namespace;
#[path = "respond.rs"]
mod respond;
