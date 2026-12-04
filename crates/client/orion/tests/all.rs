//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[cfg(feature = "full")]
#[path = "facade.rs"]
mod facade;
#[cfg(feature = "full")]
#[path = "history.rs"]
mod history;
#[cfg(feature = "actions")]
#[path = "kept.rs"]
mod kept;
#[cfg(feature = "full")]
#[path = "older.rs"]
mod older;
#[cfg(feature = "topics")]
#[path = "reconnect.rs"]
mod reconnect;
#[path = "under.rs"]
mod under;
