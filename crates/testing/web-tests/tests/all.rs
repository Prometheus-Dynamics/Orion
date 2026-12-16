//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[path = "client.rs"]
mod client;
#[path = "history.rs"]
mod history;
#[path = "host_name.rs"]
mod host_name;
#[path = "unsubscribe.rs"]
mod unsubscribe;
#[path = "until.rs"]
mod until;
#[path = "video.rs"]
mod video;
