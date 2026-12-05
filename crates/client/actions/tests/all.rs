//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[path = "actions.rs"]
mod actions;
#[path = "handles.rs"]
mod handles;
#[path = "kept.rs"]
mod kept;
#[path = "too_large.rs"]
mod too_large;
