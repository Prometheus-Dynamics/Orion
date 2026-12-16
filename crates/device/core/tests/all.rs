//! The crate's integration tests, in one binary: one link instead of one for each file.
//! Each file is a module, and its tests are named `<file>::<test>`.

#[global_allocator]
static GLOBAL: orion_measure::CountingAlloc = orion_measure::CountingAlloc::system();

#[path = "first_frame.rs"]
mod first_frame;
#[path = "pacer.rs"]
mod pacer;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[path = "port_stats.rs"]
mod port_stats;
#[path = "session.rs"]
mod session;
#[path = "socket.rs"]
mod socket;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[path = "socket_io.rs"]
mod socket_io;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[path = "stream_coalesce.rs"]
mod stream_coalesce;
#[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
#[path = "stream_io.rs"]
mod stream_io;
