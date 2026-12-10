//! The NT4 gateway in client form against WPILib's desktop ntcore as the server, the robot's
//! side: what differs between the two shows here before anything built on them is tested.
//!
//! ```text
//! server/build.sh                                   # fetches ntcore (pinned), builds the server
//! nt4-reference-check <path printed by build.sh>    # runs every check, PASS or FAIL each
//! ```
//!
//! The checks: the four types the robot library reads and writes (`double`, `double[]`,
//! `string`, `string[]`) both ways; a value from the server keeping its time; a field marked `*`
//! at 120 a second, every sample in order, each stamped on the server's clock; the server
//! going away and coming back; a mapping fragment set and withdrawn while joined.
//!
//! The reference server alone, for other tests: `nt4-reference-server PORT` serves NT4 on
//! 127.0.0.1:PORT and takes commands on stdin (see `server/server.cpp`).

#[cfg(target_os = "linux")]
mod board;
#[cfg(target_os = "linux")]
mod checks;
#[cfg(target_os = "linux")]
mod server;

#[cfg(target_os = "linux")]
fn main() {
    let Some(binary) = std::env::args().nth(1) else {
        eprintln!("usage: nt4-reference-check SERVER  (SERVER: the path server/build.sh prints)");
        std::process::exit(2);
    };
    let failed = checks::run(&binary);
    std::process::exit(i32::from(failed > 0));
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("nt4-reference-check runs on Linux only");
    std::process::exit(2);
}
