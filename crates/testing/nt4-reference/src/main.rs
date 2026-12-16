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
//! going away and coming back; a mapping fragment set and withdrawn while joined; and the
//! gateway in server form, with the reference as its client subscribed in each way clients
//! do: by prefix, to everything, to topics only beside one topic's values, several
//! subscriptions at once, and a topic unsubscribed and subscribed again ([`served`]). And
//! the server's subscribers counted on the board, as one subscriber of the topic a board
//! sends, while a robot program subscribes to it in each of those ways ([`wanted`]).
//!
//! A dashboard's own NT4 client against the gateway in server form ([`dashboard`]):
//!
//! ```text
//! dashboards/advantagescope.sh                                    # fetches it (pinned)
//! nt4-reference-check dashboard advantagescope <path it printed>
//! ```
//!
//! The reference server alone, for other tests: `nt4-reference-server PORT` serves NT4 on
//! 127.0.0.1:PORT and takes commands on stdin (see `server/server.cpp`).
//!
//! The time from a publish on a board to a robot program, with the board elsewhere
//! ([`latency`]): the reference as the server the board's gateway joins, or as a client of
//! the board's gateway serving.
//!
//! ```text
//! nt4-reference-check latency SERVER --listen 0.0.0.0 5810 [--prefix /Cam/] [--seconds 30]
//! nt4-reference-check latency SERVER --client BOARD 5810 [--topic /Cam/v]... [--seconds 30]
//! ```

#[cfg(target_os = "linux")]
mod board;
#[cfg(target_os = "linux")]
mod checks;
#[cfg(target_os = "linux")]
mod dashboard;
#[cfg(target_os = "linux")]
mod latency;
#[cfg(target_os = "linux")]
mod served;
#[cfg(target_os = "linux")]
mod server;
#[cfg(target_os = "linux")]
mod wanted;

#[cfg(target_os = "linux")]
fn main() {
    let mut args = std::env::args().skip(1);
    let Some(first) = args.next() else {
        eprintln!(
            "usage: nt4-reference-check SERVER  (SERVER: the path server/build.sh prints)\n       \
             nt4-reference-check latency SERVER (--listen ADDR | --client HOST) PORT \
             [--prefix P | --topic NAME...] [--seconds S]"
        );
        std::process::exit(2);
    };
    if first == "dashboard" {
        let (Some(which), Some(dir)) = (args.next(), args.next()) else {
            eprintln!("usage: nt4-reference-check dashboard advantagescope DIR");
            std::process::exit(2);
        };
        if which != "advantagescope" {
            eprintln!("dashboard: {which}: only advantagescope is run here");
            std::process::exit(2);
        }
        let failed = dashboard::run(&dir);
        std::process::exit(i32::from(failed > 0));
    }
    if first == "latency" {
        let binary = args.next().unwrap_or_default();
        let done = latency::Asked::parse(args).and_then(|asked| latency::run(&binary, &asked));
        if let Err(error) = done {
            eprintln!("latency: {error}");
            std::process::exit(1);
        }
        return;
    }
    let binary = first;
    let failed = checks::run(&binary);
    std::process::exit(i32::from(failed > 0));
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("nt4-reference-check runs on Linux only");
    std::process::exit(2);
}
