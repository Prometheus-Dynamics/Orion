//! A dashboard's own NT4 client against the gateway in server form: AdvantageScope's
//! (`dashboards/advantagescope.sh` fetches it unmodified, `dashboards/advantagescope.ts` drives
//! it as its own data source does). It connects and sees the topic tree; a view of a field
//! marked `*` gets every value at 120 a second, in order, with sane times; and a view closed
//! and opened again gets its values again.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use orion::topics::{FieldId, Publisher, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};

use crate::board::Board;
use crate::checks::{Outcome, publish_out};
use crate::server::{Reference, arrival};

const BURST: &str = "/Ref/burst";

/// Runs each check with the client in `dir`; how many failed.
pub(crate) fn run(dir: &str) -> usize {
    let mut failed = 0;
    let mut report = |name: &str, outcome: Outcome| match outcome {
        Ok(detail) => println!("PASS {name}: {detail}"),
        Err(why) => {
            failed += 1;
            println!("FAIL {name}: {why}");
        }
    };
    let port = match TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()) {
        Ok(addr) => addr.port(),
        Err(error) => {
            report("setup", Err(error.to_string()));
            return failed;
        }
    };
    let board = match Board::serving(port) {
        Ok(board) => board,
        Err(why) => {
            report("setup", Err(why));
            return failed;
        }
    };
    let local = Address::Local(board.socket.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let out = {
        let (local, stop) = (local.clone(), stop.clone());
        std::thread::spawn(move || publish_out(&local, &stop))
    };
    let harness = concat!(env!("CARGO_MANIFEST_DIR"), "/dashboards/advantagescope.ts");
    let started = Orion::connect(&local, "dashboard-check")
        .map_err(|error| error.to_string())
        .and_then(|orion| {
            let client = Reference::start_with(
                "node",
                &[
                    "--experimental-strip-types",
                    "--no-warnings",
                    harness,
                    dir,
                    "127.0.0.1",
                    &port.to_string(),
                ],
            )?;
            Ok((orion, client))
        });
    match started {
        Ok((orion, mut client)) => {
            // The board's program, declared once and publishing as long as it runs.
            let declared = orion.declare(&TopicDecl {
                name: "ref.burst",
                fields: &fields![n: Float],
                history: 64,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            });
            let mut out = match declared {
                Ok(out) => out,
                Err(error) => {
                    report("setup", Err(error.to_string()));
                    return failed;
                }
            };
            report("AdvantageScope: the topic tree", tree(&mut client));
            report(
                "AdvantageScope: every value at 120/s",
                every_value(&mut client, &orion, &mut out),
            );
            report(
                "AdvantageScope: a view closed and opened again",
                again(&mut client, &orion, &mut out),
            );
        }
        Err(why) => report("setup", Err(why)),
    }
    stop.store(true, Ordering::Relaxed);
    let _ = out.join();
    drop(board);
    failed
}

/// Connected, and every topic announced to a subscription to announcements only.
fn tree(client: &mut Reference) -> Outcome {
    client.until("connected", |line| (line == "connected").then_some(()))?;
    client.ok("topics")?;
    let mut seen = Vec::new();
    client.until("/Ref/out/d and /Ref/out/s announced", |line| {
        let name = line.strip_prefix("ann ")?.split(' ').next()?;
        seen.push(name.to_owned());
        ["/Ref/out/d", "/Ref/out/s"]
            .iter()
            .all(|want| seen.iter().any(|name| name == want))
            .then_some(())
    })?;
    Ok(format!("announced: {}", seen.join(", ")))
}

/// `count` samples of `ref.burst` at 120 a second, numbered from `first`.
fn burst(orion: &Orion, out: &mut Publisher, first: u32, count: u32) -> Result<(), String> {
    let start = Instant::now();
    for n in 0..count {
        let due = start + Duration::from_secs_f64(f64::from(n) / 120.0);
        while Instant::now() < due {
            let _ = orion.pump(Duration::from_millis(1));
        }
        out.publish(
            FieldId(0),
            SampleTime::now(),
            &f64::from(first + n).to_le_bytes(),
        )
        .map_err(|e| e.to_string())?;
    }
    let _ = orion.pump(Duration::from_millis(1));
    Ok(())
}

/// Each value of the burst numbered `first..first + count` that arrives, with its time and
/// its arrival on the server's clock, until the last.
fn values(client: &mut Reference, first: u32, count: u32) -> Result<Vec<(u32, i64, i64)>, String> {
    let mut seen = Vec::new();
    let last = first + count - 1;
    let waited = client.until(&format!("value {last} of {BURST}"), |line| {
        let (name, _, time, arrived, text) = arrival(line)?;
        if name != BURST {
            return None;
        }
        let n = text.parse::<f64>().ok()? as u32;
        if n >= first {
            seen.push((n, time, arrived));
        }
        (n == last).then_some(())
    });
    let numbers: Vec<u32> = seen.iter().map(|(n, ..)| *n).collect();
    let all: Vec<u32> = (first..=last).collect();
    if numbers != all {
        return Err(format!(
            "{} of {count} arrived, in order: {}{}",
            numbers.len(),
            numbers.windows(2).all(|w| w[0] < w[1]),
            waited.err().map(|w| format!("; {w}")).unwrap_or_default()
        ));
    }
    Ok(seen)
}

/// A view of the field marked `*`: every one of 240 values at 120 a second, in order, each
/// time after the one before and about 1/120 s apart, and arriving after its time.
fn every_value(client: &mut Reference, orion: &Orion, out: &mut Publisher) -> Outcome {
    burst(orion, out, 0, 1)?;
    client.ok(&format!("watch {BURST}"))?;
    client.until("the first value", |line| {
        arrival(line)
            .filter(|(name, ..)| *name == BURST)
            .map(|_| ())
    })?;
    let count = 240;
    burst(orion, out, 1, count)?;
    let seen = values(client, 1, count)?;
    let mut gaps: Vec<i64> = seen.windows(2).map(|w| w[1].1 - w[0].1).collect();
    gaps.sort_unstable();
    let (low, median, high) = (gaps[0], gaps[gaps.len() / 2], gaps[gaps.len() - 1]);
    if low <= 0 || (median - 8_333).abs() > 1_500 {
        return Err(format!(
            "times {low}..{high} us apart, median {median}: not each after the one before, \
             1/120 s apart"
        ));
    }
    let late: Vec<i64> = seen
        .iter()
        .filter(|(.., arrived)| *arrived >= 0)
        .map(|(_, time, arrived)| arrived - time)
        .collect();
    // AdvantageScope places what it shows by the server's clock, reckoned over its RTT-only
    // connection: without it, it has none.
    let said = if late.is_empty() {
        return Err("the client has no server time: its clock pings were not answered".into());
    } else {
        let mut late = late;
        late.sort_unstable();
        let at = |q: usize| late[(late.len() - 1) * q / 100];
        let (min, p50, p90, p99, max) = (at(0), at(50), at(90), at(99), at(100));
        let said = format!(
            "arrived after its time, by the client's server clock: min {min} us, p50 {p50}, \
             p90 {p90}, p99 {p99}, max {max}"
        );
        // The client reckons the server's clock from its own in milliseconds and half a round
        // trip: a few milliseconds either way. Held on the period (100 ms) instead of sent as
        // published, half would be 50 ms late.
        if min < -20_000 || p50 > 20_000 {
            return Err(said);
        }
        said
    };
    Ok(format!(
        "{count} of {count} in order; {median} us apart (median, {low}..{high}); {said}"
    ))
}

/// The view closed, the burst goes on unseen, and the view opened again sees what comes next.
fn again(client: &mut Reference, orion: &Orion, out: &mut Publisher) -> Outcome {
    client.ok("unwatch 1")?;
    burst(orion, out, 1_000, 24)?;
    client.ok(&format!("watch {BURST}"))?;
    client.until("the newest value at once", |line| {
        arrival(line)
            .filter(|(name, ..)| *name == BURST)
            .map(|_| ())
    })?;
    burst(orion, out, 2_000, 24)?;
    values(client, 2_000, 24)?;
    Ok("24 of 24 after it was opened again".to_owned())
}
