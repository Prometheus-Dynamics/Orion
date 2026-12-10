//! How long a value takes from being published on a board to reaching a robot program, as
//! WPILib's ntcore tells it: the reference as the server a board's gateway joins (`--listen`),
//! or as a client of a board that serves (`--client`).
//!
//! Each value carries its sample time, put on the NT4 clock by the gateway, and the reference
//! says when its listener was told of it, on the same clock: the difference is the time from
//! the publish to the robot program, wire and both ends included. In client form the clock is
//! the reference's own; in server form ntcore moves the board's times onto it by its own
//! offset to the server, so the error there is its estimate's (half the path's asymmetry).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::server::{Reference, arrival};

/// What `nt4-reference-check latency` was asked.
pub(crate) struct Asked {
    /// `--listen ADDR` or `--client HOST`, then the port.
    pub(crate) args: Vec<String>,
    pub(crate) prefix: String,
    /// Topics subscribed one by one (`--topic`, again for each), instead of the prefix.
    pub(crate) topics: Vec<String>,
    pub(crate) seconds: u64,
}

impl Asked {
    /// `latency (--listen ADDR | --client HOST) PORT [--prefix P | --topic NAME...]
    /// [--seconds S]`.
    pub(crate) fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut asked = Self {
            args: Vec::new(),
            prefix: "/Cam/".to_owned(),
            topics: Vec::new(),
            seconds: 30,
        };
        while let Some(arg) = args.next() {
            let mut next = || args.next().ok_or(format!("{arg}: a value"));
            match arg.as_str() {
                "--listen" | "--client" => {
                    let place = next()?;
                    asked.args.extend([arg.clone(), place]);
                }
                "--prefix" => asked.prefix = next()?,
                "--topic" => asked.topics.push(next()?),
                "--seconds" => {
                    asked.seconds = next()?.parse().map_err(|_| "--seconds: a number")?;
                }
                port if asked.args.len() == 2 && port.parse::<u16>().is_ok() => {
                    asked.args.push(port.to_owned());
                }
                other => return Err(format!("{other}: not understood")),
            }
        }
        if asked.args.len() != 3 {
            return Err("give --listen ADDR or --client HOST, then a port".to_owned());
        }
        Ok(asked)
    }
}

/// Watches `asked.prefix` for `asked.seconds` from the first value, and says, for each topic
/// and for all, how many came and how long they took. Fails if none came.
pub(crate) fn run(binary: &str, asked: &Asked) -> Result<(), String> {
    let args: Vec<&str> = asked.args.iter().map(String::as_str).collect();
    let mut reference = Reference::start_with(binary, &args)?;
    let watching = if asked.topics.is_empty() {
        reference.ok(&format!("watch {}", asked.prefix))?;
        asked.prefix.clone()
    } else {
        for topic in &asked.topics {
            reference.ok(&format!("watchtopic {topic}"))?;
        }
        asked.topics.join(" ")
    };
    println!(
        "nt4-reference {} {}: watching {watching} for {} s from the first value",
        asked.args[0], asked.args[1], asked.seconds
    );
    // The board may take a while to join or be joined: a few minutes.
    let first = Instant::now();
    let mut started = None;
    while started.is_none() {
        if first.elapsed() > Duration::from_secs(300) {
            return Err(format!("no value under {} in 300 s", asked.prefix));
        }
        started = reference
            .until("a first value", |line| {
                arrival(line).map(|_| Instant::now())
            })
            .ok();
    }
    let end = started.unwrap_or_else(Instant::now) + Duration::from_secs(asked.seconds);
    let mut took: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    // A line at a time: the wait for each is the reference's, from the line before.
    while Instant::now() < end {
        match reference.until("the next line", |line| {
            Some(arrival(line).map(|(name, _, time, arrived, _)| (name.to_owned(), arrived - time)))
        }) {
            Ok(Some((name, lead))) => took.entry(name).or_default().push(lead),
            Ok(None) => {}
            Err(error) => {
                println!("values stopped before the end: {error}");
                break;
            }
        }
    }
    // The lines kept for a check to look back on are not needed here.
    reference.seen.clear();
    let mut all = Vec::new();
    for (name, times) in &mut took {
        say(name, times, asked.seconds);
        all.extend_from_slice(times);
    }
    if took.len() > 1 {
        say("all", &mut all, asked.seconds);
    }
    if all.is_empty() {
        return Err("no values".to_owned());
    }
    Ok(())
}

/// One line: how many, at what rate, and the time taken at p50, p90, p99 and worst, in ms.
fn say(name: &str, times: &mut [i64], seconds: u64) {
    times.sort_unstable();
    let at = |q: f64| {
        let index = ((times.len() as f64 - 1.0) * q).round() as usize;
        times.get(index).map_or(f64::NAN, |us| *us as f64 / 1000.0)
    };
    println!(
        "{name}: {} values ({:.1}/s) publish to robot program ms: min {:.3} p50 {:.3} p90 {:.3} \
         p99 {:.3} max {:.3}",
        times.len(),
        times.len() as f64 / seconds.max(1) as f64,
        at(0.0),
        at(0.5),
        at(0.9),
        at(0.99),
        at(1.0)
    );
}
