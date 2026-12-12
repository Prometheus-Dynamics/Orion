//! The server's subscribers counted on the board: the gateway in client form joined to the
//! reference server, and a robot program on another ntcore client of it subscribing to the
//! topic the board sends, each way a client does. The program publishing the topic on the
//! board reads its count.
//!
//! - a subscription to the topic: one subscriber within a second, none within a second of
//!   its going;
//! - a subscription by a prefix of the topic, and to everything (the empty prefix, a
//!   dashboard): one, as ntcore lists a prefix subscription among the topic's own;
//! - a subscription to announcements only (`topicsonly`): none;
//! - the client going while subscribed: none within a second.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orion::topics::TopicDecl;
use orion::{Address, Orion, fields};

use crate::board::Board;
use crate::checks::Outcome;
use crate::server::Reference;

/// What the board sends; the program never writes it.
const MAPPING: &str = "\
nt4.name = reference
nt4.period_ms = 10
nt4.publish = cam.json:s=string@/Cam/json
";

/// The program's count: `u32::MAX` until it has one.
type Count = Arc<AtomicU32>;

/// Each check, named, with how it went.
pub(crate) fn run(binary: &str) -> Vec<(&'static str, Outcome)> {
    match checks(binary) {
        Ok(outcomes) => outcomes,
        Err(why) => vec![("subscribers on the server", Err(why))],
    }
}

fn checks(binary: &str) -> Result<Vec<(&'static str, Outcome)>, String> {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map_err(|error| error.to_string())?
        .port();
    let mut server = Reference::start(binary, port)?;
    server.ok("watchtopics /Cam/")?;
    let board = Board::start_with(&format!("nt4.server = 127.0.0.1:{port}\n{MAPPING}"))?;
    server.until("/Cam/json announced before any value", |line| {
        (line == "ann /Cam/json string").then_some(())
    })?;
    let count: Count = Arc::new(AtomicU32::new(u32::MAX));
    let done = Arc::new(AtomicBool::new(false));
    let program = {
        let (local, count, done) = (
            Address::Local(board.socket.clone()),
            count.clone(),
            done.clone(),
        );
        std::thread::spawn(move || publish_counting(&local, &count, &done))
    };
    let port_text = port.to_string();
    let mut robot = Reference::start_with(binary, &["--client", "127.0.0.1", &port_text])?;
    let mut outcomes = Vec::new();
    outcomes.push(("nobody subscribed", stays(&count, 0)));
    // Each watch of the robot's, in turn: unwatch takes its number.
    let mut watches = 0;
    let mut subscribed = |robot: &mut Reference, command: &str| {
        let at = watches;
        watches += 1;
        robot.ok(command).map(|()| at)
    };
    for (name, command) in [
        ("a subscription to the topic", "watchtopic /Cam/json"),
        (
            "a subscription by prefix counts (ntcore lists it as the topic's)",
            "watch /Cam/",
        ),
        (
            "a subscription to everything counts (the empty prefix, a dashboard)",
            "watchall",
        ),
    ] {
        let outcome = subscribed(&mut robot, command).and_then(|at| {
            let on = turns(&count, 1)?;
            robot.ok(&format!("unwatch {at}"))?;
            let off = turns(&count, 0)?;
            Ok(format!("on in {on} ms, off in {off} ms"))
        });
        outcomes.push((name, outcome));
    }
    let outcome = subscribed(&mut robot, "watchtopics /Cam/").and_then(|_| {
        robot.until("its announcement", |line| {
            (line == "ann /Cam/json string").then_some(())
        })?;
        stays(&count, 0)
    });
    outcomes.push((
        "a subscription to announcements only does not count",
        outcome,
    ));
    let outcome = subscribed(&mut robot, "watchtopic /Cam/json").and_then(|_| {
        let on = turns(&count, 1)?;
        robot.kill();
        let off = turns(&count, 0)?;
        Ok(format!("on in {on} ms, off in {off} ms"))
    });
    outcomes.push(("a subscriber's client going", outcome));
    done.store(true, Ordering::Relaxed);
    let _ = program.join();
    drop((board, server));
    Ok(outcomes)
}

/// Publishes `cam.json` without writing it, keeping `count` its number of subscribers.
fn publish_counting(local: &Address, count: &AtomicU32, done: &AtomicBool) {
    let Ok(orion) = Orion::connect(local, "camera") else {
        return;
    };
    let Ok(json) = orion.declare(&TopicDecl {
        name: "cam.json",
        fields: &fields![s: Text],
        history: 2,
        expiry_ms: 0,
        max_payload: 64,
        on_subscribe: Default::default(),
    }) else {
        return;
    };
    while !done.load(Ordering::Relaxed) {
        let _ = orion.pump(Duration::from_millis(1));
        count.store(json.subscribers(), Ordering::Relaxed);
    }
}

/// How long, in milliseconds, until the count is `wanted`: within a second, or it fails.
fn turns(count: &AtomicU32, wanted: u32) -> Result<u128, String> {
    let from = Instant::now();
    while from.elapsed() < Duration::from_secs(1) {
        if count.load(Ordering::Relaxed) == wanted {
            return Ok(from.elapsed().as_millis());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    Err(format!(
        "{} subscribers, not {wanted}, after a second",
        count.load(Ordering::Relaxed)
    ))
}

/// The count is `wanted` and stays so for a second and a half.
fn stays(count: &AtomicU32, wanted: u32) -> Outcome {
    let from = Instant::now();
    while from.elapsed() < Duration::from_millis(1_500) {
        let seen = count.load(Ordering::Relaxed);
        if seen != wanted && from.elapsed() > Duration::from_millis(200) {
            return Err(format!("{seen} subscribers, not {wanted}"));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok(format!("{wanted} for 1.5 s"))
}
