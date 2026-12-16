//! The gateway in server form, with the reference as its client: each way a client of a
//! robot's server subscribes, on a connection of its own.
//!
//! - by prefix, as ntcore's subscriber to many topics, which carries a negative uid;
//! - to everything, the empty prefix, as a dashboard showing every topic does;
//! - to announcements only under a prefix, beside one topic's values in the same client, as
//!   a dashboard listing topics and showing a few does: the rest send no values;
//! - several subscriptions in one client, one to a topic and one by prefix;
//! - a topic unsubscribed and subscribed again, as a dashboard closing and opening a view.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use orion::Address;

use crate::board::Board;
use crate::checks::{Outcome, publish_out};
use crate::server::{Reference, value};

/// What the board sends: `d` and `s` of `ref.out`, every 20 ms, to NT4 at the period.
const D: &str = "/Ref/out/d";
const S: &str = "/Ref/out/s";

/// One way a client subscribes, and what it saw.
type Shape = fn(&mut Reference) -> Outcome;

/// Each shape, named, with how it went.
pub(crate) fn run(binary: &str) -> Vec<(&'static str, Outcome)> {
    let port = match TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()) {
        Ok(addr) => addr.port(),
        Err(error) => return vec![("server form", Err(error.to_string()))],
    };
    let board = match Board::serving(port) {
        Ok(board) => board,
        Err(why) => return vec![("server form", Err(why))],
    };
    let local = Address::Local(board.socket.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let out = {
        let (local, stop) = (local.clone(), stop.clone());
        std::thread::spawn(move || publish_out(&local, &stop))
    };
    let client = || Reference::start_with(binary, &["--client", "127.0.0.1", &port.to_string()]);
    let shapes: [(&'static str, Shape); 5] = [
        ("a client of the server form, by prefix", prefix),
        ("a client subscribed to everything", everything),
        ("a client subscribed to topics only", topics_only),
        ("a client with several subscriptions", several),
        ("a client that unsubscribes and subscribes again", again),
    ];
    let done = shapes
        .into_iter()
        .map(|(name, shape)| {
            (
                name,
                client().and_then(|mut reference| shape(&mut reference)),
            )
        })
        .collect();
    stop.store(true, Ordering::Relaxed);
    let _ = out.join();
    drop(board);
    done
}

/// The next value of `name`, as text.
fn next(reference: &mut Reference, name: &str) -> Result<String, String> {
    reference.until(&format!("a value of {name}"), |line| {
        value(line)
            .filter(|(seen, ..)| *seen == name)
            .map(|(.., text)| text.to_owned())
    })
}

fn prefix(reference: &mut Reference) -> Outcome {
    reference.ok("watch /Ref/")?;
    next(reference, D).map(|text| format!("{D} = {text}"))
}

fn everything(reference: &mut Reference) -> Outcome {
    reference.ok("watchall")?;
    let (d, s) = (next(reference, D)?, next(reference, S)?);
    Ok(format!("{D} = {d}, {S} = {s}"))
}

/// Announced under the prefix, and the topic subscribed for values in the same client goes:
/// over the periods it takes for five of those, not one value of the other.
fn topics_only(reference: &mut Reference) -> Outcome {
    reference.ok("watchtopics /Ref/")?;
    reference.until(&format!("{D} announced"), |line| {
        (line.strip_prefix("ann ")?.split(' ').next()? == D).then_some(())
    })?;
    reference.ok(&format!("watchtopic {S}"))?;
    let (mut values, mut stray) = (0, 0);
    reference.until(&format!("five values of {S}"), |line| {
        match value(line) {
            Some((name, ..)) if name == S => values += 1,
            Some(_) => stray += 1,
            None => {}
        }
        (values == 5).then_some(())
    })?;
    if stray > 0 {
        return Err(format!(
            "{stray} values sent to a subscription to topics only"
        ));
    }
    Ok(format!("{D} announced, no values; 5 of {S}"))
}

/// Both keep coming: a subscription sends its topic's value now, so one of each would not
/// show that the second left the first in place.
fn several(reference: &mut Reference) -> Outcome {
    reference.ok(&format!("watchtopic {D}"))?;
    reference.ok(&format!("watch {S}"))?;
    let (mut d, mut s) = (0, 0);
    reference.until("three values of each", |line| {
        match value(line) {
            Some((name, ..)) if name == D => d += 1,
            Some((name, ..)) if name == S => s += 1,
            _ => {}
        }
        (d >= 3 && s >= 3).then_some(())
    })?;
    Ok(format!("{D} by topic and {S} by prefix, 3 of each"))
}

fn again(reference: &mut Reference) -> Outcome {
    reference.ok(&format!("watchtopic {D}"))?;
    next(reference, D)?;
    reference.ok("unwatch 0")?;
    reference.ok(&format!("watchtopic {S}"))?;
    next(reference, S)?;
    reference.ok(&format!("watchtopic {D}"))?;
    next(reference, D)?;
    // Past the value the subscription sends at once: the period's values come again.
    next(reference, D)?;
    let text = next(reference, D)?;
    Ok(format!("{D} = {text} once more, on the period"))
}
