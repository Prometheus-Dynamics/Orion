//! Each check, and running them in order against one server and one board.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime, Subscriber, TopicDecl};
use orion::{Address, Orion, fields};

use crate::board::Board;
use crate::server::{Reference, WAIT, value};

type Outcome = Result<String, String>;

/// Runs every check; how many failed.
pub(crate) fn run(binary: &str) -> usize {
    let port = match TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()) {
        Ok(addr) => addr.port(),
        Err(error) => return fail("setup", &error.to_string()),
    };
    let mut reference = match Reference::start(binary, port) {
        Ok(reference) => reference,
        Err(why) => return fail("setup", &why),
    };
    if let Err(why) = reference.ok("watch /Ref/") {
        return fail("setup", &why);
    }
    let board = match Board::start(port) {
        Ok(board) => board,
        Err(why) => return fail("setup", &why),
    };
    let local = Address::Local(board.socket.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let out = {
        let (local, stop) = (local.clone(), stop.clone());
        std::thread::spawn(move || publish_out(&local, &stop))
    };
    let orion = match Orion::connect(&local, "reference-check") {
        Ok(orion) => orion,
        Err(error) => return fail("setup", &error.to_string()),
    };
    let mut failed = 0;
    let mut report = |name: &str, outcome: Outcome| match outcome {
        Ok(detail) => println!("PASS {name}: {detail}"),
        Err(why) => {
            failed += 1;
            println!("FAIL {name}: {why}");
        }
    };
    report("types to the server", types_out(&mut reference));
    report("types from the server", types_in(&mut reference, &orion));
    report(
        "every sample at 120/s",
        every_sample(&mut reference, &orion),
    );
    let restarted = restart(reference, binary, port, &orion);
    let mut reference = match restarted {
        Ok((reference, detail)) => {
            report("server restarted", Ok(detail));
            reference
        }
        Err(why) => {
            report("server restarted", Err(why));
            stop.store(true, Ordering::Relaxed);
            return failed;
        }
    };
    report(
        "fragment set and withdrawn",
        fragment(&mut reference, &local),
    );
    stop.store(true, Ordering::Relaxed);
    let _ = out.join();
    drop((orion, board, reference));
    report("a client of the server form", served(binary));
    failed
}

/// The board serves and the reference is its client, subscribed by prefix as ntcore's
/// subscriber to many topics is, with a negative uid: the board's values reach it.
fn served(binary: &str) -> Outcome {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map_err(|error| error.to_string())?
        .port();
    let board = Board::serving(port)?;
    let local = Address::Local(board.socket.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let out = {
        let (local, stop) = (local.clone(), stop.clone());
        std::thread::spawn(move || publish_out(&local, &stop))
    };
    let mut reference =
        Reference::start_with(binary, &["--client", "127.0.0.1", &port.to_string()])?;
    let seen = reference.ok("watch /Ref/").and_then(|()| {
        reference.until("a value of the board's at the client", |line| {
            value(line)
                .filter(|(name, ty, ..)| *name == "/Ref/out/d" && *ty == "double")
                .map(|(.., text)| text.to_owned())
        })
    });
    stop.store(true, Ordering::Relaxed);
    let _ = out.join();
    drop((reference, board));
    seen.map(|text| format!("/Ref/out/d = {text}, subscribed by prefix"))
}

fn fail(name: &str, why: &str) -> usize {
    println!("FAIL {name}: {why}");
    1
}

/// The board's program: `ref.out` every 20 ms, `d` counting up by a quarter.
fn publish_out(local: &Address, stop: &AtomicBool) {
    let Ok(orion) = Orion::connect(local, "ref-out") else {
        return;
    };
    let Ok(mut out) = orion.declare(&TopicDecl {
        name: "ref.out",
        fields: &fields![d: Float, da: FloatArray, s: Text, sa: Text],
        history: 4,
        expiry_ms: 0,
        max_payload: 64,
        on_subscribe: Default::default(),
    }) else {
        return;
    };
    let mut step = 0_u32;
    while !stop.load(Ordering::Relaxed) {
        step += 1;
        let d = f64::from(step) * 0.25;
        let mut da = f64::from(step).to_le_bytes().to_vec();
        da.extend_from_slice(&2.5_f64.to_le_bytes());
        let time = SampleTime::now();
        let _ = out.publish(FieldId(0), time, &d.to_le_bytes());
        let _ = out.publish(FieldId(1), time, &da);
        let _ = out.publish(FieldId(2), time, b"hello");
        let _ = out.publish(FieldId(3), time, br#"["a","b c"]"#);
        let _ = orion.pump(Duration::from_millis(20));
    }
}

/// Each of the four types reaches the server under its type, with its value.
fn types_out(reference: &mut Reference) -> Outcome {
    let want = [
        ("/Ref/out/d", "double"),
        ("/Ref/out/da", "double[]"),
        ("/Ref/out/s", "string"),
        ("/Ref/out/sa", "string[]"),
    ];
    let mut values: Vec<Option<String>> = vec![None; want.len()];
    reference.until("the four values", |line| {
        let (name, ty, _, text) = value(line)?;
        let at = want.iter().position(|(n, _)| *n == name)?;
        if want[at].1 != ty {
            values[at] = Some(format!("type {ty}"));
        } else if values[at].is_none() {
            values[at] = Some(text.to_owned());
        }
        values.iter().all(Option::is_some).then_some(())
    })?;
    let got: Vec<String> = values.into_iter().flatten().collect();
    let da_ok = got[1].ends_with("|2.5");
    if !(got[0].parse::<f64>().is_ok() && da_ok && got[2] == "hello" && got[3] == "a|b c") {
        return Err(format!("values {got:?}"));
    }
    Ok(format!(
        "double {}, double[] {}, string {}, string[] {}",
        got[0], got[1], got[2], got[3]
    ))
}

/// The board's newest sample of `field` of `topic` once `want` takes it: its payload, and
/// its age when read.
fn on_board(
    orion: &Orion,
    topic: &mut Subscriber,
    field: u16,
    mut want: impl FnMut(&[u8]) -> bool,
) -> Result<(Vec<u8>, i128), String> {
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        orion
            .pump(Duration::from_millis(2))
            .map_err(|e| e.to_string())?;
        if let Some(sample) = topic.latest(FieldId(field))
            && want(sample.payload)
        {
            let age = i128::from(SampleTime::now().as_nanos()) - i128::from(sample.time.as_nanos());
            return Ok((sample.payload.to_vec(), age));
        }
    }
    Err(format!("field {field}: the value never reached the board"))
}

/// Each of the four types set on the server reaches the board as its field, and a value keeps
/// the time it was set.
fn types_in(reference: &mut Reference, orion: &Orion) -> Outcome {
    let mut topic = orion.subscribe("ref.in").map_err(|e| e.to_string())?;
    for command in [
        "set /Ref/in/d double 3.5",
        "set /Ref/in/da double[] 4|5.5",
        "set /Ref/in/s string world",
        "set /Ref/in/sa string[] x|y z",
    ] {
        reference.send(command)?;
    }
    let f64s = |values: &[f64]| {
        values
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<u8>>()
    };
    on_board(orion, &mut topic, 0, |p| p == 3.5_f64.to_le_bytes())?;
    on_board(orion, &mut topic, 1, |p| p == f64s(&[4.0, 5.5]))?;
    on_board(orion, &mut topic, 2, |p| p == b"world")?;
    let (sa, _) = on_board(orion, &mut topic, 3, |p| p == br#"["x","y z"]"#)?;
    // Set 50 ms ago on the server's clock: 50 ms old here, at least. The board needs the
    // server's clock first: values are stamped when taken until it has it.
    let deadline = Instant::now() + WAIT;
    let mut n = 0;
    let age = loop {
        n += 1;
        let stamp = reference.now_us()? - 50_000;
        let value = 100.0 + f64::from(n);
        let sent = Instant::now();
        reference.send(&format!("setat {stamp} /Ref/in/d double {value}"))?;
        let (_, age) = on_board(orion, &mut topic, 0, |p| p == value.to_le_bytes())?;
        let took = sent.elapsed();
        if age >= 45_000_000 || Instant::now() > deadline {
            break (age, took);
        }
    };
    let (age, _) = age;
    // How long a value set on the server takes to be read here, 20 times.
    let mut took = Vec::new();
    for n in 0..20 {
        let value = 1000.0 + f64::from(n);
        let sent = Instant::now();
        reference.send(&format!("set /Ref/in/d double {value}"))?;
        on_board(orion, &mut topic, 0, |p| p == value.to_le_bytes())?;
        took.push(sent.elapsed());
        std::thread::sleep(Duration::from_millis(7));
    }
    took.sort_unstable();
    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    // A server sends what is subscribed to at the subscription's `periodic`: 100 ms unless the
    // board asks for less.
    if took[10] > Duration::from_millis(50) {
        return Err(format!(
            "a value set on the server is read here {:.1} ms later (p50 of 20)",
            ms(took[10])
        ));
    }
    if age < 45_000_000 {
        return Err(format!(
            "a value set 50 ms ago is {age} ns old on the board"
        ));
    }
    Ok(format!(
        "double, double[], string, string[] {}; one set 50 ms ago is {:.1} ms old here; \
         set to read here p50 {:.1} ms, max {:.1} ms (20)",
        String::from_utf8_lossy(&sa),
        age as f64 / 1e6,
        ms(took[10]),
        ms(took[19])
    ))
}

/// 240 samples of a field marked `*` at 120 a second: every one reaches the server, in order,
/// each stamped with its sample time on the server's clock.
fn every_sample(reference: &mut Reference, orion: &Orion) -> Outcome {
    let mut burst = orion
        .declare(&TopicDecl {
            name: "ref.burst",
            fields: &fields![n: Float],
            history: 64,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .map_err(|e| e.to_string())?;
    // Seen once on the server first, so that the burst is not its first value.
    burst
        .publish(FieldId(0), SampleTime::now(), &0.0_f64.to_le_bytes())
        .map_err(|e| e.to_string())?;
    reference.until("the burst topic", |line| {
        value(line)
            .filter(|(name, ..)| *name == "/Ref/burst")
            .map(|_| ())
    })?;
    // The server's clock less the board's, as measured from here.
    let before = SampleTime::now().as_nanos() as i64 / 1_000;
    let server = reference.now_us()?;
    let after = SampleTime::now().as_nanos() as i64 / 1_000;
    let offset = server - (before + after) / 2;
    let count = 240_u32;
    let mut sampled = Vec::with_capacity(count as usize);
    let start = Instant::now();
    for n in 1..=count {
        let due = start + Duration::from_secs_f64(f64::from(n - 1) / 120.0);
        while Instant::now() < due {
            let _ = orion.pump(Duration::from_millis(1));
        }
        let time = SampleTime::now();
        sampled.push(time.as_nanos() as i64 / 1_000);
        burst
            .publish(FieldId(0), time, &f64::from(n).to_le_bytes())
            .map_err(|e| e.to_string())?;
    }
    let mut seen: Vec<(u32, i64)> = Vec::new();
    let waited = reference.until("every burst sample", |line| {
        let (name, _, time, text) = value(line)?;
        if name != "/Ref/burst" {
            return None;
        }
        let n = text.parse::<f64>().ok()? as u32;
        if n > 0 {
            seen.push((n, time));
        }
        (n == count).then_some(())
    });
    let numbers: Vec<u32> = seen.iter().map(|(n, _)| *n).collect();
    let all: Vec<u32> = (1..=count).collect();
    if numbers != all {
        let missing = all.iter().filter(|n| !numbers.contains(n)).count();
        return Err(format!(
            "{} of {count} arrived ({missing} missing, in order: {}){}",
            numbers.len(),
            numbers.windows(2).all(|w| w[0] < w[1]),
            waited.err().map(|w| format!("; {w}")).unwrap_or_default()
        ));
    }
    let lead: Vec<i64> = seen
        .iter()
        .map(|(n, time)| time - sampled[*n as usize - 1] - offset)
        .collect();
    let (low, high) = (lead.iter().min().copied(), lead.iter().max().copied());
    let (Some(low), Some(high)) = (low, high) else {
        return Err("no times".to_owned());
    };
    if low.abs() > 5_000 || high.abs() > 5_000 {
        return Err(format!(
            "stamped {low}..{high} us from each sample's time on the server's clock"
        ));
    }
    Ok(format!(
        "{count} of {count} in order; each stamped {low}..{high} us from its sample time on the server's clock"
    ))
}

/// The server goes away and a new one comes on the same port: the board joins it, announces
/// its topics again, its values resume, and values set there reach the board.
fn restart(
    reference: Reference,
    binary: &str,
    port: u16,
    orion: &Orion,
) -> Result<(Reference, String), String> {
    reference.kill();
    let gone = Instant::now();
    let mut reference = Reference::start(binary, port)?;
    reference.ok("watch /Ref/")?;
    let mut first = None;
    let mut last = None;
    reference.until("values again", |line| {
        if let Some(name) = line.strip_prefix("ann ")
            && name.starts_with("/Ref/out/d ")
        {
            first.get_or_insert(gone.elapsed());
        }
        let (name, _, _, text) = value(line)?;
        if name != "/Ref/out/d" {
            return None;
        }
        let d: f64 = text.parse().ok()?;
        match last {
            Some(before) if d > before => Some(()),
            _ => {
                last = Some(d);
                None
            }
        }
    })?;
    let announced = first.ok_or("values came with no announcement")?;
    let mut topic = orion.subscribe("ref.in").map_err(|e| e.to_string())?;
    reference.send("set /Ref/in/s string again")?;
    on_board(orion, &mut topic, 2, |p| p == b"again")?;
    Ok((
        reference,
        format!(
            "announced again {:.0} ms after the old server went; values resume both ways",
            announced.as_secs_f64() * 1e3
        ),
    ))
}

/// A program's fragment: its field is announced and sent while it is set, withdrawn when it
/// is withdrawn, and the board's own topics stay announced throughout.
fn fragment(reference: &mut Reference, local: &Address) -> Outcome {
    let addon = Orion::connect(local, "addon-ref").map_err(|e| e.to_string())?;
    let mut frag = addon
        .declare(&TopicDecl {
            name: "ref.frag",
            fields: &fields![f: Float],
            history: 4,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .map_err(|e| e.to_string())?;
    frag.publish(FieldId(0), SampleTime::now(), &9.5_f64.to_le_bytes())
        .map_err(|e| e.to_string())?;
    let rule = "ref.frag:f=double@/Ref/frag";
    let now = addon
        .set_nt4_fragment("addon-ref", &[rule], &[])
        .map_err(|e| e.to_string())?;
    if now.state != "active" {
        return Err(format!("{} ({})", now.state, now.reason));
    }
    let mut churn = Vec::new();
    let mut watch = |line: &str| {
        if let Some(name) = line.strip_prefix("unann ")
            && name.starts_with("/Ref/out/")
        {
            churn.push(name.to_owned());
        }
    };
    reference.until("the fragment's value", |line| {
        watch(line);
        value(line)
            .filter(|(name, ty, _, text)| *name == "/Ref/frag" && *ty == "double" && *text == "9.5")
            .map(|_| ())
    })?;
    let gone = addon
        .set_nt4_fragment("addon-ref", &[], &[])
        .map_err(|e| e.to_string())?;
    if gone.state != "removed" {
        return Err(format!("withdrawn: {} ({})", gone.state, gone.reason));
    }
    reference.until("the fragment's topic withdrawn", |line| {
        watch(line);
        (line == "unann /Ref/frag").then_some(())
    })?;
    // The board's own values keep coming after it.
    reference.until("the board's values after", |line| {
        watch(line);
        value(line)
            .filter(|(name, ..)| *name == "/Ref/out/d")
            .map(|_| ())
    })?;
    if !churn.is_empty() {
        return Err(format!("the board's topics were withdrawn: {churn:?}"));
    }
    Ok(
        "announced and sent while set, withdrawn when withdrawn; the board's topics untouched"
            .to_owned(),
    )
}
