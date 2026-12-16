//! How many of a field's samples reach an NT4 server through the client form, and how late.
//!
//! One process: an NT4 server, a comm core that joins it, and a program that publishes one
//! field at a steady rate with each sample stamped when it is published. The server counts every
//! value it is sent for the mapped topic and how long after its sample time it arrived.
//!
//! ```text
//! nt4-rate <directory> <rate Hz> <seconds> <period ms> [<rule prefix>]
//! ```
//!
//! Or, to count what a real board sends: an NT4 server only, on `<address>`, counting every
//! value of `<NT4 topic>` for `<seconds>` (point the board's `nt4.server` at it):
//!
//! ```text
//! nt4-rate listen <address> <NT4 topic> <seconds>
//! ```
//!
//! The rule is `<prefix>rate.src:v=double@/rate/v`. The line printed at the end gives the
//! samples published, the values that arrived (each value is the sample's number, so repeats
//! and gaps are counted), the latency from sample time to arrival, and the CPU time the comm
//! core's thread used.
//!
//! `ORION_NT4_RATE_CAMERAS=<n>` publishes `n` topics at the rate each, as `n` cameras would, spread
//! evenly over each step: the second is `rate.src2:v` to `/rate/v2`, and so on. Counts and
//! latency are over all of them.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_nt4::{Server, ServerConfig, ServerEvent, Value};
use tokio::sync::broadcast::error::RecvError;

/// What the server saw: each camera's values, in the order they came.
#[derive(Default)]
struct Seen {
    values: Vec<Vec<u64>>,
    latency_us: Vec<(u64, i64)>,
    lagged: u64,
}

/// The `n`th camera's topic and NT4 name, from 0.
fn camera(n: usize) -> (String, String) {
    match n {
        0 => ("rate.src".to_owned(), "/rate/v".to_owned()),
        n => (format!("rate.src{}", n + 1), format!("/rate/v{}", n + 1)),
    }
}

#[cfg(unix)]
fn thread_cpu() -> Duration {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

/// Not measured off Unix.
#[cfg(not(unix))]
fn thread_cpu() -> Duration {
    Duration::ZERO
}

fn percentile(sorted: &[i64], at: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let index = ((sorted.len() - 1) as f64 * at).round() as usize;
    sorted[index] as f64 / 1000.0
}

/// The server alone: values of `topic` per second and their age on arrival, once a second.
fn listen(address: &str, topic: &str, seconds: f64) -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let config = ServerConfig {
            bind: address.parse()?,
            emit_local_values: false,
            ..ServerConfig::default()
        };
        let server = Server::start(config).await?;
        let host = server.handle();
        let mut events = host.events();
        println!("listening on {}", server.local_addr());
        let end = tokio::time::Instant::now() + Duration::from_secs_f64(seconds);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let (mut count, mut total, mut lagged) = (0_u64, 0_u64, 0_u64);
        let mut ages: Vec<i64> = Vec::new();
        let mut all: Vec<i64> = Vec::new();
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(end) => break,
                _ = tick.tick() => {
                    ages.sort_unstable();
                    if count > 0 {
                        println!("values/s={count} age_ms p50={:.2} max={:.2}", percentile(&ages, 0.5), percentile(&ages, 1.0));
                    }
                    all.append(&mut ages);
                    count = 0;
                }
                event = events.recv() => match event {
                    Ok(ServerEvent::ValueChanged { name, timestamp_us, client: Some(_), .. }) if name == topic => {
                        count += 1;
                        total += 1;
                        ages.push(host.now_us() - timestamp_us);
                    }
                    Ok(_) => {}
                    Err(RecvError::Lagged(missed)) => lagged += missed,
                    Err(RecvError::Closed) => break,
                },
            }
        }
        all.sort_unstable();
        println!(
            "total={total} per_s={:.1} age_ms p50={:.2} p90={:.2} p99={:.2} max={:.2} lagged={lagged}",
            total as f64 / seconds,
            percentile(&all, 0.5),
            percentile(&all, 0.9),
            percentile(&all, 0.99),
            percentile(&all, 1.0),
        );
        Ok(())
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [mode, address, topic, seconds] = args.as_slice()
        && mode == "listen"
    {
        return listen(address, topic, seconds.parse()?);
    }
    let usage = "usage: nt4-rate <directory> <rate Hz> <seconds> <period ms> [<rule prefix>]";
    let [dir, rate, seconds, period, rest @ ..] = args.as_slice() else {
        return Err(usage.into());
    };
    let rate: f64 = rate.parse()?;
    let seconds: f64 = seconds.parse()?;
    let period: u64 = period.parse()?;
    let prefix = rest.first().map_or("", String::as_str);
    let cameras: usize = std::env::var("ORION_NT4_RATE_CAMERAS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1)
        .max(1);
    let names: Vec<String> = (0..cameras).map(|n| camera(n).1).collect();

    // The NT4 server, in a thread of its own, counting what it is sent.
    let (addr_tx, addr_rx) = mpsc::channel();
    let (seen_tx, seen_rx) = mpsc::channel::<Seen>();
    let (stop_server, server_stopped) = tokio::sync::oneshot::channel::<()>();
    let server = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async move {
            let config = ServerConfig {
                bind: "127.0.0.1:0".parse().expect("addr"),
                emit_local_values: false,
                ..ServerConfig::default()
            };
            let server = Server::start(config).await.expect("the server starts");
            let host = server.handle();
            let mut events = host.events();
            addr_tx.send(server.local_addr()).expect("addr");
            let mut seen = Seen {
                values: vec![Vec::new(); names.len()],
                ..Seen::default()
            };
            let mut stopped = server_stopped;
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    event = events.recv() => match event {
                        Ok(ServerEvent::ValueChanged { name, value: Value::Double(v), timestamp_us, client: Some(_) }) => {
                            if let Some(at) = names.iter().position(|n| *n == name) {
                                seen.values[at].push(v as u64);
                                seen.latency_us.push((v as u64, host.now_us() - timestamp_us));
                            }
                        }
                        Ok(_) => {}
                        Err(RecvError::Lagged(missed)) => seen.lagged += missed,
                        Err(RecvError::Closed) => break,
                    },
                }
            }
            seen_tx.send(seen).expect("seen");
        });
    });
    let port = addr_rx.recv()?.port();

    // The comm core, joining it.
    let rules: Vec<String> = (0..cameras)
        .map(|n| {
            let (topic, nt) = camera(n);
            format!("{prefix}{topic}:v=double@{nt}")
        })
        .collect();
    let text = format!(
        "node.name = board\nsocket = {dir}/orion.sock\nstate.dir = {dir}/state\n\
         nt4.server = 127.0.0.1:{port}\nnt4.name = rate\nnt4.period_ms = {period}\n\
         nt4.publish = {}\n",
        rules.join(", ")
    );
    let settings = CommSettings::from_source(&mut Source::parse(&text, Vec::new())?)?;
    let (ready, started) = mpsc::channel();
    let (stop_core, core_stopped) = tokio::sync::oneshot::channel::<()>();
    // Asks the comm core's thread for its CPU time so far.
    let (ask_cpu, mut cpu_asked) = tokio::sync::mpsc::unbounded_channel::<mpsc::Sender<Duration>>();
    let core = std::thread::Builder::new()
        .name("comm-core".to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            tokio::task::LocalSet::new().block_on(&runtime, async move {
                let core = CommCore::start(settings)
                    .await
                    .expect("the comm core starts");
                ready.send(core.socket().to_owned()).expect("ready");
                let mut stopped = core_stopped;
                loop {
                    tokio::select! {
                        _ = &mut stopped => break,
                        Some(reply) = cpu_asked.recv() => { let _ = reply.send(thread_cpu()); }
                    }
                }
                drop(core);
            });
        })?;
    let socket = started.recv()?;

    let orion = Orion::connect(&Address::Local(socket), "rate")?;
    let topics: Vec<String> = (0..cameras).map(|n| camera(n).0).collect();
    let mut sources = Vec::new();
    for name in &topics {
        sources.push(orion.declare(&TopicDecl {
            name,
            fields: &fields![v: Float],
            history: 64,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })?);
    }
    // Until the server has the topic: the first values go out once the gateway has joined.
    let joined = Instant::now();
    let mut warm = 0_u64;
    while joined.elapsed() < Duration::from_secs(2) {
        warm += 1;
        for source in &mut sources {
            source.publish(FieldId(0), SampleTime::now(), &0.0_f64.to_le_bytes())?;
        }
        orion.pump(Duration::from_millis(20))?;
    }
    let _ = warm;

    // The run: sample n carries the value n, from 1.
    let core_cpu = || -> Result<Duration, Box<dyn std::error::Error>> {
        let (reply, answer) = mpsc::channel();
        ask_cpu.send(reply).map_err(|_| "the comm core is gone")?;
        Ok(answer.recv()?)
    };
    let cpu_before = core_cpu()?;
    let step = Duration::from_secs_f64(1.0 / rate);
    let count = (rate * seconds) as u64;
    let start = Instant::now();
    for n in 1..=count {
        for (at, source) in sources.iter_mut().enumerate() {
            let due = start + step * (n as u32) + step * at as u32 / cameras as u32;
            let now = Instant::now();
            if due > now {
                std::thread::sleep(due - now);
            }
            source.publish(FieldId(0), SampleTime::now(), &(n as f64).to_le_bytes())?;
            orion.pump(Duration::ZERO)?;
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    // Let the last values through.
    std::thread::sleep(Duration::from_millis(period * 3 + 100));

    let cpu = core_cpu()? - cpu_before;
    drop(stop_core);
    let _ = core.join();
    drop(stop_server);
    let mut seen = seen_rx.recv()?;
    let _ = server.join();

    let (mut arrived, mut unique, mut in_order) = (0, 0, true);
    for values in &seen.values {
        let run: Vec<u64> = values.iter().copied().filter(|&v| v >= 1).collect();
        let mut distinct = run.clone();
        distinct.sort_unstable();
        distinct.dedup();
        in_order &= run.windows(2).all(|pair| pair[0] < pair[1]);
        arrived += run.len();
        unique += distinct.len();
    }
    let count = count * cameras as u64;
    let mut latency: Vec<i64> = seen
        .latency_us
        .iter()
        .filter(|(v, _)| *v >= 1)
        .map(|(_, l)| *l)
        .collect();
    latency.sort_unstable();
    println!(
        "prefix={prefix:?} cameras={cameras} period_ms={period} rate_hz={rate} published={count} in {elapsed:.2}s \
         arrived={} unique={} in_order={in_order} arrived_per_s={:.1} \
         latency_ms p50={:.2} p90={:.2} p99={:.2} max={:.2} lagged={} core_cpu_ms={:.1}",
        arrived,
        unique,
        unique as f64 / elapsed,
        percentile(&latency, 0.5),
        percentile(&latency, 0.9),
        percentile(&latency, 0.99),
        latency.last().map_or(f64::NAN, |&l| l as f64 / 1000.0),
        seen.lagged,
        cpu.as_secs_f64() * 1000.0,
    );
    seen.values.clear();
    Ok(())
}
