//! Programs out of the comm core that flood fields marked `*`: each field is held to its bound,
//! its newest still goes, and the gateway wakes at most once a millisecond. The period is ten
//! minutes, so nothing here is sent by it.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_nt4::{SubscribeOptions, TopicEvent, Value};
use orion_nt4_gateway::{Counters, EVERY_MAX_HZ, WAKE_FLOOR};
use orion_scratch::Scratch;

use crate::gateway::{WAIT, connect};

/// How many topics flood, each with one field marked `*`.
const TOPICS: usize = 8;

/// A comm core whose gateway maps `cam<n>.result:v` marked `*` to `/Cam/v<n>`, with a period
/// of ten minutes, in a thread of its own; its gateway's counters on asking.
struct Board {
    socket: PathBuf,
    nt4: std::net::SocketAddr,
    ask: tokio::sync::mpsc::UnboundedSender<mpsc::Sender<Counters>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _dir: Scratch,
}

impl Board {
    fn start() -> Self {
        let dir = Scratch::new("nt4-gw-wake");
        let rules: Vec<String> = (0..TOPICS)
            .map(|n| format!("*cam{n}.result:v=double@/Cam/v{n}"))
            .collect();
        let text = format!(
            "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n\
             nt4.listen = 127.0.0.1:0\nnt4.period_ms = 600000\nnt4.publish = {1}\n",
            dir.display(),
            rules.join(", ")
        );
        let mut source = Source::parse(&text, Vec::new()).expect("source");
        let settings = CommSettings::from_source(&mut source).expect("settings");
        let (ready, started) = mpsc::channel();
        let (ask, mut asked) = tokio::sync::mpsc::unbounded_channel::<mpsc::Sender<Counters>>();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            tokio::task::LocalSet::new().block_on(&runtime, async move {
                let core = CommCore::start(settings)
                    .await
                    .expect("the comm core starts");
                let nt4 = core.nt4().expect("the gateway runs").local_addr();
                ready.send((core.socket().to_owned(), nt4)).expect("ready");
                while let Some(reply) = asked.recv().await {
                    let counters = core.nt4().expect("the gateway runs").counters();
                    let _ = reply.send(counters);
                }
            });
        });
        let (socket, nt4) = started.recv().expect("the board starts");
        Self {
            socket,
            nt4,
            ask,
            thread: Some(thread),
            _dir: dir,
        }
    }

    fn counters(&self) -> Counters {
        let (reply, answer) = mpsc::channel();
        self.ask.send(reply).expect("the board runs");
        answer.recv().expect("counters")
    }
}

impl Drop for Board {
    fn drop(&mut self) {
        let (ask, _) = tokio::sync::mpsc::unbounded_channel();
        drop(std::mem::replace(&mut self.ask, ask));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// What the program is told to do.
enum Do {
    /// Publish `value` on every topic.
    Each(f64),
    /// Publish on every topic in turn, as fast as it can (`None`) or this many a second in
    /// all, for this long; then say how many samples. Sample `n` holds `n`.
    Flood(Option<f64>, Duration, mpsc::Sender<u64>),
}

/// The program: the topics, published as told, pumped while it waits.
fn program(socket: PathBuf, told: mpsc::Receiver<Do>) {
    let orion = Orion::connect(&Address::Local(socket), "camera").expect("connect");
    let names: Vec<String> = (0..TOPICS).map(|n| format!("cam{n}.result")).collect();
    let mut topics: Vec<_> = names
        .iter()
        .map(|name| {
            orion
                .declare(&TopicDecl {
                    name,
                    fields: &fields![v: Float],
                    history: 64,
                    expiry_ms: 0,
                    max_payload: 8,
                    on_subscribe: Default::default(),
                })
                .expect("declare")
        })
        .collect();
    loop {
        let _ = orion.pump(Duration::ZERO);
        match told.recv_timeout(Duration::from_millis(1)) {
            Ok(Do::Each(value)) => {
                for topic in &mut topics {
                    let _ = topic.publish(FieldId(0), SampleTime::now(), &value.to_le_bytes());
                }
            }
            Ok(Do::Flood(rate, during, done)) => {
                let start = Instant::now();
                let mut count = 0_u64;
                while start.elapsed() < during {
                    if let Some(rate) = rate {
                        let due = start + Duration::from_secs_f64(count as f64 / rate);
                        while Instant::now() < due {
                            std::hint::spin_loop();
                        }
                    }
                    count += 1;
                    let value = count as f64;
                    let topic = &mut topics[count as usize % TOPICS];
                    let _ = topic.publish(FieldId(0), SampleTime::now(), &value.to_le_bytes());
                }
                let _ = done.send(count);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// What one run did: samples published, over how long, and the gateway's counts.
struct Run {
    count: u64,
    publishing: f64,
    elapsed: f64,
    counted: Counters,
}

/// Publishes on every topic in turn, at `rate` a second in all or as fast as it can, for half
/// a second, and waits until the newest value of each reaches an NT4 client.
fn flood(rate: Option<f64>) -> Run {
    let board = Board::start();
    let (tell, told) = mpsc::channel();
    let socket = board.socket.clone();
    let camera = std::thread::spawn(move || program(socket, told));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let run = runtime.block_on(async {
        let client = connect(board.nt4, "robot").await;
        let mut seen = client
            .handle()
            .subscribe(
                &["/Cam/"],
                SubscribeOptions {
                    prefix: true,
                    ..SubscribeOptions::default()
                },
            )
            .expect("subscribe");
        let mut last: HashMap<String, f64> = HashMap::new();
        // Waits until `wanted` holds of the newest value of each topic.
        let mut until = async |wanted: &dyn Fn(&HashMap<String, f64>) -> bool, what: &str| {
            let from = Instant::now();
            while !wanted(&last) {
                assert!(from.elapsed() < WAIT, "{what}: not within {WAIT:?}");
                if let Ok(Some(TopicEvent::Value {
                    name,
                    value: Value::Double(v),
                    ..
                })) = tokio::time::timeout(Duration::from_millis(5), seen.next()).await
                {
                    last.insert(name, v);
                }
            }
        };
        // Each topic is sent its first value with nothing but its sample to wake the gateway.
        tell.send(Do::Each(0.5)).expect("told");
        until(
            &|last| last.len() == TOPICS && last.values().all(|v| *v == 0.5),
            "the first values",
        )
        .await;

        let before = board.counters();
        let (done, flooded) = mpsc::channel();
        let start = Instant::now();
        tell.send(Do::Flood(rate, Duration::from_millis(500), done))
            .expect("told");
        let count = flooded.recv().expect("flooded");
        let publishing = start.elapsed().as_secs_f64();
        // The newest of each topic goes once the bound allows it: the last TOPICS values.
        let newest: Vec<f64> = (count + 1 - TOPICS as u64..=count)
            .map(|v| v as f64)
            .collect();
        until(
            &|last| {
                let mut values: Vec<f64> = last.values().copied().collect();
                values.sort_by(f64::total_cmp);
                values == newest
            },
            "the newest values",
        )
        .await;
        let elapsed = start.elapsed().as_secs_f64();
        let after = board.counters();
        let counted = Counters {
            sent: after.sent - before.sent,
            skipped: after.skipped - before.skipped,
            missed: after.missed - before.missed,
            woken: after.woken - before.woken,
            ..Counters::default()
        };
        eprintln!(
            "{count} published in {publishing:.3} s; in {elapsed:.3} s {} sent, {} skipped, \
             {} missed, woken {} times",
            counted.sent, counted.skipped, counted.missed, counted.woken
        );
        Run {
            count,
            publishing,
            elapsed,
            counted,
        }
    });
    drop(tell);
    let _ = camera.join();
    run
}

#[test]
fn programs_that_flood_are_held_to_the_bound_and_the_newest_of_each_still_goes() {
    let run = flood(None);
    let hz = f64::from(EVERY_MAX_HZ);
    let per_topic = run.count as f64 / TOPICS as f64 / run.publishing;
    assert!(
        per_topic > 4.0 * hz,
        "{per_topic:.0} a second a topic is not a flood"
    );
    let bound = TOPICS as f64 * (hz * run.elapsed + hz / 10.0 + 1.0);
    assert!(
        run.counted.sent as f64 <= bound,
        "{} sent in {:.3} s by {TOPICS} topics: over the bound of {bound:.0}",
        run.counted.sent,
        run.elapsed
    );
}

#[test]
fn fields_due_apart_wake_the_gateway_at_most_once_a_millisecond_and_lose_nothing() {
    // Each topic at 200 a second, under the bound, and each due at its own time: 1600 a
    // second in all.
    let run = flood(Some(1600.0));
    let floor = run.elapsed / WAKE_FLOOR.as_secs_f64() + 1.0;
    assert!(
        run.counted.woken as f64 <= floor,
        "woken {} times in {:.3} s: more than once a millisecond",
        run.counted.woken,
        run.elapsed
    );
    assert_eq!(
        (run.counted.sent, run.counted.skipped, run.counted.missed),
        (run.count, 0, 0),
        "under the bound every sample goes"
    );
}
