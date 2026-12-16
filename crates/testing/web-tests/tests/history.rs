//! The web client asks for a topic's history in a headless browser against a comm core: by
//! time, by count and after a cursor, with samples at one time split across the cursor, the
//! cursor carried across a reconnect, a cursor from another boot, and a board too old to be
//! asked. If no browser is installed the test says so and passes.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_scratch::Scratch;
use orion_stubs::Board;
use orion_usable::Bound;
use orion_web_tests::browser::browse;
use orion_web_tests::page::{UNTIL, Waiting};

fn client_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../web/client")
}

/// The page: each ask in turn, and a report of what each one got. A sample is written as its
/// value, then `h` if it came from history and `t` if it was marked truncated.
fn page(ws: std::net::SocketAddr) -> String {
    format!(
        r#"<!doctype html><meta charset="utf-8"><title>orion web client history</title>
<script type="module">
const report = (what) => fetch("/done?" + what).catch(() => {{}});
{until}
const value = (sample) => Number(new DataView(sample.payload.buffer, sample.payload.byteOffset).getBigInt64(0, true));
const write = (sample) => value(sample) + (sample.history ? "h" : "") + (sample.truncated ? "t" : "");
// The board publishes one more, now, and has when this resolves.
const publish = (n) => fetch("/publish?" + n);
// A subscriber's samples: those of `litres` into `got`, the marks of `end` into `ended`.
const into = (got, ended) => (sample) => (sample.field === 1 ? ended.push(value(sample)) : got.push(write(sample)));
// Reads `n` samples, then has the board publish a mark of its own on the topic's `end` field
// and waits for it: it comes after all the board sent before it, so what came before it is
// all there is, and one too many is seen. Earlier marks, sent again as history, are not it.
let marks = 0;
const read = async (got, ended, n) => {{
  const mark = ++marks;
  await until(n + " samples", () => got.length >= n);
  await fetch("/end?" + mark);
  await until("the mark " + mark, () => ended.includes(mark));
  return got.join(",");
}};
const ws = "ws://{ws}/orion";
try {{
  // Imported here, so that a client without these says so rather than never loading.
  const {{ Orion, TooOld, HISTORY_LEVEL }} = await import("/orion.js");
  if (HISTORY_LEVEL === undefined || TooOld === undefined) throw new Error("a client without history");
  const orion = await Orion.connect(ws, "page");

  // The last thirty seconds: the minute-old one passed over, and the nine published now, when
  // the page is there to ask, however long it took to come. The cursor is kept as it was when
  // two of the three at one time had been read. Then one published since.
  const within = [];
  const withinEnded = [];
  let cursor = null;
  let level = null;
  await fetch("/now");
  level = await orion.subscribe("tank.level", (sample) => {{
    into(within, withinEnded)(sample);
    if (sample.field === 0 && value(sample) === 7) cursor = level.cursor();
  }}, {{ withinMs: 30000 }});
  await until("nine from the last thirty seconds", () => within.length >= 9);
  await publish(10);
  const first = await read(within, withinEnded, 10);
  level.close();
  orion.close();

  // A page that starts again carries on from its cursor: the third of the three and after,
  // from history; then one published since. Nothing twice, nothing missing.
  const again = await Orion.connect(ws, "page");
  const after = [];
  const afterEnded = [];
  const carried = await again.subscribe("tank.level", into(after, afterEnded), {{ after: cursor }});
  await until("three after the cursor", () => after.length >= 3);
  await publish(11);
  const second = await read(after, afterEnded, 4);
  carried.close();

  // A cursor from another boot of the board: everything kept, the first marked truncated.
  const other = [];
  const otherEnded = [];
  const foreign = await again.subscribe("tank.level", into(other, otherEnded),
    {{ after: {{ ...cursor, boot: cursor.boot ^ 1n }} }});
  const third = await read(other, otherEnded, 12);
  foreign.close();

  // A count: the newest of the field, as many as asked.
  const newest = [];
  const newestEnded = [];
  const counted = await again.subscribe("tank.level", into(newest, newestEnded), {{ count: 3 }});
  const fourth = await read(newest, newestEnded, 3);
  counted.close();

  // A board too old to know history is not asked; a subscriber that asks for none still is.
  const readLevel = again.level;
  again.level = HISTORY_LEVEL - 1;
  let older = "asked";
  try {{
    await again.subscribe("tank.level", () => {{}}, {{ count: 1 }});
  }} catch (error) {{
    older = error instanceof TooOld ? "TooOld:" + error.level + ":" + error.needed : "other:" + error;
  }}
  const plain = await again.subscribe("tank.level", () => {{}});
  plain.close();
  again.close();

  await report([
    "level=" + readLevel,
    "within=" + first,
    "cursor=" + cursor.time + ":" + cursor.n + ":" + (cursor.boot !== 0n),
    "after=" + second,
    "foreign=" + third,
    "count=" + fourth,
    "older=" + older,
  ].join("&"));
}} catch (error) {{
  report("error=" + encodeURIComponent(String(error && error.stack ? error.stack : error)));
}}
</script>"#,
        until = UNTIL
    )
}

/// What the page has the board publish.
enum Ask {
    /// The nine the page's first subscription is to get.
    Now,
    /// One value.
    One(FieldId, i64),
}

impl Ask {
    /// What the page asks at `path`, if it asks that something be published.
    fn at(path: &str) -> Option<Self> {
        if path == "/now" {
            return Some(Self::Now);
        }
        let (field, value) = path
            .strip_prefix("/publish?")
            .map(|value| (FieldId(0), value))
            .or_else(|| path.strip_prefix("/end?").map(|mark| (FieldId(1), mark)))?;
        Some(Self::One(field, value.parse().ok()?))
    }
}

/// Serves the page and the client it imports, takes the page's report, and has the board
/// publish when the page asks, answering once it has.
fn serve(
    listener: TcpListener,
    page: String,
    client: String,
    report: mpsc::Sender<String>,
    waiting: Waiting,
    publish: mpsc::Sender<(Ask, mpsc::Sender<()>)>,
) {
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut first = String::new();
            let _ = reader.read_line(&mut first);
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap_or(0) != 0 && line != "\r\n" {
                line.clear();
            }
            let path = first.split(' ').nth(1).unwrap_or("/").to_owned();
            let (kind, body) = if let Some(query) = path.strip_prefix("/done?") {
                let _ = report.send(query.to_owned());
                ("text/plain", String::from("ok"))
            } else if let Some(ask) = Ask::at(&path) {
                let (done, published) = mpsc::channel();
                let _ = publish.send((ask, done));
                // Answered once published; an error at once if the sensor has gone. No bound
                // of the clock's: the test's, on usable time, is the ceiling.
                let _ = published.recv();
                ("text/plain", String::from("ok"))
            } else if waiting.heard(&path) {
                ("text/plain", String::from("ok"))
            } else if path == "/orion.js" {
                ("text/javascript", client.clone())
            } else if path == "/" {
                ("text/html", page.clone())
            } else {
                ("text/plain", String::new())
            };
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
}

#[test]
fn the_web_client_asks_for_history_by_time_count_and_cursor_in_a_browser() {
    let board = Board::start("web-history");
    let socket = board.socket().to_owned();

    // A sensor on the board: a minute-old 0. Then, when the page asks, 1 to 5 now, 6, 7 and 8
    // at one time and 9 a microsecond later, and after that what else the page asks for.
    let (ready, is_ready) = mpsc::channel();
    let (publish, to_publish) = mpsc::channel::<(Ask, mpsc::Sender<()>)>();
    let (tied, tie_is) = mpsc::channel();
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = stop.clone();
    let sensor = std::thread::spawn(move || {
        let orion = Orion::connect(&Address::Local(socket), "sensor").expect("connect");
        let mut level = orion
            .declare(&TopicDecl {
                name: "tank.level",
                // `end` carries the page's marks: after them, nothing more is coming.
                fields: &fields![litres: Int "l", end: Int],
                history: 64,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare");
        let mut put = |field: FieldId, value: i64, time: SampleTime| {
            level
                .publish(field, time, &value.to_le_bytes())
                .expect("publish");
        };
        put(
            FieldId(0),
            0,
            SampleTime::from_nanos(SampleTime::now().as_nanos() - 60_000_000_000),
        );
        ready.send(()).expect("ready");
        while !stopping.load(Ordering::Relaxed) {
            if let Ok((ask, done)) = to_publish.try_recv() {
                match ask {
                    Ask::Now => {
                        for value in 1..=5 {
                            put(FieldId(0), value, SampleTime::now());
                        }
                        let tie = SampleTime::now().as_nanos() + 1;
                        for value in 6..=8 {
                            put(FieldId(0), value, SampleTime::from_nanos(tie));
                        }
                        put(FieldId(0), 9, SampleTime::from_nanos(tie + 1000));
                        let _ = tied.send(tie);
                    }
                    Ask::One(field, value) => put(field, value, SampleTime::now()),
                }
                let _ = done.send(());
            }
            // Not a sleep: a program that goes quiet on its session is taken for dead.
            orion.pump(Duration::from_millis(20)).expect("pump");
        }
    });
    // Ten seconds the test could use, not of the clock (orion-usable).
    Bound::new(Duration::from_secs(10))
        .recv(&is_ready)
        .unwrap_or_else(|over| panic!("the sensor did not publish: {over}"));

    let http = TcpListener::bind("127.0.0.1:0").expect("listen");
    let url = format!("http://{}/", http.local_addr().expect("addr"));
    let client = std::fs::read_to_string(client_dir().join("dist/orion.js")).expect("the client");
    let (report, reported) = mpsc::channel();
    let waiting = Waiting::default();
    serve(
        http,
        page(board.websocket()),
        client,
        report,
        waiting.clone(),
        publish,
    );

    let profile = Scratch::new("web-history");
    let Some(mut browser) = browse(&url, &profile) else {
        println!("no browser is installed: the web client was not run");
        return;
    };
    // Ninety seconds the test could use, not of the clock (orion-usable).
    let result = Bound::new(Duration::from_secs(90)).recv(&reported);
    assert!(browser.end(), "a process of the browser outlived it");
    let result =
        result.unwrap_or_else(|over| panic!("the page did not report: {over}; {}", waiting.said()));
    println!("the page reported: {result}");
    let tie = tie_is.recv().expect("the page asked for the nine");

    let history = |values: std::ops::RangeInclusive<i64>| {
        values
            .map(|value| format!("{value}h"))
            .collect::<Vec<_>>()
            .join(",")
    };
    assert_eq!(
        result,
        [
            format!("level={}", orion_wire::INTERFACE_LEVEL),
            format!("within={},10", history(1..=9)),
            format!("cursor={tie}:2:true"),
            format!("after={},11", history(8..=10)),
            format!("foreign=0ht,{}", history(1..=11)),
            format!("count={}", history(9..=11)),
            "older=TooOld:7:8".to_owned(),
        ]
        .join("&"),
        "{result}"
    );
    stop.store(true, Ordering::Relaxed);
    sensor.join().expect("the sensor");
}
