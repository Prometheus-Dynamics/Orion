//! Two subscriptions of one page to one topic in a headless browser against a comm core: the
//! comm core keeps one subscription a session, so closing one leaves the other receiving, and
//! closing the last ends it. If no browser is installed the test says so and passes.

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

/// The page: two subscriptions to `tank.level`, the first closed, a sample published, then the
/// second closed. It reports what the publisher counted at each step and what the second got.
fn page(ws: std::net::SocketAddr) -> String {
    format!(
        r#"<!doctype html><meta charset="utf-8"><title>orion web client unsubscribe</title>
<script type="module">
const report = (what) => fetch("/done?" + what).catch(() => {{}});
{until}
const value = (sample) => Number(new DataView(sample.payload.buffer, sample.payload.byteOffset).getBigInt64(0, true));
// What the publisher counts once it is `n`, or after a while, what it counts then.
const count = async (n) => (await fetch("/count?" + n)).text();
const ws = "ws://{ws}/orion";
try {{
  const {{ Orion }} = await import("/orion.js");
  const orion = await Orion.connect(ws, "page");
  const got = [];
  const first = await orion.subscribe("tank.level", () => {{}});
  const second = await orion.subscribe("tank.level", (sample) => got.push(value(sample)));
  const both = await count(1);
  first.close();
  // A round trip on the session: answered after the comm core took what was sent before it.
  const sync = await orion.subscribe("sync.point", () => {{}});
  await fetch("/publish?5");
  await until("the sample 5", () => got.includes(5));
  const kept = await count(1);
  second.close();
  sync.close();
  const none = await count(0);
  report("both=" + both + "&kept=" + kept + "&got=" + got.join(",") + "&none=" + none);
}} catch (error) {{
  report("error=" + encodeURIComponent(String(error && error.stack ? error.stack : error)));
}}
</script>"#,
        until = UNTIL
    )
}

/// What the page asks of the publisher.
enum Ask {
    Publish(i64, mpsc::Sender<String>),
    Count(u32, mpsc::Sender<String>),
}

/// Serves the page and the client it imports, takes the page's report, and passes the page's
/// asks to the publisher, answering with what it says.
fn serve(
    listener: TcpListener,
    page: String,
    client: String,
    report: mpsc::Sender<String>,
    waiting: Waiting,
    ask: mpsc::Sender<Ask>,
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
            let asked = |make: &dyn Fn(mpsc::Sender<String>) -> Ask| {
                let (answer, answered) = mpsc::channel();
                let _ = ask.send(make(answer));
                // Answered once done; an error at once if the publisher has gone. No bound of
                // the clock's: the test's, on usable time, is the ceiling.
                answered.recv().unwrap_or_default()
            };
            let (kind, body) = if let Some(query) = path.strip_prefix("/done?") {
                let _ = report.send(query.to_owned());
                ("text/plain", String::from("ok"))
            } else if let Some(value) = path.strip_prefix("/publish?") {
                let value = value.parse().unwrap_or(0);
                ("text/plain", asked(&|answer| Ask::Publish(value, answer)))
            } else if let Some(count) = path.strip_prefix("/count?") {
                let count = count.parse().unwrap_or(0);
                ("text/plain", asked(&|answer| Ask::Count(count, answer)))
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
fn two_subscriptions_of_one_page_to_one_topic_each_outlive_the_other_in_a_browser() {
    let board = Board::start("web-unsubscribe");
    let socket = board.socket().to_owned();

    // A sensor on the board, publishing and counting its subscribers when the page asks.
    let (asks, to_ask) = mpsc::channel::<Ask>();
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = stop.clone();
    let (ready, is_ready) = mpsc::channel();
    let sensor = std::thread::spawn(move || {
        let orion = Orion::connect(&Address::Local(socket), "sensor").expect("connect");
        let mut level = orion
            .declare(&TopicDecl {
                name: "tank.level",
                fields: &fields![litres: Int "l"],
                history: 64,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare");
        ready.send(()).expect("ready");
        while !stopping.load(Ordering::Relaxed) {
            match to_ask.try_recv() {
                Ok(Ask::Publish(value, answer)) => {
                    level
                        .publish(FieldId(0), SampleTime::now(), &value.to_le_bytes())
                        .expect("publish");
                    let _ = answer.send("ok".to_owned());
                }
                Ok(Ask::Count(want, answer)) => {
                    // Five seconds the publisher could use, not of the clock (orion-usable):
                    // then it says what it counts, and the test sees if that is wrong.
                    let mut bound = Bound::new(Duration::from_secs(5));
                    while level.subscribers() != want && bound.over().is_none() {
                        orion.pump(Duration::from_millis(5)).expect("pump");
                    }
                    let _ = answer.send(level.subscribers().to_string());
                }
                Err(_) => {}
            }
            // Not a sleep: a program that goes quiet on its session is taken for dead.
            orion.pump(Duration::from_millis(20)).expect("pump");
        }
    });
    // Ten seconds the test could use, not of the clock (orion-usable).
    Bound::new(Duration::from_secs(10))
        .recv(&is_ready)
        .unwrap_or_else(|over| panic!("the sensor did not declare: {over}"));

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
        asks,
    );

    let profile = Scratch::new("web-unsubscribe");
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
    assert_eq!(result, "both=1&kept=1&got=5&none=0");
    stop.store(true, Ordering::Relaxed);
    sensor.join().expect("the sensor");
}
