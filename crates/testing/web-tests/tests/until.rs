//! A page's wait has no bound of its own (`orion_web_tests::page::UNTIL`), and says what it is
//! waiting for. If no browser is installed the tests say so and pass.
//!
//! The first test is a stand-in, labelled as one, for a page slowed past a count of its own
//! tries (docs/flakes.md, I171): the board, the client and the browser under load. Here, the
//! thing waited for needs 2,500 looks, more than the 2,000 a counted wait gives it, whatever the
//! load: the counted wait the pages had gives up, and the shared one does not.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use orion_scratch::Scratch;
use orion_usable::Bound;
use orion_web_tests::browser::browse;
use orion_web_tests::page::{UNTIL, Waiting};

/// Serves `page`, sends what the page reports to `report`, and keeps what it says it waits for
/// in `waiting`, telling `waited` each time.
fn serve(
    listener: TcpListener,
    page: String,
    report: mpsc::Sender<String>,
    waiting: Waiting,
    waited: mpsc::Sender<()>,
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
            } else if waiting.heard(&path) {
                let _ = waited.send(());
                ("text/plain", String::from("ok"))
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

/// Runs `script` in a page with the shared wait, and what it reports, or `None` with no browser.
fn run(name: &str, script: &str) -> Option<(String, Waiting)> {
    let page = format!(
        r#"<!doctype html><meta charset="utf-8"><title>orion page wait</title>
<script type="module">
const report = (what) => fetch("/done?" + what).catch(() => {{}});
{UNTIL}
{script}
</script>"#
    );
    let http = TcpListener::bind("127.0.0.1:0").expect("listen");
    let url = format!("http://{}/", http.local_addr().expect("addr"));
    let (report, reported) = mpsc::channel();
    let (waited, _) = mpsc::channel();
    let waiting = Waiting::default();
    serve(http, page, report, waiting.clone(), waited);
    let profile = Scratch::new(name);
    let Some(mut browser) = browse(&url, &profile) else {
        println!("no browser is installed: the page was not run");
        return None;
    };
    // Ninety seconds the test could use, not of the clock (orion-usable).
    let result = Bound::new(Duration::from_secs(90)).recv(&reported);
    assert!(browser.end(), "a process of the browser outlived it");
    let result =
        result.unwrap_or_else(|over| panic!("the page did not report: {over}; {}", waiting.said()));
    println!("the page reported: {result}");
    Some((result, waiting))
}

#[test]
fn a_wait_needing_more_looks_than_a_count_of_tries_gives_ends_only_when_done() {
    // The wait the pages had until I171, kept here as it was, to be shown wrong.
    let script = r#"
const counted = async (done) => {
  for (let tries = 0; tries < 2000 && !done(); tries++) await new Promise((next) => setTimeout(next, 5));
  if (!done()) throw new Error("it never happened");
};
// Done on its 2,500th look: work slowed past what a count of 2,000 tries waits for.
const slow = () => { let looks = 0; return () => ++looks >= 2500; };
let old = "done";
try { await counted(slow()); } catch (error) { old = error.message; }
let now = "done";
try { await until("the 2,500th look", slow()); } catch (error) { now = error.message; }
report("counted=" + encodeURIComponent(old) + "&shared=" + encodeURIComponent(now));
"#;
    let Some((result, _)) = run("web-until-looks", script) else {
        return;
    };
    assert_eq!(result, "counted=it%20never%20happened&shared=done");
}

#[test]
fn a_page_stopped_by_its_bound_says_what_it_was_waiting_for() {
    let page = format!(
        r#"<!doctype html><meta charset="utf-8"><title>orion page wait</title>
<script type="module">
{UNTIL}
await until("what never comes", () => false);
</script>"#
    );
    let http = TcpListener::bind("127.0.0.1:0").expect("listen");
    let url = format!("http://{}/", http.local_addr().expect("addr"));
    let (report, _reported) = mpsc::channel();
    let (waited, heard) = mpsc::channel();
    let waiting = Waiting::default();
    serve(http, page, report, waiting.clone(), waited);
    let profile = Scratch::new("web-until-said");
    let Some(mut browser) = browse(&url, &profile) else {
        println!("no browser is installed: the page was not run");
        return;
    };
    // The page waits for ever; what a test's bound would have when it ended the test is what
    // the page said last. Two sayings, so the second carries tries and page time.
    let mut bound = Bound::new(Duration::from_secs(90));
    let said = bound.recv(&heard).and_then(|()| bound.recv(&heard));
    assert!(browser.end(), "a process of the browser outlived it");
    said.unwrap_or_else(|over| panic!("the page never said what it waited for: {over}"));
    let said = waiting.said();
    println!("{said}");
    let query = said
        .strip_prefix("the page was last waiting: what=what%20never%20comes&tries=")
        .unwrap_or_else(|| panic!("{said}"));
    let (tries, ms) = query.split_once("&ms=").unwrap_or_else(|| panic!("{said}"));
    let (tries, ms): (u64, u64) = (tries.parse().expect("tries"), ms.parse().expect("ms"));
    assert!(tries > 0 && ms >= 2000, "{said}");
}
