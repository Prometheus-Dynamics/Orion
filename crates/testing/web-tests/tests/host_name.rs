//! The browser client asks a board its host name, sets it, is refused a name that is not one
//! label, clears it back to the image's, and is not let ask a board too old to know the call.
//! If no browser is installed the test says so and passes.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use orion_scratch::Scratch;
use orion_stubs::{Board, Options};
use orion_usable::Bound;
use orion_web_tests::browser::browse;

fn client_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../web/client")
}

/// The page: on the board at `now`, the name asked, set, asked, a bad one tried and the name
/// cleared; on the board at `old`, the name asked. It reports each step.
fn page(now: SocketAddr, old: SocketAddr) -> String {
    format!(
        r#"<!doctype html><meta charset="utf-8"><title>orion web client host name</title>
<script type="module">
const report = (what) => fetch("/done?" + what).catch(() => {{}});
const said = (n) => n.name + "/" + n.default + "/" + encodeURIComponent(n.said);
try {{
  const {{ Orion }} = await import("/orion.js");
  const orion = await Orion.connect("ws://{now}/orion", "page");
  const first = said(await orion.hostName());
  const set = said(await orion.setHostName("Left"));
  const asked = said(await orion.hostName());
  let bad = "taken";
  try {{ await orion.setHostName("left.local"); }} catch (error) {{ bad = error.name; }}
  const cleared = said(await orion.setHostName(null));
  const older = await Orion.connect("ws://{old}/orion", "page");
  let old = "asked";
  try {{ await older.hostName(); }} catch (error) {{ old = error.name; }}
  report("first=" + first + "&set=" + set + "&asked=" + asked + "&bad=" + bad + "&cleared=" + cleared + "&old=" + old);
}} catch (error) {{
  report("error=" + encodeURIComponent(String(error && error.stack ? error.stack : error)));
}}
</script>"#
    )
}

/// Serves the page and the client it imports, and takes the page's report.
fn serve(listener: TcpListener, page: String, client: String, report: mpsc::Sender<String>) {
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
fn a_page_asks_sets_and_clears_the_host_name_and_an_old_board_is_not_asked() {
    let board = Board::start("web-host-name");
    let old_dir = board.dir().join("old");
    std::fs::create_dir_all(&old_dir).expect("a directory for the old board");
    let old = Board::start_with(
        &old_dir,
        Options {
            level: 10,
            ..Options::default()
        },
    );

    let http = TcpListener::bind("127.0.0.1:0").expect("listen");
    let url = format!("http://{}/", http.local_addr().expect("addr"));
    let client = std::fs::read_to_string(client_dir().join("dist/orion.js")).expect("the client");
    let (report, reported) = mpsc::channel();
    serve(
        http,
        page(board.websocket(), old.websocket()),
        client,
        report,
    );

    let profile = Scratch::new("web-host-name");
    let Some(mut browser) = browse(&url, &profile) else {
        println!("no browser is installed: the web client was not run");
        return;
    };
    // Ninety seconds the test could use, not of the clock (orion-usable).
    let result = Bound::new(Duration::from_secs(90)).recv(&reported);
    assert!(browser.end(), "a process of the browser outlived it");
    let result = result.unwrap_or_else(|over| panic!("the page did not report: {over}"));
    println!("the page reported: {result}");
    // What a stub board says it did not do, as the page encodes it.
    let said = "hostname%20not%20set%3A%20a%20stub%20board";
    assert_eq!(
        result,
        format!(
            "first=stub-board/stub-board/{said}&set=left/stub-board/{said}\
             &asked=left/stub-board/{said}&bad=Refused\
             &cleared=stub-board/stub-board/{said}&old=TooOld"
        )
    );
}
