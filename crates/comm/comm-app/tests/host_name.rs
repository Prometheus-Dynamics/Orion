//! The host name reaches the kernel through the login helper, the one process that may set
//! it: asked when the name is set, and again each time the comm core starts with a name kept.
//! Run by a user that may not set it, the helper's refusal says what it was asked.

use std::path::Path;
use std::time::{Duration, Instant};

use orion_comm_app::{CommCore, CommSettings, RecoverWith};
use orion_config::Source;
use orion_scratch::Scratch;

fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, test);
}

fn me() -> u32 {
    rustix::process::getuid().as_raw()
}

/// A board whose login helper listens in `dir` for this test's user.
fn settings(dir: &Path) -> CommSettings {
    let view = dir.join("security");
    std::fs::write(&view, "off\ngeneration 1\n").expect("security record");
    let text = format!(
        "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\nkeys.dir = {0}/keys\n\
         login.helper = {0}/login.sock\nlogin.comm_user = {1}\nlogin.idle_ms = 60000\nmdns = false\n",
        dir.display(),
        me()
    );
    let mut source = Source::parse(&text, Vec::new()).expect("source");
    CommSettings::from_source_with_view(&mut source, &view).expect("settings")
}

/// The `host name` line of `orion/state`, and a name set first if `set`.
async fn asked(socket: &Path, set: Option<&'static str>) -> (Option<String>, String) {
    let address: orion::Address = socket.display().to_string().parse().expect("address");
    tokio::task::spawn_blocking(move || {
        let began = Instant::now();
        let orion = loop {
            match orion::Orion::connect(&address, "tool") {
                Ok(orion) => break orion,
                Err(error) => assert!(began.elapsed() < Duration::from_secs(10), "{error}"),
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        let said = set.map(|name| orion.set_host_name(Some(name)).expect("set").said);
        let mut text = std::io::Cursor::new(Vec::new());
        let into: &mut dyn orion::files::Target = &mut text;
        orion
            .files()
            .start_fetch("orion/state", into, 0)
            .expect("fetch")
            .finish(|_, _| {})
            .expect("fetched");
        let line = String::from_utf8_lossy(text.get_ref())
            .lines()
            .find(|line| line.starts_with("host name: "))
            .expect("a host name line")
            .to_owned();
        (said, line)
    })
    .await
    .expect("asked")
}

#[test]
fn the_login_helper_is_asked_when_the_name_is_set_and_at_each_start() {
    if me() == 0 {
        // Root would set this machine's own host name.
        return;
    }
    run(async {
        let dir = Scratch::new("comm-host-name");
        std::fs::create_dir_all(dir.join("keys")).expect("dir");
        let helper = settings(&dir);
        let with = RecoverWith {
            security_view: dir.join("security"),
            ..RecoverWith::default()
        };
        std::thread::spawn(move || orion_comm_app::login_helper::run(Ok(helper), &with));
        let began = Instant::now();
        while !dir.join("login.sock").exists() {
            assert!(began.elapsed() < Duration::from_secs(10), "no helper");
            std::thread::sleep(Duration::from_millis(10));
        }
        let asked_for = "hostname not set: the login helper refused: the host name could not \
                         be set to left";

        let core = CommCore::start(settings(&dir)).await.expect("start");
        let (said, line) = asked(core.socket(), Some("left")).await;
        let said = said.expect("answered");
        assert!(said.starts_with(asked_for), "{said}");
        assert!(line.contains(asked_for), "{line}");
        drop(core);

        // Started again with the name kept: the helper is asked again before anyone asks.
        // Its tasks let go of the socket as the runtime runs them.
        let began = Instant::now();
        let core = loop {
            match CommCore::start(settings(&dir)).await {
                Ok(core) => break core,
                Err(error) => assert!(began.elapsed() < Duration::from_secs(10), "{error}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let (_, line) = asked(core.socket(), None).await;
        assert!(line.starts_with("host name: left (set; "), "{line}");
        assert!(line.contains(asked_for), "{line}");
    });
}
