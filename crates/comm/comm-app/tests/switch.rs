//! The board's security switch turned while the comm core runs: it ends, for its supervisor to
//! start again with it.

use std::path::Path;
use std::time::{Duration, Instant};

use orion::{Address, Options, Session};
use orion_comm_app::{CommSettings, RecoverWith, run_or_recover, run_until};
use orion_config::{ConfigError, Source};
use orion_scratch::Scratch;

/// Longer than a turn takes to be followed: two looks, a second apart.
const FOLLOWED: Duration = Duration::from_secs(20);

/// The record, as its owner writes it: a new file renamed over the old one.
fn say(dir: &Path, text: &str) {
    std::fs::write(dir.join("new"), text).expect("record");
    std::fs::rename(dir.join("new"), dir.join("security")).expect("rename");
}

fn settings(dir: &Path) -> CommSettings {
    let text = format!(
        "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n",
        dir.display()
    );
    let mut source = Source::parse(&text, Vec::new()).expect("source");
    CommSettings::from_source_with_view(&mut source, &dir.join("security")).expect("settings")
}

fn local(future: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, future);
}

/// A comm core in a thread of its own, as the program runs it, with whether its switch is on.
fn start(dir: &Path) -> (bool, std::thread::JoinHandle<()>) {
    let settings = settings(dir);
    let on = settings.config.security == orion_config::Security::On;
    let running = std::thread::spawn(move || {
        local(async {
            let never = std::future::pending::<()>();
            run_until(settings, None, None, never).await.expect("ran");
        });
    });
    (on, running)
}

/// Waits for `running` to end.
fn ends(running: std::thread::JoinHandle<()>) {
    let began = Instant::now();
    while !running.is_finished() {
        assert!(began.elapsed() < FOLLOWED, "it did not end");
        std::thread::sleep(Duration::from_millis(20));
    }
    running.join().expect("ran");
}

#[test]
fn the_comm_core_ends_with_every_session_when_the_switch_is_turned_either_way() {
    let dir = Scratch::new("switch");
    say(&dir, "off\ngeneration 1\n");
    let (on, running) = start(&dir);
    assert!(!on);
    let began = Instant::now();
    let mut session = loop {
        let address = Address::Local(dir.join("orion.sock"));
        match Session::connect(&address, "program", Options::default()) {
            Ok(session) => break session,
            Err(error) => assert!(began.elapsed() < FOLLOWED, "{error}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    // The record written again with the same switch is not a turn.
    say(&dir, "off\ngeneration 2\n");
    let until = Instant::now() + Duration::from_millis(3_500);
    while Instant::now() < until {
        session.next(Duration::from_millis(50)).expect("it is up");
    }
    assert!(!running.is_finished());
    say(&dir, "on\ngeneration 3\n");
    ends(running);
    let until = Instant::now() + FOLLOWED;
    while session.next(Duration::from_millis(50)).is_ok() {
        assert!(Instant::now() < until, "its session never ended");
    }

    // Started again, it is on. The record going away does not end it; one that says off does.
    let (on, running) = start(&dir);
    assert!(on);
    std::fs::remove_file(dir.join("security")).expect("remove");
    std::thread::sleep(Duration::from_millis(3_500));
    assert!(!running.is_finished());
    say(&dir, "off\ngeneration 4\n");
    ends(running);
}

#[test]
fn recovery_with_settings_that_cannot_be_read_ends_when_the_switch_is_turned() {
    let dir = Scratch::new("switch-recovery");
    say(&dir, "off\ngeneration 1\n");
    let with = RecoverWith {
        listen: vec!["127.0.0.1:0".parse().expect("addr")],
        keys_file: dir.join("recovery_keys"),
        helper: None,
        retry: Duration::from_millis(100),
        last_good: dir.join("last-good"),
        security_view: dir.join("security"),
        #[cfg(feature = "login-helper")]
        login: Default::default(),
    };
    // Recovery comes up where the last good start was.
    local(async {
        let core = orion_comm_app::CommCore::start(settings(&dir)).await;
        drop(core.expect("start"));
    });
    let (ended, wait) = std::sync::mpsc::channel();
    let running = std::thread::spawn(move || {
        let broken = ConfigError {
            key: "node.name".into(),
            message: "a test".into(),
        };
        let _ = ended.send(run_or_recover(Err(broken), &[], with));
    });
    assert!(wait.recv_timeout(Duration::from_millis(3_500)).is_err());
    say(&dir, "on\ngeneration 2\n");
    wait.recv_timeout(FOLLOWED).expect("it ends").expect("ran");
    running.join().expect("joined");
}
