//! End-to-end CLI round-trip for `orion nt4 show`, `set`, and `reset` against a real comm core.

use std::sync::mpsc;

use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_scratch::Scratch;

#[test]
fn cli_nt4_show_set_off_and_reset_round_trip() {
    let dir = Scratch::new("comm-nt4-cli");
    let text = format!(
        "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n",
        dir.display()
    );
    let mut source = Source::parse(&text, Vec::new()).expect("source");
    let settings = CommSettings::from_source(&mut source).expect("settings");
    let (ready, started) = mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        tokio::task::LocalSet::new().block_on(&runtime, async move {
            let core = CommCore::start(settings).await.expect("start");
            ready.send(core.socket().to_owned()).expect("ready");
            let _ = stopped.await;
        });
    });
    let socket = started.recv().expect("socket");
    let sock = socket.to_string_lossy().into_owned();

    let run = |extra: &[&str]| -> (i32, String, String) {
        let mut argv = vec!["--address".to_owned(), sock.clone()];
        argv.extend(extra.iter().map(|s| (*s).to_owned()));
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = orion_ctl::run(&argv, &mut out, &mut err);
        (
            code,
            String::from_utf8_lossy(&out).into_owned(),
            String::from_utf8_lossy(&err).into_owned(),
        )
    };

    let (code, out, err) = run(&["nt4", "show"]);
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("mode        off"), "{out}");
    assert!(out.contains("source      boot"), "{out}");

    let (code, out, err) = run(&[
        "nt4",
        "set",
        "--server",
        "127.0.0.1:5810",
        "--client-name",
        "cli-coproc",
        "--period-ms",
        "15",
        "--publish",
        "tank.level:litres=double@/Tank/level",
        "--publish",
        "*cam.result:v=double@/Cam/v",
        "--accept",
        "machine.state:enabled=boolean@/Machine/enabled",
    ]);
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("mode        client"), "{out}");
    assert!(out.contains("server      127.0.0.1:5810"), "{out}");
    assert!(out.contains("name        cli-coproc"), "{out}");
    assert!(out.contains("source      live"), "{out}");
    // Each rule says when it goes: the newest at the period, or each sample as published.
    assert!(
        out.contains("publish     tank.level:litres=double@/Tank/level   (newest, every 15 ms)"),
        "{out}"
    );
    assert!(
        out.contains("publish     *cam.result:v=double@/Cam/v   (each sample, as published)"),
        "{out}"
    );
    assert!(out.contains(" woken=0"), "{out}");
    assert!(
        out.contains("accept      machine.state:enabled=boolean@/Machine/enabled"),
        "{out}"
    );

    let (code, out, err) = run(&["nt4", "set", "--off"]);
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("mode        off"), "{out}");
    assert!(out.contains("source      live"), "{out}");

    let (code, out, err) = run(&["nt4", "reset"]);
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("mode        off"), "{out}");
    assert!(out.contains("source      boot"), "{out}");

    drop(stop);
    thread.join().expect("join");
}
