//! In client form too, a sample of a field marked `*` goes to the server when it is published,
//! not at the next period: the period here is ten minutes. So does one from a program that
//! declared its topic again, or that is a new program on the board.

use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use orion::topics::{FieldId, Publisher, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_nt4::{ServerHandle, Value};
use orion_scratch::Scratch;

use crate::client_gateway::{server, until};

/// What the camera program is asked to do.
enum Ask {
    Publish(f64),
    /// Withdraws its topic and declares it again, on the same connection.
    DeclareAgain,
    /// Goes, and comes back as a new program: a new connection, the topic declared anew.
    Restart,
}

fn declare(orion: &Orion) -> Publisher {
    orion
        .declare(&TopicDecl {
            name: "cam.result",
            fields: &fields![v: Float],
            history: 8,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare")
}

/// A board in client form with `*cam.result:v` mapped and a ten-minute period, a camera
/// program on it, and an NT4 server: `check` asks the camera and reads the server.
fn with_board(check: impl AsyncFnOnce(&mpsc::Sender<Ask>, &ServerHandle)) {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port")
        .port();
    let dir = Scratch::new("nt4-cgw-wake");
    let text = format!(
        "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n\
         nt4.server = 127.0.0.1:{port}\nnt4.name = coprocessor\nnt4.period_ms = 600000\n\
         nt4.publish = *cam.result:v=double@/Cam/v\n",
        dir.display()
    );
    let settings =
        CommSettings::from_source(&mut Source::parse(&text, Vec::new()).expect("source"))
            .expect("settings");
    let (ready, started) = mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let board = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        tokio::task::LocalSet::new().block_on(&runtime, async move {
            let core = CommCore::start(settings)
                .await
                .expect("the comm core starts");
            ready.send(core.socket().to_owned()).expect("ready");
            let _ = stopped.await;
        });
    });
    let socket = started.recv().expect("the board starts");
    let (ask, asked) = mpsc::channel::<Ask>();
    let camera = std::thread::spawn(move || {
        let connect =
            || Orion::connect(&Address::Local(socket.clone()), "camera").expect("connect");
        let mut orion = connect();
        let mut result = declare(&orion);
        loop {
            let _ = orion.pump(Duration::ZERO);
            match asked.recv_timeout(Duration::from_millis(1)) {
                Ok(Ask::Publish(value)) => {
                    let _ = result.publish(FieldId(0), SampleTime::now(), &value.to_le_bytes());
                }
                Ok(Ask::DeclareAgain) => {
                    drop(result);
                    result = declare(&orion);
                }
                Ok(Ask::Restart) => {
                    drop(result);
                    drop(orion);
                    orion = connect();
                    result = declare(&orion);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => return,
            }
        }
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let server = server(port).await;
        let host = server.handle();
        until("the board joins", || !host.clients().is_empty()).await;
        check(&ask, &host).await;
    });
    drop(ask);
    let _ = camera.join();
    drop(stop);
    let _ = board.join();
}

/// Published until one arrives: the first may come before the gateway has told the program
/// of its doorbell, or has found its topic again. Then each of `values` at once.
async fn reaches(ask: &mpsc::Sender<Ask>, host: &ServerHandle, from: f64, values: [f64; 3]) {
    let mut sent = from;
    let what = format!("a sample from {from} at the server");
    until(&what, || {
        sent += 1.0;
        ask.send(Ask::Publish(sent)).expect("the camera runs");
        host.value("/Cam/v") == Some(Value::Double(sent - 1.0))
            || host.value("/Cam/v") == Some(Value::Double(sent))
    })
    .await;
    for value in values {
        ask.send(Ask::Publish(value)).expect("the camera runs");
        until(&format!("{value} at the server, at once"), || {
            host.value("/Cam/v") == Some(Value::Double(value))
        })
        .await;
    }
}

#[test]
fn a_sample_goes_to_the_server_when_it_is_published() {
    with_board(async |ask, host| reaches(ask, host, 0.0, [100.0, 101.0, 102.0]).await);
}

#[test]
fn a_program_that_declares_again_or_starts_again_still_wakes_the_gateway() {
    with_board(async |ask, host| {
        reaches(ask, host, 0.0, [100.0, 101.0, 102.0]).await;
        ask.send(Ask::DeclareAgain).expect("the camera runs");
        reaches(ask, host, 1_000.0, [1_100.0, 1_101.0, 1_102.0]).await;
        ask.send(Ask::Restart).expect("the camera runs");
        reaches(ask, host, 2_000.0, [2_100.0, 2_101.0, 2_102.0]).await;
    });
}
