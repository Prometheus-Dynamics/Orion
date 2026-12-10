//! In client form too, a sample of a field marked `*` goes to the server when it is published,
//! not at the next period: the period here is ten minutes.

use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_nt4::Value;
use orion_scratch::Scratch;

use crate::client_gateway::{server, until};

#[test]
fn a_sample_goes_to_the_server_when_it_is_published() {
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
    let (publish, published) = mpsc::channel::<f64>();
    let camera = std::thread::spawn(move || {
        let orion = Orion::connect(&Address::Local(socket), "camera").expect("connect");
        let mut result = orion
            .declare(&TopicDecl {
                name: "cam.result",
                fields: &fields![v: Float],
                history: 8,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare");
        loop {
            let _ = orion.pump(Duration::ZERO);
            match published.recv_timeout(Duration::from_millis(1)) {
                Ok(value) => {
                    let _ = result.publish(FieldId(0), SampleTime::now(), &value.to_le_bytes());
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
        // Published until one arrives: the first may come before the gateway has told the
        // program of its doorbell.
        let mut sent = 0.0;
        until("a sample at the server", || {
            sent += 1.0;
            publish.send(sent).expect("the camera runs");
            matches!(host.value("/Cam/v"), Some(Value::Double(_)))
        })
        .await;
        // Every one after, at once.
        for value in [100.0, 101.0, 102.0] {
            publish.send(value).expect("the camera runs");
            until("the sample at the server", || {
                host.value("/Cam/v") == Some(Value::Double(value))
            })
            .await;
        }
    });
    drop(publish);
    let _ = camera.join();
    drop(stop);
    let _ = board.join();
}
