//! A mapping fragment on a board that is a client of the NT4 server: the fragment's field is
//! published on the server beside the board's own, which the board does not withdraw or
//! publish again, and it goes with its program's session.

use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_nt4::{Client, ClientConfig, ClientEvent, SubscribeOptions, TopicEvent, Value};
use tokio::time::timeout;

use crate::client_gateway::{Board, Told, WAIT, programs, server, until};

/// The next topic event on `topics` that `wanted` takes.
async fn next_where<T>(
    topics: &mut orion_nt4::Subscription,
    mut wanted: impl FnMut(&TopicEvent) -> Option<T>,
) -> T {
    timeout(WAIT, async {
        loop {
            let event = topics.next().await.expect("the observer runs");
            if let Some(found) = wanted(&event) {
                return found;
            }
        }
    })
    .await
    .expect("the event came")
}

#[test]
fn a_fragment_is_published_beside_the_board_s_own_topics_on_the_server() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let server = server(0).await;
        let port = server.local_addr().port();
        let board = Board::start("fragment", port);
        let told = Arc::new(Told::default());
        let (read, _on_board) = mpsc::channel();
        let (socket, telling) = (board.socket.clone(), told.clone());
        let running = std::thread::spawn(move || programs(&socket, &telling, &read));
        let local = Address::Local(board.socket.clone());

        // Another client of the server watches what is announced and withdrawn there.
        let mut observer = Client::start({
            let mut config = ClientConfig::new("127.0.0.1", "observer");
            config.port = port;
            config
        });
        loop {
            let event = timeout(WAIT, observer.next_event()).await.expect("event");
            if matches!(event, Some(ClientEvent::Connected)) {
                break;
            }
        }
        let everything = SubscribeOptions {
            prefix: true,
            ..Default::default()
        };
        let mut topics = observer
            .handle()
            .subscribe(&["/"], everything)
            .expect("subscribe");
        let level = |event: &TopicEvent| match event {
            TopicEvent::Value { name, .. } if name == "/Tank/level" => Some(()),
            _ => None,
        };
        next_where(&mut topics, level).await;

        let addon = Orion::connect(&local, "addon-keys").expect("connect");
        let mut result = addon
            .declare(&TopicDecl {
                name: "addon.result",
                fields: &fields![v: Float],
                history: 4,
                expiry_ms: 0,
                max_payload: 8,
                on_subscribe: Default::default(),
            })
            .expect("declare");
        result
            .publish(FieldId(0), SampleTime::now(), &2.5_f64.to_le_bytes())
            .expect("publish");
        let now = addon
            .set_nt4_fragment("addon-keys", &["addon.result:v=double@/Addon/v"], &[])
            .expect("fragment");
        assert_eq!(now.state, "active");

        // The fragment's field arrives; the board's level is never withdrawn or announced
        // again, and keeps coming.
        let mut churned = false;
        let mut watch = |event: &TopicEvent| match event {
            TopicEvent::Unannounced { name, .. }
            | TopicEvent::Announced(orion_nt4::TopicInfo { name, .. })
                if name == "/Tank/level" =>
            {
                churned = true;
            }
            _ => {}
        };
        next_where(&mut topics, |event| {
            watch(event);
            matches!(event, TopicEvent::Value { name, value: Value::Double(v), .. }
                if name == "/Addon/v" && *v == 2.5)
            .then_some(())
        })
        .await;
        let mut levels = 0;
        next_where(&mut topics, |event| {
            watch(event);
            levels += usize::from(level(event).is_some());
            (levels == 3).then_some(())
        })
        .await;
        assert!(
            !churned,
            "a fragment withdrew or announced again the board's own topic"
        );

        // Its program goes: so does the fragment, and its field on the server.
        drop((result, addon));
        let ctl = Orion::connect(&local, "ctl").expect("connect");
        next_where(&mut topics, |event| {
            matches!(event, TopicEvent::Unannounced { name, .. } if name == "/Addon/v")
                .then_some(())
        })
        .await;
        let mut gone = false;
        until("the fragment going", || {
            gone = gone || ctl.nt4_config().expect("ask").fragments.is_empty();
            gone
        })
        .await;
        told.stop.store(true, Ordering::Relaxed);
        running.join().expect("the programs ran");
    });
}
