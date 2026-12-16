//! A mapping fragment held by a program on the board: mapped beside the board's own mapping
//! without disturbing its NT4 topics, refused whole on a clash, set aside by a board mapping
//! that takes its names and back once they are free, and gone with its program's session.

use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime, TopicDecl};
use orion::{Address, Orion, fields};
use orion_nt4::{SubscribeOptions, TopicEvent, Value};

use crate::gateway::{Board, Told, WAIT, connect, programs, until, value_of};

const RULE: &str = "addon.result:v=double@/Addon/v";

/// Whether `event` withdraws one of the board's own topics that does not expire.
fn board_topic_withdrawn(event: &TopicEvent) -> bool {
    matches!(event, TopicEvent::Unannounced { name, .. }
        if name.starts_with("/Tank/") && name != "/Tank/alarm")
}

#[test]
fn a_fragment_maps_beside_the_board_and_goes_with_its_session() {
    let board = Board::start("fragment");
    let told = Arc::new(Told::default());
    let (read, _on_board) = mpsc::channel();
    let (socket, telling) = (board.socket.clone(), told.clone());
    let running = std::thread::spawn(move || programs(&socket, &telling, &read));
    let local = Address::Local(board.socket.clone());
    let ctl = Orion::connect(&local, "ctl").expect("connect");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let client = connect(board.nt4, "robot").await;
        let everything = SubscribeOptions {
            prefix: true,
            ..Default::default()
        };
        let mut topics = client
            .handle()
            .subscribe(&["/"], everything)
            .expect("subscribe");
        until(&mut topics, |event| {
            matches!(value_of(event, "/Tank/level"), Some(Value::Double(_))).then_some(())
        })
        .await;

        // The add-on's own topic, mapped by its fragment.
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
            .publish(FieldId(0), SampleTime::now(), &1.5_f64.to_le_bytes())
            .expect("publish");
        let now = addon
            .set_nt4_fragment("addon-keys", &[RULE], &[])
            .expect("fragment");
        assert_eq!((now.state.as_str(), now.reason.as_str()), ("active", ""));

        // It reaches NT4, and the board's own topics carry on: none is withdrawn, and the
        // level keeps coming.
        let mut withdrawn = false;
        until(&mut topics, |event| {
            withdrawn |= board_topic_withdrawn(event);
            (value_of(event, "/Addon/v") == Some(&Value::Double(1.5))).then_some(())
        })
        .await;
        let mut levels = 0;
        until(&mut topics, |event| {
            withdrawn |= board_topic_withdrawn(event);
            levels += usize::from(value_of(event, "/Tank/level").is_some());
            (levels == 3).then_some(())
        })
        .await;
        assert!(!withdrawn, "a fragment withdrew one of the board's topics");

        // Refused whole: a name the board maps, a name another fragment maps, and a fragment
        // name another program holds.
        let other = Orion::connect(&local, "other").expect("connect");
        let refused = other
            .set_nt4_fragment("other", &["tank.level:full=boolean@/Tank/level"], &[])
            .expect("answer");
        assert_eq!(refused.state, "refused");
        assert!(
            refused.reason.contains("/Tank/level") && refused.reason.ends_with("by the board"),
            "{}",
            refused.reason
        );
        let refused = other
            .set_nt4_fragment("other", &["tank.level:full=boolean@/Addon/v"], &[])
            .expect("answer");
        assert!(
            refused.reason.ends_with("by fragment addon-keys"),
            "{}",
            refused.reason
        );
        let refused = other
            .set_nt4_fragment("addon-keys", &["tank.level:full=boolean@/Other/full"], &[])
            .expect("answer");
        assert!(
            refused.reason.contains("another program"),
            "{}",
            refused.reason
        );

        // The status shows the board's own rules apart from the fragment.
        let status = ctl.nt4_config().expect("ask");
        assert_eq!((status.publish.len(), status.accept.len()), (6, 2));
        assert!(!status.publish.iter().any(|rule| rule == RULE));
        let [fragment] = status.fragments.as_slice() else {
            panic!("{:?}", status.fragments);
        };
        assert_eq!(
            (fragment.owner.as_str(), fragment.state.as_str()),
            ("addon-keys", "active")
        );
        assert_eq!((fragment.publish, fragment.accept), (1, 0));

        // The board takes the name: the fragment is set aside, and comes back once it is free.
        let taken = ctl
            .set_nt4_config(&orion::node::Nt4ConfigUpdate {
                period_ms: Some(10),
                publish: &["tank.level:litres=double@/Addon/v"],
                ..Default::default()
            })
            .expect("set");
        let [fragment] = taken.fragments.as_slice() else {
            panic!("{:?}", taken.fragments);
        };
        assert_eq!(fragment.state, "set aside");
        assert!(
            fragment.reason.ends_with("by the board"),
            "{}",
            fragment.reason
        );
        let reset = ctl.reset_nt4_config().expect("reset");
        assert_eq!(reset.fragments[0].state, "active");
        assert_eq!(reset.publish.len(), 6);

        // Its program goes: so does the fragment.
        drop((result, addon));
        let deadline = Instant::now() + WAIT;
        loop {
            if ctl.nt4_config().expect("ask").fragments.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the fragment outlived its session"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(other);
    });
    told.stop.store(true, Ordering::Relaxed);
    running.join().expect("the programs ran");
}
