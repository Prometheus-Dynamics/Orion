//! A hold: what in the comm core counts as one subscriber of the topics it names, for clients
//! it cannot name, as a gateway does for the clients of a server it is one of. Its publisher
//! sees it in its count, and nothing else of it.

use orion_broker::BrokerConfig;
use orion_server::Security;

use crate::broker::{Board, board, run};
use crate::common::Event;

fn hold(board: &Board, key: u32, names: &[&str]) {
    board
        .comm
        .with_sessions(|sessions| board.topics.borrow_mut().hold(key, names, Some(sessions)));
}

#[test]
fn a_hold_is_one_subscriber_in_the_publishers_count() {
    run(async {
        let board = board(Security::Off, BrokerConfig::default());
        let key = board.topics.borrow_mut().add_holder();
        let mut publisher = board.client("camera").await;
        let (handle, writer, _keep) = publisher.declare("cam.json", 8).await;
        assert_eq!(writer.subscribers(), 0);

        hold(&board, key, &["cam.json", "cam.other"]);
        assert!(matches!(
            publisher.next().await,
            Event::Demand { handle: told, subscribers: 1, .. } if told == handle
        ));
        assert_eq!(writer.subscribers(), 1);

        // A subscriber besides: two. It goes: one again, the hold's.
        let mut viewer = board.client("viewer").await;
        let seq = viewer.subscribe("cam.json", None, b"").await;
        viewer.opened(seq).await;
        assert!(matches!(
            publisher.next().await,
            Event::Demand { subscribers: 2, .. }
        ));
        viewer.unsubscribe(handle).await;
        loop {
            match publisher.next().await {
                Event::Bell { .. } => {}
                Event::Demand { subscribers, .. } => {
                    assert_eq!(subscribers, 1);
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(writer.subscribers(), 1);

        // Let go: none.
        hold(&board, key, &["cam.other"]);
        assert!(matches!(
            publisher.next().await,
            Event::Demand { subscribers: 0, .. }
        ));
        assert_eq!(writer.subscribers(), 0);
    });
}

#[test]
fn a_topic_declared_after_it_is_held_is_held_from_the_start() {
    run(async {
        let board = board(Security::Off, BrokerConfig::default());
        let key = board.topics.borrow_mut().add_holder();
        hold(&board, key, &["cam.json"]);
        let mut publisher = board.client("camera").await;
        let (_, writer, _keep) = publisher.declare("cam.json", 8).await;
        assert_eq!(writer.subscribers(), 1);
        assert!(matches!(
            publisher.next().await,
            Event::Demand { subscribers: 1, .. }
        ));

        // The holder goes, and its hold with it.
        board
            .comm
            .with_sessions(|sessions| board.topics.borrow_mut().remove_holder(key, Some(sessions)));
        assert!(matches!(
            publisher.next().await,
            Event::Demand { subscribers: 0, .. }
        ));
        assert_eq!(writer.subscribers(), 0);
    });
}
