//! A watch on a prefix: the names of the topics under it, told as they come and go.

use std::time::Duration;

use orion_broker::BrokerConfig;
use orion_msg_topics::{TopicStatus, TopicWatch};
use orion_server::{Error, Security};

use crate::broker::{board, run};
use crate::common::Event;

fn announce(name: &str, present: bool) -> Event {
    Event::Announce {
        name: name.to_owned(),
        present,
    }
}

/// A watch is told the names under its prefix and no others, once each however many of its
/// prefixes match, now and as they are declared and their publishers go; and it ends once.
#[test]
fn a_watch_is_told_the_names_under_its_prefix_and_no_others() {
    run(async {
        let board = board(Security::Off, BrokerConfig::default());
        let mut arm = board.client("arm").await;
        let (_left, _left_writer, _keep) = arm.declare("arm.left", 8).await;
        let mut watcher = board.client("watcher").await;
        // Asked for before any publisher: named nowhere.
        let _waiting = watcher.subscribe("arm.waiting", None, b"").await;
        assert!(matches!(watcher.next().await, Event::State { .. }));

        let watch = |prefix, end| TopicWatch { prefix, end };
        let seq = watcher.send(&watch("arm.", false), &[]).await;
        assert_eq!(
            format!("{:?}", watcher.next().await),
            format!("{:?}", announce("arm.left", true))
        );
        match watcher.next().await {
            Event::State {
                request_seq,
                handle: 0,
                status: TopicStatus::Live,
            } => assert_eq!(request_seq, seq),
            other => panic!("{other:?}"),
        }
        // A second prefix of the same names: still told once.
        watcher.send(&watch("arm.r", false), &[]).await;
        assert!(matches!(watcher.next().await, Event::State { .. }));

        let mut others = board.client("others").await;
        let _armour = others.declare("armour.x", 8).await;
        let _pump = others.declare("pump.y", 8).await;
        let (_right, _right_writer, _keep_right) = arm.declare("arm.right", 8).await;
        assert_eq!(
            format!("{:?}", watcher.next().await),
            format!("{:?}", announce("arm.right", true))
        );
        // Its publisher goes: each of its topics is named gone.
        drop(arm);
        let mut gone = vec![
            format!("{:?}", watcher.next().await),
            format!("{:?}", watcher.next().await),
        ];
        gone.sort();
        assert_eq!(
            gone,
            [
                format!("{:?}", announce("arm.left", false)),
                format!("{:?}", announce("arm.right", false))
            ]
        );
        drop(others);
        let quiet = tokio::time::timeout(Duration::from_secs(1), watcher.next()).await;
        assert!(
            quiet.is_err(),
            "told more: {:?}",
            quiet.map(|event| format!("{event:?}"))
        );

        // Ended, once; a second end is of nothing.
        watcher.send(&watch("arm.", true), &[]).await;
        assert!(matches!(watcher.next().await, Event::State { .. }));
        watcher.send(&watch("arm.", true), &[]).await;
        assert!(matches!(
            watcher.next().await,
            Event::Refused {
                error: Some(Error::NotFound),
                ..
            }
        ));
    });
}
