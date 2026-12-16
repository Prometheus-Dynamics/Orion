//! A waker: a doorbell the publishers of the topics it names ring after each write, for what
//! in the comm core reads rings itself. It is not a subscriber: no count anyone is told or
//! sees has it, it holds nothing, and it keeps no topic.

use std::time::Duration;

use orion_broker::BrokerConfig;
use orion_server::Security;
use shm_ring::{FieldId, Flags, SampleTime, Writer};
use shm_ring_doorbell::{Bell, Doorbell, Wake};

use crate::broker::{Board, board, run};
use crate::common::{Client, Event};

fn publish(writer: &mut Writer, value: u64) {
    writer
        .publish(
            FieldId(0),
            SampleTime::from_nanos(value),
            Flags::NONE,
            &value.to_le_bytes(),
        )
        .expect("publish");
}

/// A doorbell for a waker, and its key once added to the board's topics.
fn waker(board: &Board) -> (Doorbell, u32) {
    let doorbell = Doorbell::create().expect("doorbell");
    let (eventfd, page) = doorbell.bell_fds().expect("bell");
    let key = board.topics.borrow_mut().add_waker(eventfd, page);
    (doorbell, key)
}

fn wake_on(board: &Board, key: u32, names: &[&str]) {
    board
        .comm
        .with_sessions(|sessions| board.topics.borrow_mut().wake_on(key, names, sessions));
}

/// Nothing more is said to `client` for a while.
async fn quiet(client: &mut Client) {
    let next = tokio::time::timeout(Duration::from_millis(50), client.next()).await;
    assert!(next.is_err(), "told {next:?}");
}

fn subscribers(board: &Board, topic: &str) -> u32 {
    let topics = board.topics.borrow();
    let id = topics.find(&topic.parse().expect("name")).expect("topic");
    topics.get(id).expect("topic").subscriber_count()
}

#[test]
fn a_waker_is_rung_by_the_publisher_and_counted_as_no_subscriber() {
    run(async {
        let board = board(Security::Off, BrokerConfig::default());
        let mut publisher = board.client("camera").await;
        let (handle, mut writer, _keep) = publisher.declare("cam.result", 8).await;
        let (mut doorbell, key) = waker(&board);
        wake_on(&board, key, &["cam.result"]);

        // The publisher is given its doorbell, and told nothing of subscribers.
        let Event::Bell {
            handle: rung,
            subscriber,
            present: true,
            fds,
        } = publisher.next().await
        else {
            panic!("no doorbell");
        };
        assert_eq!((rung, subscriber), (handle, key));
        quiet(&mut publisher).await;
        assert_eq!(
            (writer.subscribers(), subscribers(&board, "cam.result")),
            (0, 0)
        );

        // Rung after a write while it sleeps.
        let [eventfd, page]: [_; 2] = fds.try_into().expect("two descriptors");
        let mut bell = Bell::attach(eventfd, page).expect("bell");
        doorbell.arm();
        publish(&mut writer, 1);
        assert!(bell.ring(), "a sleeping waker is rung");
        let woke = doorbell.wait(Some(Duration::ZERO), || false).expect("wait");
        assert_eq!(woke, Wake::Rung);

        // A subscriber comes and goes: it is counted, and alone.
        let mut viewer = board.client("viewer").await;
        let seq = viewer.subscribe("cam.result", None, b"").await;
        viewer.opened(seq).await;
        assert!(matches!(
            publisher.next().await,
            Event::Demand { subscribers: 1, .. }
        ));
        assert_eq!(
            (writer.subscribers(), subscribers(&board, "cam.result")),
            (1, 1)
        );
        viewer.unsubscribe(handle).await;
        // Told to drop the viewer's doorbell slot, and the count: never the waker's.
        loop {
            match publisher.next().await {
                Event::Bell { subscriber, .. } => assert_ne!(subscriber, key),
                Event::Demand { subscribers, .. } => {
                    assert_eq!(subscribers, 0);
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(writer.subscribers(), 0);

        // The waker names it no more: the publisher drops the doorbell, nothing else.
        wake_on(&board, key, &[]);
        assert!(matches!(
            publisher.next().await,
            Event::Bell { subscriber, present: false, .. } if subscriber == key
        ));
        quiet(&mut publisher).await;
    });
}

#[test]
fn a_waker_keeps_no_topic_and_a_topic_made_again_has_it() {
    run(async {
        let board = board(Security::Off, BrokerConfig::default());
        let (_doorbell, key) = waker(&board);
        // Named before anyone declares it: nothing is made for it.
        wake_on(&board, key, &["cam.result"]);
        assert_eq!(board.topics.borrow().len(), 0);

        let mut publisher = board.client("camera").await;
        publisher.declare("cam.result", 8).await;
        assert!(matches!(
            publisher.next().await,
            Event::Bell { subscriber, present: true, .. } if subscriber == key
        ));
        // Its publisher goes, with nobody subscribed: the topic and its memory go with it.
        drop(publisher);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(
            (board.topics.borrow().len(), board.topics.borrow().bytes()),
            (0, 0)
        );

        // Declared again: the new publisher is given the doorbell as it declares.
        let mut again = board.client("camera").await;
        again.declare("cam.result", 8).await;
        assert!(matches!(
            again.next().await,
            Event::Bell { subscriber, present: true, .. } if subscriber == key
        ));
        quiet(&mut again).await;
    });
}
