//! What the broker gives an app: never a ring another program writes.

use orion_broker::BrokerConfig;
use orion_server::{Error, Principal, Security};

use crate::broker::{board, publish, run};
use crate::common::{Client, Event, FIELDS, Wire};

#[test]
fn an_app_and_another_program_are_never_given_the_same_ring() {
    run(async {
        let board = board(Security::On, BrokerConfig::default());
        let app = |uid| {
            let principal = Principal::App { uid, gid: 990 };
            Client::open(Wire::Mem(board.connector.connect(principal)), "addon")
        };
        let mut watcher = board.client("display").await;
        watcher.subscribe("cpu.temp", None, b"").await;
        assert!(matches!(watcher.next().await, Event::State { .. }));

        // An app's topic, taken over by the program whose name it is: another ring.
        let mut first = app(900).await;
        let (_, mut theirs, _keep) = first.declare("cpu.temp", 8).await;
        publish(&mut theirs, 1);
        drop(first);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        // The same app coming back carries on in its own; another app does not.
        let mut first = app(900).await;
        let (_, writer, _keep) = first.declare("cpu.temp", 8).await;
        assert_eq!(writer.published(), 1);
        drop(first);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let mut second = app(901).await;
        let (_, writer, _keep) = second.declare("cpu.temp", 8).await;
        assert_eq!(writer.published(), 0);
        drop(second);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let mut sensor = board.client("sensor").await;
        let (_, mut writer, _keep) = sensor.declare("cpu.temp", 8).await;
        publish(&mut writer, 2);
        assert_eq!((writer.published(), theirs.published()), (1, 1));

        // And while that program is away, the app is not given its ring.
        drop(sensor);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let mut first = app(900).await;
        let refused = first
            .send(&Client::declaration("cpu.temp", &FIELDS, 8), &[])
            .await;
        assert!(matches!(
            first.next().await,
            Event::Refused { request_seq, error: Some(Error::Denied), .. } if request_seq == refused
        ));
        let mut sensor = board.client("sensor").await;
        let (_, writer, _keep) = sensor.declare("cpu.temp", 8).await;
        assert_eq!(writer.published(), 1, "the ring it left");
    });
}
