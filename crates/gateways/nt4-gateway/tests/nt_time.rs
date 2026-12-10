//! A value an NT4 client writes is published on the board as sampled when the client set it,
//! on the server's clock read on the board's, not when the gateway took it. A time ahead of
//! now is taken as now.

use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime};
use orion::{Address, Orion};
use orion_nt4::Value;

use crate::gateway::{Board, WAIT, connect};

/// How far before now the client stamps its value.
const BEFORE_US: i64 = 50_000;

#[test]
fn a_value_written_to_nt4_keeps_the_time_it_was_set() {
    let board = Board::start("nt-time");
    let orion = Orion::connect(&Address::Local(board.socket.clone()), "reader").expect("connect");
    let mut setpoint = orion.subscribe("panel.setpoint").expect("subscribe");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let client = connect(board.nt4, "robot").await;
        let handle = client.handle();
        let tried = Instant::now();
        while handle.time_offset_us().is_none() {
            assert!(
                tried.elapsed() < WAIT,
                "the client never learned the server's clock"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let publisher = handle
            .publish("/Panel/setpoint", "double")
            .expect("publish");

        // The age on the board of the sample holding `want`, read when it is seen there.
        let mut age_when_seen = async |want: f64| -> i128 {
            let tried = Instant::now();
            loop {
                assert!(tried.elapsed() < WAIT, "{want} never reached the board");
                orion.pump(Duration::from_millis(1)).expect("pump");
                if let Some(sample) = setpoint.latest(FieldId(0))
                    && sample.payload == want.to_le_bytes()
                {
                    let now = SampleTime::now().as_nanos();
                    return i128::from(now) - i128::from(sample.time.as_nanos());
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };

        // Set 50 ms ago on the server's clock: 50 ms old on the board's, at least.
        let stamp = handle.server_time_us() - BEFORE_US;
        publisher
            .set_at(Value::Double(7.0), Some(stamp))
            .expect("set");
        let age = age_when_seen(7.0).await;
        let at_least = i128::from(BEFORE_US - 5_000) * 1_000;
        assert!(
            age >= at_least,
            "sampled {age} ns before it was seen: not when it was set"
        );

        // Ahead of now: taken as now, never a time to come.
        let ahead = handle.server_time_us() + 10_000_000;
        publisher
            .set_at(Value::Double(8.0), Some(ahead))
            .expect("set");
        let age = age_when_seen(8.0).await;
        assert!(age >= 0, "sampled {} ns from now", -age);
        assert!(age < i128::from(WAIT.as_nanos() as u64), "{age}");
    });
}
