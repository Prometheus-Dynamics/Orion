//! A value the NT4 server sets is published on a board that is its client as sampled when the
//! server set it, read on the board's clock once the server's clock is known there.

use std::time::{Duration, Instant};

use orion::topics::{FieldId, SampleTime};
use orion::{Address, Orion};
use orion_nt4::{Properties, Value};

use crate::client_gateway::{Board, WAIT, server};

/// How far before now the server stamps its values.
const BEFORE_US: i64 = 50_000;

#[test]
fn a_value_from_the_server_keeps_the_time_it_was_set() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let server = server(0).await;
        let host = server.handle();
        let board = Board::start("nt-time", server.local_addr().port());
        let orion =
            Orion::connect(&Address::Local(board.socket.clone()), "reader").expect("connect");
        let mut state = orion.subscribe("robot.state").expect("subscribe");
        host.publish("/Robot/mode", "string", Properties::new())
            .expect("publish");

        // Until the board knows the server's clock its values are stamped when taken: set
        // values 50 ms old until one arrives that old, each new so that it is seen.
        let at_least = i128::from(BEFORE_US - 5_000) * 1_000;
        let tried = Instant::now();
        let mut sent = 0_u32;
        let mut oldest = 0_i128;
        loop {
            assert!(
                tried.elapsed() < WAIT,
                "no value kept the time it was set: the oldest was {oldest} ns old"
            );
            sent += 1;
            let text = format!("m{sent}");
            let stamp = orion_nt4::now_micros() - BEFORE_US;
            host.set_value_at("/Robot/mode", Value::String(text.clone()), stamp, false)
                .expect("set");
            let seen = Instant::now();
            let age = loop {
                orion.pump(Duration::from_millis(1)).expect("pump");
                if let Some(sample) = state.latest(FieldId(1))
                    && sample.payload == text.as_bytes()
                {
                    let now = SampleTime::now().as_nanos();
                    break Some(i128::from(now) - i128::from(sample.time.as_nanos()));
                }
                if seen.elapsed() > Duration::from_secs(1) {
                    break None;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            if let Some(age) = age {
                oldest = oldest.max(age);
                if age >= at_least {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
}
