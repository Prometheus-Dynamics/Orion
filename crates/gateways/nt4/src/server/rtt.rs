//! A v4.1 client's connection for clock pings alone (`rtt.networktables.first.wpi.edu`):
//! each `-1` frame it sends is answered with this server's time, as on the client's own
//! connection, and nothing else is read or sent. A dashboard in a browser, which cannot see
//! WebSocket pings, keeps its connection alive and its clock in step this way. It is no
//! client of the server's: it subscribes to nothing and is announced nothing.

use orion_ws::{Heard, WsSocket};
use tokio::time::Instant;

use super::conn::Liveness;
use crate::MAX_MESSAGE;
use crate::codec::{encode_frame_shared, for_each_frame};
use crate::time::now_micros;

/// Runs it until it ends, or nothing is heard on it for as long as a client may be quiet.
pub(super) async fn serve(socket: WsSocket, liveness: Liveness) {
    let WsSocket {
        mut read,
        mut write,
        ..
    } = socket;
    let mut ping = tokio::time::interval(liveness.ping_every);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut deadline = Instant::now() + liveness.timeout;
    loop {
        tokio::select! {
            heard = read.next(MAX_MESSAGE) => match heard {
                Ok(Some(Heard::Binary)) => {
                    deadline = Instant::now() + liveness.timeout;
                    let mut answers = Vec::new();
                    // A malformed frame ends what is read of that message, as on a client's.
                    let _ = for_each_frame(read.message(), |frame| {
                        if frame.id == -1
                            && let Ok(answer) = encode_frame_shared(-1, now_micros(), &frame.value)
                        {
                            answers.push(answer);
                        }
                    });
                    for answer in answers {
                        let sent = tokio::time::timeout(liveness.timeout, write.send_binary(&answer)).await;
                        if !matches!(sent, Ok(Ok(()))) {
                            return;
                        }
                    }
                }
                Ok(Some(_)) => deadline = Instant::now() + liveness.timeout,
                Ok(None) | Err(_) => return,
            },
            _ = ping.tick() => {
                let sent = tokio::time::timeout(liveness.timeout, write.ping()).await;
                if !matches!(sent, Ok(Ok(()))) || Instant::now() > deadline {
                    return;
                }
            }
        }
    }
}
