//! Records and actions for the local server, answered in its own process: a node logic of two
//! parts, so a device on a port is a resource whose actions run like any board's.
//!
//! It is a session of the local server's comm core, in memory, attached as node logic is on a
//! board: the relay checks each request at the door and passes it here, and the answers go back
//! through it. It keeps nothing across restarts: a device declares again when it comes back.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use orion_action_list::Actions;
use orion_msg_session::{Hello, NodeAnswer, NodeAttach, NodeGone, NodeQuiet, NodeRequest, Ping};
use orion_msg_session::{Roles, Welcome};
use orion_record_service::Records;
use orion_reply::{Asked, Out};
use orion_server::{Comm, FdSet, Principal, mem};
use orion_store::{Store, StoreConfig};
use orion_types::NodeName;
use orion_wire::{Body, Bytes, Decode, encode_body, frame, kind};
use tokio::time::{Instant, sleep_until};

/// The largest frame either way.
const MAX_FRAME: usize = 64 * 1024;

/// The kinds answered here: records and actions, as the relay is told to pass them.
const KINDS: &[u8] = &[
    kind::PUT,
    kind::GET,
    kind::WATCH,
    kind::ACTION_REGISTER,
    kind::ACTION_RUN,
    kind::ACTION_PROGRESS,
    kind::ACTION_RESULT,
    kind::ACTION_CANCEL,
    kind::ACTION_ATTACH,
    kind::ACTION_CALLER_GONE,
];

/// The relay's routes for those kinds.
pub(crate) fn routes() -> Vec<orion_relay::Route> {
    [orion_relay::RECORDS, orion_relay::ACTIONS].concat()
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

/// Starts the node's session on `comm`, inside its `LocalSet`.
pub(crate) fn start(comm: &Comm, node: NodeName) {
    let (server, client) = mem::pair(
        Principal::Local { uid: 0, gid: 0 },
        Roles::NODE,
        4 * MAX_FRAME,
    );
    comm.attach(server);
    let weak = comm.downgrade();
    tokio::task::spawn_local(async move {
        if let Err(error) = run(client, node).await
            && weak.upgrade().is_some()
        {
            tracing::warn!(%error, "the local server's records and actions stopped");
        }
    });
}

/// Answers, queued while a request is handled and sent after: the session's send waits, an
/// answer is made without.
struct Queue {
    frames: Vec<u8>,
    ends: Vec<usize>,
    scratch: Vec<u8>,
    encoded: Vec<u8>,
    seq: u16,
}

impl Queue {
    /// Queues `body`; whether it fit a frame.
    fn push<B: Body>(&mut self, body: &B) -> bool {
        self.seq = self.seq.wrapping_add(1);
        let Ok(len) = encode_body(body, self.seq, &mut self.encoded) else {
            return false;
        };
        self.frames.extend_from_slice(&self.encoded[..len]);
        self.ends.push(self.frames.len());
        true
    }

    async fn flush(&mut self, connection: &mut mem::MemConnection) -> std::io::Result<()> {
        let mut start = 0;
        for &end in &self.ends {
            connection.send(&self.frames[start..end], &[]).await?;
            start = end;
        }
        self.frames.clear();
        self.ends.clear();
        Ok(())
    }
}

impl Out for Queue {
    fn frame(&mut self, session: u32, kind: u8, payload: &[u8], may_drop: bool) {
        let answer = NodeAnswer {
            session,
            kind,
            may_drop,
            payload: Bytes(payload),
        };
        if self.push(&answer) {
            return;
        }
        // A result too large for a frame: its run failed, saying so, so its caller is not left
        // waiting. The wrapper around it takes at most a few bytes more than when empty.
        if kind == orion_wire::kind::ACTION_RESULT {
            let mut out = vec![0_u8; MAX_FRAME];
            let empty = NodeAnswer {
                payload: Bytes(&[]),
                ..answer
            };
            let around = encode_body(&empty, 0, &mut out).map_or(MAX_FRAME, |len| len + 4);
            let body = MAX_FRAME.saturating_sub(around);
            if let Some(len) = orion_msg_actions::fit_result(payload, body, &mut out)
                && self.push(&NodeAnswer {
                    payload: Bytes(&out[..len]),
                    ..answer
                })
            {
                return;
            }
        }
        tracing::warn!(
            session,
            kind,
            bytes = payload.len(),
            "an answer too large for a frame was dropped"
        );
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        &mut self.scratch
    }
}

struct Node {
    records: Records,
    actions: Actions,
    started: Instant,
}

impl Node {
    fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    fn request(&mut self, asked: &Asked<'_>, out: &mut dyn Out) {
        let now = self.now_ms();
        let answered = if Records::KINDS.contains(&asked.kind) {
            let actions = &self.actions;
            let in_flight = |session, names: &[String]| actions.asked_by(session, names);
            self.records
                .request(asked, (wall_ms(), now), &in_flight, out)
        } else {
            self.actions.request(asked, now, out)
        };
        if let Err(error) = answered {
            let said = self
                .actions
                .take_said()
                .or_else(|| self.records.take_detail());
            match said {
                Some(words) => out.refuse_with(asked, error, &words),
                None => out.refuse(asked, error),
            }
        }
    }

    fn deadline(&self) -> Option<Instant> {
        [self.actions.next_deadline(), self.records.reclaim_at()]
            .into_iter()
            .flatten()
            .min()
            .map(|due| self.started + Duration::from_millis(due))
    }
}

async fn run(mut connection: mem::MemConnection, node: NodeName) -> std::io::Result<()> {
    let mut out = Queue {
        frames: Vec::new(),
        ends: Vec::new(),
        scratch: vec![0; MAX_FRAME],
        encoded: vec![0; MAX_FRAME],
        seq: 0,
    };
    let mut buf = vec![0_u8; MAX_FRAME];
    let mut fds = FdSet::default();
    out.push(&Hello {
        name: "local-server-node",
        roles: Roles::NODE,
        max_frame: MAX_FRAME as u32,
        revision: frame::INTERFACE_REVISION,
        level: frame::INTERFACE_LEVEL,
    });
    out.flush(&mut connection).await?;
    let heartbeat = loop {
        let Some(len) = connection.recv(&mut buf, &mut fds).await? else {
            return Err(std::io::Error::other("closed before welcome"));
        };
        fds = FdSet::default();
        let view = frame::decode(&buf[..len]).map_err(|_| std::io::Error::other("a bad frame"))?;
        if view.kind() == kind::WELCOME {
            let welcome = Welcome::decode(view.payload())
                .map_err(|_| std::io::Error::other("a bad welcome"))?;
            break Duration::from_millis(u64::from(welcome.heartbeat_ms.max(1)));
        }
    };
    out.push(&NodeAttach {
        kinds: Bytes(KINDS),
    });
    out.flush(&mut connection).await?;
    let mut node = Node {
        records: Records::new(Store::new(node.clone(), StoreConfig::default())),
        actions: Actions::new(node),
        started: Instant::now(),
    };
    let mut next_ping = Instant::now() + heartbeat;
    loop {
        let wake = node.deadline().map_or(next_ping, |due| due.min(next_ping));
        tokio::select! {
            () = sleep_until(wake) => {
                let (now, wall) = (node.now_ms(), wall_ms());
                node.actions.tick(now, &mut out);
                node.records.reclaim(now, wall, &mut out);
                if Instant::now() >= next_ping {
                    out.push(&Ping { now_ms: now });
                    next_ping = Instant::now() + heartbeat;
                }
            }
            received = connection.recv(&mut buf, &mut fds) => {
                let Some(len) = received? else {
                    return Err(std::io::Error::other("the comm core closed the session"));
                };
                fds = FdSet::default();
                let Ok(view) = frame::decode(&buf[..len]) else { continue };
                match view.kind() {
                    kind::NODE_REQUEST => {
                        if let Ok(passed) = NodeRequest::decode(view.payload()) {
                            node.request(&Asked::new(&passed), &mut out);
                        }
                    }
                    kind::NODE_GONE => {
                        if let Ok(gone) = NodeGone::decode(view.payload()) {
                            let now = node.now_ms();
                            node.records.gone(gone.session, wall_ms(), &mut out);
                            node.actions.gone(gone.session, now, &mut out);
                        }
                    }
                    kind::NODE_QUIET => {
                        if let Ok(quiet) = NodeQuiet::decode(view.payload()) {
                            let now = node.now_ms();
                            node.records
                                .resources_mut()
                                .quiet(quiet.session, quiet.quiet_ms, now);
                        }
                    }
                    _ => {}
                }
            }
        }
        out.flush(&mut connection).await?;
    }
}
