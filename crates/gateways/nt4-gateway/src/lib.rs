//! The NT4 gateway: topics to NetworkTables 4 and back.
//!
//! It runs inside the comm core as an NT4 server. Programs that speak NT4 connect to it and
//! see the topics the configuration names, under the names and types the configuration
//! gives them; what they write to the NT4 topics the configuration accepts is published
//! here as topics of the comm core's own.
//!
//! - **The mapping is configuration.** `nt4.publish` and `nt4.accept` are lists of
//!   `topic:field=type@name`. Nothing here knows what a name means or who reads it.
//! - **Latest value, at a period.** NT4 carries the latest value of a topic, not a stream.
//!   Every `nt4.period_ms` the gateway looks at each mapped field and, if it has a newer
//!   sample, sets the NT4 topic to it. A sample replaced within one period is never sent.
//!   Nothing is read by a publisher's leave: the gateway is a reader of the ring like any
//!   other, and a publisher pays nothing for it.
//! - **A value that expires is withdrawn.** A topic declared with an expiry has no value
//!   once its newest sample is older than that. The gateway then deletes the NT4 topic, so
//!   that NT4 clients do not go on reading a value nobody stands behind, and announces it
//!   again with the next sample. Age is counted from when the gateway read the sample, on
//!   its own clock. A topic without an expiry keeps its last value in NT4, as its ring
//!   keeps it here.
//! - **What comes back is the comm core's own.** For each topic named in `nt4.accept` the
//!   gateway declares a topic with the mapped fields and publishes what NT4 clients write.
//!   A value of another type than the field's is dropped, and said once.

#![cfg(target_os = "linux")]

pub mod convert;
mod fragments;
mod mapped;
mod mapping;
mod names;
mod wake;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use orion_broker::Topics;
use orion_nt4::{Properties, Server, ServerConfig, ServerEvent, ServerHandle};
use orion_server::{Sessions, WeakComm};
use shm_ring::SampleTime;
use tokio::sync::Notify;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tracing::debug;

pub use fragments::{FragmentStatus, Fragments, OWNER_MAX, Outcome};
pub use mapped::{Counters, Far, Mapped, NoFar, STAMP_WITHIN_US, taken_at};
pub use mapping::{EVERY_MAX_HZ, Entry, Mapping, Nt4Config, Nt4Listen, field_type};
pub use orion_nt4::{SUBPROTOCOL_V4_0, SUBPROTOCOL_V4_1};
pub use wake::{CommSlot, WAKE_FLOOR, Waking};

/// The NT4 side of the server form: the table of the server the gateway runs.
struct Table(ServerHandle);

impl Far for Table {
    fn set(
        &mut self,
        _at: usize,
        entry: &Entry,
        value: orion_nt4::Value,
        _at_ns: u64,
        first: bool,
    ) -> bool {
        if first {
            let made = self
                .0
                .publish(&entry.nt_name, &entry.nt_type, Properties::new());
            if made.is_err() {
                return false;
            }
        }
        self.0.set_value(&entry.nt_name, value).is_ok()
    }

    fn set_kept(
        &mut self,
        _at: usize,
        entry: &Entry,
        value: orion_nt4::Value,
        at_ns: u64,
        first: bool,
    ) -> bool {
        if first {
            let made = self
                .0
                .publish(&entry.nt_name, &entry.nt_type, Properties::new());
            if made.is_err() {
                return false;
            }
        }
        // Every value: on this server's clock, when the sample was measured. A sample whose
        // time is not on this board's clock (ahead of now, or long before) is stamped as sent.
        let now_us = self.0.now_us();
        let now_ns = SampleTime::now().as_nanos();
        let age_us = i64::try_from(now_ns.saturating_sub(at_ns) / 1_000).unwrap_or(i64::MAX);
        let stamp = if at_ns <= now_ns && age_us < STAMP_WITHIN_US {
            now_us - age_us
        } else {
            now_us
        };
        self.0
            .set_value_at(&entry.nt_name, value, stamp, true)
            .is_ok()
    }

    fn withdraw(&mut self, _at: usize, entry: &Entry) {
        let _ = self.0.delete(&entry.nt_name);
    }
}

/// The gateway. Dropping it stops it and closes its NT4 server.
pub struct Gateway {
    state: Rc<RefCell<Mapped>>,
    mapping: RefCell<Mapping>,
    listen: Nt4Listen,
    local_addr: SocketAddr,
    host: ServerHandle,
    period: Rc<Cell<Duration>>,
    wake: Rc<Notify>,
    comm: CommSlot,
    task: JoinHandle<()>,
    /// Kept so that it serves for as long as the gateway lives.
    server: Server,
}

impl std::fmt::Debug for Gateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Gateway({})", self.local_addr)
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Gateway {
    /// Starts the NT4 server and the mapping. Call it inside the comm core's task set.
    ///
    /// # Errors
    ///
    /// If the address cannot be listened on, or a topic that comes from NT4 cannot be
    /// declared: its name is taken.
    pub async fn start(topics: &Rc<RefCell<Topics>>, config: Nt4Config) -> std::io::Result<Self> {
        config.mapping.check().map_err(std::io::Error::other)?;
        let current_mapping = config.mapping.clone();
        let Mapping {
            period,
            publish,
            accept,
            max_payload,
        } = config.mapping;
        let mapped = Mapped::new(topics, publish, &accept, max_payload)?;
        let server = Server::start(ServerConfig {
            bind: match config.listen {
                Nt4Listen::Port(addr) => addr,
                Nt4Listen::Ws => SocketAddr::from(([0, 0, 0, 0], 0)),
            },
            listen: matches!(config.listen, Nt4Listen::Port(_)),
            emit_local_values: false,
            ..ServerConfig::default()
        })
        .await
        // The socket's own error, so a caller can tell an address that is taken from
        // anything else.
        .map_err(|error| match error {
            orion_nt4::Error::Io(error) => error,
            other => std::io::Error::other(other),
        })?;
        let local_addr = server.local_addr();
        let host = server.handle();
        let mut events = host.events();
        let state = Rc::new(RefCell::new(mapped));
        let period_cell = Rc::new(Cell::new(period));
        let wake = Rc::new(Notify::new());
        let running = state.clone();
        let task_host = host.clone();
        let task_period = period_cell.clone();
        let task_wake = wake.clone();
        let comm = CommSlot::default();
        let mut waking = Waking::new(topics, comm.clone());
        // The server's clock less this board's sample clock. Both only go forward together:
        // the difference is read once.
        let base_us = orion_nt4::now_micros() - (SampleTime::now().as_nanos() / 1_000) as i64;
        let task = tokio::task::spawn_local(async move {
            let mut table = Table(task_host);
            let mut interval = tokio::time::interval(task_period.get());
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                let poll_out = running.borrow().has_outgoing();
                waking.tell(&running.borrow());
                tokio::select! {
                    _ = interval.tick(), if poll_out => running.borrow_mut().turn(&mut table),
                    () = waking.due(&running), if poll_out => {
                        running.borrow_mut().turn_marked(&mut table);
                    }
                    _ = task_wake.notified() => {
                        interval = tokio::time::interval(task_period.get());
                        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        running.borrow_mut().turn(&mut table);
                    }
                    event = events.recv() => match event {
                        Ok(ServerEvent::ValueChanged {
                            name,
                            value,
                            timestamp_us,
                            client: Some(_),
                        }) => {
                            // When the client set it, on the server's clock: the same here.
                            let at = taken_at(timestamp_us, base_us);
                            running.borrow_mut().take(&name, &value, at);
                        }
                        Ok(_) => {}
                        // Events were missed: what the topics hold now is what counts. Only
                        // clients write these: the gateway writes none of them itself.
                        Err(RecvError::Lagged(missed)) => {
                            debug!("nt4: {missed} events missed, reading every accepted topic");
                            let mut mapped = running.borrow_mut();
                            let names: Vec<String> = mapped.accepted().map(str::to_owned).collect();
                            for name in names {
                                if let Some(value) = table.0.value(&name) {
                                    mapped.take(&name, &value, SampleTime::now());
                                }
                            }
                        }
                        Err(RecvError::Closed) => break,
                    },
                }
            }
        });
        Ok(Self {
            state,
            mapping: RefCell::new(current_mapping),
            listen: config.listen,
            local_addr,
            host,
            period: period_cell,
            wake,
            comm,
            task,
            server,
        })
    }

    /// Has the gateway wake when a field marked `*` gets a sample, reaching the publishers
    /// through `comm`. Without it, those fields are sent at the period.
    pub fn wake_through(&self, comm: WeakComm) {
        *self.comm.borrow_mut() = Some(comm);
        self.wake.notify_one();
    }

    /// Replaces the live mapping (`nt4.publish`, `nt4.accept`, `nt4.period_ms`,
    /// `nt4.max_payload`) while keeping connected NT4 clients attached.
    ///
    /// # Errors
    ///
    /// If the new mapping is invalid or collides with an existing topic name; on error, the
    /// active mapping is left untouched.
    pub fn reconfigure(&self, mapping: Mapping) -> std::io::Result<()> {
        self.reconfigure_inner(mapping, None)
    }

    /// As [`Gateway::reconfigure`], notifying active/waiting subscribers and watchers on
    /// `sessions` when accepted internal topics change.
    ///
    /// # Errors
    ///
    /// As [`Gateway::reconfigure`].
    pub fn reconfigure_telling(
        &self,
        mapping: Mapping,
        sessions: &mut Sessions,
    ) -> std::io::Result<()> {
        self.reconfigure_inner(mapping, Some(sessions))
    }

    fn reconfigure_inner(
        &self,
        mapping: Mapping,
        sessions: Option<&mut Sessions>,
    ) -> std::io::Result<()> {
        mapping.check().map_err(std::io::Error::other)?;
        let mut table = Table(self.host.clone());
        self.state.borrow_mut().reconfigure(
            mapping.publish.clone(),
            &mapping.accept,
            mapping.max_payload,
            &mut table,
            sessions,
        )?;
        self.period.set(mapping.period);
        *self.mapping.borrow_mut() = mapping;
        self.wake.notify_one();
        Ok(())
    }

    /// The mapping currently in force.
    #[must_use]
    pub fn mapping(&self) -> Mapping {
        self.mapping.borrow().clone()
    }

    /// How clients reach this gateway (`Port` or `Ws`).
    #[must_use]
    pub const fn listen(&self) -> Nt4Listen {
        self.listen
    }

    /// Where NT4 clients connect. With `nt4.listen = ws`, the address is not one.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Serves an NT4 client whose connection a WebSocket listener this gateway shares
    /// upgraded: one that asked for [`orion_nt4::SUBPROTOCOL_V4_1`] or
    /// [`orion_nt4::SUBPROTOCOL_V4_0`].
    pub fn take(&self, socket: orion_ws::WsSocket) {
        self.server.take(socket);
    }

    /// As [`Gateway::take`], from a task of its own.
    #[must_use]
    pub fn taker(&self) -> orion_nt4::Taker {
        self.server.taker()
    }

    /// The underlying NT4 server's thread-safe host handle.
    #[must_use]
    pub fn host(&self) -> ServerHandle {
        self.host.clone()
    }

    /// Connected NT4 clients.
    #[must_use]
    pub fn clients(&self) -> Vec<orion_nt4::ClientInfo> {
        self.host.clients()
    }

    /// Published NT4 topics, sorted by name.
    #[must_use]
    pub fn topics(&self) -> Vec<orion_nt4::TopicSnapshot> {
        self.host.topics()
    }

    /// What has been counted.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.state.borrow().counters()
    }
}
