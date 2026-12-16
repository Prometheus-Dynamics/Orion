//! The NT4 gateway, client form: the same mapping as `orion-nt4-gateway`, against an NT4
//! server that runs somewhere else. A robot controller runs the NT4 server its programs
//! talk to; a board beside it joins as one more client.
//!
//! - **The mapping is the same.** `nt4.publish` names the fields this board publishes on
//!   the server, `nt4.accept` the server's topics whose values are published here, whoever
//!   writes them there. Each is `topic:field=type@name`.
//! - **Which form runs is one setting.** `nt4.server` names the server to join. `nt4.listen`
//!   is the other form; a board is one or the other.
//! - **The link comes and goes.** The client reconnects on its own. What this board
//!   publishes is sent again when it is back, each topic's last value with it, and the
//!   accepted topics are subscribed to again and their values sent by the server.
//! - **A value that expires is withdrawn** as in the server form: the gateway publishes the
//!   NT4 topic anew, with no value, until the next sample.
//! - **The server's subscribers count here.** While a client of the server subscribes to an
//!   NT4 topic this board sends, for its values, the topic here it comes from has one more
//!   subscriber, which its publisher sees in its count: see [`wanted`]. Each NT4 topic is
//!   announced as soon as the server is there, before its first value, so that the server
//!   can say who subscribes to it.

#![cfg(target_os = "linux")]

mod wanted;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use orion_broker::Topics;
use orion_config::{ConfigError, Source};
pub use orion_nt4::team_address;
use orion_nt4::{
    Client, ClientConfig, ClientEvent, ClientHandle, Publisher, SubscribeOptions, Subscription,
    TopicEvent, Value,
};
use orion_nt4_gateway::{CommSlot, Entry, Far, Mapped, NoFar, STAMP_WITHIN_US, Waking, taken_at};
pub use orion_nt4_gateway::{
    Counters, Entry as MappingEntry, FragmentStatus, Fragments, Mapping, OWNER_MAX, Outcome,
};
use orion_server::{Sessions, WeakComm};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{debug, info};

/// What the client form of the gateway is told.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nt4ClientConfig {
    /// `nt4.server`: a host, an address or a team selector such as `team/6390`.
    pub host: String,
    /// Its port, from `nt4.server` if it says one.
    pub port: u16,
    /// `nt4.name`: what this client calls itself there.
    pub name: String,
    /// The mapping.
    pub mapping: Mapping,
}

/// Parses a host, bracketed IPv6 address or `team/<number>`, optionally followed by a port.
///
/// # Errors
///
/// If the host is empty, the team or port is invalid, or IPv6 brackets are malformed.
pub fn host_and_port(text: &str) -> Result<(String, u16), String> {
    let (host, port) = split_server(text)?;
    orion_nt4::team_number(&host)?;
    Ok((host, port))
}

fn split_server(text: &str) -> Result<(String, u16), String> {
    let port = |text: &str| {
        text.parse::<u16>()
            .map_err(|_| format!("{text:?} is not a port"))
    };
    if let Some(rest) = text.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or("a [ without its ]")?;
        return match after.strip_prefix(':') {
            Some(given) => Ok((host.to_owned(), port(given)?)),
            None if after.is_empty() => Ok((host.to_owned(), orion_nt4::DEFAULT_PORT)),
            None => Err(format!("{after:?} after the address")),
        };
    }
    match text.split_once(':') {
        // More than one colon and no brackets: an IPv6 address on its own.
        Some((_, rest)) if rest.contains(':') => Ok((text.to_owned(), orion_nt4::DEFAULT_PORT)),
        Some((host, given)) if !host.is_empty() => Ok((host.to_owned(), port(given)?)),
        None if !text.is_empty() => Ok((text.to_owned(), orion_nt4::DEFAULT_PORT)),
        _ => Err("no host".to_owned()),
    }
}

impl Nt4ClientConfig {
    /// The gateway's settings, or `None` if `nt4.server` is not set: no gateway of this
    /// form.
    ///
    /// # Errors
    ///
    /// A server that is not a host and a port, a mapping that does not hold together, or
    /// `nt4.listen` set as well: a board is a server or a client of one, not both.
    pub fn from_source(source: &mut Source) -> Result<Option<Self>, ConfigError> {
        let Some(server) = source.text("nt4.server").map(str::to_owned) else {
            return Ok(None);
        };
        let wrong = |message: String| ConfigError {
            key: "nt4.server".into(),
            message,
        };
        if source.text("nt4.listen").is_some() {
            return Err(wrong("nt4.listen is set too: one form or the other".into()));
        }
        let (host, port) = host_and_port(server.trim()).map_err(wrong)?;
        Ok(Some(Self {
            host,
            port,
            name: source.get("nt4.name", "orion".to_owned())?,
            mapping: Mapping::from_source(source)?,
        }))
    }
}

/// Publishes `entry` in `slot` if it is not, or not as `entry` says. `first`: the gateway
/// takes the topic as not announced, so one there is checked against `entry`.
fn publish_in(handle: &ClientHandle, slot: &mut Option<Publisher>, entry: &Entry, first: bool) {
    let stale = slot.as_ref().is_some_and(|publisher| {
        first && (publisher.name() != entry.nt_name || publisher.type_name() != entry.nt_type)
    });
    if stale && let Some(old) = slot.take() {
        let _ = old.unpublish();
    }
    if slot.is_none() {
        *slot = handle.publish(&entry.nt_name, &entry.nt_type).ok();
    }
}

/// The NT4 side of the client form: this client's publications on the server.
struct Publications {
    handle: ClientHandle,
    /// One for each field that goes to NT4, while it is published.
    published: Vec<Option<Publisher>>,
    /// The server's clock less this board's sample clock, in microseconds, while it is known.
    base_us: Rc<Cell<Option<i64>>>,
}

impl Publications {
    /// Announces each field of `publish` that is not, with no value yet.
    fn announce(&mut self, publish: &[Entry]) {
        for (slot, entry) in self.published.iter_mut().zip(publish) {
            publish_in(&self.handle, slot, entry, false);
        }
    }
}

/// The server's clock compared with this board's, while the server is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FarClock {
    /// The server's clock less this board's sample clock (`CLOCK_MONOTONIC`), in microseconds:
    /// added to a sample time here, in microseconds, it gives the time on the server's clock.
    /// A shared base to compare times on, not a date: the server's clock counts from when it
    /// started.
    pub offset_us: i64,
    /// The round trip of the exchange it was measured with, in microseconds.
    pub rtt_us: i64,
}

/// How the accepted topics are subscribed to: sent within 5 ms of being set. Without a
/// `periodic` a server sends them every 100 ms (NT4's default), so a robot writing every 20 ms
/// would reach the board one value in five, up to 100 ms late. 5 ms is the shortest a common
/// server sends at.
fn accepting() -> SubscribeOptions {
    SubscribeOptions {
        periodic: Some(0.005),
        ..SubscribeOptions::default()
    }
}

/// This board's sample clock, in microseconds.
fn sample_clock_us() -> i64 {
    (shm_ring::SampleTime::now().as_nanos() / 1_000) as i64
}

impl Far for Publications {
    fn set(&mut self, at: usize, entry: &Entry, value: Value, at_ns: u64, first: bool) -> bool {
        let Some(slot) = self.published.get_mut(at) else {
            return false;
        };
        publish_in(&self.handle, slot, entry, first);
        // On the server's clock, when the sample was measured, not when it is sent on. A
        // sample whose time is not on this board's clock (ahead of now, or long before: a
        // program that counts its own) is stamped as sent.
        let (at_us, now_us) = ((at_ns / 1_000) as i64, sample_clock_us());
        let at_us = if (0..STAMP_WITHIN_US).contains(&(now_us - at_us)) {
            at_us
        } else {
            now_us
        };
        let stamp = self.base_us.get().map(|base| at_us + base);
        slot.as_ref()
            .is_some_and(|publisher| publisher.set_at(value, stamp).is_ok())
    }

    // As `set`, with the value kept: the same steps, so that `set` stays as it was.
    fn set_kept(
        &mut self,
        at: usize,
        entry: &Entry,
        value: Value,
        at_ns: u64,
        first: bool,
    ) -> bool {
        let Some(slot) = self.published.get_mut(at) else {
            return false;
        };
        publish_in(&self.handle, slot, entry, first);
        let (at_us, now_us) = ((at_ns / 1_000) as i64, sample_clock_us());
        let at_us = if (0..STAMP_WITHIN_US).contains(&(now_us - at_us)) {
            at_us
        } else {
            now_us
        };
        let stamp = self.base_us.get().map(|base| at_us + base);
        slot.as_ref()
            .is_some_and(|publisher| publisher.set_at_kept(value, stamp).is_ok())
    }

    // Withdrawn and announced again, with no value: the server says who subscribes to a
    // topic only while it is announced.
    fn withdraw(&mut self, at: usize, entry: &Entry) {
        let Some(slot) = self.published.get_mut(at) else {
            return;
        };
        if let Some(publisher) = slot.take() {
            let _ = publisher.unpublish();
        }
        publish_in(&self.handle, slot, entry, false);
    }
}

/// The gateway. Dropping it stops it and leaves the server.
pub struct ClientGateway {
    inner: RefCell<Inner>,
}

struct Inner {
    mapped: Rc<RefCell<Mapped>>,
    told: Rc<dyn Fn(Option<FarClock>)>,
    comm: CommSlot,
    live: Option<Live>,
}

struct Live {
    config: Nt4ClientConfig,
    connected: Rc<Cell<bool>>,
    far: Rc<RefCell<Publications>>,
    pending_sub: Rc<RefCell<Option<Option<Subscription>>>>,
    /// The fields sent, when they changed: whose subscribers to watch.
    pending_watch: Rc<RefCell<Option<Vec<Entry>>>>,
    period: Rc<Cell<Duration>>,
    wake: Rc<Notify>,
    task: JoinHandle<()>,
}

impl Drop for Live {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl std::fmt::Debug for ClientGateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ClientGateway(active: {}, connected: {})",
            self.active(),
            self.connected()
        )
    }
}

fn spawn_live(
    mapped: &Rc<RefCell<Mapped>>,
    config: Nt4ClientConfig,
    told: Rc<dyn Fn(Option<FarClock>)>,
    comm: CommSlot,
) -> std::io::Result<Live> {
    let fields = config.mapping.publish.len();
    let mut client_config = ClientConfig::new(config.host.clone(), config.name.clone());
    client_config.port = config.port;
    let mut client = Client::start(client_config);
    let handle = client.handle();
    let names: Vec<&str> = config
        .mapping
        .accept
        .iter()
        .map(|entry| entry.nt_name.as_str())
        .collect();
    let mut accepted = if names.is_empty() {
        None
    } else {
        Some(
            handle
                .subscribe(&names, accepting())
                .map_err(std::io::Error::other)?,
        )
    };
    let connected = Rc::new(Cell::new(false));
    let base_us = Rc::new(Cell::new(None));
    let mut wanted = wanted::Wanted::new(mapped.borrow().topics(), comm.clone());
    wanted.watch(&handle, &config.mapping.publish);
    let far = Rc::new(RefCell::new(Publications {
        handle,
        published: (0..fields).map(|_| None).collect(),
        base_us: base_us.clone(),
    }));
    far.borrow_mut().announce(&config.mapping.publish);
    let pending_sub: Rc<RefCell<Option<Option<Subscription>>>> = Rc::new(RefCell::new(None));
    let pending_watch: Rc<RefCell<Option<Vec<Entry>>>> = Rc::new(RefCell::new(None));
    let task_pending_watch = pending_watch.clone();
    let period = Rc::new(Cell::new(config.mapping.period));
    let wake = Rc::new(Notify::new());

    let task_mapped = mapped.clone();
    let task_connected = connected.clone();
    let task_far = far.clone();
    let task_pending_sub = pending_sub.clone();
    let task_period = period.clone();
    let task_wake = wake.clone();
    let mut waking = Waking::new(mapped.borrow().topics(), comm);
    let (host, port) = (config.host.clone(), config.port);
    let task = tokio::task::spawn_local(async move {
        let mut interval = tokio::time::interval(task_period.get());
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let poll_out = task_mapped.borrow().has_outgoing();
            waking.tell(&task_mapped.borrow());
            wanted.tell();
            tokio::select! {
                _ = interval.tick(), if poll_out => {
                    task_mapped.borrow_mut().turn(&mut *task_far.borrow_mut());
                }
                () = waking.due(&task_mapped), if poll_out => {
                    task_mapped.borrow_mut().turn_marked(&mut *task_far.borrow_mut());
                }
                _ = task_wake.notified() => {
                    if let Some(next_sub) = task_pending_sub.borrow_mut().take() {
                        accepted = next_sub;
                    }
                    if let Some(publish) = task_pending_watch.borrow_mut().take() {
                        wanted.watch(&task_far.borrow().handle, &publish);
                    }
                    interval = tokio::time::interval(task_period.get());
                    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    task_mapped.borrow_mut().turn(&mut *task_far.borrow_mut());
                }
                event = async {
                    match &mut accepted {
                        Some(accepted) => accepted.next().await,
                        None => std::future::pending().await,
                    }
                } => match event {
                    Some(TopicEvent::Value { name, value, timestamp_us, .. }) => {
                        // When it was set, on the server's clock, read on this board's: when
                        // it was taken while the server's clock is not known.
                        let at = match base_us.get() {
                            Some(base) => taken_at(timestamp_us, base),
                            None => shm_ring::SampleTime::now(),
                        };
                        task_mapped.borrow_mut().take(&name, &value, at);
                    }
                    Some(_) => {}
                    None => break,
                },
                Some(event) = wanted.next() => wanted.take(&event),
                event = client.next_event() => match event {
                    Some(ClientEvent::Connected) => {
                        info!("nt4: joined the server at {host}:{port}");
                        task_connected.set(true);
                    }
                    Some(ClientEvent::TimeSync { offset_us, rtt_us }) => {
                        // The client's own clock and the board's both only go forward
                        // together: the difference between them is read here, once.
                        let offset_us = offset_us + orion_nt4::now_micros() - sample_clock_us();
                        base_us.set(Some(offset_us));
                        told(Some(FarClock { offset_us, rtt_us }));
                    }
                    Some(ClientEvent::Disconnected { reason }) => {
                        wanted.lost();
                        if base_us.take().is_some() {
                            told(None);
                        }
                        if task_connected.replace(false) {
                            info!("nt4: lost the server at {host}:{port}: {reason}");
                        } else {
                            debug!("nt4: no server at {host}:{port}: {reason}");
                        }
                    }
                    Some(_) => {}
                    None => break,
                },
            }
        }
    });
    Ok(Live {
        config,
        connected,
        far,
        pending_sub,
        pending_watch,
        period,
        wake,
        task,
    })
}

impl ClientGateway {
    /// Creates an idle gateway with no connection and no declared topics yet, ready to be
    /// activated later via [`ClientGateway::reconfigure`].
    #[must_use]
    pub fn idle(topics: &Rc<RefCell<Topics>>, told: impl Fn(Option<FarClock>) + 'static) -> Self {
        Self {
            inner: RefCell::new(Inner {
                mapped: Rc::new(RefCell::new(Mapped::empty(topics))),
                told: Rc::new(told),
                comm: CommSlot::default(),
                live: None,
            }),
        }
    }

    /// Starts the NT4 client and the mapping. Call it inside the comm core's task set. The
    /// server need not be there yet: the client keeps trying.
    ///
    /// # Errors
    ///
    /// If a topic that comes from NT4 cannot be declared: its name is taken.
    pub fn start(topics: &Rc<RefCell<Topics>>, config: Nt4ClientConfig) -> std::io::Result<Self> {
        Self::start_telling(topics, config, |_| {})
    }

    /// As [`ClientGateway::start`], telling `told` the server's clock compared with this
    /// board's each time it is measured anew, and `None` when the server is lost.
    ///
    /// # Errors
    ///
    /// As [`ClientGateway::start`].
    pub fn start_telling(
        topics: &Rc<RefCell<Topics>>,
        config: Nt4ClientConfig,
        told: impl Fn(Option<FarClock>) + 'static,
    ) -> std::io::Result<Self> {
        let gateway = Self::idle(topics, told);
        gateway.reconfigure(config)?;
        Ok(gateway)
    }

    /// Applies a new server address, client name, and/or mapping live without restarting the
    /// comm core.
    ///
    /// When `host`, `port`, and `name` are unchanged on an active session, the WebSocket
    /// connection and clock sync stay up while removed topics are unpublished, subscriptions
    /// are updated, and the mapping is swapped in place. When the server or client name
    /// changes, the old session is cleanly closed and a fresh client connects to the new
    /// server.
    ///
    /// # Errors
    ///
    /// If the new mapping is invalid or collides with an existing topic name; on error, the
    /// active session and mapping are left untouched.
    pub fn reconfigure(&self, config: Nt4ClientConfig) -> std::io::Result<()> {
        self.reconfigure_inner(config, None)
    }

    /// As [`ClientGateway::reconfigure`], notifying active/waiting subscribers and watchers on
    /// `sessions` when accepted internal topics change.
    ///
    /// # Errors
    ///
    /// As [`ClientGateway::reconfigure`].
    pub fn reconfigure_telling(
        &self,
        config: Nt4ClientConfig,
        sessions: &mut Sessions,
    ) -> std::io::Result<()> {
        self.reconfigure_inner(config, Some(sessions))
    }

    fn reconfigure_inner(
        &self,
        config: Nt4ClientConfig,
        sessions: Option<&mut Sessions>,
    ) -> std::io::Result<()> {
        config.mapping.check().map_err(std::io::Error::other)?;
        let inner = &mut *self.inner.borrow_mut();
        let same_server = inner.live.as_ref().is_some_and(|live| {
            live.config.host == config.host
                && live.config.port == config.port
                && live.config.name == config.name
        });
        if same_server && let Some(live) = inner.live.as_mut() {
            let mut far = live.far.borrow_mut();
            let origins = inner.mapped.borrow_mut().reconfigure(
                config.mapping.publish.clone(),
                &config.mapping.accept,
                config.mapping.max_payload,
                &mut *far,
                sessions,
            )?;
            // A field that carried on keeps its publication, at its new place; the rest are
            // withdrawn, and the new ones announced.
            let mut old = std::mem::take(&mut far.published);
            far.published = origins
                .iter()
                .map(|from| from.and_then(|from| old.get_mut(from).and_then(Option::take)))
                .collect();
            for publisher in old.into_iter().flatten() {
                let _ = publisher.unpublish();
            }
            far.announce(&config.mapping.publish);
            let names: Vec<&str> = config
                .mapping
                .accept
                .iter()
                .map(|entry| entry.nt_name.as_str())
                .collect();
            let next_sub = if names.is_empty() {
                None
            } else {
                Some(
                    far.handle
                        .subscribe(&names, accepting())
                        .map_err(std::io::Error::other)?,
                )
            };
            drop(far);
            *live.pending_sub.borrow_mut() = Some(next_sub);
            *live.pending_watch.borrow_mut() = Some(config.mapping.publish.clone());
            live.period.set(config.mapping.period);
            live.config = config;
            live.wake.notify_one();
            return Ok(());
        }
        // Server or client identity changed (or starting from idle): validate and swap the
        // broker-side mapping before tearing down the existing connection.
        inner.mapped.borrow_mut().reconfigure(
            config.mapping.publish.clone(),
            &config.mapping.accept,
            config.mapping.max_payload,
            &mut NoFar,
            sessions,
        )?;
        // A new connection has none of the fields: each is announced again.
        inner.mapped.borrow_mut().resend_all();
        if inner.live.take().is_some() {
            (inner.told)(None);
        }
        let live = spawn_live(
            &inner.mapped,
            config,
            inner.told.clone(),
            inner.comm.clone(),
        )?;
        inner.live = Some(live);
        Ok(())
    }

    /// Stops any active NT4 connection and withdraws all accepted internal topics.
    pub fn stop(&self) {
        self.stop_inner(None);
    }

    /// As [`ClientGateway::stop`], notifying subscribers and watchers on `sessions`.
    pub fn stop_telling(&self, sessions: &mut Sessions) {
        self.stop_inner(Some(sessions));
    }

    fn stop_inner(&self, sessions: Option<&mut Sessions>) {
        let inner = &mut *self.inner.borrow_mut();
        if inner.live.take().is_some() {
            (inner.told)(None);
        }
        inner.mapped.borrow_mut().clear(&mut NoFar, sessions);
    }

    /// Has the gateway wake when a field marked `*` gets a sample, reaching the publishers
    /// through `comm`. Without it, those fields are sent at the period.
    pub fn wake_through(&self, comm: WeakComm) {
        let inner = self.inner.borrow();
        *inner.comm.borrow_mut() = Some(comm);
        if let Some(live) = &inner.live {
            live.wake.notify_one();
        }
    }

    /// Whether the gateway is currently configured to talk to a server.
    #[must_use]
    pub fn active(&self) -> bool {
        self.inner.borrow().live.is_some()
    }

    /// The active configuration, or `None` when idle.
    #[must_use]
    pub fn config(&self) -> Option<Nt4ClientConfig> {
        self.inner
            .borrow()
            .live
            .as_ref()
            .map(|live| live.config.clone())
    }

    /// Whether the server is there.
    #[must_use]
    pub fn connected(&self) -> bool {
        self.inner
            .borrow()
            .live
            .as_ref()
            .is_some_and(|live| live.connected.get())
    }

    /// The connected server, separate from the configured address or team selector.
    #[must_use]
    pub fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        let inner = self.inner.borrow();
        let live = inner.live.as_ref()?;
        live.far.borrow().handle.peer_addr()
    }

    /// What has been counted.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.inner.borrow().mapped.borrow().counters()
    }
}

#[cfg(test)]
mod tests {
    use super::host_and_port;

    #[test]
    fn discovery_requires_an_explicit_valid_team_and_keeps_literal_addresses_literal() {
        for value in [
            "team/",
            "team/0",
            "team/25600",
            "team/x",
            "team/1/2",
            "team/-1",
        ] {
            assert!(host_and_port(value).is_err(), "{value}");
        }
        for host in [
            "team/1",
            "team/6390",
            "team/25599",
            "10.63.90.2",
            "robot.local",
        ] {
            assert_eq!(host_and_port(host), Ok((host.to_owned(), 5810)));
            assert_eq!(
                host_and_port(&format!("{host}:5811")),
                Ok((host.to_owned(), 5811))
            );
        }
    }

    #[test]
    fn a_server_is_a_host_and_maybe_a_port() {
        let good = |text: &str| host_and_port(text).expect(text);
        assert_eq!(good("10.0.0.2"), ("10.0.0.2".to_owned(), 5810));
        assert_eq!(
            good("controller.local:5811"),
            ("controller.local".to_owned(), 5811)
        );
        assert_eq!(good("[fe80::1]:5811"), ("fe80::1".to_owned(), 5811));
        assert_eq!(good("[fe80::1]"), ("fe80::1".to_owned(), 5810));
        assert_eq!(good("fe80::1"), ("fe80::1".to_owned(), 5810));
        for bad in [
            "",
            ":5810",
            "host:port",
            "host:70000",
            "[fe80::1",
            "[fe80::1]5810",
        ] {
            assert!(host_and_port(bad).is_err(), "{bad}");
        }
    }
}
