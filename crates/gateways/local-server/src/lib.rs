//! Cross-platform embeddable local Orion peer and NetworkTables 4 (NT4) server.
//!
//! Designed for desktop applications (Linux, Windows, and macOS) that need to host a local
//! Orion peer (default `0.0.0.0:9200`) and NT4 server (default `0.0.0.0:5810`) in-process so
//! remote boards, cameras, and NT4 tools can connect directly to the workstation for bench
//! testing without a separate physical controller.
//!
//! - **Thread-safe handle**: [`LocalServer`] is `Send + Sync` and owns a dedicated single-threaded
//!   Tokio `LocalSet` worker thread. Dropping it (or calling [`LocalServer::stop`]) says mDNS
//!   goodbye, closes all listeners and NT4 connections, and joins the worker thread cleanly.
//! - **Live NT4 control**: start, stop, rebind, or hot-reload Orion <-> NT4 bridge mappings at
//!   runtime either via [`LocalServer::start_nt4`], [`LocalServer::stop_nt4`], and
//!   [`LocalServer::reconfigure_nt4`], or remotely over any Orion session (`NT4_CONFIG_ASK` /
//!   `NT4_CONFIG_SET`).
//! - **Full live observability**: inspect connected Orion clients ([`LocalServer::orion_clients`]),
//!   connected NT4 clients ([`LocalServer::nt4_clients`]), published Orion topics
//!   ([`LocalServer::orion_topics`]), published NT4 topics ([`LocalServer::nt4_topics`]), or grab
//!   a complete [`LocalServerStatus`] snapshot in one call ([`LocalServer::status`]).
//! - **Devices on the computer's USB ports** (feature `devices`, with
//!   [`LocalServerConfig::devices`]): a microcontroller plugged in that speaks the wire is a
//!   resource of kind `device`, named after its hello, with its topics and its actions, which
//!   any client runs as it would a board's. Found by what each port answers, never by a list
//!   of products ([`orion_serial_ports`]); records and actions are answered in this process.
//!   [`LocalServer::device_ports`] says what each port is doing, and
//!   [`LocalServer::release_port`] lets one go for a flasher.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod heap_broker;
mod heap_topics;
mod hello;
#[cfg(feature = "devices")]
mod node;
mod nt4;
mod nt4_mapping;
mod worker;

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::thread::JoinHandle;

use orion_keys::fingerprint;
use orion_server::{Limits, Security, SessionInfo, Stats};
use orion_types::NodeName;
use tokio::sync::mpsc;
use tracing::info;

pub use heap_broker::{OrionFieldInfo, OrionTopicInfo};
pub use nt4_mapping::{
    Nt4BridgeCounters, Nt4Mapping, Nt4RuleEntry, Nt4ServerSettings, Nt4ServerStatus,
};
pub use orion_nt4::{
    ClientInfo as Nt4ClientInfo, Properties as Nt4Properties, ServerEvent as Nt4ServerEvent,
    ServerHandle as Nt4ServerHandle, TopicOwner as Nt4TopicOwner,
    TopicSnapshot as Nt4TopicSnapshot, Value as Nt4Value,
};
pub use orion_server::{Limits as CommLimits, Security as CommSecurity, Stats as CommStats};

#[cfg(feature = "devices")]
pub use orion_serial_ports::{
    Candidate, Fault, PortSource, PortState, PortStatus, PortsConfig, UNFRAMED, UsbIds,
};
use worker::{Command, StartedInfo, run_worker};

/// Default Orion TCP peer port (`9200`).
pub const DEFAULT_PEER_PORT: u16 = 9200;
/// Default NT4 WebSocket server port (`5810`).
pub const DEFAULT_NT4_PORT: u16 = orion_nt4::DEFAULT_PORT;

/// Error returned when starting or reconfiguring [`LocalServer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalServerError(pub String);

impl fmt::Display for LocalServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LocalServerError {}

/// Configuration for [`LocalServer::start`].
#[derive(Clone, Debug)]
pub struct LocalServerConfig {
    /// Orion node name advertised in `Welcome`, signed `Identity`, and mDNS.
    pub node_name: NodeName,
    /// Cluster name advertised in `Identity` and mDNS.
    pub cluster: String,
    /// Orion `orion+tcp` bind address (default `0.0.0.0:9200`). Use port `0` for ephemeral.
    pub peer_listen: SocketAddr,
    /// Optional Orion WebSocket (`orion.v1`) bind address for browser clients.
    pub ws_listen: Option<SocketAddr>,
    /// Whether to announce `_orion._tcp` over mDNS on non-loopback interfaces (default `true`).
    pub mdns: bool,
    /// Security mode (`Security::Off` by default for open local bench testing).
    pub security: Security,
    /// Optional directory for persistent identity & trust keys (`None` uses in-memory keys).
    pub keys_dir: Option<PathBuf>,
    /// Optional built-in NT4 server (`listen` mode, default `Some(0.0.0.0:5810)`).
    pub nt4: Option<Nt4ServerSettings>,
    /// Optional `hello.family` / mDNS `family=` metadata.
    pub family: Option<String>,
    /// Optional `hello.serial` / mDNS `serial=` metadata.
    pub serial: Option<String>,
    /// Optional `hello.model` / mDNS `model=` metadata.
    pub model: Option<String>,
    /// Optional `hello.name` display-name fact.
    pub display_name: Option<String>,
    /// Additional static `hello.<key>` facts.
    pub facts: Vec<(String, String)>,
    /// Server session/frame limits.
    pub limits: Limits,
    /// The devices on the computer's serial ports: `Some(PortsConfig::default())` finds them
    /// on its USB serial ports. `None`, the default, opens no port.
    #[cfg(feature = "devices")]
    pub devices: Option<PortsConfig>,
}

impl Default for LocalServerConfig {
    fn default() -> Self {
        Self {
            node_name: NodeName::new("local-server")
                .unwrap_or_else(|_| unreachable!("static node name is valid")),
            cluster: "local".to_owned(),
            peer_listen: SocketAddr::from(([0, 0, 0, 0], DEFAULT_PEER_PORT)),
            ws_listen: None,
            mdns: true,
            security: Security::Off,
            keys_dir: None,
            nt4: Some(Nt4ServerSettings::default()),
            family: None,
            serial: None,
            model: None,
            display_name: None,
            facts: Vec::new(),
            limits: Limits::default(),
            #[cfg(feature = "devices")]
            devices: None,
        }
    }
}

impl LocalServerConfig {
    pub(crate) fn collected_facts(&self) -> Vec<(String, String)> {
        let mut out = self.facts.clone();
        for (key, value) in [
            ("family", self.family.as_deref()),
            ("serial", self.serial.as_deref()),
            ("model", self.model.as_deref()),
            ("name", self.display_name.as_deref()),
        ] {
            if let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) {
                out.retain(|(existing, _)| existing != key);
                out.push((key.to_owned(), value.to_owned()));
            }
        }
        out
    }
}

/// Snapshot of one connected Orion client session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrionClientInfo {
    /// Numeric session id.
    pub id: u32,
    /// Client-supplied hello name.
    pub name: String,
    /// Authenticated principal description (`anonymous`, `peer:<name>`, `operator:<fp>`, etc.).
    pub principal: String,
    /// Granted roles bitmask.
    pub roles: u16,
    /// Client protocol additive level.
    pub level: u16,
    /// Whether the session completed `Hello`/`Welcome`.
    pub open: bool,
    /// Stream frames dropped due to outbox backpressure.
    pub dropped: u64,
}

impl From<&SessionInfo> for OrionClientInfo {
    fn from(info: &SessionInfo) -> Self {
        Self {
            id: info.id.0,
            name: info.name.clone(),
            principal: info.principal.to_string(),
            roles: info.roles.0,
            level: info.level,
            open: info.open,
            dropped: info.dropped,
        }
    }
}

/// Combined live status snapshot of [`LocalServer`].
#[derive(Clone, Debug, PartialEq)]
pub struct LocalServerStatus {
    /// Whether the local server worker is running.
    pub running: bool,
    /// Node name.
    pub node_name: String,
    /// Public key fingerprint (`sha256:...`).
    pub fingerprint: String,
    /// Bound Orion TCP peer address.
    pub peer_addr: SocketAddr,
    /// Bound Orion WebSocket address, if enabled.
    pub ws_addr: Option<SocketAddr>,
    /// Live NT4 server status.
    pub nt4: Nt4ServerStatus,
    /// Currently connected Orion sessions.
    pub orion_clients: Vec<OrionClientInfo>,
    /// Currently connected NT4 clients.
    pub nt4_clients: Vec<Nt4ClientInfo>,
    /// Currently published Orion topics.
    pub orion_topics: Vec<OrionTopicInfo>,
    /// Currently published NT4 topics.
    pub nt4_topics: Vec<Nt4TopicSnapshot>,
    /// Orion server frame/session counters.
    pub stats: Stats,
}

/// A running, embeddable, cross-platform local Orion peer + NT4 server.
///
/// Safe to share across threads (`Send + Sync`). Dropping it stops the server cleanly and
/// joins its background worker thread.
pub struct LocalServer {
    node_name: NodeName,
    public_key: [u8; 32],
    fingerprint: String,
    peer_addr: SocketAddr,
    ws_addr: Option<SocketAddr>,
    running: Arc<AtomicBool>,
    commands: mpsc::UnboundedSender<Command>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for LocalServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalServer")
            .field("node_name", &self.node_name)
            .field("peer_addr", &self.peer_addr)
            .field("running", &self.is_running())
            .finish_non_exhaustive()
    }
}

impl Drop for LocalServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl LocalServer {
    /// Starts a local Orion peer and (when configured) NT4 server on a dedicated background
    /// thread. Returns once all requested listeners are bound and accepting connections.
    ///
    /// # Errors
    ///
    /// Returns [`LocalServerError`] if keys cannot be opened, settings are invalid, or any
    /// requested port cannot be bound.
    pub fn start(config: LocalServerConfig) -> Result<Self, LocalServerError> {
        if let Some(nt4) = &config.nt4 {
            nt4.mapping.validate().map_err(LocalServerError)?;
        }
        let node_name = config.node_name.clone();
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = std_mpsc::sync_channel::<Result<StartedInfo, String>>(1);
        let running = Arc::new(AtomicBool::new(true));
        let worker_running = Arc::clone(&running);
        let thread = std::thread::Builder::new()
            .name("orion-local-server".into())
            .spawn(move || {
                run_worker(config, cmd_rx, ready_tx);
                worker_running.store(false, Ordering::Release);
            })
            .map_err(|err| LocalServerError(format!("spawn worker thread: {err}")))?;
        let started = match ready_rx.recv() {
            Ok(Ok(info)) => info,
            Ok(Err(why)) => {
                let _ = thread.join();
                return Err(LocalServerError(why));
            }
            Err(_) => {
                let _ = thread.join();
                return Err(LocalServerError("local server worker exited early".into()));
            }
        };
        let fp = fingerprint(&started.public_key);
        info!(
            node = %node_name,
            peer = %started.peer_addr,
            ws = ?started.ws_addr,
            nt4 = ?started.nt4_addr,
            "local Orion server ready"
        );
        Ok(Self {
            node_name,
            public_key: started.public_key,
            fingerprint: fp,
            peer_addr: started.peer_addr,
            ws_addr: started.ws_addr,
            running,
            commands: cmd_tx,
            thread: Mutex::new(Some(thread)),
        })
    }

    fn shutdown(&self) {
        let _ = self.commands.send(Command::Stop);
        let handle = self
            .thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
        self.running.store(false, Ordering::Release);
    }

    /// Stops the server cleanly, closing all listeners and NT4 connections.
    pub fn stop(self) {
        self.shutdown();
    }

    /// Whether the background server worker is still running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// This local server's node name.
    #[must_use]
    pub const fn node_name(&self) -> &NodeName {
        &self.node_name
    }

    /// This local server's Ed25519 public key.
    #[must_use]
    pub const fn public_key(&self) -> [u8; 32] {
        self.public_key
    }

    /// This local server's key fingerprint (`sha256:...`).
    #[must_use]
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// Bound Orion TCP peer address (e.g. `0.0.0.0:9200` or ephemeral port).
    #[must_use]
    pub const fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    /// Bound Orion WebSocket address, if enabled.
    #[must_use]
    pub const fn ws_addr(&self) -> Option<SocketAddr> {
        self.ws_addr
    }

    fn ask<T>(&self, make: impl FnOnce(std_mpsc::SyncSender<T>) -> Command) -> Option<T> {
        let (tx, rx) = std_mpsc::sync_channel(1);
        self.commands.send(make(tx)).ok()?;
        rx.recv().ok()
    }

    /// Current bound NT4 server address, if the NT4 server is running.
    #[must_use]
    pub fn nt4_addr(&self) -> Option<SocketAddr> {
        self.nt4_status().addr
    }

    /// Thread-safe handle to the embedded NT4 server when running, for publishing/editing
    /// NT4 topics or subscribing to live [`Nt4ServerEvent`]s directly.
    #[must_use]
    pub fn nt4_handle(&self) -> Option<Nt4ServerHandle> {
        self.ask(Command::Nt4Handle).flatten()
    }

    /// Connected Orion sessions.
    #[must_use]
    pub fn orion_clients(&self) -> Vec<OrionClientInfo> {
        self.ask(Command::OrionClients).unwrap_or_default()
    }

    /// Connected NT4 clients (empty if NT4 server is stopped).
    #[must_use]
    pub fn nt4_clients(&self) -> Vec<Nt4ClientInfo> {
        self.nt4_handle()
            .map(|host| host.clients())
            .unwrap_or_default()
    }

    /// Published Orion topics, sorted by name.
    #[must_use]
    pub fn orion_topics(&self) -> Vec<OrionTopicInfo> {
        self.ask(Command::OrionTopics).unwrap_or_default()
    }

    /// Published NT4 topics, sorted by name (empty if NT4 server is stopped).
    #[must_use]
    pub fn nt4_topics(&self) -> Vec<Nt4TopicSnapshot> {
        self.nt4_handle()
            .map(|host| host.topics())
            .unwrap_or_default()
    }

    /// Live status of the embedded NT4 server.
    #[must_use]
    pub fn nt4_status(&self) -> Nt4ServerStatus {
        self.ask(Command::Nt4Status).unwrap_or(Nt4ServerStatus {
            running: false,
            addr: None,
            mapping: Nt4Mapping::default(),
            counters: Nt4BridgeCounters::default(),
            overridden: false,
        })
    }

    /// Complete live status snapshot (addresses, clients, topics, NT4 state, and counters).
    #[must_use]
    pub fn status(&self) -> LocalServerStatus {
        self.ask(Command::Status)
            .unwrap_or_else(|| LocalServerStatus {
                running: false,
                node_name: self.node_name.to_string(),
                fingerprint: self.fingerprint.clone(),
                peer_addr: self.peer_addr,
                ws_addr: self.ws_addr,
                nt4: Nt4ServerStatus {
                    running: false,
                    addr: None,
                    mapping: Nt4Mapping::default(),
                    counters: Nt4BridgeCounters::default(),
                    overridden: false,
                },
                orion_clients: Vec::new(),
                nt4_clients: Vec::new(),
                orion_topics: Vec::new(),
                nt4_topics: Vec::new(),
                stats: Stats::default(),
            })
    }

    /// Starts (or rebinds / updates) the built-in NT4 server at runtime without restarting the
    /// Orion peer. Returns the bound NT4 listen address.
    ///
    /// # Errors
    ///
    /// Returns [`LocalServerError`] if the server has stopped, the mapping is invalid, or the
    /// requested port cannot be bound.
    pub fn start_nt4(&self, settings: Nt4ServerSettings) -> Result<SocketAddr, LocalServerError> {
        let reply = self
            .ask(|tx| Command::StartNt4(settings, tx))
            .ok_or_else(|| LocalServerError("local server is not running".into()))?;
        reply.map_err(LocalServerError)
    }

    /// Stops the built-in NT4 server at runtime while keeping the Orion peer running.
    ///
    /// # Errors
    ///
    /// Returns [`LocalServerError`] if the local server has already stopped.
    pub fn stop_nt4(&self) -> Result<(), LocalServerError> {
        self.ask(Command::StopNt4)
            .ok_or_else(|| LocalServerError("local server is not running".into()))
    }

    /// Hot-reloads the Orion <-> NT4 bridge mapping while keeping connected NT4 clients attached.
    ///
    /// # Errors
    ///
    /// Returns [`LocalServerError`] if the server has stopped or the new mapping is invalid /
    /// collides with an external Orion publisher.
    pub fn reconfigure_nt4(&self, mapping: Nt4Mapping) -> Result<(), LocalServerError> {
        let reply = self
            .ask(|tx| Command::ReconfigureNt4(mapping, tx))
            .ok_or_else(|| LocalServerError("local server is not running".into()))?;
        reply.map_err(LocalServerError)
    }

    /// Every serial port watched for devices, and what each is doing. Empty without
    /// [`LocalServerConfig::devices`].
    #[cfg(feature = "devices")]
    #[must_use]
    pub fn device_ports(&self) -> Vec<PortStatus> {
        self.ask(Command::DevicePorts).unwrap_or_default()
    }

    /// Lets the port at `path` go now, ending the session of a device on it, and leaves it
    /// alone until it is plugged in again or [`LocalServer::listen_again`]: for a program that
    /// needs the port, such as a flasher. Returns whether the port was known.
    #[cfg(feature = "devices")]
    pub fn release_port(&self, path: impl Into<PathBuf>) -> bool {
        let path = path.into();
        self.ask(|tx| Command::ReleasePort(path, tx))
            .unwrap_or(false)
    }

    /// Listens to the port at `path` again, whatever it was doing. Returns whether the port
    /// was known.
    #[cfg(feature = "devices")]
    pub fn listen_again(&self, path: impl Into<PathBuf>) -> bool {
        let path = path.into();
        self.ask(|tx| Command::ListenAgain(path, tx))
            .unwrap_or(false)
    }
}
