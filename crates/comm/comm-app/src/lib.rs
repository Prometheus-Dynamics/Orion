//! The comm core, assembled.
//!
//! The comm core is the always-up half of Orion: the only program with a door to the outside.
//! It owns the board's socket, the network way in, the links, the topic broker, the keys, the
//! hello document and the clock. Node logic and every other program connect to it, on the same
//! wire as everyone else. It runs with nothing else on the board.
//!
//! [`CommCore::start`] puts the parts together from one [`CommSettings`]. Each part beyond the
//! server, the socket, the broker, the keys and hello is a cargo feature, so an image carries
//! only what it uses. [`run`] is the whole program: it starts the comm core, tells systemd it
//! is ready, keeps saying it is alive, and stops when asked.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]
#![cfg(target_os = "linux")]

#[cfg(feature = "announce")]
mod announce;
mod carriers;
#[cfg(feature = "offers")]
mod configured;
mod error;
#[cfg(feature = "ssh")]
mod helper;
pub mod last_good;
#[cfg(any(feature = "tcp", feature = "announce", feature = "offers"))]
mod later;
#[cfg(feature = "login-helper")]
pub mod login_helper;
#[cfg(feature = "tcp")]
mod network;
#[cfg(feature = "nt4-client")]
mod nt4_client;
#[cfg(feature = "nt4")]
mod nt4_ws;
#[cfg(feature = "offers")]
mod own_files;
mod precheck;
#[cfg(feature = "recovery")]
mod recover;
#[cfg(feature = "recovery")]
mod recovery_comm;
mod rev;
mod settings;
mod state_dirs;
#[cfg(feature = "systemd")]
pub mod systemd;
#[cfg(any(feature = "ssh", feature = "nt4"))]
mod ways;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
#[cfg(any(feature = "tcp", feature = "systemd", feature = "ws"))]
use std::time::Duration;
use std::{cell::RefCell, fmt};

use orion_broker::{Broker, Topics};
use orion_hello::Hello;
use orion_keys::{Keys, KeysService, SharedKeys};
use orion_server::Comm;
use orion_unix::UnixCarrier;
use tokio::task::JoinHandle;
use tracing::info;

#[cfg(feature = "ssh")]
pub use helper::helper;
#[cfg(feature = "recovery")]
pub use recover::{InRecovery, RecoverWith, Started, recover, run_or_recover, start_or_recover};
#[cfg(feature = "recovery")]
pub use recovery_comm::RecoveryComm;
pub use rev::REV;
pub use settings::CommSettings;
#[cfg(feature = "link-sealed")]
pub use settings::SealedLink;

use carriers::{Carriers, Tasks};
pub use error::StartError;
use error::failed;

/// A running comm core. Dropping it stops it.
pub struct CommCore {
    comm: Comm,
    keys: SharedKeys,
    topics: Rc<RefCell<Topics>>,
    socket: PathBuf,
    peer_addr: Option<SocketAddr>,
    #[cfg(feature = "ws")]
    ws_addr: Option<SocketAddr>,
    _tasks: Tasks,
    parts: Vec<&'static str>,
    /// Kept so that it runs for as long as the comm core does.
    #[cfg(feature = "outbound")]
    _outbound: orion_outbound::Outbound,
    /// The SSH way in, if it is open.
    #[cfg(feature = "ssh")]
    ssh: Option<SshServer>,
    /// The NT4 gateway, if it runs.
    #[cfg(feature = "nt4")]
    nt4: Option<orion_nt4_gateway::Gateway>,
    /// The NT4 gateway in its client form, if it runs.
    #[cfg(feature = "nt4-client")]
    nt4_client: Option<orion_nt4_client_gateway::ClientGateway>,
    /// Kept for the same reason.
    #[cfg(feature = "topic-peers")]
    _topic_peers: orion_topic_peers::TopicPeers,
    #[cfg(feature = "self-status")]
    status: orion_self_status::SelfStatus,
    #[cfg(feature = "time")]
    time: Option<orion_time::TimeSync>,
    #[cfg(feature = "discovery")]
    discovery: Option<orion_discovery::Discovery>,
    #[cfg(feature = "announce")]
    announcing: Option<announce::Announcing>,
}

/// The SSH way in, as it was asked for.
#[cfg(feature = "ssh")]
enum SshServer {
    /// In the comm core's own process.
    Plain(orion_ssh::Ssh),
    /// With a child for each connection.
    #[cfg(feature = "ssh-sandbox")]
    Sandboxed(orion_ssh_sandbox::SandboxedSsh),
}

impl fmt::Debug for CommCore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CommCore({})", self.summary())
    }
}

impl CommCore {
    /// Starts every part the settings ask for. Must be called inside a `LocalSet` on a
    /// current-thread runtime: the comm core is one thread.
    ///
    /// # Errors
    ///
    /// The first part that could not start, and why. Nothing is left running.
    #[allow(clippy::too_many_lines)]
    pub async fn start(settings: CommSettings) -> Result<Self, StartError> {
        let config = &settings.config;
        let dirs = [
            ("state.dir", &*config.state_dir),
            ("keys.dir", &*config.keys_dir),
        ];
        state_dirs::prepare(&dirs, settings.state_require_mount, Path::new("/"))
            .map_err(StartError)?;
        let node = settings.config.node_name.clone();
        let security = settings.config.security;
        let keys = SharedKeys::new(
            Keys::open(settings.keys.clone(), security).map_err(|error| failed("keys", error))?,
        );
        let comm = Comm::new(
            node.clone(),
            security,
            Some(Rc::new(keys.clone())),
            settings.limits,
        );
        let broker = Broker::new(node.clone(), settings.broker);
        let topics = broker.topics();
        let mut tasks = Tasks::default();
        // Which of these grow depends on the build.
        #[allow(unused_mut)]
        let mut parts = vec!["socket", "topics", "keys", "hello"];
        let serve = |tasks: &mut Vec<JoinHandle<()>>, carrier| {
            let comm = comm.clone();
            tasks.push(tokio::task::spawn_local(async move {
                comm.serve(carrier).await
            }));
        };

        #[cfg(feature = "self-status")]
        let status = {
            parts.push("status");
            orion_self_status::SelfStatus::start(
                &comm,
                &broker,
                orion_self_status::ProcSource::new(),
                settings.status_interval,
            )
            .map_err(|error| failed("status topics", error))?
        };
        #[cfg(feature = "time")]
        let time = if settings.time.enabled() {
            parts.push("time");
            let started = orion_time::TimeSync::start(
                &comm,
                Some(&topics),
                orion_time::TimeConfig {
                    serve_retry: settings.listen_retry.first,
                    ..settings.time.clone()
                },
                Some(&settings.config.state_dir),
            );
            Some(started.map_err(|error| failed("time sync", error))?)
        } else {
            None
        };
        #[cfg(feature = "outbound")]
        let outbound = {
            parts.push("outbound");
            orion_outbound::Outbound::start(&comm, &broker, settings.outbound)
                .map_err(|error| failed("outbound samples", error))?
        };
        #[cfg(feature = "proxy")]
        comm.add_service(orion_broker_proxy::BrokerProxy::new(
            &broker,
            settings.broker.declare,
        ));
        #[cfg(feature = "buffers")]
        comm.add_service(orion_broker_buffers::BrokerBuffers::new(
            &broker,
            settings.broker.declare,
        ));
        // The clock, as the time sync says it: in `orion/state`, the hello and the announcement.
        #[cfg(feature = "time")]
        let clock = time.as_ref().map(orion_time::TimeSync::view);
        #[cfg(all(feature = "offers", feature = "time"))]
        let line = clock.clone().map(own_files::Line::clock);
        #[cfg(all(feature = "offers", not(feature = "time")))]
        let line = None;
        #[cfg(any(feature = "tcp", feature = "announce", feature = "offers"))]
        let later = later::Later::default();
        #[cfg(feature = "offers")]
        comm.add_service(own_files::running(&comm, &settings, line, &later)?);
        // Devices on links, each a resource with what it declared and registered.
        #[cfg(feature = "devices")]
        let devices = {
            parts.push("devices");
            orion_device_gateway::DeviceGateway::start(&comm, node.clone())
        };
        #[cfg(feature = "node")]
        {
            parts.push("node");
            let relay = orion_relay::Relay::new(&orion_relay::routes());
            #[cfg(feature = "devices")]
            comm.add_service(devices.watch(relay));
            #[cfg(not(feature = "devices"))]
            comm.add_service(relay);
        }
        #[cfg(feature = "shell")]
        if let Some(config) = &settings.shell {
            parts.push("shell");
            let keeper =
                orion_ssh::Keeper::new(config.clone(), security, keys.clone(), config.listen);
            #[cfg(feature = "login-helper")]
            let keeper = keeper.with_helper(settings.login.helper.clone());
            comm.add_service(orion_shell::ShellService::new(&comm, Rc::new(keeper)));
        } else {
            comm.add_service(orion_shell::ShellOff);
        }
        let hello = Hello::new(node.clone(), keys.clone(), Some(topics.clone()))
            .with_security(&settings.config.security_view)
            .with_unread(&settings.unread);
        #[cfg(feature = "time")]
        let hello = hello.with_clock(move || clock.as_ref().and_then(orion_time::TimeView::word));
        comm.add_service(hello.in_state(settings.board_state.clone()));
        comm.add_service(KeysService::new(node.clone(), keys.clone()));
        #[cfg(feature = "recovery")]
        let recovery_keys = Some(settings.recovery_keys.clone());
        #[cfg(not(feature = "recovery"))]
        let recovery_keys = None;
        comm.add_service(precheck::Precheck::new(Some(keys.clone()), recovery_keys));
        #[cfg(feature = "devices")]
        comm.add_service(devices.watch(broker));
        #[cfg(not(feature = "devices"))]
        comm.add_service(broker);

        // Where a link says how it is doing: a topic when there are status topics.
        #[cfg(any(feature = "link-serial", feature = "link-can"))]
        let link_state = |name: &str| -> Result<LinkState, StartError> {
            #[cfg(feature = "self-status")]
            return status
                .part(&format!("link.{name}"))
                .map(LinkState::Topic)
                .map_err(|error| failed(format!("link {name}"), error));
            #[cfg(not(feature = "self-status"))]
            {
                let _ = name;
                Ok(LinkState::Log)
            }
        };
        #[cfg(feature = "link-serial")]
        for link in &settings.serial_links {
            parts.push("serial link");
            let carrier =
                orion_link_serial::StreamCarrier::new(link.name.clone(), link.serial.clone())
                    .signed(keys.clone())
                    .reporting(link_state(link.name.as_str())?);
            serve(&mut tasks, Carriers::Serial(carrier));
        }
        #[cfg(feature = "link-sealed")]
        for link in &settings.sealed_links {
            parts.push("sealed link");
            let listener = orion_link_serial::sealed::SealedListener::bind(
                link.listen,
                node.as_str(),
                keys.clone(),
            )
            .map_err(|error| failed(format!("links.sealed {}", link.listen), error))?;
            let carrier = orion_link_serial::StreamCarrier::new(link.name.clone(), listener)
                .reporting(link_state(link.name.as_str())?);
            serve(&mut tasks, Carriers::Sealed(carrier));
        }
        #[cfg(feature = "link-usb")]
        if !settings.usb_links.is_empty() {
            let links = orion_link_usb::UsbLinks::new();
            comm.add_service(links.service());
            for name in &settings.usb_links {
                parts.push("usb link");
                let device = name
                    .parse()
                    .map_err(|error| failed(format!("links.usb {name}"), error))?;
                let carrier = orion_link_serial::StreamCarrier::new(device, links.link(name))
                    .signed(keys.clone())
                    .reporting(link_state(name)?);
                serve(&mut tasks, Carriers::Usb(carrier));
            }
        }
        #[cfg(feature = "link-can")]
        for bus in &settings.can_links {
            parts.push("can bus");
            let open = orion_link_can::SocketCanBus {
                interface: bus.interface.clone(),
                fd: bus.fd,
            };
            let carrier = orion_link_can::CanCarrier::new(bus, open)
                .map_err(|error| failed("links.can", error))?
                .reporting(link_state(&bus.name)?);
            serve(&mut tasks, Carriers::Can(carrier));
        }

        // The board's own socket: where every program on it connects.
        let socket = settings.config.socket.clone();
        if let Some(dir) = socket.parent() {
            // Under systemd the runtime directory is already there, with its own owner.
            let _ = std::fs::create_dir_all(dir);
        }
        let unix = UnixCarrier::bind(&socket, Some(settings.socket_mode), &settings.node_uids)
            .map_err(|error| failed(format!("socket {}", socket.display()), error))?;
        serve(&mut tasks, Carriers::Unix(unix));

        #[cfg(feature = "tcp")]
        let tcp_options = orion_tcp::TcpOptions {
            security,
            keys: keys.clone(),
            max_frame: settings.limits.max_frame,
            handshake: Duration::from_millis(u64::from(settings.limits.hello_ms)),
        };
        // Other nodes' topics, for programs here that ask for them.
        #[cfg(feature = "topic-peers")]
        let topic_peers = {
            parts.push("topics of other nodes");
            let pinned = keys.clone();
            let table = orion_topic_peers::Table::new(settings.peer_nodes.clone(), move |node| {
                pinned.lock().peer_key(node).copied()
            });
            orion_topic_peers::TopicPeers::start(&comm, &topics, tcp_options.clone(), table)
        };
        // The network way in.
        #[cfg(feature = "tcp")]
        let peer_addr = {
            if settings.config.peer_listen.is_some() {
                parts.push("network");
            }
            network::open(&settings, &tcp_options, &comm, &mut tasks, &later)?
        };
        #[cfg(not(feature = "tcp"))]
        let peer_addr = match settings.config.peer_listen {
            Some(_) => return Err(failed("peer.listen", "this build has no network way in")),
            None => None,
        };

        #[cfg(all(feature = "ws", feature = "nt4"))]
        let mut nt4_on_ws: Option<nt4_ws::Nt4OnWs> = None;
        #[cfg(feature = "nt4")]
        #[cfg_attr(not(feature = "ws"), allow(unused_variables))]
        let nt4_wants_ws = nt4_ws::wanted(&settings)?;
        #[cfg(feature = "ws")]
        let mut ws_addr = None;

        // The WebSocket way in, for browsers. Its listener is one other WebSocket protocols
        // can share.
        #[cfg(feature = "ws")]
        if let Some(listen) = settings.ws_listen {
            parts.push("websocket");
            let options = orion_ws::WsOptions {
                origins: settings.ws_origins.clone(),
                handshake: Duration::from_millis(u64::from(settings.limits.hello_ms)),
                send_buffer: settings.ws_send_buffer,
            };
            // Taken, or not on this machine yet: it opens when it can, announced meanwhile at
            // the address it was given. Protocols are taken from it as from one that is open.
            let mut listener = match orion_ws::WsListener::bind(listen, options.clone()).await {
                Ok(listener) => listener,
                Err(error) if orion_server::may_clear(&error) => {
                    orion_ws::WsListener::opening(listen, options, settings.listen_retry)
                }
                Err(error) => return Err(failed(format!("ws.listen {listen}"), error)),
            };
            ws_addr = Some(listener.local_addr().unwrap_or(listen));
            let carrier = orion_ws::WsCarrier::on(&mut listener);
            #[cfg(feature = "nt4")]
            if nt4_wants_ws {
                nt4_on_ws = Some(nt4_ws::take_from(&mut listener));
            }
            tasks.push(tokio::task::spawn_local(listener.run()));
            serve(&mut tasks, Carriers::Ws(carrier));
        }

        // The SSH way in: logins decided by the same check, with the same trust store.
        #[cfg(feature = "ssh")]
        let ssh = match settings.ssh.clone() {
            Some(config) => {
                parts.push("ssh");
                let listen = config.listen;
                #[cfg(feature = "ssh-sandbox")]
                let sandbox = settings.ssh_sandbox.clone();
                let keys = keys.clone();
                #[cfg(feature = "login-helper")]
                let login_helper = settings.login.helper.clone();
                #[cfg(not(feature = "login-helper"))]
                let login_helper: Option<std::path::PathBuf> = None;
                ways::now_or_later(
                    "the SSH way in",
                    listen.to_string(),
                    settings.listen_retry,
                    &mut tasks,
                    move || {
                        ways::ssh(
                            config.clone(),
                            #[cfg(feature = "ssh-sandbox")]
                            sandbox.clone(),
                            security,
                            keys.clone(),
                            login_helper.clone(),
                        )
                    },
                    |_| None,
                )
                .await
                .map_err(|error| failed(format!("ssh.listen {listen}"), error))?
            }
            None => None,
        };

        // The NT4 gateway: its own port, and a reader of the topics its mapping names.
        #[cfg(feature = "nt4")]
        let nt4 = match settings.nt4.clone() {
            Some(config) => {
                parts.push("nt4");
                let listen = config.listen;
                #[cfg(feature = "ws")]
                let incoming = nt4_on_ws.take();
                #[cfg(feature = "ws")]
                if incoming.is_some() {
                    parts.push("nt4 on the websocket");
                }
                let on = topics.clone();
                ways::now_or_later(
                    "the NT4 way in",
                    format!("{listen:?}"),
                    settings.listen_retry,
                    &mut tasks,
                    move || {
                        let (on, config) = (on.clone(), config.clone());
                        async move { orion_nt4_gateway::Gateway::start(&on, config).await }
                    },
                    move |gateway| {
                        #[cfg(feature = "ws")]
                        return incoming.map(|incoming| nt4_ws::forward(gateway, incoming));
                        #[cfg(not(feature = "ws"))]
                        {
                            let _ = gateway;
                            None
                        }
                    },
                )
                .await
                .map_err(|error| failed(format!("nt4.listen {listen:?}"), error))?
            }
            None => None,
        };

        // The same mapping against an NT4 server somewhere else.
        #[cfg(feature = "nt4-client")]
        let nt4_client = match settings.nt4_client.clone() {
            Some(config) => {
                parts.push("nt4 client");
                #[cfg(feature = "time")]
                let far = time.as_ref().map(orion_time::TimeSync::far_clock);
                #[cfg(not(feature = "time"))]
                let far = None;
                Some(nt4_client::start(&topics, config, far)?)
            }
            None => None,
        };
        #[cfg(feature = "discovery")]
        let discovery = match (settings.discovery, peer_addr) {
            (true, Some(addr)) => {
                parts.push("discovery");
                let config = orion_discovery::DiscoveryConfig {
                    node: node.clone(),
                    port: addr.port(),
                    addresses: if addr.ip().is_unspecified() {
                        Vec::new()
                    } else {
                        vec![addr.ip()]
                    },
                    ttl: settings.discovery_ttl,
                    tcp: tcp_options.clone(),
                };
                let started = orion_discovery::Discovery::start(
                    config,
                    discovery_backend(&settings)?,
                    |event| match event {
                        orion_discovery::PeerEvent::Present(peer) => {
                            info!(node = %peer.node, addrs = ?peer.addrs, "peer present");
                        }
                        orion_discovery::PeerEvent::Gone(node) => info!(%node, "peer gone"),
                    },
                );
                Some(started.map_err(|error| failed("discovery", error))?)
            }
            _ => None,
        };

        #[allow(unused_mut)]
        let mut core = Self {
            comm,
            keys,
            topics,
            socket,
            peer_addr,
            #[cfg(feature = "ws")]
            ws_addr,
            _tasks: tasks,
            parts,
            #[cfg(feature = "outbound")]
            _outbound: outbound,
            #[cfg(feature = "ssh")]
            ssh,
            #[cfg(feature = "nt4")]
            nt4,
            #[cfg(feature = "nt4-client")]
            nt4_client,
            #[cfg(feature = "topic-peers")]
            _topic_peers: topic_peers,
            #[cfg(feature = "self-status")]
            status,
            #[cfg(feature = "time")]
            time,
            #[cfg(feature = "discovery")]
            discovery,
            #[cfg(feature = "announce")]
            announcing: None,
        };
        #[cfg(feature = "announce")]
        announce::start(&settings, &mut core, &later);
        last_good::write(&settings);
        info!(node = %node, security = ?security, "comm core started: {}", core.summary());
        Ok(core)
    }

    /// The server, for adding what this assembly does not know about.
    #[must_use]
    pub const fn comm(&self) -> &Comm {
        &self.comm
    }

    /// The node's identity and whom it trusts.
    #[must_use]
    pub const fn keys(&self) -> &SharedKeys {
        &self.keys
    }

    /// The topic table.
    #[must_use]
    pub const fn topics(&self) -> &Rc<RefCell<Topics>> {
        &self.topics
    }

    /// The board's socket.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Where other nodes and people's tools connect, if anywhere.
    #[must_use]
    pub const fn peer_addr(&self) -> Option<SocketAddr> {
        self.peer_addr
    }

    /// Where browsers connect, if anywhere.
    #[cfg(feature = "ws")]
    #[must_use]
    pub const fn ws_addr(&self) -> Option<SocketAddr> {
        self.ws_addr
    }

    /// The SSH way in, if it is open.
    #[cfg(feature = "ssh")]
    #[must_use]
    pub fn ssh_addr(&self) -> Option<SocketAddr> {
        self.ssh.as_ref().map(|server| match server {
            SshServer::Plain(server) => server.local_addr(),
            #[cfg(feature = "ssh-sandbox")]
            SshServer::Sandboxed(server) => server.local_addr(),
        })
    }

    /// The name the board is announced by on the local network, once it is its own.
    #[cfg(feature = "announce")]
    #[must_use]
    pub fn mdns_name(&self) -> Option<String> {
        self.announcing.as_ref().and_then(|a| a.named.get())
    }

    /// The NT4 gateway, if it runs.
    #[cfg(feature = "nt4")]
    #[must_use]
    pub const fn nt4(&self) -> Option<&orion_nt4_gateway::Gateway> {
        self.nt4.as_ref()
    }

    /// The NT4 gateway in its client form, if it runs.
    #[cfg(feature = "nt4-client")]
    #[must_use]
    pub const fn nt4_client(&self) -> Option<&orion_nt4_client_gateway::ClientGateway> {
        self.nt4_client.as_ref()
    }

    /// The board's status topics.
    #[cfg(feature = "self-status")]
    #[must_use]
    pub const fn status(&self) -> &orion_self_status::SelfStatus {
        &self.status
    }

    /// The time sync, if it runs.
    #[cfg(feature = "time")]
    #[must_use]
    pub const fn time(&self) -> Option<&orion_time::TimeSync> {
        self.time.as_ref()
    }

    /// Discovery, if it runs.
    #[cfg(feature = "discovery")]
    #[must_use]
    pub const fn discovery(&self) -> Option<&orion_discovery::Discovery> {
        self.discovery.as_ref()
    }

    /// What is running, in a line: for the log and for `systemctl status`.
    #[must_use]
    pub fn summary(&self) -> String {
        let mut line = format!("serving {}", self.socket.display());
        if let Some(addr) = self.peer_addr {
            line.push_str(&format!(" and {addr}"));
        }
        line.push_str(&format!(" ({})", self.parts.join(", ")));
        line
    }
}

/// What the board's security record makes of the switch: loudly when it is damaged, since the
/// switch is then on whatever the record meant.
#[cfg(any(feature = "systemd", feature = "recovery"))]
pub(crate) fn say_security(view: &orion_config::SecurityView) {
    if view.fault.is_some() {
        tracing::warn!("{view}");
    } else {
        tracing::info!("{view}");
    }
}

/// Where a link's state goes.
#[cfg(any(feature = "link-serial", feature = "link-can"))]
enum LinkState {
    #[cfg(feature = "self-status")]
    Topic(orion_self_status::Part),
    #[cfg(not(feature = "self-status"))]
    Log,
}

#[cfg(any(feature = "link-serial", feature = "link-can"))]
impl orion_supervise::Report for LinkState {
    fn report(&mut self, status: &orion_supervise::Status) {
        match self {
            #[cfg(feature = "self-status")]
            Self::Topic(part) => part.report(status),
            #[cfg(not(feature = "self-status"))]
            Self::Log => tracing::debug!(?status, "link state"),
        }
    }
}

#[cfg(feature = "discovery")]
fn discovery_backend(
    settings: &CommSettings,
) -> Result<Box<dyn orion_discovery::DiscoveryBackend>, StartError> {
    #[cfg(feature = "mdns")]
    {
        let backend =
            orion_discovery::MdnsDiscoveryBackend::new(settings.discovery_interfaces.clone());
        // With the responder built in, it is the one announcing the node, `mdns = false`
        // silencing it; discovery only browses.
        #[cfg(feature = "announce")]
        let backend = backend.browse_only();
        Ok(Box::new(backend))
    }
    #[cfg(not(feature = "mdns"))]
    {
        let _ = settings;
        Err(failed("discovery", "this build has no mDNS"))
    }
}

/// Runs the comm core until `stop` finishes: starts it, tells `notifier` it is ready, says it
/// is alive every `watchdog`, and says it is stopping at the end. Must be called inside a
/// `LocalSet` on a current-thread runtime.
///
/// The "alive" message comes from the comm core's own thread. If that thread is stuck, the
/// messages stop, and that is the point: the service manager restarts a comm core that no
/// longer turns.
///
/// # Errors
///
/// If the comm core could not start.
#[cfg(feature = "systemd")]
pub async fn run_until(
    settings: CommSettings,
    notifier: Option<systemd::Notifier>,
    watchdog: Option<Duration>,
    stop: impl Future<Output = ()>,
) -> Result<(), StartError> {
    let core = CommCore::start(settings).await?;
    let notifier = notifier.map(Rc::new);
    if let Some(notifier) = &notifier {
        notifier.ready(&core.summary());
    }
    let alive = match (&notifier, watchdog) {
        (Some(notifier), Some(interval)) => {
            let notifier = notifier.clone();
            Some(tokio::task::spawn_local(async move {
                loop {
                    notifier.alive();
                    tokio::time::sleep(interval).await;
                }
            }))
        }
        _ => None,
    };
    stop.await;
    if let Some(notifier) = &notifier {
        notifier.stopping("stopping");
    }
    if let Some(alive) = alive {
        alive.abort();
    }
    drop(core);
    Ok(())
}

/// The comm core as a program: reads the service manager's variables, runs until `SIGTERM` or
/// `SIGINT`, and returns. Settings nobody read are logged, so a typo is seen.
///
/// # Errors
///
/// If the runtime or the comm core could not start.
#[cfg(feature = "systemd")]
pub fn run(settings: CommSettings, unknown: &[orion_config::Warning]) -> Result<(), StartError> {
    use tokio::signal::unix::{SignalKind, signal};
    let settings = settings.told_unread(unknown);
    say_security(&settings.config.security_view);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| failed("runtime", error))?;
    tokio::task::LocalSet::new().block_on(&runtime, async {
        let mut terminate =
            signal(SignalKind::terminate()).map_err(|error| failed("signals", error))?;
        let mut interrupt =
            signal(SignalKind::interrupt()).map_err(|error| failed("signals", error))?;
        let stop = async {
            tokio::select! {
                _ = terminate.recv() => info!("asked to stop"),
                _ = interrupt.recv() => info!("interrupted"),
            }
        };
        run_until(
            settings,
            systemd::Notifier::from_env(),
            systemd::watchdog_interval_from_env(),
            stop,
        )
        .await
    })
}
