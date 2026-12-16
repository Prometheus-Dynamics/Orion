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

mod access;
#[cfg(feature = "announce")]
mod announce;
mod apps;
mod carriers;
#[cfg(feature = "offers")]
mod configured;
mod error;
#[cfg(feature = "ssh")]
mod helper;
pub mod last_good;
#[cfg(any(feature = "tcp", feature = "announce", feature = "offers"))]
mod later;
#[cfg(any(feature = "link-serial", feature = "link-can"))]
mod links;
#[cfg(feature = "login-helper")]
pub mod login_helper;
#[cfg(feature = "tcp")]
mod network;
#[cfg(feature = "nt4-client")]
mod nt4_client;
#[cfg(any(feature = "nt4", feature = "nt4-client"))]
mod nt4_control;
#[cfg(any(feature = "nt4", feature = "nt4-client"))]
mod nt4_fragments;
#[cfg(feature = "nt4")]
mod nt4_ws;
#[cfg(feature = "offers")]
mod own_files;
mod precheck;
mod program;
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

use std::cell::RefCell;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
#[cfg(any(feature = "tcp", feature = "ws"))]
use std::time::Duration;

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
pub(crate) use program::say_security;
#[cfg(feature = "systemd")]
pub use program::{run, run_until};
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
    nt4: Option<Rc<orion_nt4_gateway::Gateway>>,
    /// The NT4 gateway in its client form, kept even while idle so it can be activated live.
    #[cfg(feature = "nt4-client")]
    nt4_client: Option<Rc<orion_nt4_client_gateway::ClientGateway>>,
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
            // No time sync, and still the clock is answered for: another board compares its
            // clock with this one's to line up what this one publishes.
            comm.add_service(orion_time::ClockAnswer);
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
        let mut hello = Hello::new(node.clone(), keys.clone(), Some(topics.clone()))
            .with_security(&settings.config.security_view)
            .with_unread(&settings.unread);
        for (fact_name, fact_value) in &settings.hello_facts {
            hello = hello.with_fact(fact_name.clone(), fact_value.clone());
        }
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

        // The links: serial, sealed, USB and CAN (`links.rs`).
        #[cfg(any(feature = "link-serial", feature = "link-can"))]
        links::open(
            &settings,
            &comm,
            &keys,
            #[cfg(feature = "self-status")]
            &status,
            &mut tasks,
            &mut parts,
            &serve,
        )?;

        // The board's own socket: where every program on it connects.
        let socket = settings.config.socket.clone();
        if let Some(dir) = socket.parent() {
            // Under systemd the runtime directory is already there, with its own owner.
            let _ = std::fs::create_dir_all(dir);
        }
        let unix = UnixCarrier::bind(&socket, Some(settings.socket_mode), &settings.node_uids)
            .map_err(|error| failed(format!("socket {}", socket.display()), error))?
            .with_apps(&apps::gids(&settings, Path::new("/etc/group")));
        serve(&mut tasks, Carriers::Unix(unix));

        #[cfg(feature = "tcp")]
        let tcp_options = orion_tcp::TcpOptions {
            security,
            keys: keys.clone(),
            max_frame: settings.limits.max_frame,
            handshake: Duration::from_millis(u64::from(settings.limits.hello_ms)),
        };
        // Discovered enrolled peers, shared between `discovery` and `topic-peers` so remote
        // topic subscriptions resolve discovered peers automatically without static `peer.nodes`.
        #[cfg(all(feature = "topic-peers", feature = "discovery"))]
        let discovered_peers: Rc<
            RefCell<std::collections::BTreeMap<orion_types::NodeName, Vec<SocketAddr>>>,
        > = Rc::new(RefCell::new(std::collections::BTreeMap::new()));
        // Other nodes' topics, for programs here that ask for them.
        #[cfg(feature = "topic-peers")]
        let topic_peers = {
            parts.push("topics of other nodes");
            let pinned = keys.clone();
            let table = orion_topic_peers::Table::new(settings.peer_nodes.clone(), move |node| {
                pinned.lock().peer_key(node).copied()
            });
            #[cfg(feature = "discovery")]
            let resolver = PeerResolver {
                table,
                discovered: discovered_peers.clone(),
                keys: keys.clone(),
            };
            #[cfg(not(feature = "discovery"))]
            let resolver = table;
            orion_topic_peers::TopicPeers::start(&comm, &topics, tcp_options.clone(), resolver)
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
                alive: false,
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

        // Live NT4 override (if any) from `<state.dir>/nt4.conf`.
        #[cfg(any(feature = "nt4", feature = "nt4-client"))]
        let nt4_server_mode = {
            #[cfg(feature = "nt4")]
            {
                settings.nt4.is_some()
            }
            #[cfg(not(feature = "nt4"))]
            {
                false
            }
        };
        #[cfg(any(feature = "nt4", feature = "nt4-client"))]
        let nt4_loaded = nt4_control::load_override(&settings.config.state_dir, nt4_server_mode);

        // The NT4 gateway: its own port, and a reader of the topics its mapping names.
        #[cfg(feature = "nt4")]
        let nt4_server_slot: Rc<RefCell<Option<Rc<orion_nt4_gateway::Gateway>>>> =
            Rc::new(RefCell::new(None));
        #[cfg(feature = "nt4")]
        let nt4 = match settings.nt4.clone() {
            Some(mut config) => {
                if let Some(mapping) = nt4_loaded.server_mapping {
                    config.mapping = mapping;
                }
                parts.push("nt4");
                let listen = config.listen;
                #[cfg(feature = "ws")]
                let incoming = nt4_on_ws.take();
                #[cfg(feature = "ws")]
                if incoming.is_some() {
                    parts.push("nt4 on the websocket");
                }
                let on = topics.clone();
                let slot = nt4_server_slot.clone();
                let wake_comm = comm.downgrade();
                ways::now_or_later(
                    "the NT4 way in",
                    format!("{listen:?}"),
                    settings.listen_retry,
                    &mut tasks,
                    move || {
                        let (on, config) = (on.clone(), config.clone());
                        async move {
                            orion_nt4_gateway::Gateway::start(&on, config)
                                .await
                                .map(Rc::new)
                        }
                    },
                    move |gateway| {
                        gateway.wake_through(wake_comm.clone());
                        *slot.borrow_mut() = Some(Rc::clone(gateway));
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

        // The same mapping against an NT4 server somewhere else. Kept idle when not configured
        // at boot (and not in server mode) so it can be enabled live without a restart.
        #[cfg(feature = "nt4-client")]
        let (nt4_client, nt4_far) = {
            #[cfg(feature = "time")]
            let far = time.as_ref().map(orion_time::TimeSync::far_clock);
            #[cfg(not(feature = "time"))]
            let far = None;
            let effective = match nt4_loaded.client {
                Some(overridden) => overridden,
                None => settings.nt4_client.clone(),
            };
            let client = if nt4_server_mode {
                None
            } else {
                match effective {
                    Some(config) => {
                        parts.push("nt4 client");
                        Some(Rc::new(nt4_client::start(&topics, config, far.clone())?))
                    }
                    None => Some(Rc::new(nt4_client::idle(&topics, far.clone()))),
                }
            };
            if let Some(client) = &client {
                client.wake_through(comm.downgrade());
            }
            (client, far)
        };

        #[cfg(any(feature = "nt4", feature = "nt4-client"))]
        {
            let runtime = Rc::new(RefCell::new(nt4_control::Nt4Runtime {
                #[cfg(feature = "nt4")]
                boot_server: settings.nt4.clone(),
                #[cfg(feature = "nt4")]
                server: nt4_server_slot,
                #[cfg(feature = "nt4-client")]
                boot_client: settings.nt4_client.clone(),
                #[cfg(feature = "nt4-client")]
                client: nt4_client.clone(),
                #[cfg(feature = "nt4-client")]
                far: nt4_far,
                file: settings.config.state_dir.join("nt4.conf"),
                overridden: nt4_loaded.overridden,
                uids: nt4_control::uids(&settings.nt4_uids, Path::new("/etc/passwd")),
                security,
                fragments: nt4_control::Fragments::default(),
            }));
            #[cfg(feature = "offers")]
            {
                let shown = runtime.clone();
                later.line(move || shown.borrow().line());
            }
            comm.add_service(nt4_control::Nt4Control(runtime.clone()));
            comm.add_service(nt4_fragments::Nt4Fragments(runtime));
        }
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
                    move |event| match event {
                        orion_discovery::PeerEvent::Present(peer) => {
                            info!(node = %peer.node, addrs = ?peer.addrs, "peer present");
                            #[cfg(feature = "topic-peers")]
                            {
                                discovered_peers.borrow_mut().insert(peer.node, peer.addrs);
                            }
                        }
                        orion_discovery::PeerEvent::Gone(node) => {
                            info!(%node, "peer gone");
                            #[cfg(feature = "topic-peers")]
                            {
                                discovered_peers.borrow_mut().remove(&node);
                            }
                        }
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
}

#[cfg(all(feature = "topic-peers", feature = "discovery"))]
struct PeerResolver {
    table: orion_topic_peers::Table,
    discovered: Rc<RefCell<std::collections::BTreeMap<orion_types::NodeName, Vec<SocketAddr>>>>,
    keys: SharedKeys,
}

#[cfg(all(feature = "topic-peers", feature = "discovery"))]
impl orion_topic_peers::Resolve for PeerResolver {
    fn reach(&self, node: &orion_types::NodeName) -> Option<orion_topic_peers::Reach> {
        if let Some(reach) = self.table.reach(node) {
            return Some(reach);
        }
        let addr = *self.discovered.borrow().get(node)?.first()?;
        Some(orion_topic_peers::Reach {
            addr,
            key: self.keys.lock().peer_key(node).copied(),
        })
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
