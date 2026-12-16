//! Dedicated single-threaded Tokio `LocalSet` worker loop for [`crate::LocalServer`].

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use orion_keys::{Keys, KeysConfig, KeysService, SharedKeys, fingerprint};
use orion_mdns::{
    Announce, Named, OrionTxt, Reach, Service as MdnsService, Settings as MdnsSettings,
};
use orion_server::{Comm, Security};
use orion_tcp::{Listen, Retry, TcpCarrier, TcpOptions};
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

use crate::heap_broker::{HeapBroker, HeapTopics, OrionTopicInfo};
use crate::hello::LocalHello;
use crate::nt4::{LocalNt4, Nt4ControlService, bind_nt4};
use crate::{
    LocalServerConfig, LocalServerStatus, Nt4Mapping, Nt4ServerHandle, Nt4ServerSettings,
    Nt4ServerStatus, OrionClientInfo,
};

pub(crate) enum Command {
    OrionClients(std_mpsc::SyncSender<Vec<OrionClientInfo>>),
    OrionTopics(std_mpsc::SyncSender<Vec<OrionTopicInfo>>),
    Status(std_mpsc::SyncSender<LocalServerStatus>),
    Nt4Status(std_mpsc::SyncSender<Nt4ServerStatus>),
    Nt4Handle(std_mpsc::SyncSender<Option<Nt4ServerHandle>>),
    StartNt4(
        Nt4ServerSettings,
        std_mpsc::SyncSender<Result<SocketAddr, String>>,
    ),
    StopNt4(std_mpsc::SyncSender<()>),
    ReconfigureNt4(Nt4Mapping, std_mpsc::SyncSender<Result<(), String>>),
    #[cfg(feature = "devices")]
    DevicePorts(std_mpsc::SyncSender<Vec<crate::PortStatus>>),
    #[cfg(feature = "devices")]
    ReleasePort(std::path::PathBuf, std_mpsc::SyncSender<bool>),
    #[cfg(feature = "devices")]
    ListenAgain(std::path::PathBuf, std_mpsc::SyncSender<bool>),
    Stop,
}

pub(crate) struct StartedInfo {
    pub(crate) public_key: [u8; 32],
    pub(crate) peer_addr: SocketAddr,
    pub(crate) ws_addr: Option<SocketAddr>,
    pub(crate) nt4_addr: Option<SocketAddr>,
}

pub(crate) fn run_worker(
    config: LocalServerConfig,
    mut commands: mpsc::UnboundedReceiver<Command>,
    ready: std_mpsc::SyncSender<Result<StartedInfo, String>>,
) {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            let _ = ready.send(Err(format!("tokio runtime: {err}")));
            return;
        }
    };
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async move {
        let keys_config = match &config.keys_dir {
            Some(dir) => KeysConfig {
                state_dir: Some(dir.clone()),
                cluster: config.cluster.clone(),
                enrollment_key: None,
                operators_read: true,
                operators_actions: Vec::new(),
            },
            None => KeysConfig::in_memory(&config.cluster),
        };
        let keys = match Keys::open(keys_config, config.security) {
            Ok(keys) => SharedKeys::new(keys),
            Err(err) => {
                let _ = ready.send(Err(format!("keys: {err}")));
                return;
            }
        };
        let public_key = keys.lock().identity().public();
        let comm = Comm::new(
            config.node_name.clone(),
            config.security,
            Some(Rc::new(keys.clone())),
            config.limits,
        );
        let topics = Rc::new(RefCell::new(HeapTopics::new(config.node_name.clone())));
        let facts = config.collected_facts();
        comm.add_service(LocalHello::new(
            config.node_name.clone(),
            keys.clone(),
            topics.clone(),
            config.security,
            facts.clone(),
        ));
        comm.add_service(KeysService::new(config.node_name.clone(), keys.clone()));
        // With devices: what a device declares through the broker and registers through the
        // relay is noted by the device gateway, which writes the device's resource; records
        // and actions are answered by a node logic of this process's own.
        #[cfg(feature = "devices")]
        let devices = config.devices.clone().map(|ports| {
            let gateway =
                orion_device_gateway::DeviceGateway::start(&comm, config.node_name.clone());
            comm.add_service(gateway.watch(HeapBroker::new(topics.clone())));
            comm.add_service(gateway.watch(orion_relay::Relay::new(&crate::node::routes())));
            crate::node::start(&comm, config.node_name.clone());
            orion_serial_ports::DevicePorts::start(&comm, ports)
        });
        #[cfg(feature = "devices")]
        if devices.is_none() {
            comm.add_service(HeapBroker::new(topics.clone()));
        }
        #[cfg(not(feature = "devices"))]
        comm.add_service(HeapBroker::new(topics.clone()));

        let boot_mapping = config
            .nt4
            .as_ref()
            .map_or_else(Nt4Mapping::default, |s| s.mapping.clone());
        let nt4 = Rc::new(RefCell::new(LocalNt4::new(
            comm.clone(),
            topics.clone(),
            boot_mapping,
        )));
        comm.add_service(Nt4ControlService(nt4.clone()));

        let tcp_options = TcpOptions {
            security: config.security,
            keys: keys.clone(),
            max_frame: config.limits.max_frame,
            handshake: Duration::from_millis(u64::from(config.limits.hello_ms)),
        };
        let listen = Listen {
            addr: config.peer_listen,
            interface: None,
        };
        let carrier = match TcpCarrier::listen(&listen, tcp_options.clone(), Retry::default()) {
            Ok(carrier) => carrier,
            Err(err) => {
                let _ = ready.send(Err(format!("peer listen {}: {err}", config.peer_listen)));
                return;
            }
        };
        let peer_addr = match carrier.local_addr() {
            Ok(addr) => addr,
            Err(err) => {
                let _ = ready.send(Err(format!("peer local_addr: {err}")));
                return;
            }
        };
        let mut tasks = Vec::new();
        let tcp_comm = comm.clone();
        tasks.push(tokio::task::spawn_local(async move {
            tcp_comm.serve(carrier).await;
        }));
        if let Some(beside) = orion_server::beside_on_ipv6(config.peer_listen, peer_addr.port()) {
            let v6_listen = Listen {
                addr: beside,
                interface: None,
            };
            match TcpCarrier::listen(&v6_listen, tcp_options, Retry::default()) {
                Ok(v6_carrier) => {
                    let v6_comm = comm.clone();
                    tasks.push(tokio::task::spawn_local(async move {
                        v6_comm.serve(v6_carrier).await;
                    }));
                }
                Err(err) if orion_server::no_ipv6(&err) => {}
                Err(err) => warn!("local server IPv6 listener {beside}: {err}"),
            }
        }

        let mut ws_addr = None;
        if let Some(ws_bind) = config.ws_listen {
            let ws_opts = orion_ws::WsOptions {
                origins: Vec::new(),
                handshake: Duration::from_millis(u64::from(config.limits.hello_ms)),
                send_buffer: 256 * 1024,
                alive: false,
            };
            match orion_ws::WsListener::bind(ws_bind, ws_opts).await {
                Ok(mut listener) => {
                    ws_addr = listener.local_addr().ok().or(Some(ws_bind));
                    let ws_carrier = orion_ws::WsCarrier::on(&mut listener);
                    let ws_comm = comm.clone();
                    tasks.push(tokio::task::spawn_local(listener.run()));
                    tasks.push(tokio::task::spawn_local(async move {
                        ws_comm.serve(ws_carrier).await;
                    }));
                }
                Err(err) => {
                    for task in tasks {
                        task.abort();
                    }
                    let _ = ready.send(Err(format!("ws listen {ws_bind}: {err}")));
                    return;
                }
            }
        }

        let nt4_addr = if let Some(nt4_settings) = config.nt4.clone() {
            match start_nt4_borrowed(&nt4, nt4_settings).await {
                Ok(addr) => Some(addr),
                Err(err) => {
                    for task in tasks {
                        task.abort();
                    }
                    let _ = ready.send(Err(err));
                    return;
                }
            }
        } else {
            None
        };

        let (mdns_stop, mdns_task) = if config.mdns && !peer_addr.ip().is_loopback() {
            let fact = |key: &str| {
                facts
                    .iter()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| v.as_str())
            };
            let txt = orion_mdns::orion_txt(&OrionTxt {
                node: config.node_name.as_str(),
                key: &public_key,
                wire: orion_wire::PROTOCOL_VERSION,
                revision: orion_wire::INTERFACE_REVISION,
                level: orion_wire::INTERFACE_LEVEL,
                cluster: &config.cluster,
                port: peer_addr.port(),
                state: "running",
                security: match config.security {
                    Security::On => "on",
                    Security::Off => "off",
                },
                clock: None,
                host: fact("name"),
                family: fact("family"),
                serial: fact("serial"),
                model: fact("model"),
            });
            match txt {
                Ok(txt) => {
                    let (stop_tx, stop_rx) = oneshot::channel::<()>();
                    let announce = Announce {
                        name: config.node_name.to_string(),
                        tag: orion_mdns::tag(&public_key),
                        services: vec![MdnsService {
                            kind: orion_mdns::ORION.into(),
                            port: peer_addr.port(),
                            txt,
                            reach: Reach {
                                addr: if peer_addr.ip().is_unspecified() {
                                    IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                                } else {
                                    peer_addr.ip()
                                },
                                interfaces: Vec::new(),
                            },
                        }],
                        aliases: Vec::new(),
                    };
                    let handle = tokio::task::spawn_local(orion_mdns::run(
                        announce,
                        MdnsSettings::default(),
                        Named::default(),
                        None,
                        None,
                        async move {
                            let _ = stop_rx.await;
                        },
                    ));
                    (Some(stop_tx), Some(handle))
                }
                Err(why) => {
                    warn!("local server mDNS skipped: {why}");
                    (None, None)
                }
            }
        } else {
            (None, None)
        };

        let _ = ready.send(Ok(StartedInfo {
            public_key,
            peer_addr,
            ws_addr,
            nt4_addr,
        }));

        let fp = fingerprint(&public_key);
        while let Some(cmd) = commands.recv().await {
            match cmd {
                Command::OrionClients(reply) => {
                    let clients = comm
                        .with(|sessions, _| sessions.iter().map(OrionClientInfo::from).collect());
                    let _ = reply.send(clients);
                }
                Command::OrionTopics(reply) => {
                    let list = comm.with(|sessions, _| topics.borrow().snapshot(sessions));
                    let _ = reply.send(list);
                }
                Command::Nt4Status(reply) => {
                    let _ = reply.send(nt4.borrow().status());
                }
                Command::Nt4Handle(reply) => {
                    let _ = reply.send(nt4.borrow().handle());
                }
                Command::Status(reply) => {
                    let (orion_clients, orion_topics) = comm.with(|sessions, _| {
                        (
                            sessions.iter().map(OrionClientInfo::from).collect(),
                            topics.borrow().snapshot(sessions),
                        )
                    });
                    let (nt4_status, nt4_host) = {
                        let guard = nt4.borrow();
                        (guard.status(), guard.handle())
                    };
                    let (nt4_clients, nt4_topics) = match nt4_host {
                        Some(host) => (host.clients(), host.topics()),
                        None => (Vec::new(), Vec::new()),
                    };
                    let _ = reply.send(LocalServerStatus {
                        running: true,
                        node_name: config.node_name.to_string(),
                        fingerprint: fp.clone(),
                        peer_addr,
                        ws_addr,
                        nt4: nt4_status,
                        orion_clients,
                        nt4_clients,
                        orion_topics,
                        nt4_topics,
                        stats: comm.stats(),
                    });
                }
                Command::StartNt4(settings, reply) => {
                    let res = start_nt4_borrowed(&nt4, settings).await;
                    let _ = reply.send(res);
                }
                Command::StopNt4(reply) => {
                    nt4.borrow_mut().stop(None);
                    let _ = reply.send(());
                }
                Command::ReconfigureNt4(mapping, reply) => {
                    let res = nt4.borrow_mut().reconfigure(mapping, None);
                    let _ = reply.send(res);
                }
                #[cfg(feature = "devices")]
                Command::DevicePorts(reply) => {
                    let _ = reply.send(devices.as_ref().map(|d| d.ports()).unwrap_or_default());
                }
                #[cfg(feature = "devices")]
                Command::ReleasePort(path, reply) => {
                    let _ = reply.send(devices.as_ref().is_some_and(|d| d.release(&path)));
                }
                #[cfg(feature = "devices")]
                Command::ListenAgain(path, reply) => {
                    let _ = reply.send(devices.as_ref().is_some_and(|d| d.listen_again(&path)));
                }
                Command::Stop => break,
            }
        }

        nt4.borrow_mut().stop(None);
        if let Some(stop_tx) = mdns_stop {
            let _ = stop_tx.send(());
        }
        if let Some(handle) = mdns_task {
            let _ = tokio::time::timeout(Duration::from_millis(500), handle).await;
        }
        for task in tasks {
            task.abort();
        }
    });
}

/// Starts or updates the NT4 server without holding any `RefCell` borrow across `.await`.
async fn start_nt4_borrowed(
    nt4: &Rc<RefCell<LocalNt4>>,
    settings: Nt4ServerSettings,
) -> Result<SocketAddr, String> {
    settings.mapping.validate()?;
    if let Some(addr) = nt4.borrow().matches_running(&settings) {
        nt4.borrow_mut().reconfigure(settings.mapping, None)?;
        return Ok(addr);
    }
    nt4.borrow_mut().stop(None);
    let bound = bind_nt4(settings).await?;
    nt4.borrow_mut().install(bound)
}
