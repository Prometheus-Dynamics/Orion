//! A comm core for tests.
//!
//! The client is built before node logic is, and its tests need something to talk to.
//! [`Board::start`] runs a real comm core in its own thread: the real server, the real topic
//! broker with its add-ons, the real hello and keys, on a real socket and a real network
//! port. What belongs to node logic is stood in for by the smallest thing that speaks the
//! wire: a record [`store`], a file [`receiver`] and a workload [`tracker`], each keeping to
//! what the wire and the client's briefs say of the real one. Actions are not stood in for:
//! the [`router`] is node logic's own action list behind the door, so run handles, attach,
//! cancel, deadlines and a restart of node logic ([`Board::restart_node_logic`]) behave here
//! as on a board.

#![cfg(target_os = "linux")]

pub mod host_name;
pub mod older;
pub mod receiver;
pub mod router;
mod shell;
pub mod store;
pub mod tracker;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use orion_broker::{Broker, BrokerConfig};
use orion_broker_buffers::BrokerBuffers;
use orion_broker_proxy::BrokerProxy;
use orion_device_gateway::DeviceGateway;
use orion_keys::{Keys, KeysConfig, KeysService, SharedKeys};
use orion_link_serial::{Serial, StreamCarrier};
use orion_scratch::Scratch;
use orion_server::{Admits, Comm, Limits, Policy};
use orion_tcp::{TcpCarrier, TcpOptions};
use orion_unix::UnixCarrier;

pub use orion_server::Security;
pub use receiver::Shelf;

/// How a [`Board`] starts: [`Board::start_with`].
#[derive(Clone, Debug)]
pub struct Options {
    /// The security switch. Off by default.
    pub security: Security,
    /// The board's name. `board` by default.
    pub name: String,
    /// The network port, if it is to come back where it was. Any free one by default.
    pub port: Option<u16>,
    /// No stand-ins for node logic: the test runs node logic, or is refused. Off by default:
    /// the store, router, receiver and tracker are stood in for, as [`Board::start`] does.
    pub for_node: bool,
    /// Serial links: a device on the other end of one is a resource of the board.
    pub links: Vec<PathBuf>,
    /// The board's key and trust file kept in `dir/state`, where node logic reads them.
    pub on_disk: bool,
    /// `comm.heartbeat_ms`: how often a session is asked to ping. 2000 by default.
    pub heartbeat_ms: u32,
    /// `comm.idle_ms`: how long a session may go unheard, either way, before it is over. Zero,
    /// the default, is three heartbeats; otherwise at least two.
    pub idle_ms: u32,
    /// `enrollment.key`: what an operator or a node proves it knows to enroll itself. None by
    /// default: only someone on the board enrolls anyone.
    pub enrollment_key: Option<Vec<u8>>,
    /// The additive level its welcome names: this build's by default, lower to stand in for
    /// an older node.
    pub level: u16,
    /// A shell on the board (`Orion::shell`), started in this session helper: the stubs'
    /// `orion-stub-shell-helper` (`env!("CARGO_BIN_EXE_orion-stub-shell-helper")` in this
    /// crate's tests), or an `orion` binary, which is its own helper. The shell runs as the
    /// test's own account. None by default: no shell service, and an open is refused as a kind
    /// the board does not know.
    pub shell: Option<PathBuf>,
    /// Whether there is a second socket, [`Board::app_socket`], where every program is an app
    /// ([`Principal::App`]) unless it runs as root. With security off there is none in a real
    /// comm core; here it is as asked.
    pub apps: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            security: Security::Off,
            name: "board".to_owned(),
            port: None,
            for_node: false,
            links: Vec::new(),
            on_disk: false,
            heartbeat_ms: Limits::default().heartbeat_ms,
            idle_ms: 0,
            enrollment_key: None,
            level: Limits::default().level,
            shell: None,
            apps: false,
        }
    }
}

/// A comm core running in its own thread until it is dropped.
#[derive(Debug)]
pub struct Board {
    socket: PathBuf,
    network: SocketAddr,
    websocket: SocketAddr,
    shelf: Arc<Shelf>,
    keys: SharedKeys,
    dir: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    /// Asks of the action router, in the board's thread.
    control: tokio::sync::mpsc::UnboundedSender<Control>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// The directory [`Board::start`] made, removed when the board is dropped. Last, so it
    /// goes after the thread has stopped.
    scratch: Option<Scratch>,
}

/// Where apps connect, on a board whose socket is `socket`. As short as the socket's own path.
fn apps_at(socket: &Path) -> PathBuf {
    socket.with_file_name("apps.sock")
}

/// What a test asks of the action router: each answers with the list's instance.
#[derive(Debug)]
enum Control {
    Restart(mpsc::Sender<u64>),
    Instance(mpsc::Sender<u64>),
}

/// Listens on a free port below the range the kernel hands out by itself, for a board that may
/// come back on the same port. A port from that range (as port 0 gives) can be handed to any
/// socket on the machine, an outgoing connection's own end among them, in the moment between a
/// board stopping and starting again; a port below it goes only to a socket that names it.
///
/// # Panics
///
/// If no port there is free, or listening fails for another reason.
pub async fn listen_outside_the_ephemeral_range(options: TcpOptions) -> TcpCarrier {
    choose_below_the_ephemeral_range(None, |listen| TcpCarrier::bind(listen, options.clone())).await
}

/// For the stubs' own tests: another board, anywhere on the machine, choosing its port as
/// [`listen_outside_the_ephemeral_range`] does, with `first` its first choice. The port is held
/// until the listener returned is dropped.
///
/// # Panics
///
/// As [`listen_outside_the_ephemeral_range`].
#[doc(hidden)]
#[must_use]
pub fn another_board_chooses_its_port_from(first: u16) -> std::net::TcpListener {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    runtime.block_on(choose_below_the_ephemeral_range(
        Some(first),
        |listen| async move { std::net::TcpListener::bind(listen) },
    ))
}

async fn choose_below_the_ephemeral_range<T, F, Bound>(first: Option<u16>, mut bind: F) -> T
where
    F: FnMut(SocketAddr) -> Bound,
    Bound: std::future::Future<Output = std::io::Result<T>>,
{
    let ephemeral = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|range| range.split_whitespace().next()?.parse::<u16>().ok())
        .unwrap_or(32768);
    let (low, high) = (16384u16, ephemeral.max(16385));
    let span = u32::from(high - low);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.subsec_nanos())
        ^ std::process::id().rotate_left(16);
    let first = first.map(|port| u32::from(port.clamp(low, high - 1) - low));
    for step in 0..span {
        let offset = match first {
            Some(first) => first.wrapping_add(step) % span,
            None => seed.wrapping_add(step.wrapping_mul(7919)) % span,
        };
        let port = low + u16::try_from(offset).expect("under the span");
        // Held first: a port another board holds, here or in any process, is not taken even
        // while that board is away.
        let Some(held) = hold(port) else {
            continue;
        };
        let listen = SocketAddr::from(([127, 0, 0, 1], port));
        match bind(listen).await {
            Ok(bound) => {
                HELD.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(held);
                return bound;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {}
            Err(error) => panic!("listen: {error}"),
        }
    }
    panic!("listen: no free port in {low}..{high}");
}

/// The ports this process's boards chose, each held for as long as the process runs: a board
/// stopped to start again on its port finds it free, for no other board takes it meanwhile.
static HELD: std::sync::Mutex<Vec<std::os::unix::net::UnixListener>> =
    std::sync::Mutex::new(Vec::new());

/// `port`, held against every other board on the machine: a socket in the abstract namespace
/// named for it, which no other process can make while this one has it, and which goes with
/// the process, leaving no file. `None` if another board holds it.
fn hold(port: u16) -> Option<std::os::unix::net::UnixListener> {
    use std::os::linux::net::SocketAddrExt;
    let name = std::os::unix::net::SocketAddr::from_abstract_name(format!(
        "orion-stubs-board-port-{port}"
    ))
    .expect("an abstract name");
    match std::os::unix::net::UnixListener::bind_addr(&name) {
        Ok(held) => Some(held),
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => None,
        Err(error) => panic!("holding port {port}: {error}"),
    }
}

impl Board {
    /// Starts a board named `board` in a directory of its own under the system's temporary
    /// one, with security off. `name` keeps tests apart.
    ///
    /// # Panics
    ///
    /// If the board cannot start: a test has nothing to do then.
    #[must_use]
    pub fn start(name: &str) -> Self {
        // A short name for the directory, so the socket's path fits under a long temporary
        // directory too: `name` hashed, and written in the directory for whoever looks.
        let hash = {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            name.hash(&mut hasher);
            hasher.finish() as u32
        };
        let scratch = Scratch::new(&format!("{hash:08x}"));
        std::fs::write(scratch.join("name"), name).expect("the board's name");
        let mut board = Self::start_in(&scratch, Security::Off, None);
        board.scratch = Some(scratch);
        board
    }

    /// Starts a board in `dir`, on `port` if it is to come back where it was.
    ///
    /// # Panics
    ///
    /// If the board cannot start.
    #[must_use]
    pub fn start_in(dir: &Path, security: Security, port: Option<u16>) -> Self {
        Self::start_as(dir, security, port, false)
    }

    /// Starts a board with no stand-in for the record store, the action router, the file receiver or the workload
    /// tracker: those are passed to node
    /// logic, which the user running the test may be. Without node logic they are refused.
    ///
    /// # Panics
    ///
    /// If the board cannot start.
    #[must_use]
    pub fn start_for_node(dir: &Path) -> Self {
        Self::start_as(dir, Security::Off, None, true)
    }

    /// As [`Board::start_for_node`], with the security switch where the test wants it.
    ///
    /// # Panics
    ///
    /// If the board cannot start.
    #[must_use]
    pub fn start_for_node_with(dir: &Path, security: Security) -> Self {
        Self::start_as(dir, security, None, true)
    }

    /// As [`Board::start_for_node_with`], for a board with another name than `board`, on
    /// `port` if it is to come back where it was: one of several in a test. Its key and trust
    /// file are kept in `dir/state`, where node logic reads them.
    ///
    /// # Panics
    ///
    /// If the board cannot start.
    #[must_use]
    pub fn start_named(dir: &Path, security: Security, name: &str, port: Option<u16>) -> Self {
        Self::start_with(
            dir,
            Options {
                security,
                name: name.to_owned(),
                port,
                for_node: true,
                on_disk: true,
                ..Options::default()
            },
        )
    }

    /// Starts a board in `dir` as `options` say: any of the others, with the heartbeat and how
    /// long a session may go unheard set too. A test on a loaded machine sets these long, so a
    /// slow moment is not taken for a lost session.
    ///
    /// # Panics
    ///
    /// If the board cannot start.
    #[must_use]
    pub fn start_with(dir: &Path, options: Options) -> Self {
        Self::start_all(dir, options)
    }

    /// As [`Board::start_with`], with what stops it before anything starts given back
    /// instead of a panic: a socket path too long for a Unix socket in `dir`.
    ///
    /// # Errors
    ///
    /// `InvalidInput`, naming the path, its length and the limit. No thread is started.
    ///
    /// # Panics
    ///
    /// If the board cannot start for another reason.
    pub fn try_start_with(dir: &Path, options: Options) -> std::io::Result<Self> {
        orion_unix::fits(&dir.join("orion.sock"))?;
        Ok(Self::start_all(dir, options))
    }

    /// As [`Board::start_for_node`], with a serial link on each of `links`: a device on the
    /// other end of one is a resource of the board.
    ///
    /// # Panics
    ///
    /// If the board cannot start.
    #[must_use]
    pub fn start_for_node_with_links(dir: &Path, links: &[PathBuf]) -> Self {
        Self::start_all(
            dir,
            Options {
                links: links.to_vec(),
                for_node: true,
                ..Options::default()
            },
        )
    }

    fn start_as(dir: &Path, security: Security, port: Option<u16>, for_node: bool) -> Self {
        Self::start_all(
            dir,
            Options {
                security,
                port,
                for_node,
                ..Options::default()
            },
        )
    }

    fn start_all(dir: &Path, options: Options) -> Self {
        let Options {
            security,
            name,
            port,
            for_node,
            links,
            on_disk,
            heartbeat_ms,
            idle_ms,
            enrollment_key,
            level,
            shell,
            apps,
        } = options;
        use std::os::unix::fs::MetadataExt;
        // Whoever owns the directory runs the test, and may be the node logic.
        let node_uids: Vec<u32> = std::fs::metadata(dir)
            .ok()
            .filter(|_| for_node)
            .map(|metadata| metadata.uid())
            .into_iter()
            .collect();
        let socket = dir.join("orion.sock");
        // Said here, in the caller's thread, before anything starts: not as a panic in the
        // board's thread that the caller never sees.
        if let Err(error) = orion_unix::fits(&socket) {
            panic!("the board cannot start: {error}");
        }
        let shelf = Arc::new(Shelf::default());
        // A named board keeps its key and trust file in `dir/state`, as a comm core does: node
        // logic reads them there, and the key stays the same across a restart.
        let keys_config = KeysConfig {
            state_dir: on_disk.then(|| dir.join("state")),
            enrollment_key,
            ..KeysConfig::in_memory("lab")
        };
        let keys = SharedKeys::new(Keys::open(keys_config, security).expect("keys"));
        let (ready, started) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (control, mut controls) = tokio::sync::mpsc::unbounded_channel::<Control>();
        let (path, on_shelf, board_keys) = (socket.clone(), shelf.clone(), keys.clone());
        let state_dir = dir.to_path_buf();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let weak_comm = tokio::task::LocalSet::new().block_on(&runtime, async move {
                let node: orion_types::NodeName = name.parse().expect("name");
                let limits = Limits {
                    outbox_bytes: 8 << 20,
                    heartbeat_ms,
                    idle_ms,
                    level,
                    ..Limits::default()
                };
                let comm = Comm::new(
                    node.clone(),
                    security,
                    Some(Rc::new(board_keys.clone())),
                    limits,
                );
                let weak_comm = comm.downgrade();
                // Devices on links, as resources.
                let devices = DeviceGateway::start(&comm, node.clone());
                let anyone = Policy::new(Admits::ANYONE).without_grant();
                let config = BrokerConfig {
                    declare: anyone,
                    subscribe: anyone,
                    ..BrokerConfig::default()
                };
                let broker = Broker::new(node.clone(), config);
                // Samples for subscribers on the network, which cannot map a ring.
                let _outbound = orion_outbound::Outbound::start(
                    &comm,
                    &broker,
                    orion_outbound::OutboundLimits::default(),
                )
                .expect("outbound");
                comm.add_service(BrokerProxy::new(&broker, anyone));
                comm.add_service(BrokerBuffers::new(&broker, anyone));
                comm.add_service(orion_file_offers::FileOffersService::new(anyone, anyone));
                comm.add_service(orion_hello::Hello::new(
                    node.clone(),
                    board_keys.clone(),
                    Some(broker.topics()),
                ));
                comm.add_service(KeysService::new(node.clone(), board_keys.clone()));
                comm.add_service(host_name::HostNames::default());
                if let Some(helper) = shell {
                    comm.add_service(shell::service(
                        &comm,
                        security,
                        board_keys.clone(),
                        helper,
                        &state_dir,
                    ));
                }
                comm.add_service(devices.watch(broker));
                // The clock is answered for, and nothing more: no sync, nothing served.
                let _time = orion_time::TimeSync::start(
                    &comm,
                    None,
                    orion_time::TimeConfig::default(),
                    None,
                )
                .expect("time");
                // Node logic's own workloads; their records are read as node logic's are.
                let tracker = (!for_node).then(|| tracker::Tracker::new(node.clone(), level));
                if for_node {
                    comm.add_service(
                        devices.watch(orion_relay::Relay::new(&orion_relay::routes())),
                    );
                } else {
                    comm.add_service(store::Store::with_workloads(tracker.clone()));
                    // Node logic's own action list, behind the door.
                    let router = router::Router::new(node.clone());
                    comm.add_service(devices.watch(router.clone()));
                    // Deadlines pass with time, not only when a frame comes.
                    let (ticking, ticked) = (comm.clone(), router.clone());
                    tokio::task::spawn_local(async move {
                        loop {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            ticking.with(|sessions, _| ticked.tick(sessions));
                        }
                    });
                    tokio::task::spawn_local(async move {
                        while let Some(asked) = controls.recv().await {
                            let reply = match asked {
                                Control::Restart(reply) => {
                                    router.restart();
                                    reply
                                }
                                Control::Instance(reply) => reply,
                            };
                            let _ = reply.send(router.instance());
                        }
                    });
                }
                if !for_node {
                    comm.add_service(receiver::Receiver::new(on_shelf));
                }
                if let Some(tracker) = tracker {
                    comm.add_service(tracker.clone());
                    // Workloads start again, and wait to be placed, with time.
                    let ticking = comm.clone();
                    tokio::task::spawn_local(async move {
                        loop {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            ticking.with(|sessions, _| tracker.tick(sessions));
                        }
                    });
                }
                let unix = UnixCarrier::bind(&path, Some(0o600), &node_uids).expect("socket");
                if apps {
                    // The group a program of the test's runs as, which is this one's.
                    let me = std::fs::metadata("/proc/self").expect("this process");
                    let apps = UnixCarrier::bind(&apps_at(&path), Some(0o600), &[])
                        .expect("the apps' socket")
                        .with_apps(&[me.gid()]);
                    let serving = comm.clone();
                    tokio::task::spawn_local(async move { serving.serve(apps).await });
                }
                let options = TcpOptions {
                    security,
                    keys: board_keys,
                    max_frame: 64 * 1024,
                    handshake: Duration::from_secs(5),
                };
                let tcp = match port {
                    Some(port) => {
                        let listen = SocketAddr::from(([127, 0, 0, 1], port));
                        TcpCarrier::bind(listen, options).await.expect("listen")
                    }
                    None => listen_outside_the_ephemeral_range(options).await,
                };
                // And the way in for browsers.
                let mut pages = orion_ws::WsListener::bind(
                    SocketAddr::from(([127, 0, 0, 1], 0)),
                    orion_ws::WsOptions::default(),
                )
                .await
                .expect("listen for browsers");
                let ws = orion_ws::WsCarrier::on(&mut pages);
                ready
                    .send((
                        tcp.local_addr().expect("addr"),
                        pages.local_addr().expect("addr"),
                    ))
                    .expect("ready");
                tokio::task::spawn_local(pages.run());
                let (on_socket, on_network, on_pages) = (comm.clone(), comm.clone(), comm);
                for (n, path) in links.into_iter().enumerate() {
                    let name = format!("link{n}").parse().expect("a link's name");
                    let carrier = StreamCarrier::new(
                        name,
                        Serial {
                            path,
                            baud: 115_200,
                        },
                    );
                    let serving = on_socket.clone();
                    tokio::task::spawn_local(async move { serving.serve(carrier).await });
                }
                tokio::task::spawn_local(async move { on_socket.serve(unix).await });
                tokio::task::spawn_local(async move { on_network.serve(tcp).await });
                tokio::task::spawn_local(async move { on_pages.serve(ws).await });
                let _ = stopped.await;
                weak_comm
            });
            drop(runtime);
            assert!(
                weak_comm.upgrade().is_none(),
                "comm core leaked an Rc reference cycle after Board shutdown"
            );
        });
        let (network, websocket) = started.recv().expect("the board starts");
        Self {
            socket,
            network,
            websocket,
            shelf,
            keys,
            dir: dir.to_owned(),
            stop: Some(stop),
            control,
            thread: Some(thread),
            scratch: None,
        }
    }

    fn ask(&self, asked: impl FnOnce(mpsc::Sender<u64>) -> Control) -> u64 {
        let (reply, answer) = mpsc::channel();
        self.control
            .send(asked(reply))
            .expect("the board is running");
        answer
            .recv()
            .expect("a board for node logic has no action router of its own")
    }

    /// Node logic starts again, as after a crash: its action list gets an instance of its own,
    /// so a run handle from before names nothing and is told the run is gone, and nothing is
    /// running. The comm core hands it every registration again, so actions stay listed.
    /// Returns the new instance.
    ///
    /// # Panics
    ///
    /// On a board for node logic ([`Options::for_node`]): there is no stand-in to restart.
    pub fn restart_node_logic(&self) -> u64 {
        self.ask(Control::Restart)
    }

    /// The action list's instance: what every run handle it gives starts with.
    ///
    /// # Panics
    ///
    /// As [`Board::restart_node_logic`].
    #[must_use]
    pub fn node_logic_instance(&self) -> u64 {
        self.ask(Control::Instance)
    }

    /// The socket of a board with [`Options::apps`] where every program is an app.
    #[must_use]
    pub fn app_socket(&self) -> PathBuf {
        apps_at(&self.socket)
    }

    /// The board's socket.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Where the board listens on the network.
    #[must_use]
    pub const fn network(&self) -> SocketAddr {
        self.network
    }

    /// Where the board listens for browsers: a WebSocket.
    #[must_use]
    pub const fn websocket(&self) -> SocketAddr {
        self.websocket
    }

    /// The board's directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// What the file receiver has in place and can fetch.
    #[must_use]
    pub fn shelf(&self) -> &Shelf {
        &self.shelf
    }

    /// The board's identity and whom it trusts.
    #[must_use]
    pub const fn keys(&self) -> &SharedKeys {
        &self.keys
    }

    /// Stops the comm core. Its directory stays, for a board started in it again.
    pub fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let result = thread.join();
            if !std::thread::panicking() {
                result.expect("board thread panicked during shutdown");
            }
        }
    }
}

impl Drop for Board {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Too long a socket path is given back before a thread starts; a long name is not one.
    #[test]
    fn a_socket_path_too_long_is_said_before_the_board_starts() {
        let long = std::env::temp_dir().join("d".repeat(120));
        let error = Board::try_start_with(&long, Options::default()).expect_err("too long");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("107"), "{error}");
        assert!(!long.exists(), "something was made for it");
        let board = Board::start(&"a test with a long name, ".repeat(8));
        assert!(board.socket.as_os_str().len() <= orion_unix::SOCKET_PATH_MAX);
    }
}
