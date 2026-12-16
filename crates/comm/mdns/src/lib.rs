//! The board on the local network by name: an mDNS responder (RFC 6762) announcing the node's
//! services (RFC 6763).
//!
//! A node is `<name>.local`, and offers:
//!
//! - `_orion._tcp`: where it takes `orion+tcp` connections, with a TXT record saying what it
//!   is (see [`orion_txt`]);
//! - `_ssh._tcp` and `_sftp-ssh._tcp`: its SSH way in, when it has one.
//!
//! It answers what it is asked on each interface, with that interface's addresses, and claims
//! its name first: if another has it, it is `<name>-<4 hex of its key's fingerprint>`.
//!
//! **An announcement proves nothing.** Anyone on the network can announce any name and any
//! key; a client checks the key it is given when it connects, as it would with no mDNS.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod browse;
pub mod packet;
mod respond;
pub mod socket;

use std::cell::RefCell;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};
use tracing::{info, warn};

pub use browse::{AGAIN, ASK, At, Browser, Found, KEEP, Known, MOST, MOST_ADDRESSES, MOST_TXT};
pub use respond::{
    ASK_AGAIN, Announce, Claim, HOST_TTL, Interface, OTHER_TTL, PORT, Reach, Responder, Send,
    Service,
};
pub use socket::{GROUP, GROUP_V6, interfaces};

/// The `_orion._tcp` service.
pub const ORION: &str = "_orion._tcp";
/// The SSH way in.
pub const SSH: &str = "_ssh._tcp";
/// SFTP over the SSH way in.
pub const SFTP: &str = "_sftp-ssh._tcp";

/// The TXT layout's version. A key added keeps it; one whose meaning changes moves it.
pub const TXT_VERSION: &str = "2";
/// The longest cluster name a TXT string carries (255 bytes, less `cl=`).
pub const MAX_CLUSTER: usize = 252;
/// How often the interfaces are looked at.
pub const FOLLOW: Duration = Duration::from_secs(2);
/// The largest message read.
const MAX_MESSAGE: usize = 9000;

/// What `_orion._tcp`'s TXT record says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrionTxt<'a> {
    pub node: &'a str,
    pub key: &'a [u8; 32],
    pub wire: u8,
    pub revision: u16,
    pub level: u16,
    pub cluster: &'a str,
    pub port: u16,
    /// `running` or `flasher`.
    pub state: &'a str,
    /// `on`, `off` or `damaged`.
    pub security: &'a str,
    /// `synced` or `unset`, when the board's time sync measures; changed as the clock does.
    pub clock: Option<&'a str>,
    /// Current mDNS / system host name, when set separately from `node`.
    pub host: Option<&'a str>,
    /// Controller / board family metadata, when configured or published via `hello.family`.
    pub family: Option<&'a str>,
    /// Hardware serial metadata, when configured or published via `hello.serial`.
    pub serial: Option<&'a str>,
    /// Board model metadata, when configured or published via `hello.model`.
    pub model: Option<&'a str>,
}

/// Truncates an optional TXT metadata value to at most `max` UTF-8 bytes.
fn clip_txt(value: &str, max: usize) -> &str {
    let mut end = value.len().min(max);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

/// `bytes` as lowercase hex.
fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0F)] as char);
    }
    out
}

/// `_orion._tcp`'s TXT strings, or why it cannot be announced: a cluster name too long for
/// one.
///
/// # Errors
///
/// A cluster name longer than [`MAX_CLUSTER`].
pub fn orion_txt(txt: &OrionTxt<'_>) -> Result<Vec<Vec<u8>>, String> {
    if txt.cluster.len() > MAX_CLUSTER {
        return Err(format!(
            "the cluster name is {} bytes, and an announcement carries {MAX_CLUSTER} at most",
            txt.cluster.len()
        ));
    }
    let push_kv = |out: &mut Vec<Vec<u8>>, key: &str, value: &str| {
        let mut entry = Vec::with_capacity(key.len() + 1 + value.len());
        entry.extend_from_slice(key.as_bytes());
        entry.push(b'=');
        entry.extend_from_slice(value.as_bytes());
        out.push(entry);
    };
    let mut num = core::fmt::NumBuffer::<u64>::new();
    let pk = hex(txt.key);
    let mut out = Vec::with_capacity(15);
    push_kv(&mut out, "v", TXT_VERSION);
    push_kv(&mut out, "id", txt.node);
    push_kv(&mut out, "pk", &pk);
    push_kv(&mut out, "wv", u64::from(txt.wire).format_into(&mut num));
    push_kv(
        &mut out,
        "rev",
        u64::from(txt.revision).format_into(&mut num),
    );
    push_kv(&mut out, "cl", txt.cluster);
    push_kv(&mut out, "tcp", u64::from(txt.port).format_into(&mut num));
    push_kv(
        &mut out,
        "level",
        u64::from(txt.level).format_into(&mut num),
    );
    push_kv(&mut out, "state", txt.state);
    push_kv(&mut out, "security", txt.security);
    for (key, value) in [
        ("clock", txt.clock),
        ("host", txt.host),
        ("family", txt.family),
        ("serial", txt.serial),
        ("model", txt.model),
    ] {
        if let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) {
            push_kv(&mut out, key, clip_txt(value, 64));
        }
    }
    Ok(out)
}

/// The 4 hex digits a node whose name is taken puts after it: the first of its key's
/// fingerprint, as `orion keys` shows it.
#[must_use]
pub fn tag(key: &[u8; 32]) -> String {
    let fingerprint = orion_identity::fingerprint(key);
    let digits = fingerprint.strip_prefix("sha256:").unwrap_or(&fingerprint);
    digits.chars().take(4).collect()
}

/// Where the responder answers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    /// The interfaces by name; none is every one that is up, with an address.
    pub interfaces: Vec<String>,
}

/// The sockets on one interface, a family each, and what reads them.
struct Open {
    index: u32,
    name: String,
    /// Which families the interface had addresses of when they were opened: a socket of one
    /// that could not be opened is not tried again until they change.
    families: (bool, bool),
    v4: Option<Socket>,
    v6: Option<Socket>,
}

/// A socket, and what reads it.
struct Socket {
    socket: Rc<UdpSocket>,
    reader: JoinHandle<()>,
}

impl Drop for Socket {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl Open {
    /// Whether they were opened for `interface` as it is: the same, with addresses of the
    /// same families.
    fn fits(&self, interface: &Interface) -> bool {
        self.index == interface.index
            && self.name == interface.name
            && self.families == families(interface)
    }
}

/// Which families `interface` has addresses of: IPv4, IPv6.
fn families(interface: &Interface) -> (bool, bool) {
    (!interface.v4.is_empty(), !interface.v6.is_empty())
}

/// What a reader hands on: the interface, the sender, the message.
type Heard = (u32, std::net::SocketAddr, Vec<u8>);

/// Where the responder's name and its aliases are kept, to be shown; and the name it is to
/// take instead, when it is renamed ([`Named::rename`]).
#[derive(Clone, Debug, Default)]
pub struct Named(
    Rc<RefCell<Option<String>>>,
    Rc<RefCell<Vec<(String, Claim)>>>,
    Rc<Renaming>,
);

/// A rename or a declaration asked of a running responder, and what wakes it to take it.
#[derive(Debug, Default)]
struct Renaming {
    asked: RefCell<Option<(String, Option<String>)>>,
    declared: RefCell<Option<(Vec<Service>, Vec<String>)>>,
    wake: tokio::sync::Notify,
}

impl Named {
    /// The name it has, once it is its own.
    #[must_use]
    pub fn get(&self) -> Option<String> {
        self.0.borrow().clone()
    }

    /// Each alias, and where it is.
    #[must_use]
    pub fn aliases(&self) -> Vec<(String, Claim)> {
        self.1.borrow().clone()
    }

    /// Asks the responder running with this to take the name `name`, and to answer to `keep`
    /// too, never given up (see [`Responder::rename`]). The last asked is taken.
    pub fn rename(&self, name: String, keep: Option<String>) {
        *self.2.asked.borrow_mut() = Some((name, keep));
        self.2.wake.notify_one();
    }

    /// Asks the responder running with this to announce `services` in place of those
    /// declared, and to answer to `aliases` in place of those declared (see
    /// [`Responder::declare`]). The last asked is taken.
    pub fn declare(&self, services: Vec<Service>, aliases: Vec<String>) {
        *self.2.declared.borrow_mut() = Some((services, aliases));
        self.2.wake.notify_one();
    }
}

/// Says in the log where each alias went, when it went there.
fn tell_aliases(named: &Named, now: Vec<(String, Claim)>, name: Option<&str>) {
    let before = named.aliases();
    for (alias, claim) in &now {
        let was = before.iter().find(|(old, _)| old == alias).map(|(_, c)| *c);
        if was == Some(*claim) {
            continue;
        }
        match claim {
            Claim::Held => info!("mDNS: answering {alias}.local too"),
            Claim::Taken => warn!(
                "mDNS: {alias}.local is answered by another board: not claimed here, and \
                 asked for again; {}.local still answers",
                name.unwrap_or("this board's own name")
            ),
            Claim::Probing => {}
        }
    }
    *named.1.borrow_mut() = now;
}

/// The other boards heard on the network, kept by the responder as it runs: see [`Browser`].
#[derive(Clone)]
pub struct Boards(Rc<RefCell<Browser>>, Rc<RefCell<Option<Told>>>);

/// Told how many boards are found and the count of changes, when that count has moved.
pub type Told = Box<dyn FnMut(usize, u64)>;

impl std::fmt::Debug for Boards {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.borrow().fmt(f)
    }
}

impl Default for Boards {
    fn default() -> Self {
        let seed = u64::from(std::process::id());
        Self(
            Rc::new(RefCell::new(Browser::new(ORION, seed))),
            Rc::default(),
        )
    }
}

impl Boards {
    /// `told` is called by the responder that runs this, each time what is found may have
    /// changed.
    pub fn told(&self, told: Told) {
        *self.1.borrow_mut() = Some(told);
    }

    /// Tells of the changes since `said`.
    fn tell(&self, said: &mut u64) {
        let (found, changes) = {
            let browser = self.0.borrow();
            (browser.found().len(), browser.changes())
        };
        if changes != *said
            && let Some(told) = self.1.borrow_mut().as_mut()
        {
            *said = changes;
            told(found, changes);
        }
    }

    /// See [`Browser::known`].
    pub fn known(&self, known: Known) {
        self.0.borrow_mut().known(known);
    }

    /// The boards heard: see [`Browser::found`].
    #[must_use]
    pub fn found(&self) -> Vec<Found> {
        self.0.borrow().found()
    }

    /// See [`Browser::refused`].
    #[must_use]
    pub fn refused(&self) -> u64 {
        self.0.borrow().refused()
    }

    /// See [`Browser::changes`].
    #[must_use]
    pub fn changes(&self) -> u64 {
        self.0.borrow().changes()
    }
}

/// A service's TXT strings as they change. `txt` is asked each time the interfaces are looked
/// at ([`FOLLOW`]), and gives the strings when they have changed: they are announced again.
pub struct Retell {
    /// The service's type, as [`ORION`].
    pub kind: &'static str,
    pub txt: Box<dyn FnMut() -> Option<Vec<Vec<u8>>>>,
}

impl std::fmt::Debug for Retell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Retell({})", self.kind)
    }
}

/// Runs the responder until `stop` finishes, and says goodbye. Must be run inside a
/// `LocalSet`. With `retell`, a service's TXT strings are announced again when they change.
/// With `boards`, it browses for the other boards on the same sockets, and keeps them there.
pub async fn run(
    announce: Announce,
    settings: Settings,
    named: Named,
    mut retell: Option<Retell>,
    boards: Option<Boards>,
    stop: impl Future<Output = ()>,
) {
    let seed = announce
        .tag
        .bytes()
        .fold(u64::from(std::process::id()), |seed, byte| {
            seed.rotate_left(8) ^ u64::from(byte)
        });
    let mut wanted = announce.name.clone();
    let mut responder = Responder::new(announce, Instant::now().into_std(), seed);
    let (tell, mut heard) = mpsc::channel::<Heard>(64);
    let mut open: Vec<Open> = Vec::new();
    let mut follow = Instant::now();
    let mut told: Option<String> = None;
    let mut said = 0;
    let mut armed_due = follow;
    let due_sleep = sleep_until(armed_due);
    tokio::pin!(stop, due_sleep);
    loop {
        if Instant::now() >= follow {
            follow = Instant::now() + FOLLOW;
            look(&settings, &mut open, &mut responder, &tell, &mut told);
            if let Some(retell) = &mut retell
                && let Some(txt) = (retell.txt)()
            {
                responder.retell(retell.kind, txt, Instant::now().into_std());
            }
            if let Some(boards) = &boards {
                let there: Vec<(u32, String)> =
                    open.iter().map(|on| (on.index, on.name.clone())).collect();
                boards
                    .0
                    .borrow_mut()
                    .interfaces(&there, Instant::now().into_std());
            }
        }
        let mut due = Instant::from_std(responder.due()).min(follow);
        if let Some(boards) = &boards {
            let now = Instant::now().into_std();
            due = due.min(Instant::from_std(boards.0.borrow().due(now)));
        }
        if due != armed_due {
            due_sleep.as_mut().reset(due);
            armed_due = due;
        }
        tokio::select! {
            () = &mut stop => break,
            () = &mut due_sleep => {}
            () = named.2.wake.notified() => {
                let asked = named.2.asked.borrow_mut().take();
                if let Some((name, keep)) = asked {
                    let now = Instant::now().into_std();
                    for send in responder.rename(&name, keep.as_deref(), now) {
                        deliver(&open, &send).await;
                    }
                    info!("mDNS: renamed: {name}.local, probing");
                    wanted = name;
                    *named.0.borrow_mut() = None;
                }
                let declared = named.2.declared.borrow_mut().take();
                if let Some((services, aliases)) = declared {
                    let now = Instant::now().into_std();
                    for send in responder.declare(services, aliases, now) {
                        deliver(&open, &send).await;
                    }
                    info!("mDNS: declared again");
                }
            }
            got = heard.recv() => {
                let Some((index, from, bytes)) = got else { break };
                // Not mDNS, or not whole: dropped, as the network drops.
                if let Ok(message) = packet::Message::read(&bytes) {
                    responder.heard(index, from, &message, Instant::now().into_std());
                    if let Some(boards) = &boards
                        // From the mDNS port, as an announcement is (RFC 6762 §6), and
                        // not this board's own.
                        && from.port() == PORT
                        && !responder.own(from)
                    {
                        boards
                            .0
                            .borrow_mut()
                            .heard(index, &message, Instant::now().into_std());
                    }
                }
            }
        }
        for send in responder.poll(Instant::now().into_std()) {
            deliver(&open, &send).await;
        }
        if let Some(boards) = &boards {
            let asks = boards.0.borrow_mut().poll(Instant::now().into_std());
            for send in asks {
                deliver(&open, &send).await;
            }
            boards.tell(&mut said);
        }
        let now_name = responder.up().then(|| responder.name());
        let aliases = responder.aliases();
        if *named.1.borrow() != aliases {
            tell_aliases(&named, aliases, now_name);
        }
        let name_changed = named.0.borrow().as_deref() != now_name;
        if name_changed {
            match now_name {
                Some(name) if name != wanted => {
                    warn!("mDNS: {wanted}.local is taken here; announcing as {name}.local");
                }
                Some(name) => info!("mDNS: announcing {name}.local"),
                None => {}
            }
            *named.0.borrow_mut() = now_name.map(str::to_owned);
        }
    }
    for send in responder.goodbye() {
        deliver(&open, &send).await;
    }
}

async fn deliver(open: &[Open], send: &Send) {
    let Some(on) = open.iter().find(|on| on.index == send.interface) else {
        return;
    };
    let bytes = send.message.write();
    // To the group: through each family's socket there is, to that family's group. To one
    // address: through the socket of its family, in the scope of this interface.
    let targets: [Option<(&Socket, SocketAddr)>; 2] = match send.to {
        None => [
            on.v4.as_ref().map(|s| (s, socket::group())),
            on.v6.as_ref().map(|s| (s, socket::group_v6(on.index))),
        ],
        Some(to @ SocketAddr::V4(_)) => [on.v4.as_ref().map(|s| (s, to)), None],
        Some(to @ SocketAddr::V6(_)) => [
            on.v6.as_ref().map(|s| (s, socket::scoped(to, on.index))),
            None,
        ],
    };
    for (through, to) in targets.into_iter().flatten() {
        // Not sent (the interface going, a full queue): it is asked again, or announced
        // again.
        let _ = through.socket.send_to(&bytes, to).await;
    }
}

/// Looks at the interfaces: opens a socket on each new one, and lets go of those gone.
fn look(
    settings: &Settings,
    open: &mut Vec<Open>,
    responder: &mut Responder,
    tell: &mpsc::Sender<Heard>,
    told: &mut Option<String>,
) {
    let seen = match socket::interfaces(&settings.interfaces) {
        Ok(seen) => seen,
        Err(error) => {
            let words = format!("mDNS: the interfaces could not be read: {error}");
            if told.as_ref() != Some(&words) {
                warn!("{words}");
                *told = Some(words);
            }
            return;
        }
    };
    // Only where something can be reached: elsewhere, not even a socket.
    let seen: Vec<Interface> = seen.into_iter().filter(|i| responder.reaches(i)).collect();
    open.retain(|on| seen.iter().any(|s| on.fits(s)));
    let mut answered = Vec::new();
    for mut each in seen {
        let index = each.index;
        if !open.iter().any(|on| on.index == index) {
            let mut say = |family: &str, error: io::Error| {
                let words = format!("mDNS: not on {} ({family}): {error}", each.name);
                if told.as_ref() != Some(&words) {
                    warn!("{words}");
                    *told = Some(words);
                }
            };
            let mut socket = |made: io::Result<UdpSocket>, family: &str| match made {
                Ok(socket) => {
                    let socket = Rc::new(socket);
                    let reader =
                        tokio::task::spawn_local(read(index, socket.clone(), tell.clone()));
                    Some(Socket { socket, reader })
                }
                Err(error) => {
                    say(family, error);
                    None
                }
            };
            let v4 = (!each.v4.is_empty())
                .then(|| socket(socket::open(&each.name, index), "IPv4"))
                .flatten();
            let v6 = (!each.v6.is_empty())
                .then(|| socket(socket::open_v6(&each.name, index), "IPv6"))
                .flatten();
            if v4.is_none() && v6.is_none() {
                continue;
            }
            open.push(Open {
                index,
                name: each.name.clone(),
                families: families(&each),
                v4,
                v6,
            });
        }
        // What it has no socket for, it does not say it is at.
        if let Some(on) = open.iter().find(|on| on.index == index) {
            if on.v4.is_none() {
                each.v4.clear();
            }
            if on.v6.is_none() {
                each.v6.clear();
            }
        }
        answered.push(each);
    }
    responder.interfaces(answered, Instant::now().into_std());
}

async fn read(index: u32, socket: Rc<UdpSocket>, tell: mpsc::Sender<Heard>) {
    let mut buffer = vec![0_u8; MAX_MESSAGE];
    loop {
        match socket.recv_from(&mut buffer).await {
            Ok((read, from)) => {
                // Full: dropped, as the network drops; it is asked again.
                let _ = tell.try_send((index, from, buffer[..read].to_vec()));
            }
            // An interface going: its socket is let go at the next look.
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}
