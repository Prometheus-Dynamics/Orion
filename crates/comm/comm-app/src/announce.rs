//! The board announced by name on the local network (`mdns`, `mdns.interface`): `<name>.local`,
//! `_orion._tcp` where the network way in is, and `_ssh._tcp` and `_sftp-ssh._tcp` where the
//! SSH way in is. The same with security on or off: the announcement says which.
//!
//! Recovery announces nothing: it is not built in.

use orion_mdns::{Announce, Boards, Named, OrionTxt, Reach, Retell, Service, Settings};
use tokio::sync::oneshot;
use tracing::warn;

use crate::CommSettings;
use crate::later::Later;

#[path = "boards.rs"]
mod boards;
#[path = "declared.rs"]
mod declared;
#[path = "host_name.rs"]
mod host_name;
#[path = "mdns_declared.rs"]
mod mdns_declared;

/// The topic that says how many boards are heard, and moves when `orion/boards` would say
/// something else: a program subscribes, and reads the file again when it does.
#[cfg(feature = "self-status")]
pub(crate) const BOARDS_TOPIC: &str = "orion.boards";
#[cfg(feature = "self-status")]
const BOARDS_FIELDS: [&str; 2] = ["listed", "changes"];

/// The responder, running: dropped, it says goodbye.
#[derive(Debug)]
pub(crate) struct Announcing {
    pub(crate) named: Named,
    _stop: oneshot::Sender<()>,
}

/// The word the hello document says of the board's security.
fn security(view: &orion_config::SecurityView) -> &'static str {
    match (view.fault.is_some(), view.security) {
        (true, _) => "damaged",
        (false, orion_config::Security::On) => "on",
        (false, orion_config::Security::Off) => "off",
    }
}

/// What the clock says, as the time sync has it.
#[cfg(feature = "time")]
type Clock = orion_time::TimeView;

/// No time sync built: nothing to say.
#[cfg(not(feature = "time"))]
#[derive(Debug)]
enum Clock {}

#[cfg(not(feature = "time"))]
impl Clock {
    fn word(&self) -> Option<&'static str> {
        match *self {}
    }
}

/// What `_orion._tcp`'s TXT strings are made of, plus the live sources that can update them.
struct TxtParts {
    node: String,
    key: [u8; 32],
    cluster: String,
    port: u16,
    state: &'static str,
    security: &'static str,
    static_facts: Vec<(String, String)>,
}

/// Dynamic TXT fields checked on each responder tick (`FOLLOW`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct DynamicTxt {
    clock: Option<&'static str>,
    host: Option<String>,
    family: Option<String>,
    serial: Option<String>,
    model: Option<String>,
}

impl TxtParts {
    fn static_fact(&self, key: &str) -> Option<String> {
        self.static_facts
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.clone())
    }

    fn dynamic(
        &self,
        topics: &std::rc::Rc<std::cell::RefCell<orion_broker::Topics>>,
        names: &std::rc::Rc<std::cell::RefCell<host_name::Names>>,
        clock: Option<&Clock>,
    ) -> DynamicTxt {
        let topics_ref = topics.borrow();
        let fact = |key: &str| {
            orion_hello::read_text_fact(&topics_ref, key).or_else(|| self.static_fact(key))
        };
        DynamicTxt {
            clock: clock.and_then(Clock::word),
            host: names.borrow().set_name().or_else(|| fact("name")),
            family: fact("family"),
            serial: fact("serial"),
            model: fact("model"),
        }
    }

    fn txt(&self, dyn_txt: &DynamicTxt) -> Result<Vec<Vec<u8>>, String> {
        orion_mdns::orion_txt(&OrionTxt {
            node: &self.node,
            key: &self.key,
            wire: orion_wire::PROTOCOL_VERSION,
            revision: orion_wire::INTERFACE_REVISION,
            level: orion_wire::INTERFACE_LEVEL,
            cluster: &self.cluster,
            port: self.port,
            state: self.state,
            security: self.security,
            clock: dyn_txt.clock,
            host: dyn_txt.host.as_deref(),
            family: dyn_txt.family.as_deref(),
            serial: dyn_txt.serial.as_deref(),
            model: dyn_txt.model.as_deref(),
        })
    }
}

/// Rebuilds `_orion._tcp`'s TXT strings whenever clock, hostname, or board identity facts change.
fn follow(
    parts: TxtParts,
    topics: std::rc::Rc<std::cell::RefCell<orion_broker::Topics>>,
    names: std::rc::Rc<std::cell::RefCell<host_name::Names>>,
    clock: Option<Clock>,
    mut said: DynamicTxt,
) -> Retell {
    Retell {
        kind: orion_mdns::ORION,
        txt: Box::new(move || {
            let now = parts.dynamic(&topics, &names, clock.as_ref());
            if now == said {
                return None;
            }
            said = now;
            parts.txt(&said).ok()
        }),
    }
}

/// Why `_orion._tcp` is not announced, as the settings are: a cluster name too long for one.
pub(crate) fn withheld(settings: &CommSettings) -> Option<String> {
    let cluster = &settings.keys.cluster;
    (settings.mdns && cluster.len() > orion_mdns::MAX_CLUSTER).then(|| {
        format!(
            "setting `cluster` is {} bytes, and an announcement carries {} at most: \
             `_orion._tcp` is not announced; the board's name and SSH still are",
            cluster.len(),
            orion_mdns::MAX_CLUSTER
        )
    })
}

/// Starts the responder for `core`, unless `mdns = false` or there is nothing to announce.
/// Each way in is announced only on the interfaces it can be reached on: one listening on the
/// loopback address alone is not announced at all.
pub(crate) fn start(settings: &CommSettings, core: &mut crate::CommCore, later: &Later) {
    // Start host-name state first so `_orion._tcp` TXT includes any persisted host name
    // immediately, then attach the responder's `Named` handle once it starts.
    let names = host_name::Names::start(
        &settings.config.state_dir,
        settings.config.node_name.to_string(),
        host_name::uids(&settings.name_uids, std::path::Path::new("/etc/passwd")),
        settings.config.security,
        kernel(settings),
        None,
    );
    let names = std::rc::Rc::new(std::cell::RefCell::new(names));
    let skipped = std::rc::Rc::default();
    core.announcing = started(settings, core, later, &names, &skipped);
    core.comm.add_service(mdns_declared::Reload {
        dirs: [
            settings.mdns_declared.clone(),
            settings.mdns_declared_runtime.clone(),
        ],
        named: core.announcing.as_ref().map(|a| a.named.clone()),
        skipped,
        security: settings.config.security,
    });
    if let Some(announcing) = &core.announcing {
        core.parts.push("mdns");
        names.borrow_mut().attach_named(announcing.named.clone());
    }
    let shown = names.clone();
    later.line(move || shown.borrow().line());
    core.comm.add_service(host_name::HostNames(names));
}

/// How the kernel's host name is set: by the login helper, the one process that may.
#[cfg(feature = "login-helper")]
fn kernel(settings: &CommSettings) -> host_name::SetKernel {
    match &settings.login.helper {
        Some(path) => {
            let helper = orion_ssh::login::LoginClient::new(path);
            Box::new(move |name| helper.host_name(name).map_err(|error| error.to_string()))
        }
        None => Box::new(|_| Err("no login helper".to_owned())),
    }
}

#[cfg(not(feature = "login-helper"))]
fn kernel(_: &CommSettings) -> host_name::SetKernel {
    Box::new(|_| Err("no login helper".to_owned()))
}

fn started(
    settings: &CommSettings,
    core: &crate::CommCore,
    later: &Later,
    names: &std::rc::Rc<std::cell::RefCell<host_name::Names>>,
    skipped: &std::rc::Rc<std::cell::RefCell<Vec<String>>>,
) -> Option<Announcing> {
    if !settings.mdns {
        return None;
    }
    let (keys, peer) = (&core.keys, core.peer_addr);
    // The SSH way in: its port once it listens (0 asks for any), and where it can be reached.
    #[cfg(feature = "ssh")]
    let ssh = settings.ssh.as_ref().and_then(|config| {
        let port = core
            .ssh_addr()
            .map_or(config.listen.port(), |addr| addr.port());
        let reach = Reach {
            addr: config.listen.ip(),
            interfaces: config.interfaces.clone(),
        };
        (port != 0).then_some((port, reach))
    });
    #[cfg(not(feature = "ssh"))]
    let ssh: Option<(u16, Reach)> = None;
    let node = settings.config.node_name.to_string();
    let key = keys.lock().identity().public();
    let mut services = Vec::new();
    let mut retell = None;
    #[cfg(feature = "time")]
    let clock = core.time().map(orion_time::TimeSync::view);
    #[cfg(not(feature = "time"))]
    let clock: Option<Clock> = None;
    if let Some(peer) = peer {
        let parts = TxtParts {
            node: node.clone(),
            key,
            cluster: settings.keys.cluster.clone(),
            port: peer.port(),
            state: settings.board_state.word(),
            security: security(&settings.config.security_view),
            static_facts: settings.hello_facts.clone(),
        };
        let initial = parts.dynamic(&core.topics, names, clock.as_ref());
        let told = parts.txt(&initial);
        if told.is_ok() {
            retell = Some(follow(
                parts,
                core.topics.clone(),
                names.clone(),
                clock,
                initial,
            ));
        }
        match told {
            Ok(txt) => services.push(Service {
                kind: orion_mdns::ORION.into(),
                port: peer.port(),
                txt,
                reach: Reach {
                    addr: peer.ip(),
                    interfaces: settings.peer_interfaces.clone(),
                },
            }),
            Err(_) => {
                if let Some(why) = withheld(settings) {
                    warn!("mDNS: {why}");
                }
            }
        }
    }
    let declared = declared::read_all(
        &[&settings.mdns_declared, &settings.mdns_declared_runtime],
        0,
    );
    services.extend(declared.announced());
    for why in &declared.skipped {
        warn!("mDNS: {why}");
    }
    // `orion/state` says the files skipped as they were last read, at start or on a reload.
    *skipped.borrow_mut() = declared.skipped;
    let shown = skipped.clone();
    later.line(move || {
        let lines: Vec<String> = shown
            .borrow()
            .iter()
            .map(|why| format!("mdns: {why}"))
            .collect();
        lines.join("\n")
    });
    if let Some((port, reach)) = ssh {
        #[cfg(feature = "ssh-sftp")]
        services.push(Service {
            kind: orion_mdns::SFTP.into(),
            port,
            txt: Vec::new(),
            reach: reach.clone(),
        });
        services.push(Service {
            kind: orion_mdns::SSH.into(),
            port,
            txt: Vec::new(),
            reach,
        });
    }
    if services
        .iter()
        .all(|service| service.reach.addr.is_loopback())
    {
        return None;
    }
    let announce = Announce {
        name: node,
        tag: orion_mdns::tag(&key),
        services,
        aliases: declared.aliases,
    };
    let named = Named::default();
    // `orion/state` says where each alias is, as it is when read: as declared now.
    let shown = named.clone();
    later.line(move || {
        let lines: Vec<String> = shown
            .aliases()
            .into_iter()
            .map(|(alias, claim)| {
                let said = match claim {
                    orion_mdns::Claim::Held => "held",
                    orion_mdns::Claim::Taken => "not held: another board answers for it",
                    orion_mdns::Claim::Probing => "probing",
                };
                format!("mdns: alias {alias}.local {said}")
            })
            .collect();
        lines.join("\n")
    });
    // The other boards, heard on the responder's sockets: `orion/boards`, and a topic that
    // moves when the list does.
    let boards = Boards::default();
    let secured = settings.config.security_view.security != orion_config::Security::Off;
    boards.known(boards::known(keys.clone(), secured));
    // With security off, the network way in passes a connection on to a board heard here.
    let passes = cfg!(feature = "tcp") && !secured && peer.is_some();
    #[cfg(feature = "tcp")]
    {
        let heard = boards.clone();
        later.heard(move |name| boards::heard_at(&heard, name));
    }
    let (list, pinned) = (boards.clone(), keys.clone());
    later.boards(move |local| {
        boards::text(
            &list,
            &pinned,
            secured,
            passes,
            local,
            std::time::Instant::now(),
        )
    });
    #[cfg(feature = "self-status")]
    if let Ok(mut counts) = core.status().counts(BOARDS_TOPIC, &BOARDS_FIELDS) {
        counts.publish(&[0, 0]);
        boards.told(Box::new(move |listed, changes| {
            counts.publish(&[listed as u64, changes]);
        }));
    }
    let (stop, stopped) = oneshot::channel::<()>();
    let interfaces = Settings {
        interfaces: settings.mdns_interfaces.clone(),
    };
    // Not one of the core's tasks, which are cut off as it goes: this one is told, and says
    // goodbye.
    drop(tokio::task::spawn_local(orion_mdns::run(
        announce,
        interfaces,
        named.clone(),
        retell,
        Some(boards.clone()),
        async move {
            let _ = stopped.await;
        },
    )));
    Some(Announcing { named, _stop: stop })
}
