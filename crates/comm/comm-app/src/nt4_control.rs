//! Live NT4 gateway configuration (`Nt4ConfigSet`, `Nt4ConfigAsk`, answered `Nt4ConfigState`,
//! level 12): changes `nt4.server`, `nt4.name`, `nt4.period_ms`, `nt4.max_payload`, `nt4.publish`
//! and `nt4.accept` at runtime without restarting the comm core.
//!
//! - **Who may**: an operator granted `nt4.set`, root, and the local users `nt4.uids` lists. With
//!   security off, anyone. Anyone on the board or any operator may ask without a grant.
//! - **Kept** in `<state.dir>/nt4.conf`, written whole and renamed into place so a power cut
//!   leaves the old file or the new one. `reset = true` removes the file and restores boot
//!   settings.
//! - **Applied** at once and at each start: client mode hot-swaps mappings on the same server
//!   without dropping the connection, or reconnects cleanly to a new server; server mode updates
//!   mappings in place while keeping connected clients attached.

use std::cell::RefCell;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use orion_config::Source;
use orion_msg_peers::{Nt4ConfigAsk, Nt4ConfigSet, Nt4ConfigState, Nt4FragmentStatus, Nt4Rule};
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Principal, Security, Service, SessionId,
    Sessions, What,
};
use orion_wire::{FrameView, List, kind};
use tracing::{info, warn};

#[cfg(feature = "nt4-client")]
use orion_nt4_client_gateway::{
    ClientGateway, Counters, Mapping, MappingEntry as Entry, Nt4ClientConfig, host_and_port,
};
#[cfg(feature = "nt4-client")]
pub(crate) use orion_nt4_client_gateway::{FragmentStatus, Fragments};
#[cfg(all(feature = "nt4", not(feature = "nt4-client")))]
use orion_nt4_gateway::{Counters, Entry, Mapping};
#[cfg(all(feature = "nt4", not(feature = "nt4-client")))]
pub(crate) use orion_nt4_gateway::{FragmentStatus, Fragments};
#[cfg(feature = "nt4")]
use orion_nt4_gateway::{Gateway, Nt4Config, Nt4Listen};

/// The grant an operator needs to change the board's live NT4 configuration.
pub(crate) const NT4_SET: &str = "nt4.set";

/// Filename under `state.dir` holding the persisted runtime NT4 override.
const OVERRIDE_FILE: &str = "nt4.conf";

const DEFAULT_PERIOD_MS: u32 = 100;
const DEFAULT_MAX_PAYLOAD: u32 = 1024;
#[cfg(feature = "nt4-client")]
const DEFAULT_CLIENT_NAME: &str = "orion";

/// The user ids `users` names, by number or by name in `passwd`; an unknown user is logged.
pub(crate) fn uids(users: &[String], passwd: &Path) -> Vec<u32> {
    let text = std::fs::read_to_string(passwd).unwrap_or_default();
    users
        .iter()
        .filter_map(|user| {
            let found = user.parse().ok().or_else(|| {
                text.lines().find_map(|line| {
                    let mut parts = line.split(':');
                    (parts.next()? == user).then_some(())?;
                    parts.nth(1)?.parse().ok()
                })
            });
            if found.is_none() {
                warn!("nt4.uids: {user} is not a user here");
            }
            found
        })
        .collect()
}

/// Persisted override loaded at startup, if `<state.dir>/nt4.conf` exists and parses cleanly.
pub(crate) struct LoadedOverride {
    #[cfg(feature = "nt4")]
    pub(crate) server_mapping: Option<Mapping>,
    #[cfg(feature = "nt4-client")]
    pub(crate) client: Option<Option<Nt4ClientConfig>>,
    pub(crate) overridden: bool,
}

/// Reads `<state.dir>/nt4.conf` on startup. A missing file leaves boot settings in force; a
/// corrupt file logs a warning and falls back to boot settings rather than stopping startup.
pub(crate) fn load_override(state_dir: &Path, server_mode: bool) -> LoadedOverride {
    let file = state_dir.join(OVERRIDE_FILE);
    let text = match std::fs::read_to_string(&file) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return LoadedOverride {
                #[cfg(feature = "nt4")]
                server_mapping: None,
                #[cfg(feature = "nt4-client")]
                client: None,
                overridden: false,
            };
        }
        Err(error) => {
            warn!("nt4: could not read {}: {error}", file.display());
            return LoadedOverride {
                #[cfg(feature = "nt4")]
                server_mapping: None,
                #[cfg(feature = "nt4-client")]
                client: None,
                overridden: false,
            };
        }
    };
    let mut source = match Source::parse(&text, Vec::new()) {
        Ok(source) => source,
        Err(error) => {
            warn!("nt4: ignoring corrupt {}: {error}", file.display());
            return LoadedOverride {
                #[cfg(feature = "nt4")]
                server_mapping: None,
                #[cfg(feature = "nt4-client")]
                client: None,
                overridden: false,
            };
        }
    };
    if server_mode {
        #[cfg(feature = "nt4")]
        match Mapping::from_source(&mut source) {
            Ok(mapping) => {
                return LoadedOverride {
                    server_mapping: Some(mapping),
                    #[cfg(feature = "nt4-client")]
                    client: None,
                    overridden: true,
                };
            }
            Err(error) => warn!("nt4: ignoring invalid {}: {error}", file.display()),
        }
    } else {
        #[cfg(feature = "nt4-client")]
        match Nt4ClientConfig::from_source(&mut source) {
            Ok(cfg) => {
                return LoadedOverride {
                    #[cfg(feature = "nt4")]
                    server_mapping: None,
                    client: Some(cfg),
                    overridden: true,
                };
            }
            Err(error) => warn!("nt4: ignoring invalid {}: {error}", file.display()),
        }
    }
    LoadedOverride {
        #[cfg(feature = "nt4")]
        server_mapping: None,
        #[cfg(feature = "nt4-client")]
        client: None,
        overridden: false,
    }
}

/// Formats one config line, quoting if needed so `#` cannot truncate it on reload.
fn write_list(out: &mut String, key: &str, entries: &[Entry]) {
    if entries.is_empty() {
        return;
    }
    let joined: Vec<String> = entries.iter().map(ToString::to_string).collect();
    let value = joined.join(", ");
    if value.contains('#') {
        let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
        let _ = writeln!(out, "{key} = \"{escaped}\"");
    } else {
        let _ = writeln!(out, "{key} = {value}");
    }
}

/// Writes `text` to `file` atomically (`nt4.conf.new` + `sync_all` + `rename`).
fn write_atomic(file: &Path, text: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    let new = file.with_extension("conf.new");
    let mut out = std::fs::File::create(&new)?;
    out.write_all(text.as_bytes())?;
    out.sync_all()?;
    std::fs::rename(&new, file)
}

fn write_mapping(out: &mut String, mapping: &Mapping) {
    let _ = writeln!(out, "nt4.period_ms = {}", mapping.period.as_millis());
    let _ = writeln!(out, "nt4.max_payload = {}", mapping.max_payload);
    write_list(out, "nt4.publish", &mapping.publish);
    write_list(out, "nt4.accept", &mapping.accept);
}

#[cfg(feature = "nt4-client")]
fn format_client_conf(config: Option<&Nt4ClientConfig>) -> String {
    let mut out = String::from("# Live NT4 gateway configuration; written by orion comm.\n");
    if let Some(cfg) = config {
        let _ = writeln!(
            out,
            "nt4.server = {}",
            format_host_port(&cfg.host, cfg.port)
        );
        let _ = writeln!(out, "nt4.name = {}", cfg.name);
        write_mapping(&mut out, &cfg.mapping);
    }
    out
}

#[cfg(feature = "nt4")]
fn format_server_conf(mapping: &Mapping) -> String {
    let mut out = String::from("# Live NT4 gateway mapping; written by orion comm.\n");
    write_mapping(&mut out, mapping);
    out
}

#[cfg(feature = "nt4-client")]
fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub(crate) fn parse_entries(
    list: &List<'_, Nt4Rule<'_>>,
    key: &str,
) -> Result<Vec<Entry>, (Error, String)> {
    let mut entries = Vec::new();
    for item in list.iter() {
        let rule = item.map_err(|_| (Error::Malformed, format!("{key}: malformed rule")))?;
        let text = rule.entry.trim();
        if text.contains(',') || text.contains('\n') || text.contains('\r') {
            return Err((
                Error::Malformed,
                format!("{key}: rule {text:?} may not contain commas or newlines"),
            ));
        }
        let parsed: Entry = text
            .parse()
            .map_err(|why: String| (Error::Malformed, format!("{key}: {why}")))?;
        entries.push(parsed);
    }
    Ok(entries)
}

fn build_mapping(asked: &Nt4ConfigSet<'_>) -> Result<Mapping, (Error, String)> {
    let period_ms = if asked.period_ms == 0 {
        DEFAULT_PERIOD_MS
    } else {
        asked.period_ms
    };
    let max_payload = if asked.max_payload == 0 {
        DEFAULT_MAX_PAYLOAD
    } else {
        asked.max_payload
    };
    let mapping = Mapping {
        period: Duration::from_millis(u64::from(period_ms)),
        publish: parse_entries(&asked.publish, "nt4.publish")?,
        accept: parse_entries(&asked.accept, "nt4.accept")?,
        max_payload,
    };
    mapping
        .check()
        .map_err(|err| (Error::Malformed, err.to_string()))?;
    Ok(mapping)
}

/// Live runtime state of the board's NT4 gateway(s).
pub(crate) struct Nt4Runtime {
    #[cfg(feature = "nt4")]
    pub(crate) boot_server: Option<Nt4Config>,
    #[cfg(feature = "nt4")]
    pub(crate) server: Rc<RefCell<Option<Rc<Gateway>>>>,
    #[cfg(feature = "nt4-client")]
    pub(crate) boot_client: Option<Nt4ClientConfig>,
    #[cfg(feature = "nt4-client")]
    pub(crate) client: Option<Rc<ClientGateway>>,
    #[cfg(feature = "nt4-client")]
    pub(crate) far: Option<crate::nt4_client::Told>,
    pub(crate) file: PathBuf,
    pub(crate) overridden: bool,
    pub(crate) uids: Vec<u32>,
    pub(crate) security: Security,
    /// The mapping fragments programs on the board hold (`nt4_fragments`), applied after the
    /// board's own mapping whenever there is a gateway.
    pub(crate) fragments: Fragments,
}

impl std::fmt::Debug for Nt4Runtime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Nt4Runtime")
            .field("overridden", &self.overridden)
            .finish_non_exhaustive()
    }
}

struct Snapshot {
    mode: &'static str,
    server: String,
    connected_server: String,
    name: String,
    period_ms: u32,
    max_payload: u32,
    connected: bool,
    overridden: bool,
    publish: Vec<String>,
    accept: Vec<String>,
    counters: Counters,
    fragments: Vec<FragmentStatus>,
}

impl Nt4Runtime {
    fn snapshot(&self) -> Snapshot {
        #[cfg(feature = "nt4")]
        if let Some(gateway) = self.server.borrow().as_ref() {
            let mapping = self.fragments.board(&gateway.mapping());
            let server = match gateway.listen() {
                Nt4Listen::Port(_) => gateway.local_addr().to_string(),
                Nt4Listen::Ws => "ws".to_owned(),
            };
            return Snapshot {
                mode: "server",
                connected_server: String::new(),
                server,
                name: String::new(),
                period_ms: mapping.period.as_millis() as u32,
                max_payload: mapping.max_payload,
                connected: true,
                overridden: self.overridden,
                publish: mapping.publish.iter().map(ToString::to_string).collect(),
                accept: mapping.accept.iter().map(ToString::to_string).collect(),
                counters: gateway.counters(),
                fragments: self.fragments.status(),
            };
        }
        #[cfg(feature = "nt4-client")]
        if let Some(gateway) = &self.client
            && let Some(cfg) = gateway.config()
        {
            let server = format_host_port(&cfg.host, cfg.port);
            let peer = gateway.peer_addr();
            let mapping = self.fragments.board(&cfg.mapping);
            return Snapshot {
                mode: "client",
                connected_server: peer.map(|at| at.to_string()).unwrap_or_default(),
                server,
                name: cfg.name,
                period_ms: mapping.period.as_millis() as u32,
                max_payload: mapping.max_payload,
                connected: peer.is_some(),
                overridden: self.overridden,
                publish: mapping.publish.iter().map(ToString::to_string).collect(),
                accept: mapping.accept.iter().map(ToString::to_string).collect(),
                counters: gateway.counters(),
                fragments: self.fragments.status(),
            };
        }
        Snapshot {
            mode: "off",
            connected_server: String::new(),
            server: String::new(),
            name: String::new(),
            period_ms: 0,
            max_payload: 0,
            connected: false,
            overridden: self.overridden,
            publish: Vec::new(),
            accept: Vec::new(),
            counters: Counters::default(),
            fragments: self.fragments.status(),
        }
    }

    /// Status line for `orion/state`.
    #[cfg(feature = "offers")]
    pub(crate) fn line(&self) -> String {
        let snap = self.snapshot();
        match snap.mode {
            "client" => {
                let link = if snap.connected {
                    "connected"
                } else {
                    "disconnected"
                };
                let src = if snap.overridden { " (live)" } else { "" };
                let peer = if snap.connected_server.is_empty() {
                    String::new()
                } else {
                    format!(" peer {}", snap.connected_server)
                };
                format!(
                    "nt4: client {} ({link}, {} publish, {} accept){src}{peer}",
                    snap.server,
                    snap.publish.len(),
                    snap.accept.len()
                )
            }
            "server" => {
                let src = if snap.overridden { " (live)" } else { "" };
                format!(
                    "nt4: server {} ({} publish, {} accept){src}",
                    snap.server,
                    snap.publish.len(),
                    snap.accept.len()
                )
            }
            _ if snap.overridden => "nt4: off (live)".to_owned(),
            _ => String::new(),
        }
    }

    /// Why the caller may not change NT4 here, if it may not: with security on, a program on
    /// the board must be root's or a user `nt4.uids` lists.
    pub(crate) fn not_listed(&self, cx: &Cx<'_>) -> Option<String> {
        if self.security != Security::Off
            && let Principal::Local { uid, .. } = cx.caller().principal
            && uid != 0
            && !self.uids.contains(&uid)
        {
            return Some(format!(
                "user {uid} may not configure NT4: it is not in nt4.uids"
            ));
        }
        None
    }

    pub(crate) fn answer(&self, cx: &mut Cx<'_>) -> Result<(), Error> {
        let snap = self.snapshot();
        let pub_rules: Vec<Nt4Rule<'_>> =
            snap.publish.iter().map(|entry| Nt4Rule { entry }).collect();
        let acc_rules: Vec<Nt4Rule<'_>> =
            snap.accept.iter().map(|entry| Nt4Rule { entry }).collect();
        let fragments: Vec<Nt4FragmentStatus<'_>> = snap
            .fragments
            .iter()
            .map(|f| Nt4FragmentStatus {
                owner: &f.owner,
                state: f.state,
                reason: &f.reason,
                publish: f.publish,
                accept: f.accept,
            })
            .collect();
        cx.reply(&Nt4ConfigState {
            request_seq: cx.request_seq(),
            mode: snap.mode,
            server: &snap.server,
            name: &snap.name,
            period_ms: snap.period_ms,
            max_payload: snap.max_payload,
            connected: snap.connected,
            overridden: snap.overridden,
            publish: List::new(&pub_rules),
            accept: List::new(&acc_rules),
            sent: snap.counters.sent,
            taken: snap.counters.taken,
            expired: snap.counters.expired,
            refused: snap.counters.refused,
            skipped: snap.counters.skipped,
            missed: snap.counters.missed,
            fragments: List::new(&fragments),
            woken: snap.counters.woken,
            connected_server: &snap.connected_server,
        })
    }

    fn reset(&mut self, sessions: &mut Sessions) -> Result<(), (Error, String)> {
        #[cfg(feature = "nt4")]
        if let Some(boot) = self.boot_server.clone() {
            if let Some(gateway) = self.server.borrow().as_ref() {
                let settled = self.fragments.settled(&boot.mapping);
                gateway
                    .reconfigure_telling(settled.union(&boot.mapping), sessions)
                    .map_err(io_to_refusal)?;
                self.fragments = settled;
            }
            remove_override(&self.file)?;
            self.overridden = false;
            info!("nt4: server mapping reset to boot settings");
            return Ok(());
        }
        #[cfg(feature = "nt4-client")]
        if let Some(gateway) = &self.client {
            match self.boot_client.clone() {
                Some(mut boot) => {
                    let host = boot.host.clone();
                    let settled = self.fragments.settled(&boot.mapping);
                    boot.mapping = settled.union(&boot.mapping);
                    gateway
                        .reconfigure_telling(boot, sessions)
                        .map_err(io_to_refusal)?;
                    self.fragments = settled;
                    crate::nt4_client::set_host(&self.far, Some(host));
                }
                None => {
                    gateway.stop_telling(sessions);
                    crate::nt4_client::set_host(&self.far, None);
                }
            }
            remove_override(&self.file)?;
            self.overridden = false;
            info!("nt4: client configuration reset to boot settings");
            return Ok(());
        }
        let _ = sessions;
        remove_override(&self.file)?;
        self.overridden = false;
        Ok(())
    }

    fn apply(
        &mut self,
        asked: &Nt4ConfigSet<'_>,
        sessions: &mut Sessions,
    ) -> Result<(), (Error, String)> {
        if asked.reset {
            return self.reset(sessions);
        }
        let server_text = asked.server.trim();
        #[cfg(feature = "nt4")]
        if self.boot_server.is_some() {
            if !server_text.is_empty() {
                return Err((
                    Error::Malformed,
                    "nt4.listen is active: cannot also set nt4.server".to_owned(),
                ));
            }
            let mapping = build_mapping(asked)?;
            let Some(gateway) = self.server.borrow().clone() else {
                return Err((
                    Error::Busy,
                    "nt4.listen gateway is still opening".to_owned(),
                ));
            };
            let conf = format_server_conf(&mapping);
            let settled = self.fragments.settled(&mapping);
            gateway
                .reconfigure_telling(settled.union(&mapping), sessions)
                .map_err(io_to_refusal)?;
            self.fragments = settled;
            write_atomic(&self.file, &conf)
                .map_err(|error| (Error::Internal, format!("nt4.conf: {error}")))?;
            self.overridden = true;
            info!("nt4: server mapping updated live");
            return Ok(());
        }
        #[cfg(feature = "nt4-client")]
        if let Some(gateway) = &self.client {
            if server_text.is_empty() {
                let conf = format_client_conf(None);
                gateway.stop_telling(sessions);
                crate::nt4_client::set_host(&self.far, None);
                write_atomic(&self.file, &conf)
                    .map_err(|error| (Error::Internal, format!("nt4.conf: {error}")))?;
                self.overridden = true;
                info!("nt4: client gateway turned off live");
                return Ok(());
            }
            let (host, port) = host_and_port(server_text)
                .map_err(|why| (Error::Malformed, format!("nt4.server: {why}")))?;
            let name = asked.name.trim();
            if name.contains('\n') || name.contains('\r') {
                return Err((
                    Error::Malformed,
                    "nt4.name may not contain newlines".to_owned(),
                ));
            }
            let name = if name.is_empty() {
                DEFAULT_CLIENT_NAME.to_owned()
            } else {
                name.to_owned()
            };
            let mapping = build_mapping(asked)?;
            let mut config = Nt4ClientConfig {
                host: host.clone(),
                port,
                name,
                mapping,
            };
            let conf = format_client_conf(Some(&config));
            let settled = self.fragments.settled(&config.mapping);
            config.mapping = settled.union(&config.mapping);
            gateway
                .reconfigure_telling(config, sessions)
                .map_err(io_to_refusal)?;
            self.fragments = settled;
            crate::nt4_client::set_host(&self.far, Some(host.clone()));
            write_atomic(&self.file, &conf)
                .map_err(|error| (Error::Internal, format!("nt4.conf: {error}")))?;
            self.overridden = true;
            info!("nt4: client gateway configured live ({host}:{port})");
            return Ok(());
        }
        let _ = (server_text, sessions);
        Err((
            Error::Unsupported,
            "this build has no NT4 client gateway".to_owned(),
        ))
    }
}

fn remove_override(file: &Path) -> Result<(), (Error, String)> {
    match std::fs::remove_file(file) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err((Error::Internal, format!("nt4.conf: {error}"))),
    }
}

pub(crate) fn io_to_refusal(error: std::io::Error) -> (Error, String) {
    let code = match error.kind() {
        std::io::ErrorKind::AlreadyExists => Error::AlreadyExists,
        std::io::ErrorKind::InvalidInput => Error::Malformed,
        _ => Error::Internal,
    };
    (code, error.to_string())
}

/// Handles `Nt4ConfigSet` and `Nt4ConfigAsk` over Orion sessions.
#[derive(Clone, Debug)]
pub(crate) struct Nt4Control(pub(crate) Rc<RefCell<Nt4Runtime>>);

impl Service for Nt4Control {
    fn kinds(&self) -> &'static [u8] {
        &[kind::NT4_CONFIG_SET, kind::NT4_CONFIG_ASK]
    }

    fn asks<'a>(&self, frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        let who = Policy::new(Admits::LOCAL.and(Admits::OPERATOR));
        Ok(if frame.kind() == kind::NT4_CONFIG_ASK {
            (What::Read("nt4"), who.without_grant())
        } else {
            (What::Run(NT4_SET), who)
        })
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let request = request.into_inner();
        let mut runtime = self.0.borrow_mut();
        if request.kind() == kind::NT4_CONFIG_ASK {
            let _: Nt4ConfigAsk = request.body()?;
            return runtime.answer(cx);
        }
        let asked: Nt4ConfigSet<'_> = request.body()?;
        if let Some(why) = runtime.not_listed(cx) {
            return cx.refuse(Error::Denied, &why);
        }
        if let Err((error, why)) = runtime.apply(&asked, cx.sessions()) {
            return cx.refuse(error, &why);
        }
        runtime.answer(cx)
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
