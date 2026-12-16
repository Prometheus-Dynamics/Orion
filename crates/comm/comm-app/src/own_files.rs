//! The comm core's own files, under `orion/`, in running and in recovery: what explains a
//! board's trouble from Orion's side, fetched as any offered file is (`orion-ctl fetch`), with
//! no login and no program running. Each is made when it is asked for, is bounded, and is
//! read-only; `orion/index` lists them with their bounds.
//!
//! - `orion/log`: the newest lines of the comm core's log (`log.window_bytes`);
//! - `orion/settings`: what was set and where, the values of keys that may be secret left out;
//! - `orion/last-good.carriers`: the record of the last good start, as recovery reads it;
//! - `orion/state`: `running`, `flasher`, or `recovery` and why, and the clock's state when the
//!   time sync measures it (`clock: not set (sources tried: ...)`), and the settings that
//!   were given and are not read (`settings not read: a, b`), what each network listener is
//!   doing (`network: eth0 open on 0.0.0.0:9200`, `later.rs`), and how many requests have
//!   made a service panic and been contained (`panics contained: 0`);
//! - `orion/sessions`: who is connected, as what;
//! - `orion/boards`: the other boards heard on the local network (`boards.rs`), where the
//!   board is announced;
//! - `orion/version`: this build, the source revision its builder stamped (`REV`), its
//!   interface revision and level, and a digest of its wire.

use std::fmt::Write as _;
use std::path::PathBuf;

use orion_file_offers::{FileOffersService, OwnFiles, OwnName, Reading, Ready};
use orion_server::{Comm, Sessions};
use sha2::{Digest, Sha256};

use crate::CommSettings;
use crate::later::Later;

const PREFIX: &str = "orion/";

/// The bounds of those whose size is not set.
const SETTINGS_BYTES: u64 = 64 * 1024;
const LAST_GOOD_BYTES: u64 = 16 * 1024;
const STATE_BYTES: u64 = 4 * 1024;
const SESSIONS_BYTES: u64 = 64 * 1024;
const BOARDS_BYTES: u64 = 64 * 1024;
const VERSION_BYTES: u64 = 4 * 1024;

/// The files service of a comm core running as `settings` say, with its own files and those the
/// settings name.
///
/// # Errors
///
/// Why the files the settings name cannot be served.
pub(crate) fn running(
    comm: &Comm,
    settings: &CommSettings,
    clock: Option<Line>,
    later: &Later,
) -> Result<FileOffersService, crate::StartError> {
    #[allow(unused_mut)]
    let mut state = format!("{}\n{}", settings.board_state.word(), unread(settings));
    #[cfg(feature = "announce")]
    if let Some(why) = crate::announce::withheld(settings) {
        state.push_str(&format!("mdns: {why}\n"));
    }
    let mut files = OrionFiles::new(Some(settings), state);
    files.clock = clock;
    files.later = Some(later.clone());
    #[cfg(feature = "announce")]
    {
        files.boards = settings.mdns;
    }
    match files.service(comm, Some(settings)) {
        (service, None) => Ok(service),
        (_, Some(why)) => Err(crate::error::failed("offers.file", why)),
    }
}

/// The files service in recovery, because of `why`: the comm core's own files, and those the
/// settings name if they were read and can be served.
#[cfg(feature = "recovery")]
pub(crate) fn in_recovery(
    comm: &Comm,
    settings: Option<&CommSettings>,
    why: &str,
) -> FileOffersService {
    let state = format!(
        "recovery\nwhy: {why}\n{}",
        settings.map(unread).unwrap_or_default()
    );
    let (service, not) = OrionFiles::new(settings, state).service(comm, settings);
    if let Some(not) = not {
        tracing::warn!("recovery: the files the settings name are not served: {not}");
    }
    service
}

/// A line of `orion/state` made when it is read: the clock's.
pub(crate) struct Line(Box<dyn Fn() -> String>);

impl Line {
    /// The clock's line, as `view` has it when read.
    #[cfg(feature = "time")]
    pub(crate) fn clock(view: orion_time::TimeView) -> Self {
        Self(Box::new(move || view.state_line()))
    }
}

impl std::fmt::Debug for Line {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Line")
    }
}

/// The line that says which settings were given and are not read, if any were.
fn unread(settings: &CommSettings) -> String {
    if settings.unread.is_empty() {
        return String::new();
    }
    format!("settings not read: {}\n", settings.unread.join(", "))
}

/// The comm core's own files.
#[derive(Debug)]
pub(crate) struct OrionFiles {
    /// This core's own window on the process's log: two cores in one process each keep theirs.
    window: orion_log::Window,
    settings: String,
    state_dir: PathBuf,
    state: String,
    /// The clock's line, after the rest.
    clock: Option<Line>,
    /// What is said later: the boards heard, and lines of `orion/state`. None in recovery.
    later: Option<Later>,
    /// Whether `orion/boards` is offered: only where the board is announced.
    boards: bool,
}

impl OrionFiles {
    /// The files of a comm core run by `settings`, if they were read, in `state`: the hello
    /// document's word, then why, in recovery.
    pub(crate) fn new(settings: Option<&CommSettings>, state: String) -> Self {
        let window = orion_log::Window::new(settings.map_or(orion_log::WINDOW_BYTES, |settings| {
            settings.log_window_bytes
        }));
        Self {
            window,
            settings: settings.map_or_else(
                || "# The settings could not be read: orion/state says why.\n".to_owned(),
                |settings| settings.said.clone(),
            ),
            state_dir: settings.map_or_else(
                || PathBuf::from("/var/lib/orion"),
                |settings| settings.config.state_dir.clone(),
            ),
            state,
            clock: None,
            later: None,
            boards: false,
        }
    }

    /// The files service of `comm`, with these as its own, and the prefixes `settings` name,
    /// unless they cannot be served: then why, too.
    pub(crate) fn service(
        self,
        comm: &Comm,
        settings: Option<&CommSettings>,
    ) -> (FileOffersService, Option<String>) {
        let mut service = FileOffersService::standard().with_own(comm, self);
        let Some(settings) = settings else {
            return (service, None);
        };
        let user = settings.offers_user.as_deref();
        match crate::configured::load(&settings.offers_file, settings.offers_owner, user) {
            Ok(prefixes) => {
                for prefix in prefixes {
                    service = service.with_configured(comm, prefix);
                }
                (service, None)
            }
            Err(why) => (service, Some(why)),
        }
    }
}

impl OwnFiles for OrionFiles {
    fn prefix(&self) -> &str {
        PREFIX
    }

    fn names(&self) -> Vec<OwnName> {
        let name = |last: &str, max_bytes, user_data| OwnName {
            name: format!("{PREFIX}{last}"),
            max_bytes,
            user_data,
        };
        let mut names = vec![
            name("log", self.window.bytes() as u64, true),
            name("settings", SETTINGS_BYTES, false),
            name("last-good.carriers", LAST_GOOD_BYTES, false),
            name("state", STATE_BYTES, false),
            name("sessions", SESSIONS_BYTES, true),
            name("version", VERSION_BYTES, false),
        ];
        if self.boards {
            names.push(name("boards", BOARDS_BYTES, false));
        }
        names
    }

    /// The boards heard are read again when `orion.boards` moves: never a minute old. The
    /// state is made again for each reader: it says what was just changed (the host name).
    fn live(&self, name: &str) -> bool {
        matches!(name.strip_prefix(PREFIX), Some("boards" | "state"))
    }

    /// `orion/boards` says the interface a link-local address was heard on, its zone, only to
    /// a reader on this board: elsewhere it means nothing, and is never sent.
    fn by_reader(&self, name: &str) -> bool {
        self.boards && name.strip_prefix(PREFIX) == Some("boards")
    }

    fn read_by(&mut self, name: &str, sessions: &Sessions, local: bool, ready: Ready) -> Reading {
        if self.by_reader(name) {
            return Reading::Now(boards_text(self.later.as_ref(), local).into_bytes());
        }
        self.read(name, sessions, ready)
    }

    fn read(&mut self, name: &str, sessions: &Sessions, _: Ready) -> Reading {
        let text = match name.strip_prefix(PREFIX).unwrap_or_default() {
            "log" => return Reading::Now(self.window.read()),
            "settings" => self.settings.clone(),
            "last-good.carriers" => {
                return std::fs::read(self.state_dir.join(crate::last_good::FILE)).map_or_else(
                    |_| Reading::Not(format!("{name}: cannot be read now")),
                    Reading::Now,
                );
            }
            "state" => {
                let clock = self.clock.as_ref().map(|line| (line.0)());
                let lines = self.later.as_ref().map(Later::lines);
                // Always said, none too: a board can be asked whether one ever was.
                format!(
                    "{}{}{}panics contained: {}\n",
                    self.state,
                    clock.unwrap_or_default(),
                    lines.unwrap_or_default(),
                    sessions.panics()
                )
            }
            "sessions" => sessions_text(sessions),
            "boards" if self.boards => boards_text(self.later.as_ref(), true),
            "version" => version_text(),
            _ => return Reading::Not(format!("{name}: no such file")),
        };
        Reading::Now(text.into_bytes())
    }
}

/// What `orion/boards` says, to a reader on this board (`local`) or elsewhere.
fn boards_text(later: Option<&Later>, local: bool) -> String {
    let heard = later.and_then(|later| later.boards_said(local));
    // Not announced after all (nothing to announce): nothing is heard either.
    heard.unwrap_or_else(|| "# nothing is announced here, so nothing is heard\n".into())
}

/// One line a session: its number, name, who it is, its roles and level, whether it is a
/// program on this board, and since when it has been quiet.
fn sessions_text(sessions: &Sessions) -> String {
    let mut text = String::from("# id name principal roles level local quiet_since_ms\n");
    for info in sessions.iter() {
        let name = if info.name.is_empty() {
            "-"
        } else {
            &info.name
        };
        let mut quiet_buf = core::fmt::NumBuffer::new();
        let quiet = info
            .quiet_since
            .map_or("-", |since| since.format_into(&mut quiet_buf));
        let _ = writeln!(
            text,
            "{} {} {} {:#06x} {} {} {quiet}",
            info.id.0,
            name.replace(char::is_whitespace, "_"),
            info.principal,
            info.roles.0,
            info.level,
            if info.local { "local" } else { "remote" },
        );
    }
    text
}

/// This build: its version, its interface revision and level, and the digest of its kinds, so
/// two builds that speak alike are seen to.
fn version_text() -> String {
    let mut table = Sha256::new();
    for kind in orion_wire::kind::TABLE {
        table.update(format!(
            "{:#04x} {:?} {}\n",
            kind.kind, kind.concept, kind.name
        ));
    }
    let mut digest = String::new();
    for byte in table.finalize() {
        let _ = write!(digest, "{byte:02x}");
    }
    format!(
        "version {}\nrev {}\nprotocol {}\ninterface_revision {}\ninterface_level {}\nkinds_sha256 {digest}\n",
        env!("CARGO_PKG_VERSION"),
        crate::REV,
        orion_wire::PROTOCOL_VERSION,
        orion_wire::INTERFACE_REVISION,
        orion_wire::INTERFACE_LEVEL,
    )
}
