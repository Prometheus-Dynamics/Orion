//! The board's host name, set and asked over a session (`HostNameSet`, `HostNameAsk`, level
//! 11): the kernel's host name and `<name>.local`, never `node.name`, which stays the node's
//! identity.
//!
//! - **The name** is one DNS label, taken as lowercase. Empty sets the board back.
//! - **Who may**: an operator granted `name.set`, root, and the users `name.uids` lists. With
//!   security off, anyone, as everywhere.
//! - **Kept** in `<state.dir>/host-name`, with the name the board had from its image: written
//!   whole and then put in place, so a power cut leaves the old file or the new one. Set back,
//!   the file is removed.
//! - **Applied** at once and at each start: the kernel's host name through the login helper,
//!   the one process that may (a comm core without one keeps and announces the name, and says
//!   so), and the responder renamed.
//! - **The name from the image stays answered**, `<default>.local`, whatever the board is
//!   called and whatever became of the name it was given: lost to another board, or set back.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use orion_mdns::Named;
use orion_msg_peers::{HostName, HostNameAsk, HostNameSet};
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Principal, Security, Service, SessionId,
    Sessions, What,
};
use orion_wire::{FrameView, kind};
use tracing::{info, warn};

/// The grant an operator needs to set the host name.
pub(crate) const NAME_SET: &str = "name.set";

/// How the kernel's host name is set: through the login helper, or not at all.
pub(crate) type SetKernel = Box<dyn Fn(&str) -> Result<(), String>>;

/// The host name, as it is and as it was.
pub(crate) struct Names {
    /// The name from the image: the kernel's host name the first time, then as kept.
    default: String,
    /// `node.name`: what the responder answers to unless the board is renamed.
    node: String,
    /// The name set, if one is.
    set: Option<String>,
    /// What was not done, in words.
    said: String,
    file: PathBuf,
    uids: Vec<u32>,
    security: Security,
    kernel: SetKernel,
    named: Option<Named>,
}

impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Names")
            .field("default", &self.default)
            .field("set", &self.set)
            .finish_non_exhaustive()
    }
}

/// The user ids `users` names, by number or by name in `passwd`; a name not there is said.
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
                warn!("name.uids: {user} is not a user here");
            }
            found
        })
        .collect()
}

/// What `file` keeps: the name set and the name from the image.
fn kept(file: &Path) -> Option<(String, String)> {
    let text = std::fs::read_to_string(file).ok()?;
    let mut name = None;
    let mut default = None;
    for line in text.lines() {
        match line.split_once(' ') {
            Some(("name", value)) => name = Some(value.trim().to_owned()),
            Some(("default", value)) => default = Some(value.trim().to_owned()),
            _ => {}
        }
    }
    Some((name?, default?))
}

/// Keeps `name` and `default` in `file`, whole or not at all.
fn keep(file: &Path, name: &str, default: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    let new = file.with_extension("new");
    let mut out = std::fs::File::create(&new)?;
    out.write_all(format!("name {name}\ndefault {default}\n").as_bytes())?;
    out.sync_all()?;
    std::fs::rename(&new, file)
}

impl Names {
    /// The names as `state_dir` keeps them, applied: the kernel's host name set through
    /// `kernel`, and the responder `named`, if there is one, renamed.
    pub(crate) fn start(
        state_dir: &Path,
        node: String,
        uids: Vec<u32>,
        security: Security,
        kernel: SetKernel,
        named: Option<Named>,
    ) -> Self {
        let file = state_dir.join("host-name");
        let (set, default) = match kept(&file) {
            Some((name, default)) => (Some(name), default),
            None => (
                None,
                rustix::system::uname()
                    .nodename()
                    .to_string_lossy()
                    .into_owned(),
            ),
        };
        let mut names = Self {
            default,
            node,
            set,
            said: String::new(),
            file,
            uids,
            security,
            kernel,
            named,
        };
        if names.set.is_some() {
            names.apply();
        }
        names
    }

    /// Sets the kernel's host name and renames the responder, as the names are now. The name
    /// from the image is kept answered beside whatever else.
    fn apply(&mut self) {
        let name = self.set.clone().unwrap_or_else(|| self.default.clone());
        self.said = match (self.kernel)(&name) {
            Ok(()) => String::new(),
            Err(why) => {
                warn!("host name: the kernel's is not {name}: {why}");
                format!("hostname not set: {why}")
            }
        };
        if let Some(named) = &self.named {
            let answered = self.set.clone().unwrap_or_else(|| self.node.clone());
            named.rename(answered, Some(self.default.clone()));
        }
    }

    /// Sets the name, or sets the board back for an empty one.
    fn set(&mut self, name: &str) -> Result<(), (Error, String)> {
        let name = name.to_ascii_lowercase();
        if name.is_empty() {
            match std::fs::remove_file(&self.file) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err((Error::Internal, format!("host-name: {error}"))),
            }
            self.set = None;
        } else {
            if !super::declared::label(&name) {
                return Err((
                    Error::InvalidName,
                    format!(
                        "{name:?} is not a host name: 1 to 63 of a-z, 0-9 and `-`, not at either end"
                    ),
                ));
            }
            keep(&self.file, &name, &self.default)
                .map_err(|error| (Error::Internal, format!("host-name: {error}")))?;
            self.set = Some(name);
        }
        info!("host name: {}", self.set.as_deref().unwrap_or("set back"));
        self.apply();
        Ok(())
    }

    /// The host name explicitly set via `HostNameSet`, if any.
    pub(crate) fn set_name(&self) -> Option<String> {
        self.set.clone()
    }

    /// Attaches the mDNS responder handle once it starts, applying any persisted host name.
    pub(crate) fn attach_named(&mut self, named: Named) {
        self.named = Some(named);
        if let Some(set) = &self.set
            && let Some(named) = &self.named
        {
            named.rename(set.clone(), Some(self.default.clone()));
        }
    }

    /// The line `orion/state` says.
    pub(crate) fn line(&self) -> String {
        let said = if self.said.is_empty() {
            String::new()
        } else {
            format!("; {}", self.said)
        };
        match &self.set {
            Some(name) => format!(
                "host name: {name} (set; from the image {}; node name {}){said}",
                self.default, self.node
            ),
            None => format!("host name: {} (from the image){said}", self.default),
        }
    }

    /// Answers the request in `cx` with the name now, the one from the image, and what was
    /// not done.
    fn answer(&self, cx: &mut Cx<'_>) -> Result<(), Error> {
        let name = self.set.as_deref().unwrap_or(&self.default);
        cx.reply(&HostName {
            request_seq: cx.request_seq(),
            name,
            default: &self.default,
            said: &self.said,
        })
    }
}

/// Answers `HostNameSet`, and `HostNameAsk`, which changes nothing: programs on the board and
/// operators may ask without a grant, as the name is in `orion/state` for them to read.
#[derive(Debug)]
pub(crate) struct HostNames(pub(crate) Rc<RefCell<Names>>);

impl Service for HostNames {
    fn kinds(&self) -> &'static [u8] {
        &[kind::HOST_NAME_SET, kind::HOST_NAME_ASK]
    }

    fn asks<'a>(&self, frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        let who = Policy::new(Admits::LOCAL.and(Admits::OPERATOR));
        Ok(if frame.kind() == kind::HOST_NAME_ASK {
            (What::Read("name"), who.without_grant())
        } else {
            (What::Run(NAME_SET), who)
        })
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let request = request.into_inner();
        let mut names = self.0.borrow_mut();
        if request.kind() == kind::HOST_NAME_ASK {
            let _: HostNameAsk = request.body()?;
            return names.answer(cx);
        }
        let asked: HostNameSet<'_> = request.body()?;
        if names.security != Security::Off
            && let Principal::Local { uid, .. } = cx.caller().principal
            && uid != 0
            && !names.uids.contains(&uid)
        {
            return cx.refuse(
                Error::Denied,
                &format!("user {uid} may not set the host name: it is not in name.uids"),
            );
        }
        if let Err((error, why)) = names.set(asked.name) {
            return cx.refuse(error, &why);
        }
        names.answer(cx)
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
