//! The Orion client.
//!
//! One crate and one handle. [`Orion::connect`] reaches a comm core on this board, across
//! the network or over a link, and the calls after it are the same on all three.
//!
//! ```no_run
//! use orion::{Address, Orion, fields};
//! use orion::topics::{FieldId, SampleTime, TopicDecl};
//!
//! let orion = Orion::connect(&Address::default(), "thermometer")?;
//! let mut reading = orion.declare(&TopicDecl {
//!     name: "cabin.temperature",
//!     fields: &fields![celsius: Float "C"],
//!     history: 64,
//!     expiry_ms: 0,
//!     max_payload: 8,
//!     on_subscribe: Default::default(),
//! })?;
//! reading.publish(FieldId(0), SampleTime::from_nanos(1), &21.5_f64.to_le_bytes())?;
//! # Ok::<(), orion::Error>(())
//! ```
//!
//! What a program can do is the six things Orion is made of, each behind a cargo feature so
//! a program carries only what it uses:
//!
//! | Feature | What it gives |
//! | --- | --- |
//! | `topics` | publish and subscribe: [`Orion::declare`], [`Orion::subscribe`] |
//! | `buffers` | frames in shared memory: [`Orion::declare_buffers`], [`Orion::subscribe_buffers`] |
//! | `records` | named state: [`Orion::records`] |
//! | `actions` | do one thing once: [`Orion::run`], [`Orion::register_action`] |
//! | `files` | push a file, or ask the board to pull it: [`Orion::files`] |
//! | `shell` | a shell on the board, over the session: [`Orion::shell`] |
//! | `workloads` | say what should run: [`Orion::workloads`] |
//! | `executor` | run workloads for Orion: [`Orion::executor`] |
//! | `provider` | speak for a resource: [`Orion::provider`], [`Orion::resources`] |
//! | `tokio` | wait inside a runtime |
//!
//! `topics`, `records` and `actions` are on by default; `full` is all of them.
//!
//! **When the connection is lost**, a call fails with an error for which [`Error::is_lost`]
//! is true. [`Orion::reconnect`] connects again and says everything again: topics are
//! declared with their rings handed back, subscriptions and watches are asked for from where
//! they were, actions are registered. On the board, what was flowing through a ring never
//! stopped.
//!
//! **Systems.** All of it builds on Linux, Windows and macOS, except what needs the board's own
//! socket: `buffers`, which shares memory, and adopting a ring the program made
//! ([`Topics::adopt`](topics::Topics::adopt)), are Linux's. Off Linux a session reaches a comm
//! core across the network, and a topic's samples travel as messages.

use std::fmt;
use std::time::Duration;

use orion_connect::Client;

pub use orion_connect::{
    Address, ClientError, Feature, Identity, LinkRead, LinkWrite, Options, Patience, Reply, Roles,
    Session, Status, Welcomed, socket_addrs, zone_index,
};
pub use orion_types as types;

/// Publish and subscribe.
#[cfg(feature = "topics")]
pub mod topics {
    pub use orion_msg_topics::{Field, FieldType, OnSubscribe};
    pub use orion_topics::RingReader;
    pub use orion_topics::{
        Back, Cursor, HISTORY, Holding, MAX_UNDER, Publisher, Status, Subscriber, TRUNCATED,
        TopicDecl, TopicError, Topics, TopicsUnder, Under,
    };
    #[cfg(target_os = "linux")]
    pub use shm_ring::Ring;
    pub use shm_ring::{FieldId, Flags, Next, Sample, SampleTime, Spec};
}

/// Frames in shared buffers.
#[cfg(all(feature = "buffers", target_os = "linux"))]
pub mod buffers {
    pub use orion_buffers::{
        AdoptedBuffers, Batch, BufferDesc, BufferError, BufferIndex, BufferPublisher,
        BufferSubscriber, Buffers, Dropped, Held, HoldLimits, HoldTable, NextBatch, Pool, PoolView,
    };
}

/// Named pieces of state.
#[cfg(feature = "records")]
pub mod records {
    pub use orion_records::{Bytes, Record, RecordClass, RecordEntry, Records, Watch};
}

/// Do one thing once, through the check.
#[cfg(feature = "actions")]
pub mod actions {
    pub use orion_actions::{
        ActionCall, ActionDecl, Actions, Admits, Doing, Finished, Outcome, Policy, Registration,
        Request, Run, RunHandle, Target, Update,
    };
}

/// Files, pushed or pulled.
#[cfg(feature = "files")]
pub mod files {
    pub use orion_files::index;
    pub use orion_files::{
        Asked, Fetching, FileState, Files, Gift, Giving, Handed, Known, Offer, Offered, OfferedBy,
        Pull, Pushing, Sink, Step, Target, Transfer, digest,
    };
}

/// Running workloads for Orion.
#[cfg(feature = "executor")]
pub mod executor {
    pub use orion_executor::{
        ExecError, Executor, Serving, WorkloadKind, WorkloadName, WorkloadState,
    };
}

/// Speaking for a resource.
#[cfg(feature = "provider")]
pub mod provider {
    pub use orion_provider::{
        Describing, Found, Provider, Resource, ResourceState, describe, resources,
    };
}

/// Cross-platform embeddable local Orion peer and NetworkTables 4 (NT4) server.
#[cfg(feature = "local-server")]
pub mod local_server {
    pub use orion_local_server::*;
}

/// Who a board is, and what time it has.
pub mod heard;
pub mod node;
#[cfg(feature = "shell")]
pub mod shell;

/// Saying what should run, and hearing where it is.
#[cfg(feature = "workloads")]
pub mod workloads;

#[cfg(feature = "topics")]
mod topic_calls;

/// What a call on the client failed with.
#[derive(Debug)]
pub enum Error {
    /// The session: the connection broke, or the comm core said no.
    Client(ClientError),
    /// A topic: a sample that does not fit, a ring that cannot be mapped, a name that is not
    /// one.
    #[cfg(feature = "topics")]
    Topic(orion_topics::TopicError),
}

impl Error {
    /// Whether connecting again may help: the connection broke or the comm core went quiet,
    /// as opposed to the comm core saying no.
    #[must_use]
    pub const fn is_lost(&self) -> bool {
        match self {
            Self::Client(error) => error.is_lost(),
            #[cfg(feature = "topics")]
            Self::Topic(orion_topics::TopicError::Client(error)) => error.is_lost(),
            #[cfg(feature = "topics")]
            Self::Topic(_) => false,
        }
    }

    /// The client's error under this one, if there is one.
    const fn client(&self) -> Option<&ClientError> {
        match self {
            Self::Client(error) => Some(error),
            #[cfg(feature = "topics")]
            Self::Topic(orion_topics::TopicError::Client(error)) => Some(error),
            #[cfg(feature = "topics")]
            Self::Topic(_) => None,
        }
    }

    /// Whether the board turned the call away only for now, having no room for it yet: the
    /// same call made again later may be taken. Never a final no.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.client().is_some_and(ClientError::is_busy)
    }

    /// Whether the board turned the call away because another holds what it asked for (a
    /// leased resource, an offered file prefix): asking again soon gets the same answer, and
    /// the words name the holder.
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.client().is_some_and(ClientError::is_held)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(error) => write!(f, "{error}"),
            #[cfg(feature = "topics")]
            Self::Topic(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(feature = "provider")]
impl From<orion_provider::Unpublished> for Error {
    fn from(unpublished: orion_provider::Unpublished) -> Self {
        Self::Client(unpublished.error)
    }
}

#[cfg(feature = "provider")]
impl From<orion_provider::Unwithdrawn> for Error {
    fn from(unwithdrawn: orion_provider::Unwithdrawn) -> Self {
        Self::Client(unwithdrawn.error)
    }
}

impl From<ClientError> for Error {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

#[cfg(feature = "topics")]
impl From<orion_topics::TopicError> for Error {
    fn from(error: orion_topics::TopicError) -> Self {
        match error {
            orion_topics::TopicError::Client(error) => Self::Client(error),
            other => Self::Topic(other),
        }
    }
}

/// A topic's fields, written as `name: Type "unit"`. The unit may be left out.
///
/// ```
/// use orion::fields;
/// let fields = fields![rpm: Float "rpm", spinning: Bool];
/// assert_eq!((fields[0].name, fields[0].unit, fields[1].name), ("rpm", "rpm", "spinning"));
/// ```
#[cfg(feature = "topics")]
#[macro_export]
macro_rules! fields {
    ($($name:ident : $ty:ident $($unit:literal)?),* $(,)?) => {
        [$($crate::topics::Field {
            name: stringify!($name),
            ty: $crate::topics::FieldType::$ty,
            unit: $crate::fields!(@unit $($unit)?),
            type_name: "",
        }),*]
    };
    (@unit $unit:literal) => { $unit };
    (@unit) => { "" };
}

/// A program's connection to Orion.
#[derive(Clone)]
pub struct Orion {
    client: Client,
    node: std::rc::Rc<std::cell::RefCell<node::State>>,
    #[cfg(feature = "topics")]
    topics: orion_topics::Topics,
    #[cfg(all(feature = "buffers", target_os = "linux"))]
    buffers: orion_buffers::Buffers,
    #[cfg(feature = "records")]
    records: orion_records::Records,
    #[cfg(feature = "actions")]
    actions: orion_actions::Actions,
    #[cfg(feature = "files")]
    files: orion_files::Files,
    #[cfg(feature = "shell")]
    shells: std::rc::Rc<std::cell::RefCell<shell::State>>,
    #[cfg(feature = "workloads")]
    workloads: workloads::Workloads,
}

impl fmt::Debug for Orion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Orion({:?})", self.client)
    }
}

impl Orion {
    /// Connects to the comm core at `address` as the program `name`. Nobody answering is not
    /// an answer: this keeps trying until it is welcomed or refused, so a program may start
    /// before the comm core ([`Session::connect`]).
    ///
    /// # Errors
    ///
    /// If the comm core turns the session away, or another refusal
    /// ([`ClientError::may_retry`]).
    pub fn connect(address: &Address, name: &str) -> Result<Self, Error> {
        Self::connect_with(address, name, Options::default())
    }

    /// As [`Orion::connect`], saying which roles to ask for, across a network with which key,
    /// and how long to keep trying ([`Options::patience`]).
    ///
    /// # Errors
    ///
    /// As [`Orion::connect`], and the last failure once the patience is spent.
    pub fn connect_with(address: &Address, name: &str, options: Options) -> Result<Self, Error> {
        Ok(Self::over(Session::connect(address, name, options)?))
    }

    /// One try at connecting, for a tool that says so to a person ([`Session::connect_once`]).
    ///
    /// # Errors
    ///
    /// As [`Orion::connect`], and whatever the one try met.
    pub fn connect_once(address: &Address, name: &str, options: Options) -> Result<Self, Error> {
        Ok(Self::over(Session::connect_once(address, name, options)?))
    }

    /// As [`Orion::connect_with`], telling `keep_trying` how it goes before each wait
    /// ([`Session::connect_watching`]): return `false` to stop.
    ///
    /// # Errors
    ///
    /// As [`Orion::connect_with`], and the last failure if `keep_trying` said to stop.
    pub fn connect_watching(
        address: &Address,
        name: &str,
        options: Options,
        keep_trying: impl FnMut(&Status) -> bool,
    ) -> Result<Self, Error> {
        Ok(Self::over(Session::connect_watching(
            address,
            name,
            options,
            keep_trying,
        )?))
    }

    /// Over a session that is already made.
    #[must_use]
    pub fn over(session: Session) -> Self {
        let client = Client::new(session);
        let node = std::rc::Rc::new(std::cell::RefCell::new(node::State::default()));
        client.add(node.clone());
        #[cfg(feature = "topics")]
        let topics = orion_topics::Topics::new(&client);
        #[cfg(feature = "records")]
        let records = orion_records::Records::new(&client);
        Self {
            #[cfg(all(feature = "buffers", target_os = "linux"))]
            buffers: orion_buffers::Buffers::new(&client, &topics),
            #[cfg(feature = "topics")]
            topics,
            #[cfg(feature = "workloads")]
            workloads: workloads::Workloads::new(&client, &records),
            #[cfg(feature = "records")]
            records,
            #[cfg(feature = "actions")]
            actions: orion_actions::Actions::new(&client),
            #[cfg(feature = "files")]
            files: orion_files::Files::new(&client),
            #[cfg(feature = "shell")]
            shells: {
                let shells = std::rc::Rc::new(std::cell::RefCell::new(shell::State::default()));
                client.add(shells.clone());
                shells
            },
            client,
            node,
        }
    }

    /// What the comm core said at hello: its name, the heartbeat, the largest frame.
    #[must_use]
    pub fn welcomed(&self) -> Welcomed {
        self.client.session(|session| session.welcomed().clone())
    }

    /// Who the board is: its name, its cluster and its key, with the facts programs on it
    /// have published about it. The answer is signed by the key it names and made for this
    /// question, and is checked here. Whether that key is the board the caller meant is the
    /// caller's to decide: compare the fingerprint.
    ///
    /// # Errors
    ///
    /// If the answer does not check, or the connection broke.
    pub fn node(&self) -> Result<node::Node, Error> {
        let node = node::node(&self.client, &self.node)?;
        // The answer proved the key: kept, so `node_key` and `welcomed` have it.
        let key = node.public_key;
        self.client.session(|session| session.node_proved(key));
        Ok(node)
    }

    /// The key the node proves it holds: the one proved at connect on a signed session,
    /// otherwise asked once, checked and kept. See [`orion_connect::Session::node_key`].
    ///
    /// # Errors
    ///
    /// If the answer is not signed by the key it names, or the connection broke.
    pub fn node_key(&self) -> Result<[u8; 32], Error> {
        Ok(self.client.node_key()?)
    }

    /// How the board's clock compares with this program's.
    ///
    /// # Errors
    ///
    /// If the board does not answer, or the connection broke.
    pub fn clock(&self) -> Result<node::Clock, Error> {
        Ok(node::clock(&self.client, &self.node)?)
    }

    /// Offers this program's clock to the board, at its NTP `stratum` (1 to 15; a computer
    /// kept by NTP is its server's plus one). From then on the board asks for it when it
    /// polls, and this session answers whenever it is pumped: by any call on it, or by
    /// [`Orion::pump`]. Gives how often the board will ask. It lasts as long as the session.
    ///
    /// The board takes it only if it disciplines its clock with `operator` among
    /// `time.servers`, and only if the time is plausible (not before the board's image was
    /// built); `orion.time` then names this program as its source. With security on it needs
    /// the grant `clock.set`.
    ///
    /// # Errors
    ///
    /// Refused `unsupported` by a board that takes no time from operators; refused, with the
    /// grant named, without `clock.set`; as [`Orion::clock`].
    pub fn offer_time(&self, stratum: u8) -> Result<Duration, Error> {
        Ok(node::offer_time(&self.client, &self.node, stratum)?)
    }

    /// How many times the board has asked for this program's clock since it was offered.
    #[must_use]
    pub fn times_asked(&self) -> u64 {
        node::times_asked(&self.node)
    }

    /// Where the board's sync with each other board is.
    ///
    /// # Errors
    ///
    /// Refused without read access to records; as [`Orion::clock`].
    pub fn sync_peers(&self) -> Result<Vec<node::SyncPeer>, Error> {
        Ok(node::peers(&self.client, &self.node, None)?)
    }

    /// Lets the board sync again with `peer`, which was away longer than deletes are
    /// remembered. What was deleted while it was away may come back. The peer has to forgive
    /// this board too. Answers where sync is with each peer after.
    ///
    /// # Errors
    ///
    /// Refused without write access to records, `not found` if `peer` is not one; as
    /// [`Orion::clock`].
    pub fn forgive(&self, peer: &str) -> Result<Vec<node::SyncPeer>, Error> {
        Ok(node::peers(&self.client, &self.node, Some(peer))?)
    }

    /// What Orion has against turning the board's security switch `to`, in the words of the
    /// device library's `system.security-precondition/1`: a `missing: <reason>` or
    /// `busy: <reason>` line for each thing, and none when nothing is. It changes nothing.
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::SecurityPrecheck`]'s level, and nothing is sent. Refused
    /// without read access; as [`Orion::clock`].
    pub fn security_precheck(&self, to: node::SecurityTo) -> Result<Vec<String>, Error> {
        Ok(node::precheck(&self.client, &self.node, to)?)
    }

    /// Gives the board the host name `name`, or the one it had from its image for `None`: the
    /// kernel's host name and `<name>.local`, never its node name. The name it had from its
    /// image is still answered beside it. One DNS label, taken as lowercase.
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::HostName`]'s level, and nothing is sent. Refused `denied`
    /// without the grant `name.set` (an operator) or a place in `name.uids` (a program on the
    /// board), and `invalid name`, in words, for a name that is not one label.
    pub fn set_host_name(&self, name: Option<&str>) -> Result<node::HostNameNow, Error> {
        Ok(node::host_name(
            &self.client,
            &self.node,
            Some(name.unwrap_or_default()),
        )?)
    }

    /// The board's host name, the one it had from its image, and what was not done, changing
    /// nothing. Programs on the board and operators may ask, with no grant.
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::HostName`]'s level, and nothing is sent.
    pub fn host_name(&self) -> Result<node::HostNameNow, Error> {
        Ok(node::host_name(&self.client, &self.node, None)?)
    }

    #[cfg(feature = "board-config")]
    /// The board's live NT4 gateway configuration and status, changing nothing. Programs on the
    /// board and operators may ask without a grant.
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::Nt4Config`]'s level, and nothing is sent.
    pub fn nt4_config(&self) -> Result<node::Nt4ConfigNow, Error> {
        Ok(node::nt4_config(
            &self.client,
            &self.node,
            node::Nt4Action::Ask,
        )?)
    }

    #[cfg(feature = "board-config")]
    /// Updates the board's live NT4 gateway configuration (`nt4.server`, `nt4.name`,
    /// `nt4.period_ms`, `nt4.max_payload`, `nt4.publish`, `nt4.accept`), persisting it to
    /// `<state.dir>/nt4.conf` and applying it without restarting the comm core.
    ///
    /// # Errors
    ///
    /// [`orion_connect::ClientError::Level`] from a node below
    /// [`orion_connect::Feature::Nt4Config`]'s level, `denied` without `nt4.set` (an operator)
    /// or `nt4.uids` (a non-root local user), `malformed` for invalid rules, server address, or
    /// setting `nt4.server` while `nt4.listen` is active, or `already exists` if an accepted
    /// topic name collides.
    pub fn set_nt4_config(
        &self,
        update: &node::Nt4ConfigUpdate<'_>,
    ) -> Result<node::Nt4ConfigNow, Error> {
        Ok(node::nt4_config(
            &self.client,
            &self.node,
            node::Nt4Action::Set(update),
        )?)
    }

    #[cfg(feature = "board-config")]
    /// Removes any persisted runtime NT4 override (`<state.dir>/nt4.conf`) and restores the
    /// boot `orion.conf` NT4 settings live.
    ///
    /// # Errors
    ///
    /// As [`Orion::set_nt4_config`].
    pub fn reset_nt4_config(&self) -> Result<node::Nt4ConfigNow, Error> {
        Ok(node::nt4_config(
            &self.client,
            &self.node,
            node::Nt4Action::Reset,
        )?)
    }

    /// Asks the board to enrol `public_key` as an operator called `name`.
    ///
    /// Who may ask: an administrator on the board (root, on the board's own socket), for any
    /// key, which is enrolled at once; or the operator itself, on a session signed with that
    /// key (`Options::identity`), which is enrolled at once if it gives `enrollment_key`, the
    /// cluster's enrollment key, and is `Pending` until someone on the board approves it if not.
    /// A key that was revoked stays `Revoked`. Asking again is harmless: the answer says where
    /// the operator is.
    ///
    /// # Errors
    ///
    /// Refused `denied` for anyone else; as [`Orion::clock`].
    pub fn enroll(
        &self,
        public_key: [u8; 32],
        name: &str,
        enrollment_key: Option<&[u8]>,
    ) -> Result<node::Enrollment, Error> {
        let at = self.welcomed().node.to_string();
        Ok(node::enroll(
            &self.client,
            &self.node,
            &at,
            public_key,
            name,
            enrollment_key,
        )?)
    }

    /// The session itself, for what this handle does not cover.
    #[must_use]
    pub const fn client(&self) -> &Client {
        &self.client
    }

    /// Keeps the session and takes in what the comm core sends, waiting up to `wait`. A
    /// program that is otherwise idle calls this in its loop. `true` if something came.
    ///
    /// # Errors
    ///
    /// If the connection broke.
    pub fn pump(&self, wait: Duration) -> Result<bool, Error> {
        Ok(self.client.pump(wait)?)
    }

    /// How long since anything at all, a ping's answer included, came from the node.
    #[must_use]
    pub fn silent_for(&self) -> Duration {
        self.client.silent_for()
    }

    /// How every later wait for an answer is bounded, every helper's included, until this is
    /// called again ([`Reply`]). Set it back after a request that needed a longer ceiling.
    pub fn set_reply(&self, reply: Reply) {
        self.client.set_reply(reply);
    }

    /// Connects again to the same address, for as long as `keep_trying` says, and then says
    /// everything again: topics are declared with their rings handed back, actions are
    /// registered, and then records are put and watches asked for from where they were.
    ///
    /// # Errors
    ///
    /// If `keep_trying` said to stop, or the comm core now refuses what it took before.
    pub fn reconnect(
        &self,
        keep_trying: impl FnMut(&orion_connect::Status) -> bool,
    ) -> Result<(), Error> {
        self.client
            .session(|session| session.reconnect(keep_trying))?;
        #[cfg(feature = "topics")]
        self.topics.restore()?;
        // Actions before records: a resource said again names actions that are already
        // back, and one whose actions are refused is not said again at all.
        #[cfg(feature = "actions")]
        self.actions.restore()?;
        #[cfg(feature = "records")]
        self.records.restore()?;
        Ok(())
    }

    /// The records: put, get and watch.
    #[cfg(feature = "records")]
    #[must_use]
    pub const fn records(&self) -> &records::Records {
        &self.records
    }

    /// Starts an action and returns at once with the run.
    ///
    /// # Errors
    ///
    /// If the connection broke. A refusal is found on the run's first read.
    #[cfg(feature = "actions")]
    pub fn run(&self, action: &actions::ActionCall<'_>) -> Result<actions::Run, Error> {
        Ok(self.actions.run(action)?)
    }

    /// Comes back to a run that was started detached.
    ///
    /// # Errors
    ///
    /// If the connection broke.
    #[cfg(feature = "actions")]
    pub fn attach(&self, call: u64) -> Result<actions::Run, Error> {
        Ok(self.actions.attach(call)?)
    }

    /// Comes back to the detached run its handle names, whatever its number.
    ///
    /// # Errors
    ///
    /// A node below the level that knows handles, or a broken connection. A handle from
    /// before node logic last started is refused as gone on the run's first read.
    #[cfg(feature = "actions")]
    pub fn attach_handle(&self, handle: actions::RunHandle) -> Result<actions::Run, Error> {
        Ok(self.actions.attach_handle(handle)?)
    }

    /// Adds an action of this program's to the list, with who may run it.
    ///
    /// # Errors
    ///
    /// If the comm core refuses: the name is taken, or this program may not add actions.
    #[cfg(feature = "actions")]
    pub fn register_action(
        &self,
        action: &actions::ActionDecl<'_>,
        policy: actions::Policy,
    ) -> Result<actions::Registration, Error> {
        Ok(self.actions.register(action, policy)?)
    }

    /// As [`Orion::register_action`], and node logic keeps the action's detached runs going for
    /// up to `keep` (a minute at most) while this program is between sessions. A program of
    /// the same identity that registers the action again, through this session restored or a
    /// new one, is handed each run still kept, as an [`actions::Request::Run`] with `kept`.
    /// One not back in time ends indeterminate.
    ///
    /// # Errors
    ///
    /// As [`Orion::register_action`], and a node below the kept runs' level
    /// (`ClientError::Level`, nothing sent).
    #[cfg(feature = "actions")]
    pub fn register_action_kept(
        &self,
        action: &actions::ActionDecl<'_>,
        policy: actions::Policy,
        keep: std::time::Duration,
    ) -> Result<actions::Registration, Error> {
        Ok(self.actions.register_kept(action, policy, keep)?)
    }

    /// Opens a shell on the board as `account`: its login shell, or `command` for that shell
    /// to run, on `terminal` if one is given. With security on, a program on the board gets
    /// its own account (root any), and an operator one it was granted (`login`, or
    /// `shell:ACCOUNT`).
    ///
    /// # Errors
    ///
    /// Refused (`denied` for an account the caller may not be), the board has no shell
    /// service (`unsupported`), the node is below the shell's level (`ClientError::Level`,
    /// nothing sent), or the session broke.
    #[cfg(feature = "shell")]
    pub fn shell(
        &self,
        account: &str,
        command: Option<&[u8]>,
        terminal: Option<&shell::Terminal>,
    ) -> Result<shell::Shell, Error> {
        Ok(shell::open(
            &self.client,
            &self.shells,
            account,
            command,
            terminal,
        )?)
    }

    /// The other boards this board hears on its local network, as they announce themselves,
    /// and how far this board's keys know each: read from its file `orion/boards`. Nothing in
    /// it is proven: a board is checked when something connects to it. The topic
    /// `orion.boards` moves (`changes`) when this would say something else.
    ///
    /// # Errors
    ///
    /// Refused `not found` by a board that announces nothing, so hears nothing, or is too
    /// old to say; as a fetch.
    #[cfg(feature = "files")]
    pub fn boards(&self) -> Result<heard::HeardBoards, Error> {
        let mut text = std::io::Cursor::new(Vec::new());
        let into: &mut dyn files::Target = &mut text;
        self.files
            .start_fetch("orion/boards", into, 0)?
            .finish(|_, _| {})?;
        Ok(heard::read(&String::from_utf8_lossy(text.get_ref())))
    }

    /// The files: push and pull.
    #[cfg(feature = "files")]
    #[must_use]
    pub const fn files(&self) -> &files::Files {
        &self.files
    }

    /// The workloads: say what should run, and hear where it is.
    #[cfg(feature = "workloads")]
    #[must_use]
    pub const fn workloads(&self) -> &workloads::Workloads {
        &self.workloads
    }

    /// An executor on this session. Ask for the role `EXECUTOR` when connecting.
    #[cfg(feature = "executor")]
    #[must_use]
    pub fn executor(&self) -> executor::Serving {
        orion_executor::Serving::new(&self.client)
    }

    /// A provider on this session: describe resources with their topics and actions.
    #[cfg(feature = "provider")]
    #[must_use]
    pub fn provider(&self) -> provider::Provider {
        orion_provider::Provider::new(&self.client, &self.records, &self.topics, &self.actions)
    }

    /// Every resource whose name starts with `prefix`, with what each offers.
    ///
    /// # Errors
    ///
    /// If the store refuses, or the connection broke.
    #[cfg(feature = "provider")]
    pub fn resources(&self, prefix: &str) -> Result<Vec<provider::Found>, Error> {
        Ok(orion_provider::resources(&self.records, prefix)?)
    }
}
