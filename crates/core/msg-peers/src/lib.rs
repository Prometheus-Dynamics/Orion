//! Peer, trust and time bodies.

#![no_std]
// What a peer sends is read with `get`, never `[i]` or `[a..b]`: a panic there would be the
// peer's to cause (I95).
#![cfg_attr(not(test), deny(clippy::indexing_slicing))]

use orion_msg_records::RecordEntry;
use orion_types::{HlcTimestamp, KeyId, NodeName};
use orion_wire::{Bytes, List, body, kind, open_enum};

open_enum! {
    /// How far an operator is trusted.
    pub enum OperatorState: u8 {
        /// Enrolled.
        Enrolled = 1,
        /// Waiting for approval.
        Pending = 2,
        /// Revoked.
        Revoked = 3,
    }
}

open_enum! {
    /// What is being enrolled.
    pub enum EnrollRole: u8 {
        /// A node.
        Node = 1,
        /// An operator.
        Operator = 2,
    }
}

body! {
    /// An action an operator is granted.
    pub struct GrantedAction<'a> {
        /// The action's name.
        pub name: &'a str,
    }
}

body! {
    /// One operator.
    pub struct OperatorEntry<'a> {
        /// Their key.
        pub key: KeyId,
        /// Whether they're trusted.
        pub state: OperatorState,
        /// Whether they may read.
        pub read: bool,
        /// Actions they may run. Empty with `all_actions` means none.
        pub actions: List<'a, GrantedAction<'a>>,
        /// Whether they may run every action.
        pub all_actions: bool,
    }
}

body! {
    /// Compares desired state with a peer and carries what it's missing.
    pub struct PeerSync<'a> = kind::PEER_SYNC {
        /// Who is sending.
        pub node: NodeName,
        /// The newest stamp the sender has.
        pub newest: HlcTimestamp,
        /// A digest of the sender's whole desired state.
        pub fingerprint: u64,
        /// Records the peer is missing.
        pub records: List<'a, RecordEntry<'a>>,
    }
}

body! {
    /// What a node sees right now.
    pub struct PeerObserved<'a> = kind::PEER_OBSERVED {
        /// Who is sending.
        pub node: NodeName,
        /// The records.
        pub records: List<'a, RecordEntry<'a>>,
    }
}

body! {
    /// The first step of enrollment.
    pub struct EnrollHello<'a> = kind::ENROLL_HELLO {
        /// The cluster.
        pub cluster: &'a str,
        /// Who is enrolling.
        pub initiator: NodeName,
        /// Their public key.
        pub public_key: Bytes<'a>,
        /// Their nonce.
        pub nonce: Bytes<'a>,
        /// Who they want to enroll with.
        pub responder: NodeName,
        /// What is being enrolled.
        pub role: EnrollRole,
    }
}

body! {
    /// The second step of enrollment.
    pub struct EnrollChallenge<'a> = kind::ENROLL_CHALLENGE {
        /// Who is answering.
        pub responder: NodeName,
        /// Their public key.
        pub public_key: Bytes<'a>,
        /// Their nonce.
        pub nonce: Bytes<'a>,
        /// Proof they hold the shared enrollment key.
        pub proof: Bytes<'a>,
        /// Their signature.
        pub signature: Bytes<'a>,
    }
}

body! {
    /// The last step of enrollment.
    pub struct EnrollConfirm<'a> = kind::ENROLL_CONFIRM {
        /// Who is enrolling.
        pub initiator: NodeName,
        /// Who with.
        pub responder: NodeName,
        /// The responder's nonce.
        pub nonce: Bytes<'a>,
        /// Proof they hold the shared enrollment key.
        pub proof: Bytes<'a>,
        /// Their signature.
        pub signature: Bytes<'a>,
    }
}

body! {
    /// Stops trusting a key.
    pub struct PeerRevoke = kind::PEER_REVOKE {
        /// The key.
        pub key: KeyId,
    }
}

body! {
    /// Asks to be enrolled as an operator.
    pub struct OperatorEnroll<'a> = kind::OPERATOR_ENROLL {
        /// Their public key.
        pub public_key: Bytes<'a>,
        /// A name for people.
        pub name: &'a str,
        /// Proof they hold the enrollment key, if there is one.
        pub proof: Bytes<'a>,
        ;
        /// Enrol it with everything, as a flash's seed is: read, every action, write and log
        /// in. Only someone on the board may ask it: root, or, while the security switch is
        /// off, any program on the board's own socket. Anyone else is refused `denied`.
        pub everything: bool,
    }
}

body! {
    /// The answer to an [`OperatorEnroll`].
    pub struct OperatorWelcome<'a> = kind::OPERATOR_WELCOME {
        /// The node answering.
        pub node: NodeName,
        /// Its public key.
        pub public_key: Bytes<'a>,
        /// The cluster.
        pub cluster: &'a str,
        /// What the operator was given: one entry.
        pub operator: List<'a, OperatorEntry<'a>>,
    }
}

body! {
    /// Asks for the operators. Answered with [`Operators`].
    pub struct OperatorList = kind::OPERATOR_LIST {
    }
}

body! {
    /// The operators.
    pub struct Operators<'a> = kind::OPERATORS {
        /// The `seq` of the request.
        pub request_seq: u16,
        /// The operators.
        pub operators: List<'a, OperatorEntry<'a>>,
    }
}

open_enum! {
    /// Where sync with a peer is.
    pub enum SyncState: u8 {
        /// There is no connection to it.
        Down = 1,
        /// Connected, and the two have not been seen to agree since.
        Syncing = 2,
        /// The two agreed when it was last heard from.
        InSync = 3,
        /// It was away longer than deletes are remembered, and is not synced with until it
        /// is forgiven.
        Stale = 4,
    }
}

body! {
    /// One peer, as sync sees it.
    pub struct PeerState {
        /// The peer.
        pub node: NodeName,
        /// Where sync with it is.
        pub state: SyncState,
        /// When the two last agreed, wall clock milliseconds; zero for never.
        pub agreed_ms: u64,
    }
}

body! {
    /// Asks where sync is with each peer. Answered with [`PeerStates`].
    pub struct PeerStatus = kind::PEER_STATUS {
    }
}

body! {
    /// Lets a stale peer sync again. Whoever asks accepts that what was deleted while it was
    /// away may come back. Answered with [`PeerStates`], or `not found` for a node that is
    /// not a peer.
    pub struct PeerForgive = kind::PEER_FORGIVE {
        /// The peer.
        pub node: NodeName,
    }
}

body! {
    /// Where sync is with each peer.
    pub struct PeerStates<'a> = kind::PEER_STATES {
        /// The `seq` of the request.
        pub request_seq: u16,
        /// The peers, by name.
        pub peers: List<'a, PeerState>,
    }
}

/// [`TimeRequest::clock`]: the wall clock, `CLOCK_REALTIME`, which time sync sets.
pub const CLOCK_REALTIME: u8 = 0;
/// [`TimeRequest::clock`]: `CLOCK_MONOTONIC`, which sample times are on.
pub const CLOCK_MONOTONIC: u8 = 1;

body! {
    /// Starts a clock comparison.
    pub struct TimeRequest = kind::TIME_REQUEST {
        /// When it was sent, on the sender's clock, in nanoseconds.
        pub sent_ns: u64,
        /// Which clock to answer with, [`CLOCK_REALTIME`] or [`CLOCK_MONOTONIC`]. Another is
        /// refused, `unsupported`.
        pub clock: u8,
    }
}

body! {
    /// Answers a clock comparison.
    pub struct TimeReply = kind::TIME_REPLY {
        /// The `sent_ns` of the request.
        pub sent_ns: u64,
        /// When it arrived, on the answerer's clock.
        pub received_ns: u64,
        /// When this was sent, on the answerer's clock.
        pub replied_ns: u64,
    }
}

body! {
    /// Offers the sender's clock as a time source. Whoever may send this may set the clock.
    pub struct TimeOffer = kind::TIME_OFFER {
        /// How good the sender's clock is: its NTP stratum, 1 to 15.
        pub stratum: u8,
    }
}

body! {
    /// Takes a [`TimeOffer`]: the receiver will ask with [`TimeRequest`] when it wants the time.
    pub struct TimeTurn = kind::TIME_TURN {
        /// The `seq` of the offer.
        pub request_seq: u16,
        /// How often it expects to ask, in milliseconds.
        pub poll_ms: u32,
    }
}

open_enum! {
    /// Which way the board's security switch would be turned.
    pub enum SecurityTo: u8 {
        /// On: only keys the board trusts get in.
        On = 1,
        /// Off: everyone may do everything.
        Off = 2,
    }
}

body! {
    /// Asks whether the comm core sees anything against turning the board's security switch
    /// `to` that state. It changes nothing. Answered with [`SecurityPrechecked`].
    pub struct SecurityPrecheck = kind::SECURITY_PRECHECK {
        /// The state the switch would be turned to.
        pub to: SecurityTo,
    }
}

body! {
    /// One thing against turning the switch, in the words of the device library's
    /// `system.security-precondition/1`: `missing: <reason>` or `busy: <reason>`.
    pub struct PrecheckLine<'a> {
        /// The line.
        pub line: &'a str,
    }
}

body! {
    /// Answers a [`SecurityPrecheck`]. No line means nothing is against it.
    pub struct SecurityPrechecked<'a> = kind::SECURITY_PRECHECKED {
        /// The `seq` of the [`SecurityPrecheck`].
        pub request_seq: u16,
        /// What is against it, if anything.
        pub lines: List<'a, PrecheckLine<'a>>,
    }
}

body! {
    /// Gives the board the host name `name`: the kernel's host name and `<name>.local`, never
    /// its node name. Empty: back to the name it had from its image. Answered with
    /// [`HostName`]. One DNS label, 1 to 63 of `a-z`, `0-9` and `-`, not at either end.
    pub struct HostNameSet<'a> = kind::HOST_NAME_SET {
        /// The name, or empty.
        pub name: &'a str,
    }
}

body! {
    /// Answers a [`HostNameSet`] or a [`HostNameAsk`]: the host name in force, the one the
    /// board had from its image, and what was not done, in words (empty when all was).
    pub struct HostName<'a> = kind::HOST_NAME {
        /// The `seq` of the [`HostNameSet`] or [`HostNameAsk`].
        pub request_seq: u16,
        /// The host name now.
        pub name: &'a str,
        /// The name it had from its image, still answered as `<default>.local`.
        pub default: &'a str,
        /// What was not done: `hostname not set: no login helper`, or empty.
        pub said: &'a str,
    }
}

body! {
    /// Asks the comm core to read again the names and services declared for the responder
    /// (`mdns.declared` and `mdns.declared_runtime`) and to announce what they say now: what
    /// went is said goodbye to, and what stays is not touched. Answered with
    /// [`MdnsDeclared`]. Root's, on the board.
    pub struct MdnsDeclaredReload = kind::MDNS_DECLARED_RELOAD {
    }
}

body! {
    /// Answers [`MdnsDeclaredReload`]: what the files declare now, and the files skipped.
    pub struct MdnsDeclared<'a> = kind::MDNS_DECLARED {
        /// The `seq` of the [`MdnsDeclaredReload`].
        pub request_seq: u16,
        /// The names the board also answers to, `NAME` each.
        pub aliases: List<'a, PrecheckLine<'a>>,
        /// The services announced beside the comm core's own, `TYPE PORT` each.
        pub services: List<'a, PrecheckLine<'a>>,
        /// Each file not taken, with why: `PATH: WHY; skipped`.
        pub skipped: List<'a, PrecheckLine<'a>>,
    }
}

body! {
    /// Asks for the board's host name, changing nothing. Answered with [`HostName`]. Any
    /// session may ask, as any may read `orion/state`.
    pub struct HostNameAsk = kind::HOST_NAME_ASK {
    }
}

body! {
    /// One NT4 mapping rule in the form `topic:field=type@name`.
    pub struct Nt4Rule<'a> {
        /// The rule string (`topic:field=type@name`).
        pub entry: &'a str,
    }
}

body! {
    /// Sets or resets the board's live NT4 gateway configuration (`nt4.server`, `nt4.name`,
    /// `nt4.period_ms`, `nt4.max_payload`, `nt4.publish`, `nt4.accept`), persisted and applied
    /// without restarting the comm core. Answered with [`Nt4ConfigState`].
    pub struct Nt4ConfigSet<'a> = kind::NT4_CONFIG_SET {
        /// `nt4.server` (`host` or `host:port`), or empty to stop client mode (or keep server
        /// mode when `nt4.listen` is active).
        pub server: &'a str,
        /// `nt4.name`, or empty for the default (`"orion"`).
        pub name: &'a str,
        /// `nt4.period_ms`, or 0 for the default (20 ms).
        pub period_ms: u32,
        /// `nt4.max_payload`, or 0 for the default (1024 B).
        pub max_payload: u32,
        /// `nt4.publish` rules (`topic:field=type@name`).
        pub publish: List<'a, Nt4Rule<'a>>,
        /// `nt4.accept` rules (`topic:field=type@name`).
        pub accept: List<'a, Nt4Rule<'a>>,
        /// When `true`, removes the persisted override and restores boot settings.
        pub reset: bool,
    }
}

body! {
    /// Asks for the board's live NT4 gateway configuration and status, changing nothing.
    /// Answered with [`Nt4ConfigState`].
    pub struct Nt4ConfigAsk = kind::NT4_CONFIG_ASK {
    }
}

body! {
    /// Answers [`Nt4ConfigSet`] or [`Nt4ConfigAsk`]: the NT4 gateway configuration and status
    /// now in force.
    pub struct Nt4ConfigState<'a> = kind::NT4_CONFIG {
        /// The `seq` of the [`Nt4ConfigSet`] or [`Nt4ConfigAsk`].
        pub request_seq: u16,
        /// `"off"`, `"client"`, or `"server"`.
        pub mode: &'a str,
        /// Active `host:port` (client), listen address or `"ws"` (server), or empty (`"off"`).
        pub server: &'a str,
        /// Client identity (`nt4.name`), or empty when not in client mode.
        pub name: &'a str,
        /// Poll period in milliseconds (0 when off).
        pub period_ms: u32,
        /// Max accepted payload in bytes (0 when off).
        pub max_payload: u32,
        /// Whether the client is connected to the server (or `true` when server mode is running).
        pub connected: bool,
        /// Whether a persisted runtime override is in force.
        pub overridden: bool,
        /// Active `nt4.publish` rules.
        pub publish: List<'a, Nt4Rule<'a>>,
        /// Active `nt4.accept` rules.
        pub accept: List<'a, Nt4Rule<'a>>,
        /// Values set in NT4 from topics here.
        pub sent: u64,
        /// Values from NT4 published here.
        pub taken: u64,
        /// NT4 topics withdrawn on expiry.
        pub expired: u64,
        /// Values refused because of type or size.
        pub refused: u64,
        ;
        /// Samples of fields marked `*` not sent because the field went over its bound (the
        /// newest still went, once the bound allowed it).
        pub skipped: u64,
        /// Samples of fields marked `*` written over in their ring before they were read.
        pub missed: u64,
        /// The mapping fragments held by programs on the board, beside the board's own
        /// mapping (`publish`, `accept`).
        pub fragments: List<'a, Nt4FragmentStatus<'a>>,
        /// Turns of the fields marked `*` because one had a sample, between periods: a field
        /// marked `*` goes when it is published, the rest every `period_ms` (0 from a board
        /// that sends them at the period).
        pub woken: u64,
        /// NT4 server endpoint after the client handshake, empty while disconnected or
        /// on older boards. The configured server stays in `server` across reconnects.
        pub connected_server: &'a str,
    }
}

body! {
    /// One mapping fragment, as the board's NT4 status shows it.
    pub struct Nt4FragmentStatus<'a> {
        /// The name the fragment was sent under.
        pub owner: &'a str,
        /// `"active"` or `"set aside"`.
        pub state: &'a str,
        /// Why it is set aside, or empty.
        pub reason: &'a str,
        /// How many rules send to NT4.
        pub publish: u32,
        /// How many rules take from NT4.
        pub accept: u32,
    }
}

body! {
    /// Sets, replaces or (with no rules) removes a mapping fragment: NT4 rules held by the
    /// session that sends them, beside the board's own mapping, which they never change. It
    /// lasts as long as the session. Only programs on the board may send one. Answered with
    /// [`Nt4FragmentState`].
    pub struct Nt4Fragment<'a> = kind::NT4_FRAGMENT_SET {
        /// The fragment's name, unique on the board: who holds it, for status and refusals.
        pub owner: &'a str,
        /// Rules that send to NT4 (`topic:field=type@name`, `*` for every sample).
        pub publish: List<'a, Nt4Rule<'a>>,
        /// Rules that take from NT4.
        pub accept: List<'a, Nt4Rule<'a>>,
    }
}

body! {
    /// Answers [`Nt4Fragment`]: what became of it.
    pub struct Nt4FragmentState<'a> = kind::NT4_FRAGMENT {
        /// The `seq` of the [`Nt4Fragment`].
        pub request_seq: u16,
        /// The fragment's name.
        pub owner: &'a str,
        /// `"active"`, `"refused"`, `"set aside"`, or `"removed"`.
        pub state: &'a str,
        /// For `"refused"` and `"set aside"`: why, naming the first clash. Otherwise empty.
        pub reason: &'a str,
    }
}
