//! Which kinds are node logic's, and who may send each.

use orion_server::Admits;
use orion_wire::kind;

/// What a kind asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// Reads the named thing.
    Read(&'static str),
    /// Changes the named thing.
    Write(&'static str),
}

/// Who may send a kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    /// These classes. An operator also needs the grant.
    Granted(Admits),
    /// These classes, and an operator needs no grant: what is asked is already bound to the
    /// session that asks, like a word about a run it started.
    Any(Admits),
    /// Whoever the action being run was registered for: the policy in the standing
    /// `Register` with the same name and target. With none here, anyone this node knows: the
    /// action may be another node's, and that node's door decides.
    ActionPolicy,
}

/// What ends a request that was passed on, so that the relay knows which callers are still
/// waiting if node logic dies: they are told `unavailable` instead of waiting for ever.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ends {
    /// Nothing is waited for: a word about a run, which has no answer.
    Nothing,
    /// An answer that names the request's `seq` first: `Changed`, `Registered`, a refusal.
    Answer,
    /// The `ActionResult` of the run the request names, or a refusal.
    ActionResult,
}

/// One kind that is node logic's to answer.
#[derive(Clone, Copy, Debug)]
pub struct Route {
    /// The kind.
    pub kind: u8,
    /// What it asks for.
    pub access: Access,
    /// Who may ask.
    pub who: Who,
    /// Whether the request stands until its session ends, and is passed again to a node
    /// logic that comes back: a watch.
    pub standing: bool,
    /// What ends it, if it does not stand.
    pub ends: Ends,
}

/// Programs on this board, operators and peers.
pub(crate) const KNOWN: Admits = Admits::LOCAL.and(Admits::OPERATOR).and(Admits::PEER);

/// Programs on this board and devices wired to it: who may offer actions and take files.
const ON_BOARD: Admits = Admits::LOCAL.and(Admits::DEVICE);

/// The same, and apps: an app offers actions on its own resources.
const ON_BOARD_OR_APP: Admits = ON_BOARD.and(Admits::APP);

/// The same, and apps. An app reads the records; node logic keeps what it writes to resources
/// of its own.
const KNOWN_OR_APP: Admits = KNOWN.and(Admits::APP);

/// The record kinds.
pub const RECORDS: &[Route] = &[
    Route {
        kind: kind::PUT,
        access: Access::Write("records"),
        who: Who::Granted(KNOWN_OR_APP),
        standing: false,
        ends: Ends::Answer,
    },
    Route {
        kind: kind::GET,
        access: Access::Read("records"),
        who: Who::Granted(KNOWN_OR_APP),
        standing: false,
        ends: Ends::Answer,
    },
    Route {
        kind: kind::WATCH,
        access: Access::Read("records"),
        who: Who::Granted(KNOWN_OR_APP),
        standing: true,
        ends: Ends::Nothing,
    },
];

/// The action kinds. A run is decided by the policy its action was registered with.
pub const ACTIONS: &[Route] = &[
    Route {
        kind: kind::ACTION_REGISTER,
        access: Access::Write("actions"),
        who: Who::Granted(ON_BOARD_OR_APP),
        standing: true,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::ACTION_RUN,
        access: Access::Read("actions"),
        who: Who::ActionPolicy,
        standing: false,
        ends: Ends::ActionResult,
    },
    Route {
        kind: kind::ACTION_PROGRESS,
        access: Access::Write("actions"),
        who: Who::Any(ON_BOARD_OR_APP),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::ACTION_RESULT,
        access: Access::Write("actions"),
        who: Who::Any(ON_BOARD_OR_APP),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::ACTION_CANCEL,
        access: Access::Read("actions"),
        who: Who::Any(KNOWN_OR_APP),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::ACTION_ATTACH,
        access: Access::Read("actions"),
        who: Who::Any(KNOWN_OR_APP),
        standing: false,
        ends: Ends::ActionResult,
    },
    // Another node's node logic saying a session it carried runs for has ended.
    Route {
        kind: kind::ACTION_CALLER_GONE,
        access: Access::Read("actions"),
        who: Who::Any(Admits::PEER),
        standing: false,
        ends: Ends::Nothing,
    },
];

/// The kinds of a file being sent to this node. Their answers name the transfer, not the
/// request, and a sender that hears nothing begins again where it was.
pub const FILES: &[Route] = &[
    Route {
        kind: kind::FILE_BEGIN,
        access: Access::Write("files"),
        who: Who::Granted(KNOWN),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::FILE_CHUNK,
        access: Access::Write("files"),
        who: Who::Granted(KNOWN),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::FILE_COMMIT,
        access: Access::Write("files"),
        who: Who::Granted(KNOWN),
        standing: false,
        ends: Ends::Nothing,
    },
    // The node is asked to fetch a file itself.
    Route {
        kind: kind::FILE_PULL,
        access: Access::Write("files"),
        who: Who::Granted(KNOWN),
        standing: false,
        ends: Ends::Nothing,
    },
    // A program on the board asks to be the receiver of files under a prefix. It stands, so
    // it is still the receiver after node logic restarts.
    Route {
        kind: kind::FILE_SINK,
        access: Access::Write("files"),
        who: Who::Granted(ON_BOARD),
        standing: true,
        ends: Ends::Nothing,
    },
    // A receiver's answers about the transfers passing through it.
    Route {
        kind: kind::FILE_STATUS,
        access: Access::Write("files"),
        who: Who::Any(ON_BOARD),
        standing: false,
        ends: Ends::Nothing,
    },
];

/// The kinds of workloads and of the executors that run them.
pub const WORKLOADS: &[Route] = &[
    Route {
        kind: kind::WORKLOAD_PUT,
        access: Access::Write("workloads"),
        who: Who::Granted(KNOWN),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::WORKLOAD_REMOVE,
        access: Access::Write("workloads"),
        who: Who::Granted(KNOWN),
        standing: false,
        ends: Ends::Nothing,
    },
    // A program on the board says which kinds it runs. It stands: a node logic that starts
    // again finds its executors, and asks each what it has.
    Route {
        kind: kind::EXECUTOR_OFFER,
        access: Access::Write("workloads"),
        who: Who::Granted(Admits::LOCAL),
        standing: true,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::EXECUTOR_REPORT,
        access: Access::Write("workloads"),
        who: Who::Any(Admits::LOCAL),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::EXECUTOR_INVENTORY,
        access: Access::Write("workloads"),
        who: Who::Any(Admits::LOCAL),
        standing: false,
        ends: Ends::Nothing,
    },
];

/// Peer sync: from peers only. A message stands for nothing and has no answer: what it
/// starts is the peers' to say, on the same session.
pub const SYNC: &[Route] = &[
    Route {
        kind: kind::PEER_SYNC,
        access: Access::Write("records"),
        who: Who::Any(Admits::PEER),
        standing: false,
        ends: Ends::Nothing,
    },
    Route {
        kind: kind::PEER_OBSERVED,
        access: Access::Write("records"),
        who: Who::Any(Admits::PEER),
        standing: false,
        ends: Ends::Nothing,
    },
];

/// Asking where sync is with each peer, and forgiving a stale one: from operators and
/// programs on the board. Forgiving is a write: it lets back what was deleted while the peer
/// was away.
pub const SYNC_ASKED: &[Route] = &[
    Route {
        kind: kind::PEER_STATUS,
        access: Access::Read("records"),
        who: Who::Granted(Admits::LOCAL.and(Admits::OPERATOR)),
        standing: false,
        ends: Ends::Answer,
    },
    Route {
        kind: kind::PEER_FORGIVE,
        access: Access::Write("records"),
        who: Who::Granted(Admits::LOCAL.and(Admits::OPERATOR)),
        standing: false,
        ends: Ends::Answer,
    },
];

/// Every kind that is node logic's.
#[must_use]
pub fn routes() -> Vec<Route> {
    [RECORDS, ACTIONS, FILES, WORKLOADS, SYNC, SYNC_ASKED].concat()
}
