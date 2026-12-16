//! The kind table. Every message kind in Orion is here, by range, so later work can't collide.
//!
//! Numbers are never reused. Adding a kind means adding a line at the end of its range.

/// What a kind belongs to: the high four bits of its number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Concept {
    /// `0x00` to `0x0F`.
    Session = 0x0,
    /// `0x10` to `0x1F`.
    Records = 0x1,
    /// `0x20` to `0x2F`.
    Files = 0x2,
    /// `0x30` to `0x3F`.
    Actions = 0x3,
    /// `0x40` to `0x4F`.
    Topics = 0x4,
    /// `0x50` to `0x5F`.
    Workloads = 0x5,
    /// `0x60` to `0x6F`.
    Peers = 0x6,
    /// `0x70` to `0x7F`.
    Time = 0x7,
    /// `0x80` to `0x8F`.
    Shell = 0x8,
    /// `0x90` to `0x9F`: what a link says about itself, below the session.
    Link = 0x9,
    /// `0xA0` to `0xAF`: what the comm core tells node logic about a session, beyond the
    /// session range, which is full.
    Node = 0xA,
    /// `0xB0` to `0xBF`: the board's security switch.
    Security = 0xB,
    /// `0xC0` to `0xCF`: the board itself, as it is changed live: its host name.
    Board = 0xC,
}

/// One row of the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KindInfo {
    /// The number on the wire.
    pub kind: u8,
    /// What it belongs to.
    pub concept: Concept,
    /// Its name.
    pub name: &'static str,
}

macro_rules! kinds {
    ($($concept:ident { $($name:ident = $value:literal,)* })*) => {
        $($(
            #[doc = concat!("Kind number of `", stringify!($name), "`.")]
            pub const $name: u8 = $value;
        )*)*

        /// Every kind, in order.
        pub const TABLE: &[KindInfo] = &[
            $($(KindInfo { kind: $value, concept: Concept::$concept, name: stringify!($name) },)*)*
        ];
    };
}

kinds! {
    Session {
        HELLO = 0x01,
        WELCOME = 0x02,
        REJECT = 0x03,
        PING = 0x04,
        PONG = 0x05,
        REFUSAL = 0x06,
        IDENTIFY = 0x07,
        IDENTITY = 0x08,
        LINK_OFFER = 0x09,
        LINK_TAKEN = 0x0A,
        NODE_ATTACH = 0x0B,
        NODE_REQUEST = 0x0C,
        NODE_ANSWER = 0x0D,
        NODE_GONE = 0x0E,
        NODE_BACK = 0x0F,
    }
    Records {
        PUT = 0x10,
        GET = 0x11,
        WATCH = 0x12,
        CHANGED = 0x13,
    }
    Files {
        FILE_BEGIN = 0x20,
        FILE_CHUNK = 0x21,
        FILE_COMMIT = 0x22,
        FILE_STATUS = 0x23,
        FILE_PULL = 0x24,
        FILE_SINK = 0x25,
        FILE_SINK_READY = 0x26,
        FILE_OFFER = 0x27,
        FILE_OFFERED = 0x28,
        FILE_FETCH = 0x29,
        FILE_GIVE = 0x2A,
        FILE_GIVE_CHUNK = 0x2B,
        FILE_TAKEN = 0x2C,
        FILE_OFFERS = 0x2D,
        FILE_OFFERS_LIST = 0x2E,
    }
    Actions {
        ACTION_REGISTER = 0x30,
        ACTION_RUN = 0x31,
        ACTION_CLAIM = 0x32,
        ACTION_PROGRESS = 0x33,
        ACTION_RESULT = 0x34,
        ACTION_CANCEL = 0x35,
        ACTION_ATTACH = 0x36,
        ACTION_REGISTERED = 0x37,
        ACTION_CALLER_GONE = 0x38,
        ACTION_STARTED = 0x39,
    }
    Topics {
        TOPIC_DECLARE = 0x40,
        TOPIC_OPEN = 0x41,
        TOPIC_OPENED = 0x42,
        TOPIC_SUBSCRIBE = 0x43,
        TOPIC_UNSUBSCRIBE = 0x44,
        TOPIC_SAMPLE = 0x45,
        TOPIC_SAMPLE_BATCH = 0x46,
        TOPIC_DEMAND = 0x47,
        TOPIC_BUFFER_OFFER = 0x48,
        TOPIC_BELL = 0x49,
        TOPIC_STATE = 0x4A,
        TOPIC_HOLDS = 0x4B,
        TOPIC_WITHDRAW = 0x4C,
        TOPIC_WATCH = 0x4D,
        TOPIC_ANNOUNCE = 0x4E,
    }
    Workloads {
        WORKLOAD_PUT = 0x50,
        WORKLOAD_REMOVE = 0x51,
        WORKLOAD_STATUS = 0x52,
        EXECUTOR_OFFER = 0x58,
        EXECUTOR_START = 0x59,
        EXECUTOR_STOP = 0x5A,
        EXECUTOR_KILL = 0x5B,
        EXECUTOR_REPORT = 0x5C,
        EXECUTOR_INVENTORY = 0x5D,
        EXECUTOR_ASK = 0x5E,
    }
    Peers {
        PEER_SYNC = 0x60,
        PEER_OBSERVED = 0x61,
        ENROLL_HELLO = 0x62,
        ENROLL_CHALLENGE = 0x63,
        ENROLL_CONFIRM = 0x64,
        PEER_REVOKE = 0x65,
        OPERATOR_ENROLL = 0x66,
        OPERATOR_WELCOME = 0x67,
        OPERATOR_LIST = 0x68,
        OPERATORS = 0x69,
        PEER_STATUS = 0x6A,
        PEER_FORGIVE = 0x6B,
        PEER_STATES = 0x6C,
    }
    Time {
        TIME_REQUEST = 0x70,
        TIME_REPLY = 0x71,
        TIME_OFFER = 0x72,
        TIME_TURN = 0x73,
    }
    Shell {
        SHELL_OPEN = 0x80,
        SHELL_OPENED = 0x81,
        SHELL_DATA = 0x82,
        SHELL_CREDIT = 0x83,
        SHELL_RESIZE = 0x84,
        SHELL_EOF = 0x85,
        SHELL_EXIT = 0x86,
        SHELL_CLOSE = 0x87,
    }
    Link {
        LINK_SIGN_HELLO = 0x90,
        LINK_SIGN_CHALLENGE = 0x91,
        LINK_SIGN_PROVE = 0x92,
        LINK_SIGN_ANSWER = 0x93,
        LINK_SEALED = 0x94,
    }
    Node {
        NODE_QUIET = 0xA0,
    }
    Security {
        SECURITY_PRECHECK = 0xB0,
        SECURITY_PRECHECKED = 0xB1,
    }
    Board {
        HOST_NAME_SET = 0xC0,
        HOST_NAME = 0xC1,
        HOST_NAME_ASK = 0xC2,
        NT4_CONFIG_SET = 0xC3,
        NT4_CONFIG = 0xC4,
        NT4_CONFIG_ASK = 0xC5,
        NT4_FRAGMENT_SET = 0xC6,
        NT4_FRAGMENT = 0xC7,
        MDNS_DECLARED_RELOAD = 0xC8,
        MDNS_DECLARED = 0xC9,
    }
}

// Fails the build if a number is repeated, out of order, or outside its concept's range.
// Evaluated when it is compiled: an index out of range here is a build that fails, not a panic.
#[allow(clippy::indexing_slicing)]
const _: () = {
    let mut index = 0;
    while index < TABLE.len() {
        assert!(TABLE[index].kind >> 4 == TABLE[index].concept as u8);
        assert!(index == 0 || TABLE[index - 1].kind < TABLE[index].kind);
        index += 1;
    }
};

/// The row for `kind`, or `None` for one this build doesn't know. A receiver ignores those.
#[must_use]
pub fn info(kind: u8) -> Option<&'static KindInfo> {
    TABLE
        .binary_search_by_key(&kind, |row| row.kind)
        .ok()
        .and_then(|index| TABLE.get(index))
}

/// The revision each kind arrived in. Everything so far is revision 1, the first one.
#[must_use]
pub const fn since_revision(_kind: u8) -> u16 {
    1
}
