//! What a node must know before it is asked for something added since the level began.
//!
//! An addition an older node would ignore without changing what it does needs no level. One whose
//! meaning it would change by ignoring it (a subscriber that asked for the newest value and
//! silently gets none) or that it would not answer at all (a shell) has a [`Feature`], and the
//! client asks for it only of a node whose `Welcome` names that feature's level or a higher one.
//! Otherwise the call fails with [`ClientError::Level`](crate::ClientError::Level) and sends
//! nothing.

use std::fmt;

use crate::{Client, ClientError, Session, Welcomed};

/// Something a client may ask only of a node that knows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Feature {
    /// A topic declared so that a new subscriber starts from its newest values
    /// (`OnSubscribe::Latest`).
    SubscribeFromLatest,
    /// A shell opened over the session.
    Shell,
    /// A session on a serial or USB link signed from the first frame.
    SignedLink,
    /// A run that carries on without its caller, under the node's deadline rules.
    DetachedRun,
    /// A run carried for a caller on another node, whose end is told on its own.
    RunOnBehalf,
    /// A run come back to or cancelled by the handle node logic gave it.
    RunHandle,
    /// A file offered by a program on the board and fetched by a client.
    FileOffers,
    /// The comm core asked what it has against turning the board's security switch.
    SecurityPrecheck,
    /// A detached run kept for its program while the program's session is lost, and given
    /// back when it registers the action again.
    KeptRuns,
    /// A write that says which version of a record it is based on, and is refused if the
    /// record is no longer that one.
    BasedOn,
    /// A subscriber that asks for what was published before it subscribed, or carries on from
    /// a cursor.
    History,
    /// The names of the topics under a prefix, as they are declared and go.
    TopicWatch,
    /// A workload kept and not run, and started again.
    StoppedWorkload,
    /// The board's host name set over the session.
    HostName,
    /// The board's NT4 gateway configured live over the session.
    Nt4Config,
    /// NT4 rules a program on the board holds beside the board's own mapping.
    Nt4Fragment,
    /// The names and services declared for the responder, read again.
    MdnsDeclared,
}

impl Feature {
    /// Every feature, for tables and tests.
    pub const ALL: [Self; 17] = [
        Self::SubscribeFromLatest,
        Self::Shell,
        Self::SignedLink,
        Self::DetachedRun,
        Self::RunOnBehalf,
        Self::RunHandle,
        Self::FileOffers,
        Self::SecurityPrecheck,
        Self::KeptRuns,
        Self::BasedOn,
        Self::History,
        Self::TopicWatch,
        Self::StoppedWorkload,
        Self::HostName,
        Self::Nt4Config,
        Self::Nt4Fragment,
        Self::MdnsDeclared,
    ];

    /// The lowest level that has it.
    #[must_use]
    pub const fn level(self) -> u16 {
        match self {
            Self::SubscribeFromLatest
            | Self::Shell
            | Self::SignedLink
            | Self::DetachedRun
            | Self::RunOnBehalf => 1,
            Self::RunHandle => 3,
            Self::FileOffers => 4,
            Self::SecurityPrecheck => 5,
            Self::KeptRuns => 6,
            Self::BasedOn => 7,
            Self::History => 8,
            Self::TopicWatch => 9,
            Self::StoppedWorkload => 10,
            Self::HostName => 11,
            Self::Nt4Config => 12,
            Self::Nt4Fragment | Self::MdnsDeclared => 13,
        }
    }

    /// What it is called in errors and logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SubscribeFromLatest => "a topic whose subscribers start from its newest values",
            Self::Shell => "a shell over the session",
            Self::SignedLink => "a signed session on a link",
            Self::DetachedRun => "a detached run",
            Self::RunOnBehalf => "a run carried for another node's caller",
            Self::RunHandle => "a run named by its handle",
            Self::FileOffers => "a file offered on the board",
            Self::SecurityPrecheck => "a precheck of the security switch",
            Self::KeptRuns => "a detached run kept while its program reconnects",
            Self::BasedOn => "a write based on a version of the record",
            Self::History => "a subscriber sent what was published before it",
            Self::TopicWatch => "the names of the topics under a prefix",
            Self::StoppedWorkload => "a workload kept and not run",
            Self::HostName => "the board's host name",
            Self::Nt4Config => "live NT4 gateway configuration",
            Self::Nt4Fragment => "NT4 rules held by a program beside the board's mapping",
            Self::MdnsDeclared => "the responder's declared names and services read again",
        }
    }
}

impl fmt::Display for Feature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Welcomed {
    /// Whether the node is at `feature`'s level, so it may be asked for it.
    ///
    /// # Errors
    ///
    /// [`ClientError::Level`], naming the feature and both levels, if it is not.
    pub const fn needs(&self, feature: Feature) -> Result<(), ClientError> {
        if self.level < feature.level() {
            return Err(ClientError::Level {
                feature,
                needs: feature.level(),
                node: self.level,
            });
        }
        Ok(())
    }
}

impl Session {
    /// As [`Welcomed::needs`], for this session's node.
    ///
    /// # Errors
    ///
    /// [`ClientError::Level`] if the node is below `feature`'s level.
    pub const fn needs(&self, feature: Feature) -> Result<(), ClientError> {
        self.welcomed().needs(feature)
    }
}

impl Client {
    /// As [`Welcomed::needs`], for this client's node. Not from inside a handler.
    ///
    /// # Errors
    ///
    /// [`ClientError::Level`] if the node is below `feature`'s level.
    pub fn needs(&self, feature: Feature) -> Result<(), ClientError> {
        self.session(|session| session.needs(feature))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(level: u16) -> Welcomed {
        Welcomed {
            node: "board".parse().expect("name"),
            session: 1,
            heartbeat: std::time::Duration::from_secs(1),
            idle: std::time::Duration::from_secs(3),
            max_frame: 4096,
            revision: orion_wire::INTERFACE_REVISION,
            level,
            signed: false,
            node_key: None,
        }
    }

    #[test]
    fn a_feature_is_asked_of_a_node_at_its_level_or_above_and_no_other() {
        for feature in Feature::ALL {
            let needs = feature.level();
            assert!(at(needs).needs(feature).is_ok());
            assert!(at(needs + 1).needs(feature).is_ok());
            let refused = at(needs - 1).needs(feature).expect_err("below");
            assert!(
                matches!(refused, ClientError::Level { feature: f, needs: n, node }
                    if f == feature && n == needs && node == needs - 1),
                "{refused:?}"
            );
            // The words name the feature and both levels.
            let said = refused.to_string();
            assert!(said.contains(feature.as_str()) && said.contains(&format!("level {needs}")));
        }
    }

    #[test]
    fn no_feature_is_above_the_level_this_build_speaks() {
        for feature in Feature::ALL {
            assert!(
                (1..=orion_wire::INTERFACE_LEVEL).contains(&feature.level()),
                "{feature}"
            );
        }
    }
}
