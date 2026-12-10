//! Mapping fragments: NT4 rules a program on the board holds beside the board's own mapping.
//!
//! - A fragment is a layer of its own. The gateway works on the union of the board's mapping and
//!   every fragment that is active; the period and `max_payload` are the board's.
//! - A fragment never replaces or changes the board's mapping, or another fragment. One that
//!   clashes with either is refused whole when it is sent, naming the first clash.
//! - The board wins later: a board mapping changed so that it clashes with a live fragment is
//!   applied, and the fragment is set aside whole, its NT4 topics withdrawn. It comes back by
//!   itself once the clash is gone.
//! - A fragment lasts as long as the session that sent it. Nothing keeps it across a restart.
//!
//! Two layers clash when they map the same NT4 name, when both take from NT4 into the same topic
//! here, or when one sends a topic to NT4 that the other takes from it.

use orion_server::SessionId;

use crate::mapping::{Entry, Mapping};

/// The longest a fragment's name may be, in bytes.
pub const OWNER_MAX: usize = 63;

/// The fragments held on the board.
#[derive(Clone, Debug, Default)]
pub struct Fragments {
    list: Vec<Fragment>,
}

#[derive(Clone, Debug)]
struct Fragment {
    owner: String,
    session: SessionId,
    publish: Vec<Entry>,
    accept: Vec<Entry>,
    /// Why it is set aside; `None` while it is active.
    aside: Option<String>,
}

/// One fragment, as the board's NT4 status shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FragmentStatus {
    /// The name it was sent under.
    pub owner: String,
    /// `"active"` or `"set aside"`.
    pub state: &'static str,
    /// Why it is set aside, or empty.
    pub reason: String,
    /// How many rules send to NT4.
    pub publish: u32,
    /// How many rules take from NT4.
    pub accept: u32,
}

/// What became of a fragment that was sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It is in force.
    Active,
    /// It had no rules, and the one of that name is gone.
    Removed,
}

impl Outcome {
    /// As the answer says it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Removed => "removed",
        }
    }
}

impl Fragments {
    /// The board's mapping with every active fragment's rules after it.
    #[must_use]
    pub fn union(&self, board: &Mapping) -> Mapping {
        let mut union = board.clone();
        for fragment in self.list.iter().filter(|f| f.aside.is_none()) {
            union.publish.extend(fragment.publish.iter().cloned());
            union.accept.extend(fragment.accept.iter().cloned());
        }
        union
    }

    /// The board's own mapping out of `union`, which these fragments made with
    /// [`Fragments::union`]: what is left without their rules.
    #[must_use]
    pub fn board(&self, union: &Mapping) -> Mapping {
        let active = || self.list.iter().filter(|f| f.aside.is_none());
        let publish: usize = active().map(|f| f.publish.len()).sum();
        let accept: usize = active().map(|f| f.accept.len()).sum();
        let mut board = union.clone();
        board
            .publish
            .truncate(board.publish.len().saturating_sub(publish));
        board
            .accept
            .truncate(board.accept.len().saturating_sub(accept));
        board
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// The fragments with `owner`'s set to `publish` and `accept` for `session`, or removed if
    /// both are empty: to be applied, and kept if that works.
    ///
    /// # Errors
    ///
    /// Why it is refused: a bad name, a name another session holds, rules that do not hold
    /// together, or the first clash with the board's mapping or another active fragment.
    pub fn with(
        &self,
        board: &Mapping,
        session: SessionId,
        owner: &str,
        publish: Vec<Entry>,
        accept: Vec<Entry>,
    ) -> Result<(Self, Outcome), String> {
        if owner.is_empty()
            || owner.len() > OWNER_MAX
            || owner.chars().any(|c| c.is_control() || c == ',')
        {
            return Err(format!(
                "{owner:?} is not a fragment's name: 1 to {OWNER_MAX} bytes, no commas or controls"
            ));
        }
        if self
            .list
            .iter()
            .any(|f| f.owner == owner && f.session != session)
        {
            return Err(format!("{owner} is held by another program"));
        }
        let mut next = self.clone();
        next.list.retain(|f| f.owner != owner);
        if publish.is_empty() && accept.is_empty() {
            return Ok((next, Outcome::Removed));
        }
        let alone = Mapping {
            period: board.period,
            publish,
            accept,
            max_payload: board.max_payload,
        };
        alone.check().map_err(|error| error.message)?;
        if let Some(clash) = clash(&alone.publish, &alone.accept, &board.publish, &board.accept) {
            return Err(format!("{clash} by the board"));
        }
        for other in next.list.iter().filter(|f| f.aside.is_none()) {
            if let Some(clash) = clash(&alone.publish, &alone.accept, &other.publish, &other.accept)
            {
                return Err(format!("{clash} by fragment {}", other.owner));
            }
        }
        next.list.push(Fragment {
            owner: owner.to_owned(),
            session,
            publish: alone.publish,
            accept: alone.accept,
            aside: None,
        });
        Ok((next, Outcome::Active))
    }

    /// The fragments without those `session` held, or `None` if it held none.
    #[must_use]
    pub fn without_session(&self, session: SessionId) -> Option<Self> {
        if !self.list.iter().any(|f| f.session == session) {
            return None;
        }
        let mut next = self.clone();
        next.list.retain(|f| f.session != session);
        Some(next)
    }

    /// The fragments as they stand beside `board`: an active one that clashes with it is set
    /// aside, and one set aside comes back if it clashes with nothing in force.
    #[must_use]
    pub fn settled(&self, board: &Mapping) -> Self {
        let mut next = self.clone();
        for fragment in &mut next.list {
            if fragment.aside.is_none() {
                fragment.aside = clash(
                    &fragment.publish,
                    &fragment.accept,
                    &board.publish,
                    &board.accept,
                )
                .map(|clash| format!("{clash} by the board"));
            }
        }
        for at in 0..next.list.len() {
            let Some(fragment) = next.list.get(at) else {
                continue;
            };
            if fragment.aside.is_none() {
                continue;
            }
            let free = clash(
                &fragment.publish,
                &fragment.accept,
                &board.publish,
                &board.accept,
            )
            .is_none()
                && next.list.iter().all(|other| {
                    other.aside.is_some()
                        || clash(
                            &fragment.publish,
                            &fragment.accept,
                            &other.publish,
                            &other.accept,
                        )
                        .is_none()
                });
            if free && let Some(fragment) = next.list.get_mut(at) {
                fragment.aside = None;
            }
        }
        next
    }

    /// Each fragment, in the order they were sent.
    #[must_use]
    pub fn status(&self) -> Vec<FragmentStatus> {
        self.list
            .iter()
            .map(|f| FragmentStatus {
                owner: f.owner.clone(),
                state: if f.aside.is_some() {
                    "set aside"
                } else {
                    "active"
                },
                reason: f.aside.clone().unwrap_or_default(),
                publish: u32::try_from(f.publish.len()).unwrap_or(u32::MAX),
                accept: u32::try_from(f.accept.len()).unwrap_or(u32::MAX),
            })
            .collect()
    }

    /// Whether `owner`'s fragment is set aside, and why.
    #[must_use]
    pub fn aside(&self, owner: &str) -> Option<&str> {
        self.list
            .iter()
            .find(|f| f.owner == owner)
            .and_then(|f| f.aside.as_deref())
    }
}

/// The first way the layer `publish`/`accept` clashes with the layer `their_publish`/
/// `their_accept`, said as what is taken: "/x is mapped", completed by who took it.
fn clash(
    publish: &[Entry],
    accept: &[Entry],
    their_publish: &[Entry],
    their_accept: &[Entry],
) -> Option<String> {
    let theirs = || their_publish.iter().chain(their_accept);
    for entry in publish.iter().chain(accept) {
        if theirs().any(|other| other.nt_name == entry.nt_name) {
            return Some(format!("the NT4 topic {} is mapped", entry.nt_name));
        }
    }
    for entry in accept {
        if their_accept.iter().any(|other| other.topic == entry.topic) {
            return Some(format!("{} is written from NT4", entry.topic));
        }
        if their_publish.iter().any(|other| other.topic == entry.topic) {
            return Some(format!("{} is sent to NT4", entry.topic));
        }
    }
    for entry in publish {
        if their_accept.iter().any(|other| other.topic == entry.topic) {
            return Some(format!("{} is written from NT4", entry.topic));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn mapping(publish: &[&str], accept: &[&str]) -> Mapping {
        let parse = |rules: &[&str]| rules.iter().map(|r| r.parse().expect("rule")).collect();
        Mapping {
            period: Duration::from_millis(20),
            publish: parse(publish),
            accept: parse(accept),
            max_payload: 1024,
        }
    }

    fn rules(rules: &[&str]) -> Vec<Entry> {
        rules.iter().map(|r| r.parse().expect("rule")).collect()
    }

    const A: SessionId = SessionId(1);
    const B: SessionId = SessionId(2);

    #[test]
    fn a_fragment_goes_after_the_board_and_comes_out_again() {
        let board = mapping(&["b.x:v=double@/b/x"], &["b.in:v=double@/b/in"]);
        let (held, outcome) = Fragments::default()
            .with(
                &board,
                A,
                "k",
                rules(&["k.r:v=double@/k/r"]),
                rules(&["k.in:v=double@/k/in"]),
            )
            .expect("active");
        assert_eq!(outcome, Outcome::Active);
        let union = held.union(&board);
        assert_eq!(union.publish.len(), 2);
        assert_eq!(union.publish[0], board.publish[0]);
        assert_eq!(union.accept[1].nt_name, "/k/in");
        assert_eq!(held.board(&union), board);
    }

    #[test]
    fn a_clash_refuses_the_whole_fragment_and_names_it() {
        let board = mapping(&["b.x:v=double@/b/x"], &["b.in:v=double@/b/in"]);
        let none = Fragments::default();
        let refuse = |publish: &[&str], accept: &[&str]| {
            none.with(&board, A, "k", rules(publish), rules(accept))
                .expect_err("refused")
        };
        let why = refuse(&["k.r:v=double@/k/r", "k.r:w=double@/b/x"], &[]);
        assert_eq!(why, "the NT4 topic /b/x is mapped by the board");
        assert_eq!(
            refuse(&[], &["b.in:w=double@/k/w"]),
            "b.in is written from NT4 by the board"
        );
        assert_eq!(
            refuse(&[], &["b.x:w=double@/k/w"]),
            "b.x is sent to NT4 by the board"
        );
        assert_eq!(
            refuse(&["b.in:v=double@/k/v"], &[]),
            "b.in is written from NT4 by the board"
        );
        let (held, _) = none
            .with(&board, A, "k", rules(&["k.r:v=double@/k/r"]), Vec::new())
            .expect("active");
        let why = held
            .with(&board, B, "j", rules(&["j.r:v=double@/k/r"]), Vec::new())
            .expect_err("refused");
        assert_eq!(why, "the NT4 topic /k/r is mapped by fragment k");
        let why = held
            .with(&board, B, "k", rules(&["j.r:v=double@/j/r"]), Vec::new())
            .expect_err("refused");
        assert_eq!(why, "k is held by another program");
        assert!(
            none.with(&board, A, "", rules(&["k.r:v=double@/k/r"]), Vec::new())
                .is_err()
        );
    }

    #[test]
    fn the_same_session_replaces_and_removes_its_fragment() {
        let board = mapping(&[], &[]);
        let (held, _) = Fragments::default()
            .with(&board, A, "k", rules(&["k.r:v=double@/k/r"]), Vec::new())
            .expect("active");
        let (held, _) = held
            .with(
                &board,
                A,
                "k",
                rules(&["k.r:v=double@/k/other"]),
                Vec::new(),
            )
            .expect("replaced");
        assert_eq!(held.union(&board).publish[0].nt_name, "/k/other");
        let (held, outcome) = held
            .with(&board, A, "k", Vec::new(), Vec::new())
            .expect("removed");
        assert_eq!(outcome, Outcome::Removed);
        assert!(held.is_empty());
    }

    #[test]
    fn the_board_sets_a_fragment_aside_and_it_comes_back() {
        let board = mapping(&[], &[]);
        let (held, _) = Fragments::default()
            .with(&board, A, "k", rules(&["k.r:v=double@/k/r"]), Vec::new())
            .expect("active");
        let taking = mapping(&["b.x:v=double@/k/r"], &[]);
        let aside = held.settled(&taking);
        assert_eq!(
            aside.aside("k"),
            Some("the NT4 topic /k/r is mapped by the board")
        );
        assert_eq!(aside.union(&taking), taking);
        assert_eq!(aside.board(&taking), taking);
        let [status] = aside.status().try_into().expect("one");
        assert_eq!((status.state, status.publish), ("set aside", 1));
        let back = aside.settled(&board);
        assert_eq!(back.aside("k"), None);
        assert_eq!(back.union(&board).publish.len(), 1);
    }

    #[test]
    fn a_fragment_goes_with_its_session() {
        let board = mapping(&[], &[]);
        let (held, _) = Fragments::default()
            .with(&board, A, "k", rules(&["k.r:v=double@/k/r"]), Vec::new())
            .expect("active");
        assert!(held.without_session(B).is_none());
        assert!(held.without_session(A).expect("held").is_empty());
    }
}
