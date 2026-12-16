//! What the comm core's own files say that is known only once the parts that know it run: the
//! boards the responder hears (`orion/boards`, from `announce`), and lines of `orion/state`,
//! such as each network listener's (`network`). Made before them, read by `own_files`; each
//! can be built without the others, and with none of them this is not built.

use std::cell::RefCell;
use std::rc::Rc;

/// What is said later, shared by those that say it and the files that read it.
#[derive(Clone, Default)]
pub(crate) struct Later(Rc<RefCell<Said>>);

/// What a file or a line says when it is read.
type Text = Box<dyn Fn() -> String>;

#[derive(Default)]
#[cfg_attr(not(feature = "offers"), allow(dead_code))]
struct Said {
    /// `orion/boards`, once the responder that hears them runs: for a reader on this board,
    /// or for one elsewhere.
    boards: Option<Box<dyn Fn(bool) -> String>>,
    /// Lines of `orion/state`, each without its newline, in the order they were given.
    lines: Vec<Text>,
    /// Where a board the responder hears is, by the name `orion/boards` lists it by.
    #[cfg(feature = "tcp")]
    heard: Option<orion_tcp::PassTo>,
}

impl Later {
    /// From now, `orion/boards` says what `text` gives, told whether its reader is on this
    /// board.
    #[cfg(feature = "announce")]
    pub(crate) fn boards(&self, text: impl Fn(bool) -> String + 'static) {
        self.0.borrow_mut().boards = Some(Box::new(text));
    }

    /// From now, a board heard is where `at` says: what the network way in passes a
    /// connection on to.
    #[cfg(all(feature = "announce", feature = "tcp"))]
    pub(crate) fn heard(&self, at: impl Fn(&str) -> Vec<std::net::SocketAddr> + 'static) {
        self.0.borrow_mut().heard = Some(Rc::new(at));
    }

    /// Where the board listed as `name` was heard: none while nothing is heard, or nothing
    /// hears.
    #[cfg(feature = "tcp")]
    pub(crate) fn heard_at(&self, name: &str) -> Vec<std::net::SocketAddr> {
        self.0
            .borrow()
            .heard
            .as_ref()
            .map_or_else(Vec::new, |at| at(name))
    }

    /// What `orion/boards` says now to a reader on this board (`local`) or elsewhere, if the
    /// responder runs.
    #[cfg(feature = "offers")]
    pub(crate) fn boards_said(&self, local: bool) -> Option<String> {
        self.0.borrow().boards.as_ref().map(|text| text(local))
    }

    /// From now, `orion/state` has a line that says what `text` gives when it is read.
    #[cfg(any(
        feature = "tcp",
        feature = "announce",
        all(feature = "offers", any(feature = "nt4", feature = "nt4-client"))
    ))]
    pub(crate) fn line(&self, text: impl Fn() -> String + 'static) {
        self.0.borrow_mut().lines.push(Box::new(text));
    }

    /// The lines of `orion/state` as they are now, each ending in a newline. Empty lines are
    /// skipped so inactive optional parts add no noise.
    #[cfg(feature = "offers")]
    pub(crate) fn lines(&self) -> String {
        self.0
            .borrow()
            .lines
            .iter()
            .filter_map(|text| {
                let line = text();
                (!line.is_empty()).then(|| line + "\n")
            })
            .collect()
    }
}

impl std::fmt::Debug for Later {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Later")
    }
}
