//! What a test page shares: a wait with no bound of its own, and what it last said it was
//! waiting for.
//!
//! A page's wait is never bounded by a count of its own tries. A count is a bound on the
//! page's clock: under load the board, the client and the browser are slowed past it while the
//! test's bound, on usable time (`orion_usable::Bound`), still has room, and the test fails
//! though nothing is wrong (docs/flakes.md). The test's bound is the one ceiling, and when it
//! ends the test, [`Waiting::said`] tells what the page was waiting for, how many times it
//! looked and for how long by its own clock: starved, or stuck.

use std::sync::{Arc, Mutex, PoisonError};

/// The page's `until(what, done)`: resolves when `done()` is true, looking every 5 ms, with no
/// bound of its own. About once a second of page time it asks the site for
/// `/waiting?what=…&tries=…&ms=…`, which [`Waiting::heard`] keeps. Put it in a page's script
/// as it is (it has no braces to double for `format!`'s arguments).
pub const UNTIL: &str = r#"const until = async (what, done) => {
  const began = performance.now();
  let told = began;
  for (let tries = 0; !done(); tries++) {
    const now = performance.now();
    if (now - told >= 1000) {
      told = now;
      fetch("/waiting?what=" + encodeURIComponent(what) + "&tries=" + tries + "&ms=" + Math.round(now - began)).catch(() => {});
    }
    await new Promise((next) => setTimeout(next, 5));
  }
};"#;

/// What the page last said it was waiting for, kept by the site that serves it.
#[derive(Clone, Debug, Default)]
pub struct Waiting {
    last: Arc<Mutex<Option<String>>>,
}

impl Waiting {
    /// Keeps what the page said if `path` is its `/waiting?…`, and says whether it was.
    pub fn heard(&self, path: &str) -> bool {
        let Some(query) = path.strip_prefix("/waiting?") else {
            return false;
        };
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(query.to_owned());
        true
    }

    /// What the page was last waiting for, in words for a failed test.
    pub fn said(&self) -> String {
        match &*self.last.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(query) => format!("the page was last waiting: {query}"),
            None => String::from("the page never said it was waiting for anything"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_the_page_said_last_is_kept() {
        let waiting = Waiting::default();
        assert_eq!(
            waiting.said(),
            "the page never said it was waiting for anything"
        );
        assert!(!waiting.heard("/done?ok"));
        assert!(waiting.heard("/waiting?what=a&tries=1&ms=1000"));
        assert!(waiting.heard("/waiting?what=b&tries=200&ms=2001"));
        assert_eq!(
            waiting.said(),
            "the page was last waiting: what=b&tries=200&ms=2001"
        );
    }
}
