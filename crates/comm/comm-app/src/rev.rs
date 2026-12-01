//! The source revision a build says, in `orion/version` and each binary's `--version`, whatever
//! features it was built with.

/// The source revision this build was made from, as its builder stamped it in `ORION_REV` at
/// compile time, or `unknown` when nothing did (`docs/release.md`). Never read from git: a build
/// from a dependency's checkout or from a source tarball has no history of its own to trust.
pub const REV: &str = rev(option_env!("ORION_REV"));

/// `ORION_REV` as given, `unknown` when unset or empty. A value that is not one word of at most
/// 64 printable bytes would break a line of `orion/version`, so it stops the build.
const fn rev(given: Option<&'static str>) -> &'static str {
    let Some(given) = given else {
        return "unknown";
    };
    let bytes = given.as_bytes();
    if bytes.is_empty() {
        return "unknown";
    }
    assert!(bytes.len() <= 64, "ORION_REV is longer than 64 bytes");
    let mut at = 0;
    while at < bytes.len() {
        assert!(
            bytes[at].is_ascii_graphic(),
            "ORION_REV is not one word of printable ASCII"
        );
        at += 1;
    }
    given
}

#[cfg(test)]
mod tests {
    use super::rev;

    #[test]
    fn a_revision_is_said_as_stamped_and_unknown_when_nothing_stamped_it() {
        let sha = "fe3de26a40f34bfdef1257d74e8ad1c3e1bd41ec";
        assert_eq!(rev(Some(sha)), sha);
        assert_eq!(rev(Some("fe3de26a-dirty")), "fe3de26a-dirty");
        assert_eq!(rev(None), "unknown");
        assert_eq!(rev(Some("")), "unknown");
    }

    #[test]
    #[should_panic(expected = "not one word")]
    fn a_revision_of_two_words_stops_the_build() {
        let _ = rev(Some("fe3de26a\nprotocol 9"));
    }

    #[test]
    #[should_panic(expected = "longer than 64")]
    fn a_revision_longer_than_a_line_allows_stops_the_build() {
        let _ = rev(Some("a".repeat(65).leak()));
    }
}
