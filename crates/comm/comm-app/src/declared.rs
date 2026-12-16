//! Names and services the image declares for the responder (`mdns.declared`, a directory,
//! `/etc/orion/mdns.d` unless set), and those written while the board runs, as an add-on's
//! installer does (`mdns.declared_runtime`, `/run/orion/mdns.d`): each `*.conf` file in the
//! one and then the other, in name order, of lines
//!
//! ```text
//! # The camera's web page.
//! alias camera
//! service _http._tcp 5800 path=/
//! ```
//!
//! `alias NAME` is a name the board also answers to, `NAME.local`: one DNS label, letters,
//! digits and `-`. Another board that answers for it keeps it (`alias.rs` in `orion-mdns`).
//! `service TYPE PORT [TXT...]` is a service announced under the board's own name, so it never
//! conflicts: its type `_name._tcp` or `_name._udp`, its port, and its TXT strings, each
//! `key=value`. A service the comm core announces itself is not declared again.
//!
//! A file is root's and written by no one else, as `offers.file` is. One that is not, or that
//! does not read, is skipped whole, said in the log and in `orion/state`, and the others are
//! still taken: the announcement is a way into the board, and is not given up for a file.

use std::path::Path;

/// What the files declare, and those skipped, with why.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Declared {
    pub(crate) aliases: Vec<String>,
    pub(crate) services: Vec<(String, u16, Vec<Vec<u8>>)>,
    pub(crate) skipped: Vec<String>,
}

/// The types the comm core announces itself.
const OWN: [&str; 3] = [orion_mdns::ORION, orion_mdns::SSH, orion_mdns::SFTP];

/// Whether `name` is one DNS label a host may have.
pub(super) fn label(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

/// Whether `kind` is a service type: `_name._tcp` or `_name._udp`, the name at most 15 bytes
/// (RFC 6763 §7).
fn kind(kind: &str) -> bool {
    let Some((name, proto)) = kind.split_once('.') else {
        return false;
    };
    let name = name.strip_prefix('_').unwrap_or_default();
    (proto == "_tcp" || proto == "_udp")
        && (1..=15).contains(&name.len())
        && label(&name.to_ascii_lowercase())
}

/// Why a line does not read: the word it is about, and what is wrong with it.
type Bad<'a> = (&'a str, &'static str);

/// One line, into `aliases` and `services`.
fn line<'a>(line: &'a str, into: &mut Declared) -> Result<(), Bad<'a>> {
    let mut words = line.split_whitespace();
    match words.next() {
        Some("alias") => {
            let (Some(name), None) = (words.next(), words.next()) else {
                return Err((line, "expected `alias NAME`"));
            };
            if !label(name) {
                return Err((
                    name,
                    "not a name: 1 to 63 of a-z, 0-9 and `-`, not at either end",
                ));
            }
            into.aliases.push(name.to_owned());
        }
        Some("service") => {
            let (Some(service), Some(port)) = (words.next(), words.next()) else {
                return Err((line, "expected `service TYPE PORT [TXT...]`"));
            };
            if !kind(service) {
                return Err((service, "not `_name._tcp` or `_name._udp`"));
            }
            if OWN.contains(&service) {
                return Err((service, "announced by the comm core itself"));
            }
            let number = match port.parse::<u16>() {
                Ok(number) if number != 0 => number,
                _ => return Err((port, "not a port")),
            };
            let mut txt = Vec::new();
            for string in words {
                if string.len() > 255 || !string.contains('=') {
                    return Err((string, "not `key=value` of 255 bytes at most"));
                }
                txt.push(string.as_bytes().to_vec());
            }
            into.services.push((service.to_owned(), number, txt));
        }
        Some(other) => return Err((other, "not `alias` or `service`")),
        None => {}
    }
    Ok(())
}

/// One file's lines: all of them, or none if one does not read.
fn parse(text: &str, into: &mut Declared) -> Result<(), String> {
    let mut file = Declared::default();
    for (at, each) in text.lines().enumerate() {
        let each = each.trim();
        if each.starts_with('#') {
            continue;
        }
        line(each, &mut file).map_err(|(word, why)| format!("line {}, {word:?}: {why}", at + 1))?;
    }
    into.aliases.append(&mut file.aliases);
    into.services.append(&mut file.services);
    Ok(())
}

/// What the files in each of `dirs` declare, in turn. Each must be `owner`'s.
pub(crate) fn read_all(dirs: &[&Path], owner: u32) -> Declared {
    let mut all = Declared::default();
    for dir in dirs {
        let mut one = read(dir, owner);
        all.aliases.append(&mut one.aliases);
        all.services.append(&mut one.services);
        all.skipped.append(&mut one.skipped);
    }
    let mut seen = Vec::new();
    all.aliases.retain(|alias| {
        let new = !seen.contains(alias);
        seen.push(alias.clone());
        new
    });
    all
}

impl Declared {
    /// The services, as the responder announces them: on every interface.
    pub(crate) fn announced(&self) -> Vec<orion_mdns::Service> {
        self.services
            .iter()
            .map(|(kind, port, txt)| orion_mdns::Service {
                kind: kind.clone().into(),
                port: *port,
                txt: txt.clone(),
                reach: orion_mdns::Reach::everywhere(),
            })
            .collect()
    }
}

/// What the files in `dir` declare; nothing if there is no `dir`. Each must be `owner`'s
/// (root's; another for tests).
pub(crate) fn read(dir: &Path, owner: u32) -> Declared {
    use std::os::unix::fs::MetadataExt as _;
    let mut declared = Declared::default();
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return declared,
        Err(error) => {
            declared.skipped.push(format!("{}: {error}", dir.display()));
            return declared;
        }
    };
    // In name order, each put in its place: a few files, and no sort brought in for them.
    let mut names: Vec<String> = Vec::new();
    for name in entries.filter_map(|entry| entry.ok()?.file_name().into_string().ok()) {
        if name.ends_with(".conf") {
            let at = names.binary_search(&name).unwrap_or_else(|at| at);
            names.insert(at, name);
        }
    }
    for name in names {
        let file = dir.join(name);
        let taken = std::fs::metadata(&file)
            .map_err(|error| error.to_string())
            .and_then(|meta| {
                if meta.uid() != owner {
                    Err(format!("it is user {}'s, not root's", meta.uid()))
                } else if meta.mode() & 0o022 != 0 {
                    Err(format!(
                        "it may be written by others than root (mode {:o})",
                        meta.mode() & 0o777
                    ))
                } else {
                    std::fs::read_to_string(&file).map_err(|error| error.to_string())
                }
            })
            .and_then(|text| parse(&text, &mut declared));
        if let Err(why) = taken {
            declared
                .skipped
                .push(format!("{}: {why}; skipped", file.display()));
        }
    }
    declared.aliases.dedup();
    declared
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(text: &str) -> Result<Declared, String> {
        let mut declared = Declared::default();
        parse(text, &mut declared).map(|()| declared)
    }

    #[test]
    fn aliases_and_services_are_read_and_bad_lines_say_where() {
        let declared =
            parsed("# a comment\n\nalias camera\nservice _http._tcp 5800 path=/\n").expect("read");
        assert_eq!(declared.aliases, ["camera"]);
        assert_eq!(
            declared.services,
            [("_http._tcp".to_owned(), 5800, vec![b"path=/".to_vec()])]
        );
        for (bad, says) in [
            ("alias Camera", "line 1, \"Camera\": not a name"),
            ("alias -cam", "not a name"),
            ("alias a b", "expected `alias NAME`"),
            ("service http 80", "not `_name._tcp`"),
            (
                "service _orion._tcp 80",
                "announced by the comm core itself",
            ),
            ("service _http._tcp 0", "not a port"),
            ("service _http._tcp 80 novalue", "not `key=value`"),
            ("\nname x", "line 2, \"name\": not `alias` or `service`"),
        ] {
            let why = parsed(bad).expect_err(bad);
            assert!(why.contains(says), "{bad}: {why}");
        }
    }

    #[test]
    fn a_file_not_roots_or_open_to_others_or_unread_is_skipped_and_the_rest_taken() {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        let dir = orion_scratch::Scratch::new("declared");
        let at = dir.path();
        assert_eq!(read(&at.join("none"), 0), Declared::default());
        std::fs::write(at.join("a.conf"), "alias camera\n").expect("a");
        std::fs::write(at.join("b.conf"), "alias bad name\nalias kept\n").expect("b");
        std::fs::write(at.join("c.conf"), "alias open\n").expect("c");
        std::fs::write(at.join("d.txt"), "alias ignored\n").expect("d");
        std::fs::set_permissions(at.join("c.conf"), std::fs::Permissions::from_mode(0o666))
            .expect("chmod");
        let me = std::fs::metadata(at.join("a.conf")).expect("a").uid();
        let declared = read(at, me);
        assert_eq!(declared.aliases, ["camera"]);
        assert_eq!(declared.skipped.len(), 2, "{:?}", declared.skipped);
        assert!(
            declared.skipped[0]
                .contains("b.conf: line 1, \"alias bad name\": expected `alias NAME`; skipped")
        );
        assert!(declared.skipped[1].contains("c.conf: it may be written by others than root"));
        // Not root's: none of it taken.
        let other = read(at, me + 1);
        assert!(other.aliases.is_empty());
        assert!(other.skipped[0].contains(&format!("it is user {me}'s, not root's")));
    }
}
