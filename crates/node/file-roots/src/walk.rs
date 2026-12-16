//! Reading a root's directories: for a listing, and for the root's index.
//!
//! A directory is read from a descriptor opened beneath the root, and each directory under
//! it is opened beneath the one before with no link followed, so a link swapped in while a
//! root is walked leads nowhere.

use std::borrow::Cow;
use std::ffi::CStr;
use std::fmt::Write as _;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use orion_types::{Escaped, FileName};
use rustix::fs::{AtFlags, Dir, FileType, OFlags, statat};
use rustix::io::Errno;
use tracing::warn;

use crate::Root;
use crate::path::{self, OWN, PREFIX};

/// The most files an index lists. A root with more is listed, not indexed.
pub const MAX_INDEXED: usize = 65_536;

/// The deepest an index goes, in directories under the root.
pub const MAX_DEPTH: usize = 32;

/// What an entry of a directory is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    File,
    Dir,
    Link,
    Other,
}

impl Kind {
    pub(crate) const fn from_file_type(ft: FileType) -> Self {
        match ft {
            FileType::RegularFile => Self::File,
            FileType::Directory => Self::Dir,
            FileType::Symlink => Self::Link,
            _ => Self::Other,
        }
    }

    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Dir => "dir",
            Self::Link => "link",
            Self::Other => "other",
        }
    }
}

/// Returns `raw` as `&str` when every byte is carried verbatim by [`Escaped`], avoiding allocation.
pub(crate) fn plain_ascii(raw: &[u8]) -> Option<&str> {
    if raw
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':'))
    {
        std::str::from_utf8(raw).ok()
    } else {
        None
    }
}

/// Iterates every entry of `fd` except `.` and `..`, calling `each` with its name and `d_type`.
/// Stops early if `each` returns `false`. Shared by `files.list` and `walk::index` so only one
/// `Dir::read_from` loop is linked.
#[inline(never)]
pub(crate) fn read_names(
    fd: &OwnedFd,
    each: &mut dyn FnMut(&CStr, FileType) -> bool,
) -> Result<(), Errno> {
    let mut entries = Dir::read_from(fd)?;
    while let Some(entry) = entries.read() {
        let entry = entry?;
        let raw = entry.file_name();
        if matches!(raw.to_bytes(), b"." | b"..") {
            continue;
        }
        if !each(raw, entry.file_type()) {
            break;
        }
    }
    Ok(())
}

/// Opens the directory `name` (its bytes) in `dir` to read, following no link.
pub(crate) fn open_dir(dir: BorrowedFd<'_>, name: &[u8]) -> Result<OwnedFd, Errno> {
    rustix::fs::openat2(
        dir,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
        rustix::fs::ResolveFlags::BENEATH | rustix::fs::ResolveFlags::NO_SYMLINKS,
    )
}

struct Walk<'a> {
    root: &'a Root,
    /// `"{PREFIX}{}/".len()`, precomputed once.
    prefix_len: usize,
    body: String,
    count: usize,
    total: u64,
    /// Files whose names Orion does not carry, or that are too deep.
    left_out: usize,
    too_many: bool,
}

impl Walk<'_> {
    fn record_file(&mut self, at: &str, raw: &[u8], size: u64) {
        let name: Cow<'_, str> = match plain_ascii(raw) {
            Some(plain) => Cow::Borrowed(plain),
            None => Cow::Owned(Escaped(raw).to_string()),
        };
        if self.prefix_len + at.len() + name.len() > FileName::MAX {
            self.left_out += 1;
            return;
        }
        if self.count >= MAX_INDEXED {
            self.too_many = true;
            return;
        }
        self.count += 1;
        self.total += size;
        let _ = writeln!(
            self.body,
            "{PREFIX}{}/{at}{name} {size} user-data",
            self.root.name
        );
    }

    fn read_dir(
        &mut self,
        dir: &OwnedFd,
        at: &str,
        depth: usize,
        under: &mut Vec<Vec<u8>>,
    ) -> Result<(), Errno> {
        read_names(dir, &mut |raw_c, ft| {
            let raw = raw_c.to_bytes();
            if at.is_empty() && raw == OWN.as_bytes() {
                return true;
            }
            match ft {
                FileType::Directory => {
                    if depth < MAX_DEPTH {
                        under.push(raw.to_owned());
                    } else {
                        self.left_out += 1;
                    }
                }
                FileType::RegularFile => {
                    if let Ok(stat) = statat(dir, raw_c, AtFlags::SYMLINK_NOFOLLOW)
                        && FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
                    {
                        self.record_file(at, raw, stat.st_size as u64);
                    }
                }
                FileType::Unknown => {
                    if let Ok(stat) = statat(dir, raw_c, AtFlags::SYMLINK_NOFOLLOW) {
                        match FileType::from_raw_mode(stat.st_mode) {
                            FileType::RegularFile => self.record_file(at, raw, stat.st_size as u64),
                            FileType::Directory => {
                                if depth < MAX_DEPTH {
                                    under.push(raw.to_owned());
                                } else {
                                    self.left_out += 1;
                                }
                            }
                            _ => {}
                        }
                    }
                }
                // A link, a pipe, a socket, a device: not a file to fetch; skip without statat.
                _ => {}
            }
            !self.too_many
        })
    }

    fn dir(&mut self, dir: &OwnedFd, at: &str, depth: usize) {
        // The directories under it, by name: each is opened when it is walked, so no more
        // are open at once than the walk is deep.
        let mut under = Vec::new();
        if let Err(error) = self.read_dir(dir, at, depth, &mut under) {
            warn!(
                "{PREFIX}{}/{at} could not be read for its index: {error}",
                self.root.name
            );
        }
        for name in under {
            if self.too_many {
                return;
            }
            if let Ok(opened) = open_dir(dir.as_fd(), &name) {
                self.dir(&opened, &format!("{at}{}/", Escaped(&name)), depth + 1);
            }
        }
    }
}

/// The index of `root`: every file under it, its size as its bound, in the format of
/// `orion_files::index`. In the order its directories are read, a directory's own files
/// before those under it: not sorted, which an index does not ask for.
///
/// # Errors
///
/// The words a client is told: the root cannot be read, or it has too many files.
pub(crate) fn index(root: &Root) -> Result<Vec<u8>, String> {
    let fd = path::open_root(root)
        .and_then(|fd| path::beneath(&fd, "", OFlags::RDONLY | OFlags::DIRECTORY))
        .map_err(|error| format!("the root: {}", path::words(error)))?;
    let mut walk = Walk {
        root,
        prefix_len: PREFIX.len() + root.name.len() + 1,
        body: String::new(),
        count: 0,
        total: 0,
        left_out: 0,
        too_many: false,
    };
    walk.dir(&fd, "", 0);
    if walk.too_many {
        return Err(format!(
            "the root has more than {MAX_INDEXED} files, too many for one index: list it"
        ));
    }
    if walk.left_out != 0 {
        warn!(
            "the index of {PREFIX}{} leaves out {} files: their names are not ones Orion \
             carries, or they are more than {MAX_DEPTH} directories down",
            root.name, walk.left_out
        );
    }
    let header = format!("orion-index 1\ntotal {}\n", walk.total);
    let mut out = Vec::with_capacity(header.len() + walk.body.len());
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(walk.body.as_bytes());
    Ok(out)
}
