//! File-descriptor passing on Linux, and zero-sized placeholders elsewhere.

#[cfg(target_os = "linux")]
pub use std::os::fd::OwnedFd;

#[cfg(target_os = "linux")]
pub use shm_fdpass::FdSet;

/// Placeholder on platforms without Linux descriptor passing.
#[cfg(not(target_os = "linux"))]
#[derive(Debug)]
pub struct OwnedFd {
    _private: (),
}

#[cfg(not(target_os = "linux"))]
impl OwnedFd {
    /// Descriptor passing is not supported on non-Linux platforms.
    ///
    /// # Errors
    ///
    /// Always returns [`std::io::ErrorKind::Unsupported`].
    pub fn try_clone(&self) -> std::io::Result<Self> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "descriptor passing is not supported on this platform",
        ))
    }
}

/// Empty descriptor set on platforms without Linux descriptor passing.
#[cfg(not(target_os = "linux"))]
#[derive(Debug, Default)]
pub struct FdSet {
    _private: (),
}

#[cfg(not(target_os = "linux"))]
impl FdSet {
    /// Always zero on non-Linux platforms.
    #[must_use]
    pub const fn len(&self) -> usize {
        0
    }

    /// Always true on non-Linux platforms.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        true
    }

    /// Drops the placeholder descriptor.
    pub fn push(&mut self, _fd: OwnedFd) {}

    /// Always `None` on non-Linux platforms.
    pub fn take(&mut self, _index: usize) -> Option<OwnedFd> {
        None
    }
}
