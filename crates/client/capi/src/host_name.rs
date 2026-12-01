//! The board's host name from C: `orion_host_name` asks it, `orion_set_host_name` sets it or
//! sets it back. Both answer as `Orion::host_name` and `Orion::set_host_name` do, into a
//! buffer the caller gives: nothing here allocates.

use std::ffi::c_char;
use std::ptr::copy_nonoverlapping;

use orion::node::HostNameNow;
use orion::{ClientError, Error};

use crate::{
    Failed, ORION_E_BUFFER, ORION_E_VERSION, ORION_OK, OrionHandle, argument, guarded, text,
};

/// The host name, as C receives it: each a NUL-terminated string in the caller's buffer.
#[repr(C)]
#[derive(Debug)]
pub struct OrionHostName {
    /// The host name now: the kernel's, and `<name>.local`.
    pub name: *const c_char,
    /// The name the board had from its image, still answered as `<default>.local`.
    pub default_name: *const c_char,
    /// What was not done, in words; empty when all was.
    pub said: *const c_char,
}

/// A board below the call's level is told apart from a refusal: nothing was sent.
fn answered(result: Result<HostNameNow, Error>) -> Result<HostNameNow, Failed> {
    result.map_err(|error| match error {
        Error::Client(ClientError::Level { .. }) => Failed(ORION_E_VERSION, error.to_string()),
        error => error.into(),
    })
}

/// Writes `now` into `buffer` and points `out` at it.
///
/// # Safety
///
/// `out` points to space for one `OrionHostName`, and `buffer` to `capacity` writable bytes.
unsafe fn fill(
    now: &HostNameNow,
    out: *mut OrionHostName,
    buffer: *mut c_char,
    capacity: usize,
) -> Result<i32, Failed> {
    let parts = [now.name.as_str(), now.default.as_str(), now.said.as_str()];
    let needed: usize = parts.iter().map(|part| part.len() + 1).sum();
    if needed > capacity {
        return Err(Failed(
            ORION_E_BUFFER,
            format!("the host name needs a buffer of {needed} bytes; this one has {capacity}"),
        ));
    }
    let mut at = 0;
    let mut put = |part: &str| {
        // SAFETY: `at + part.len() + 1 <= needed <= capacity`, inside the caller's buffer.
        unsafe {
            let start = buffer.add(at);
            copy_nonoverlapping(part.as_ptr(), start.cast::<u8>(), part.len());
            start.add(part.len()).write(0);
            at += part.len() + 1;
            start.cast_const()
        }
    };
    let filled = OrionHostName {
        name: put(parts[0]),
        default_name: put(parts[1]),
        said: put(parts[2]),
    };
    // SAFETY: the caller promises room for one `OrionHostName` at `out`, checked not null.
    unsafe { out.write(filled) };
    Ok(ORION_OK)
}

/// The arguments every call here checks before anything is sent.
///
/// # Safety
///
/// As for [`orion_host_name`].
unsafe fn checked<'a>(
    orion: *const OrionHandle,
    out: *mut OrionHostName,
    buffer: *mut c_char,
) -> Result<&'a OrionHandle, Failed> {
    // SAFETY: null, or a live handle as the caller promises.
    let handle = unsafe { orion.as_ref() }.ok_or_else(|| argument("orion is null"))?;
    if out.is_null() {
        return Err(argument("out is null"));
    }
    if buffer.is_null() {
        return Err(argument("buffer is null"));
    }
    Ok(handle)
}

/// The board's host name, the one it had from its image, and what was not done, changing
/// nothing.
///
/// # Safety
///
/// `orion` is null or a live handle; `out` is null or points to space for one
/// `OrionHostName`; `buffer` is null or points to `capacity` writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_host_name(
    orion: *mut OrionHandle,
    out: *mut OrionHostName,
    buffer: *mut c_char,
    capacity: usize,
) -> i32 {
    guarded(|| {
        // SAFETY: as the caller promises.
        let handle = unsafe { checked(orion, out, buffer) }?;
        let now = answered(handle.orion.host_name())?;
        // SAFETY: checked not null; the caller promises the room.
        unsafe { fill(&now, out, buffer, capacity) }
    })
}

/// Gives the board the host name `name`, or the one it had from its image for null or "".
///
/// # Safety
///
/// As for [`orion_host_name`], and `name` is null or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_set_host_name(
    orion: *mut OrionHandle,
    name: *const c_char,
    out: *mut OrionHostName,
    buffer: *mut c_char,
    capacity: usize,
) -> i32 {
    guarded(|| {
        // SAFETY: as the caller promises.
        let handle = unsafe { checked(orion, out, buffer) }?;
        let name = if name.is_null() {
            None
        } else {
            // SAFETY: not null, and the caller promises a NUL-terminated string.
            Some(unsafe { text(name, "name") }?).filter(|name| !name.is_empty())
        };
        let now = answered(handle.orion.set_host_name(name))?;
        // SAFETY: checked not null; the caller promises the room.
        unsafe { fill(&now, out, buffer, capacity) }
    })
}
