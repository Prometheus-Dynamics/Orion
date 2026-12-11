//! Linux's waits and writes under a transport: `poll` for room or for something to read,
//! `writev` and descriptor passing that finish a partial write, and a serial port opened raw.

use std::fs::{File, OpenOptions};
use std::hint::cold_path;
use std::io::{self, IoSlice, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::OFlags;
use rustix::termios::{ControlModes, InputModes, OptionalActions, QueueSelector, SpecialCodeIndex};
use shm_fdpass::SendError;

use super::SEND_WAIT;
use crate::error::ClientError;
use crate::fd::BorrowedFd as AnyBorrowedFd;

/// Writes all slices to a non-blocking descriptor with `writev`, waiting for room when full.
/// Coalesces length prefix, frame body, and optional MAC tag into one syscall / TCP segment.
pub(super) fn write_all_vectored<W: Write + AsFd>(
    mut to: W,
    mut slices: &mut [IoSlice<'_>],
) -> Result<(), ClientError> {
    while !slices.is_empty() {
        match to.write_vectored(slices) {
            Ok(0) => {
                cold_path();
                return Err(ClientError::Lost);
            }
            Ok(wrote) => IoSlice::advance_slices(&mut slices, wrote),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if !wait_for(to.as_fd(), PollFlags::OUT, SEND_WAIT)? {
                    return Err(ClientError::Lost);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Sends `parts` (up to `shm_fdpass::MAX_PARTS`) with optional `fds` over a non-blocking Unix
/// socket, finishing any partial write cleanly with `writev` so bursts of 64 KiB+ frames never
/// tear down the session.
pub(super) fn send_unix_parts(
    stream: &UnixStream,
    parts: &[&[u8]],
    fds: &[AnyBorrowedFd<'_>],
) -> Result<(), ClientError> {
    let sent = loop {
        match shm_fdpass::send(stream.as_fd(), parts, fds, true) {
            Ok(()) => return Ok(()),
            // The comm core has not read what it was sent: wait for room.
            Err(SendError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                if !wait_for(stream.as_fd(), PollFlags::OUT, SEND_WAIT)? {
                    return Err(ClientError::Lost);
                }
            }
            Err(SendError::Io(error)) => return Err(error.into()),
            // The session has measured the frame against its limit: what is left is more
            // descriptors or parts than one frame carries.
            Err(SendError::TooLarge) => {
                return Err(ClientError::Protocol(
                    "more descriptors than one frame carries (16)",
                ));
            }
            Err(SendError::ShortWrite { sent, .. }) => break sent,
        }
    };
    let total: usize = parts.iter().map(|p| p.len()).sum();
    let header = (total as u32).to_le_bytes();
    let mut iov = [IoSlice::new(&[]); shm_fdpass::MAX_PARTS + 1];
    iov[0] = IoSlice::new(&header);
    for (slot, part) in iov[1..].iter_mut().zip(parts) {
        *slot = IoSlice::new(part);
    }
    let mut slices = &mut iov[..=parts.len()];
    IoSlice::advance_slices(&mut slices, sent);
    write_all_vectored(stream, slices)
}

/// Waits until `fd` can be read, or `wait` has passed. `true` if it can.
pub(crate) fn readable(fd: BorrowedFd<'_>, wait: Duration) -> io::Result<bool> {
    wait_for(fd, PollFlags::IN, wait)
}

fn wait_for(fd: BorrowedFd<'_>, flags: PollFlags, wait: Duration) -> io::Result<bool> {
    let deadline = Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let timeout = Timespec {
            tv_sec: left.as_secs() as i64,
            tv_nsec: i64::from(left.subsec_nanos()),
        };
        let mut fds = [PollFd::from_borrowed_fd(fd, flags)];
        match poll(&mut fds, Some(&timeout)) {
            Ok(ready) => return Ok(ready > 0),
            Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
    }
}

pub(super) fn open_serial(path: &Path, baud: u32) -> io::Result<File> {
    let flags = OFlags::NOCTTY | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(flags.bits() as i32)
        .open(path)?;
    let mut tio = rustix::termios::tcgetattr(&file)?;
    tio.make_raw();
    tio.control_modes.remove(
        ControlModes::CSIZE | ControlModes::CSTOPB | ControlModes::PARENB | ControlModes::CRTSCTS,
    );
    tio.control_modes
        .insert(ControlModes::CS8 | ControlModes::CLOCAL | ControlModes::CREAD);
    tio.input_modes
        .remove(InputModes::IXON | InputModes::IXOFF | InputModes::IXANY);
    tio.special_codes[SpecialCodeIndex::VMIN] = 1;
    tio.special_codes[SpecialCodeIndex::VTIME] = 0;
    tio.set_speed(baud).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported baud rate {baud}"),
        )
    })?;
    rustix::termios::tcsetattr(&file, OptionalActions::Now, &tio)?;
    let _ = rustix::termios::tcflush(&file, QueueSelector::IOFlush);
    Ok(file)
}
