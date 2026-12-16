//! A serial port on Unix: a terminal in raw mode, non-blocking, behind tokio's `AsyncFd`.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;

use rustix::fs::OFlags;
use rustix::termios::{
    ControlModes, InputModes, OptionalActions, QueueSelector, SpecialCodeIndex, ioctl_tiocexcl,
    ioctl_tiocnxcl, tcflush, tcgetattr, tcsetattr,
};
use tokio::net::unix::pipe;

use crate::carrier::ByteStream;
use crate::serial::Serial;

/// An open serial port.
#[derive(Debug)]
pub struct SerialPort {
    // Tokio's pipe ends are its safe way to wait on a descriptor that is not a socket; a
    // terminal is one, and each end is a duplicate of the one open port.
    rx: pipe::Receiver,
    tx: pipe::Sender,
    port: File,
}

impl SerialPort {
    /// Opens and configures the port. Must be called inside a Tokio runtime.
    ///
    /// # Errors
    ///
    /// If the device can't be opened or does not take the settings.
    pub fn open(serial: &Serial) -> io::Result<Self> {
        let flags = OFlags::NOCTTY | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(flags.bits() as i32)
            .open(&serial.path)?;
        let mut tio = tcgetattr(&file)?;
        tio.make_raw();
        tio.control_modes.remove(
            ControlModes::CSIZE
                | ControlModes::CSTOPB
                | ControlModes::PARENB
                | ControlModes::CRTSCTS,
        );
        tio.control_modes
            .insert(ControlModes::CS8 | ControlModes::CLOCAL | ControlModes::CREAD);
        tio.input_modes
            .remove(InputModes::IXON | InputModes::IXOFF | InputModes::IXANY);
        // One byte is enough to wake a read, so an empty non-blocking read says "would block"
        // and 0 can only mean hang-up.
        tio.special_codes[SpecialCodeIndex::VMIN] = 1;
        tio.special_codes[SpecialCodeIndex::VTIME] = 0;
        tio.set_speed(serial.baud).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported baud rate {}", serial.baud),
            )
        })?;
        tcsetattr(&file, OptionalActions::Now, &tio)?;
        let rx = pipe::Receiver::from_file_unchecked(file.try_clone()?)?;
        let tx = pipe::Sender::from_file_unchecked(file.try_clone()?)?;
        // Exclusive mode keeps other processes from opening the port meanwhile; applied after
        // cloning/wrapping so `SerialPort::drop` always runs `ioctl_tiocnxcl` on cleanup.
        let _ = ioctl_tiocexcl(&file);
        let _ = tcflush(&file, QueueSelector::IOFlush);
        Ok(Self { rx, tx, port: file })
    }
}

impl Drop for SerialPort {
    fn drop(&mut self) {
        // Exclusive mode stays on the tty after close (for a pty, while the other end is
        // open), so release it, or the port could not be opened again.
        let _ = ioctl_tiocnxcl(&self.port);
    }
}

impl ByteStream for SerialPort {
    async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            self.rx.readable().await?;
            match self.rx.try_read(buf) {
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                // A terminal whose other end is gone reads as an error, not as the end.
                Err(error)
                    if error.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) =>
                {
                    return Ok(0);
                }
                result => return result,
            }
        }
    }

    async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            self.tx.writable().await?;
            match self.tx.try_write(bytes) {
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                result => return result,
            }
        }
    }
}
