//! A serial port on Windows: a COM port, a thread in each blocking call (`ThreadedStream`).
//!
//! Untested on a Windows machine: built and linted for it by the gate, run on Linux only as
//! the threaded stream it rests on.

use std::io;
use std::time::Duration;

use crate::carrier::ByteStream;
use crate::serial::Serial;
use crate::threaded::ThreadedStream;

/// How long a read waits before it looks whether the port was let go.
const READ_WAKE: Duration = Duration::from_millis(100);

/// An open serial port.
#[derive(Debug)]
pub struct SerialPort(ThreadedStream);

impl SerialPort {
    /// Opens and configures the port: 8 data bits, no parity, one stop bit, no flow control,
    /// DTR raised (a USB serial device that waits for a terminal starts talking). A COM port
    /// is the opener's alone until it is closed.
    ///
    /// # Errors
    ///
    /// If the port can't be opened or does not take the settings.
    pub fn open(serial: &Serial) -> io::Result<Self> {
        let path = serial.path.to_string_lossy();
        let mut port = serialport::new(path.as_ref(), serial.baud)
            .timeout(READ_WAKE)
            .open_native()
            .map_err(io::Error::from)?;
        serialport::SerialPort::write_data_terminal_ready(&mut port, true)
            .map_err(io::Error::from)?;
        let writer = port.try_clone_native().map_err(io::Error::from)?;
        Ok(Self(ThreadedStream::new(&path, port, writer)?))
    }
}

impl ByteStream for SerialPort {
    async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf).await
    }

    async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes).await
    }
}
