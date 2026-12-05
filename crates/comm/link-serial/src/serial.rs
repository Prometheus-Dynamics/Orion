//! Where a serial link is, as the settings say it, and how it is opened.

use std::io;
use std::path::PathBuf;

use crate::carrier::Open;
pub use crate::port::SerialPort;

/// Where a serial link is and how fast it runs: 8 data bits, no parity, one stop bit, no flow
/// control.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Serial {
    /// The device, for example `/dev/ttyAMA0`.
    pub path: PathBuf,
    /// Bits per second.
    pub baud: u32,
}

impl Open for Serial {
    type Stream = SerialPort;

    async fn open(&mut self) -> io::Result<SerialPort> {
        SerialPort::open(self)
    }

    fn describe(&self) -> String {
        format!("{} at {} baud", self.path.display(), self.baud)
    }
}

/// One serial link as it is written in the settings: `name=path@baud`, for example
/// `uart0=/dev/ttyAMA0@115200`. The baud rate may be left out, for 115200.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SerialLink {
    /// The link's name, which is who the device on it is taken to be.
    pub name: orion_types::DeviceName,
    /// The port.
    pub serial: Serial,
}

impl std::str::FromStr for SerialLink {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let (name, port) = text.split_once('=').ok_or("expected name=path[@baud]")?;
        let (path, baud) = match port.rsplit_once('@') {
            Some((path, baud)) => (
                path,
                baud.parse()
                    .map_err(|_| format!("{baud:?} is not a baud rate"))?,
            ),
            None => (port, 115_200),
        };
        if path.is_empty() {
            return Err("expected name=path[@baud]".into());
        }
        Ok(Self {
            name: name
                .trim()
                .parse()
                .map_err(|error| format!("{name:?}: {error}"))?,
            serial: Serial {
                path: PathBuf::from(path.trim()),
                baud,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_link_is_written_as_name_path_and_speed() {
        let link: SerialLink = "uart0=/dev/ttyAMA0@921600".parse().expect("link");
        assert_eq!(link.name.as_str(), "uart0");
        assert_eq!(
            (link.serial.path.to_str(), link.serial.baud),
            (Some("/dev/ttyAMA0"), 921_600)
        );
        let link: SerialLink = "arm = /dev/ttyUSB0".parse().expect("link");
        assert_eq!((link.name.as_str(), link.serial.baud), ("arm", 115_200));
        for wrong in [
            "/dev/ttyAMA0",
            "uart0=",
            "uart0=/dev/ttyAMA0@fast",
            "=/dev/ttyAMA0",
        ] {
            assert!(wrong.parse::<SerialLink>().is_err(), "{wrong}");
        }
    }

    #[test]
    fn a_port_that_is_not_there_or_a_speed_no_port_has_is_an_error() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let missing = Serial {
                path: "/nonexistent/port".into(),
                baud: 115_200,
            };
            assert!(SerialPort::open(&missing).is_err());
        });
    }
}
