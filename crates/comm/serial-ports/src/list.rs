//! Which ports are candidates: the USB serial ports of the CDC-ACM class, as each system
//! names them. Nothing is opened to find them.
//!
//! - Linux: `/sys/class/tty/*` whose driver is `cdc_acm` (`/dev/ttyACM*`).
//! - macOS: the ports the system's CDC-ACM driver names `/dev/cu.usbmodem*`.
//! - Windows: every USB COM port. Windows does not say a port's class to the serial-port
//!   crate, so each is listened to; a COM port is its opener's alone, and one another program
//!   holds is not opened.
//!
//! A USB-to-UART bridge (`ttyUSB`, `cu.usbserial`) is a class of its own and not a candidate:
//! name such a port with [`crate::PortSource::Listed`].

use std::path::PathBuf;

/// What a port's USB device says of itself, where the system tells.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsbIds {
    /// Vendor id.
    pub vid: u16,
    /// Product id.
    pub pid: u16,
    /// Its serial number, if it has one.
    pub serial: Option<String>,
    /// Its product string, if it has one.
    pub product: Option<String>,
}

/// A port that may have a device on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    /// The port: `/dev/ttyACM0`, `/dev/cu.usbmodem1101`, `COM5`.
    pub path: PathBuf,
    /// Its USB device, where known.
    pub usb: Option<UsbIds>,
}

/// The candidate ports on this computer now.
#[must_use]
pub fn usb_ports() -> Vec<Candidate> {
    #[cfg(target_os = "linux")]
    return usb_ports_in(std::path::Path::new("/sys/class/tty"));
    #[cfg(any(target_os = "macos", windows))]
    return from_serialport();
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    Vec::new()
}

/// The CDC-ACM ports under `class_tty`, a `/sys/class/tty` (another root in tests).
#[cfg(target_os = "linux")]
#[must_use]
pub fn usb_ports_in(class_tty: &std::path::Path) -> Vec<Candidate> {
    let Ok(entries) = std::fs::read_dir(class_tty) else {
        return Vec::new();
    };
    let mut found: Vec<Candidate> = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let device = entry.path().join("device");
            let driver = std::fs::read_link(device.join("driver")).ok()?;
            if driver.file_name()? != "cdc_acm" {
                return None;
            }
            // `device` is the USB interface; its parent is the USB device.
            let usb = std::fs::canonicalize(&device)
                .ok()
                .and_then(|interface| interface.parent().map(std::path::Path::to_path_buf))
                .and_then(|usb| {
                    let read = |name: &str| {
                        std::fs::read_to_string(usb.join(name))
                            .ok()
                            .map(|text| text.trim().to_owned())
                            .filter(|text| !text.is_empty())
                    };
                    let hex =
                        |name: &str| read(name).and_then(|t| u16::from_str_radix(&t, 16).ok());
                    Some(UsbIds {
                        vid: hex("idVendor")?,
                        pid: hex("idProduct")?,
                        serial: read("serial"),
                        product: read("product"),
                    })
                });
            Some(Candidate {
                path: PathBuf::from("/dev").join(entry.file_name()),
                usb,
            })
        })
        .collect();
    found.sort_by(|a, b| a.path.cmp(&b.path));
    found
}

#[cfg(any(target_os = "macos", windows))]
fn from_serialport() -> Vec<Candidate> {
    let Ok(ports) = serialport::available_ports() else {
        return Vec::new();
    };
    let mut found: Vec<Candidate> = ports
        .into_iter()
        .filter_map(|port| {
            let serialport::SerialPortType::UsbPort(info) = port.port_type else {
                return None;
            };
            if cfg!(target_os = "macos") && !port.port_name.starts_with("/dev/cu.usbmodem") {
                return None;
            }
            Some(Candidate {
                path: PathBuf::from(port.port_name),
                usb: Some(UsbIds {
                    vid: info.vid,
                    pid: info.pid,
                    serial: info.serial_number,
                    product: info.product,
                }),
            })
        })
        .collect();
    found.sort_by(|a, b| a.path.cmp(&b.path));
    found.dedup_by(|a, b| a.path == b.path);
    found
}

/// Which of `paths` another process has open now. Linux only, by `/proc`; elsewhere none
/// (a Windows COM port is its opener's alone, so opening it says).
#[must_use]
pub fn open_elsewhere(paths: &[PathBuf]) -> Vec<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        let mut open = Vec::new();
        if paths.is_empty() {
            return open;
        }
        let unique = paths
            .iter()
            .enumerate()
            .filter(|(i, path)| !paths[..*i].contains(*path))
            .count();
        let me = std::process::id().to_string();
        let Ok(processes) = std::fs::read_dir("/proc") else {
            return open;
        };
        for process in processes.filter_map(Result::ok) {
            if open.len() == unique {
                break;
            }
            let name = process.file_name();
            let Some(name) = name.to_str() else { continue };
            if name == me || !name.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            // Another user's descriptors can't be read: such a holder is not seen.
            let Ok(fds) = std::fs::read_dir(process.path().join("fd")) else {
                continue;
            };
            for fd in fds.filter_map(Result::ok) {
                if let Ok(target) = std::fs::read_link(fd.path())
                    && paths.contains(&target)
                    && !open.contains(&target)
                {
                    open.push(target);
                    if open.len() == unique {
                        break;
                    }
                }
            }
        }
        open
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = paths;
        Vec::new()
    }
}
