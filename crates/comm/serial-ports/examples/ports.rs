//! The candidate ports on this computer, and what each answers.
//!
//! `cargo run -p orion-serial-ports --example ports [PATH...]`: with no paths, every USB serial
//! port of the CDC-ACM class. Each is listened to for three seconds and nothing is written to
//! it. A port another program has open is not opened.

use std::path::PathBuf;
use std::time::Duration;

fn main() {
    let named: Vec<PathBuf> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let ports: Vec<(PathBuf, String)> = if named.is_empty() {
        orion_serial_ports::list::usb_ports()
            .into_iter()
            .map(|port| {
                let usb = port.usb.map_or_else(String::new, |usb| {
                    format!(
                        "{:04x}:{:04x} {} {}",
                        usb.vid,
                        usb.pid,
                        usb.product.unwrap_or_default(),
                        usb.serial.unwrap_or_default()
                    )
                });
                (port.path, usb)
            })
            .collect()
    } else {
        named
            .into_iter()
            .map(|path| (path, String::new()))
            .collect()
    };
    if ports.is_empty() {
        println!("no USB serial ports of the CDC-ACM class");
        return;
    }
    let paths: Vec<PathBuf> = ports.iter().map(|(path, _)| path.clone()).collect();
    let busy = orion_serial_ports::list::open_elsewhere(&paths);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    for (path, usb) in ports {
        let said = if busy.contains(&path) {
            "not opened: another program has it open".to_owned()
        } else {
            #[cfg(any(unix, windows))]
            let answer = runtime.block_on(orion_serial_ports::ask(
                &path,
                115_200,
                Duration::from_secs(3),
            ));
            #[cfg(not(any(unix, windows)))]
            let answer: Result<String, String> = Err("no serial ports here".to_owned());
            match answer {
                Ok(device) => format!("a device: {device}"),
                Err(why) => format!("not a device: {why}"),
            }
        };
        println!("{}  {usb}\n    {said}", path.display());
    }
}
