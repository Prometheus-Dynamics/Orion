//! The links a board is reached over besides its socket and the network: serial ports, sealed
//! serial listeners, USB and CAN buses, each a carrier the comm core serves, with its state
//! said as a status topic when there are status topics, or in the log.

use orion_keys::SharedKeys;
use orion_server::Comm;
use tokio::task::JoinHandle;

use crate::carriers::{Carriers, Tasks};
use crate::{CommSettings, StartError};

/// Opens each link the settings name, served as `serve` serves a carrier, and says each in
/// `parts`.
pub(crate) fn open(
    settings: &CommSettings,
    #[cfg_attr(not(feature = "link-usb"), allow(unused_variables))] comm: &Comm,
    #[cfg_attr(not(feature = "link-serial"), allow(unused_variables))] keys: &SharedKeys,
    #[cfg(feature = "self-status")] status: &orion_self_status::SelfStatus,
    tasks: &mut Tasks,
    parts: &mut Vec<&'static str>,
    serve: &dyn Fn(&mut Vec<JoinHandle<()>>, Carriers),
) -> Result<(), StartError> {
    // Where a link says how it is doing: a topic when there are status topics.
    let link_state = |name: &str| -> Result<LinkState, StartError> {
        #[cfg(feature = "self-status")]
        return status
            .part(&format!("link.{name}"))
            .map(LinkState::Topic)
            .map_err(|error| crate::error::failed(format!("link {name}"), error));
        #[cfg(not(feature = "self-status"))]
        {
            let _ = name;
            Ok(LinkState::Log)
        }
    };
    #[cfg(feature = "link-serial")]
    for link in &settings.serial_links {
        parts.push("serial link");
        let carrier = orion_link_serial::StreamCarrier::new(link.name.clone(), link.serial.clone())
            .signed(keys.clone())
            .reporting(link_state(link.name.as_str())?);
        serve(tasks, Carriers::Serial(carrier));
    }
    #[cfg(feature = "link-sealed")]
    for link in &settings.sealed_links {
        parts.push("sealed link");
        let listener = orion_link_serial::sealed::SealedListener::bind(
            link.listen,
            settings.config.node_name.as_str(),
            keys.clone(),
        )
        .map_err(|error| crate::error::failed(format!("links.sealed {}", link.listen), error))?;
        let carrier = orion_link_serial::StreamCarrier::new(link.name.clone(), listener)
            .reporting(link_state(link.name.as_str())?);
        serve(tasks, Carriers::Sealed(carrier));
    }
    #[cfg(feature = "link-usb")]
    if !settings.usb_links.is_empty() {
        let links = orion_link_usb::UsbLinks::new();
        comm.add_service(links.service());
        for name in &settings.usb_links {
            parts.push("usb link");
            let device = name
                .parse()
                .map_err(|error| crate::error::failed(format!("links.usb {name}"), error))?;
            let carrier = orion_link_serial::StreamCarrier::new(device, links.link(name))
                .signed(keys.clone())
                .reporting(link_state(name)?);
            serve(tasks, Carriers::Usb(carrier));
        }
    }
    #[cfg(feature = "link-can")]
    for bus in &settings.can_links {
        parts.push("can bus");
        let open = orion_link_can::SocketCanBus {
            interface: bus.interface.clone(),
            fd: bus.fd,
        };
        let carrier = orion_link_can::CanCarrier::new(bus, open)
            .map_err(|error| crate::error::failed("links.can", error))?
            .reporting(link_state(&bus.name)?);
        serve(tasks, Carriers::Can(carrier));
    }
    Ok(())
}

/// Where a link's state goes.
enum LinkState {
    #[cfg(feature = "self-status")]
    Topic(orion_self_status::Part),
    #[cfg(not(feature = "self-status"))]
    Log,
}

impl orion_supervise::Report for LinkState {
    fn report(&mut self, status: &orion_supervise::Status) {
        match self {
            #[cfg(feature = "self-status")]
            Self::Topic(part) => part.report(status),
            #[cfg(not(feature = "self-status"))]
            Self::Log => tracing::debug!(?status, "link state"),
        }
    }
}
