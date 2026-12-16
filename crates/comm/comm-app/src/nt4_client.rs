//! The NT4 gateway as a client of a server somewhere else (`nt4.server`), and that server's
//! clock told to the time sync, which says it in `orion.time`.

use std::cell::RefCell;
use std::rc::Rc;

use orion_broker::Topics;
use orion_nt4_client_gateway::{ClientGateway, FarClock, Nt4ClientConfig};

use crate::error::{StartError, failed};

/// Where the server's clock is told: the time sync's, when there is one.
#[cfg(feature = "time")]
pub(crate) type Told = orion_time::FarClock;

/// No time sync built: nowhere.
#[cfg(not(feature = "time"))]
#[derive(Clone, Debug)]
pub(crate) enum Told {}

/// Starts the gateway, telling `far` the server's clock each time it is measured anew, and
/// that it is gone when the server is lost.
pub(crate) fn start(
    topics: &Rc<RefCell<Topics>>,
    config: Nt4ClientConfig,
    far: Option<Told>,
) -> Result<ClientGateway, StartError> {
    let server = format!("nt4.server {}:{}", config.host, config.port);
    let host = config.host.clone();
    set_host(&far, Some(host));
    let gateway = idle(topics, far);
    gateway
        .reconfigure(config)
        .map_err(|error| failed(server, error))?;
    Ok(gateway)
}

/// An idle client gateway (no connection yet), ready to be activated live at runtime.
pub(crate) fn idle(topics: &Rc<RefCell<Topics>>, far: Option<Told>) -> ClientGateway {
    let told = move |clock: Option<FarClock>| {
        #[cfg(feature = "time")]
        if let Some(far) = &far {
            far.set(clock.map(|clock| (clock.offset_us, clock.rtt_us)));
        }
        let _ = (&far, clock);
    };
    ClientGateway::idle(topics, told)
}

/// Updates the host used by the `nt4` NTP source in `orion-time` when `nt4.server` changes.
pub(crate) fn set_host(far: &Option<Told>, host: Option<String>) {
    #[cfg(feature = "time")]
    if let Some(far) = far {
        // Discovery chooses an NT4 peer only. Do not change the board's clock source
        // based on an announcement or pass a selector to the system name resolver.
        far.set_host(host.map(|host| {
            orion_nt4_client_gateway::team_address(&host).map_or(host, |ip| format!("{ip}:123"))
        }));
    }
    #[cfg(not(feature = "time"))]
    let _ = (far, host);
}
