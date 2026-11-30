//! The network way in: one listener on `peer.listen`, or one kept to each interface
//! `peer.interface` names, at that address. Each opens on its own: one whose interface is not
//! there yet, or never comes, holds up neither the others nor the comm core, and is said once,
//! by its name, and tried again. At `0.0.0.0` each has one beside it at `[::]`, the same port,
//! for a host that hears the board only at its link-local IPv6 address. Each says in
//! `orion/state` what it is doing: `network: eth0 open on 0.0.0.0:9200`, or
//! `network: usb0 waiting (No such device ...)`.

use std::net::SocketAddr;

use orion_server::Comm;
use orion_tcp::{Listen, TcpCarrier, TcpOptions, Watched};

use crate::carriers::{Carriers, Tasks};
use crate::error::{StartError, failed};
use crate::later::Later;
use crate::settings::CommSettings;

/// Opens the network way in, if `peer.listen` says where, and returns the address to announce:
/// the first listener's, or the address as it was given while none is open yet.
pub(crate) fn open(
    settings: &CommSettings,
    options: &TcpOptions,
    comm: &Comm,
    tasks: &mut Tasks,
    later: &Later,
) -> Result<Option<SocketAddr>, StartError> {
    let Some(addr) = settings.config.peer_listen else {
        return Ok(None);
    };
    let interfaces: Vec<Option<String>> = if settings.peer_interfaces.is_empty() {
        vec![None]
    } else {
        settings.peer_interfaces.iter().cloned().map(Some).collect()
    };
    let retry = settings.listen_retry;
    let mut announced = None;
    for interface in interfaces {
        let listen = Listen {
            addr,
            interface: interface.clone(),
        };
        let opened = way_in(listen.clone(), options, comm, tasks, later, retry)
            .map_err(|error| failed(format!("peer.listen {listen}"), error))?;
        announced = announced.or(opened);
        // Beside `0.0.0.0`, `[::]` at the port it got: a board whose only address is its
        // link-local IPv6 one is reached there.
        let port = opened.map_or(addr.port(), |at| at.port());
        let Some(beside) = orion_server::beside_on_ipv6(addr, port) else {
            continue;
        };
        let listen = Listen {
            addr: beside,
            interface,
        };
        match way_in(listen.clone(), options, comm, tasks, later, retry) {
            Ok(_) => {}
            Err(error) if orion_server::no_ipv6(&error) => {
                tracing::info!("network: no IPv6 on this machine: {listen} left out");
            }
            Err(error) => return Err(failed(format!("peer.listen {listen}"), error)),
        }
    }
    // Announced at the address it was given while none is open yet.
    Ok(announced.or(Some(addr)))
}

/// One listener, as `listen` says, serving `comm`: open now, or tried again in a task of its
/// own when it cannot open yet. Where it is open, if it is, and its line in `orion/state`.
fn way_in(
    listen: Listen,
    options: &TcpOptions,
    comm: &Comm,
    tasks: &mut Tasks,
    later: &Later,
    retry: orion_tcp::Retry,
) -> std::io::Result<Option<SocketAddr>> {
    let watched = Watched::default();
    let opened = match TcpCarrier::listen(&listen, options.clone(), retry) {
        Ok(carrier) => {
            let carrier = carrier.watch(&watched);
            let at = carrier.local_addr().ok();
            let comm = comm.clone();
            tasks.push(tokio::task::spawn_local(async move {
                comm.serve(Carriers::Tcp(carrier)).await;
            }));
            at
        }
        // A way in that cannot open yet is not a comm core that cannot start: it tries
        // again, and the rest runs meanwhile.
        Err(error) if orion_server::may_clear(&error) => {
            watched.waiting(&error);
            let (options, comm, listen) = (options.clone(), comm.clone(), listen.clone());
            let watching = watched.clone();
            tasks.push(tokio::task::spawn_local(async move {
                let carrier = TcpCarrier::listen_retrying(&listen, options, retry).await;
                comm.serve(Carriers::Tcp(carrier.watch(&watching))).await;
            }));
            None
        }
        Err(error) => return Err(error),
    };
    let name = listen.interface;
    later.line(move || match &name {
        Some(name) => format!("network: {name} {}", watched.said()),
        None => format!("network: {}", watched.said()),
    });
    Ok(opened)
}
