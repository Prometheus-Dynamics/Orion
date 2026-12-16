//! Opening a session's transport: the address picks the way, and a link's session is signed
//! when the client has a key.

use std::time::Instant;

use crate::transport::Transport;
use crate::{Address, ClientError, Options};

pub(crate) fn open(address: &Address, options: &Options) -> Result<Transport, ClientError> {
    match address {
        #[cfg(target_os = "linux")]
        Address::Local(path) => Transport::local(path),
        Address::Network { host, key } => Transport::network(
            host,
            key.as_ref(),
            options.identity.as_ref(),
            options.timeout,
        ),
        Address::Through { host, board, key } => Transport::through(
            host,
            board,
            key.as_ref(),
            options.identity.as_ref(),
            options.timeout,
        ),
        // Said before the port is opened: nothing on the line hears a session that cannot be.
        Address::Serial { key: Some(_), .. } if options.identity.is_none() => Err(
            ClientError::Denied("a board's key can only be checked on a signed session"),
        ),
        #[cfg(target_os = "linux")]
        Address::Serial { path, baud, key } => {
            signed(Transport::serial(path, *baud)?, key.as_ref(), options)
        }
        #[cfg(not(target_os = "linux"))]
        Address::Local(_) | Address::Serial { .. } => Err(ClientError::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "a board's own socket and a serial port by path are Linux's; use the network, or \
             a link the program opened (Session::over)",
        ))),
    }
}

/// A link's session, signed if this client has a key: the board then knows the client by it,
/// not as a device on the link, and must prove it holds `expect` if that is given.
pub(crate) fn signed(
    mut transport: Transport,
    expect: Option<&[u8; 32]>,
    options: &Options,
) -> Result<Transport, ClientError> {
    match &options.identity {
        Some(identity) => {
            // The handshake is a hello too: over a link it is tried again for as long as the
            // patience says, on the same halves.
            let start = Instant::now();
            loop {
                match transport.sign_link(identity, expect, options.timeout) {
                    Ok(()) => return Ok(transport),
                    Err(error)
                        if error.may_retry()
                            && options
                                .patience
                                .over_a_link(options.timeout)
                                .is_none_or(|within| start.elapsed() < within) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        None if expect.is_some() => Err(ClientError::Denied(
            "a board's key can only be checked on a signed session",
        )),
        None => Ok(transport),
    }
}
