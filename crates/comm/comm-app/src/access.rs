//! What a running comm core says about itself: its parts, where it listens, and the line for
//! the log and for `systemctl status`.

use std::cell::RefCell;
use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::rc::Rc;

use orion_broker::Topics;
use orion_keys::SharedKeys;
use orion_server::Comm;

use crate::CommCore;
#[cfg(feature = "ssh")]
use crate::SshServer;

impl fmt::Debug for CommCore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CommCore({})", self.summary())
    }
}

impl CommCore {
    /// The server, for adding what this assembly does not know about.
    #[must_use]
    pub const fn comm(&self) -> &Comm {
        &self.comm
    }

    /// The node's identity and whom it trusts.
    #[must_use]
    pub const fn keys(&self) -> &SharedKeys {
        &self.keys
    }

    /// The topic table.
    #[must_use]
    pub const fn topics(&self) -> &Rc<RefCell<Topics>> {
        &self.topics
    }

    /// The board's socket.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Where other nodes and people's tools connect, if anywhere.
    #[must_use]
    pub const fn peer_addr(&self) -> Option<SocketAddr> {
        self.peer_addr
    }

    /// Where browsers connect, if anywhere.
    #[cfg(feature = "ws")]
    #[must_use]
    pub const fn ws_addr(&self) -> Option<SocketAddr> {
        self.ws_addr
    }

    /// The SSH way in, if it is open.
    #[cfg(feature = "ssh")]
    #[must_use]
    pub fn ssh_addr(&self) -> Option<SocketAddr> {
        self.ssh.as_ref().map(|server| match server {
            SshServer::Plain(server) => server.local_addr(),
            #[cfg(feature = "ssh-sandbox")]
            SshServer::Sandboxed(server) => server.local_addr(),
        })
    }

    /// The name the board is announced by on the local network, once it is its own.
    #[cfg(feature = "announce")]
    #[must_use]
    pub fn mdns_name(&self) -> Option<String> {
        self.announcing.as_ref().and_then(|a| a.named.get())
    }

    /// The NT4 gateway, if it runs.
    #[cfg(feature = "nt4")]
    #[must_use]
    pub fn nt4(&self) -> Option<&orion_nt4_gateway::Gateway> {
        self.nt4.as_deref()
    }

    /// The NT4 gateway in its client form, if it runs.
    #[cfg(feature = "nt4-client")]
    #[must_use]
    pub fn nt4_client(&self) -> Option<&orion_nt4_client_gateway::ClientGateway> {
        self.nt4_client
            .as_deref()
            .filter(|gateway| gateway.active())
    }

    /// The board's status topics.
    #[cfg(feature = "self-status")]
    #[must_use]
    pub const fn status(&self) -> &orion_self_status::SelfStatus {
        &self.status
    }

    /// The time sync, if it runs.
    #[cfg(feature = "time")]
    #[must_use]
    pub const fn time(&self) -> Option<&orion_time::TimeSync> {
        self.time.as_ref()
    }

    /// Discovery, if it runs.
    #[cfg(feature = "discovery")]
    #[must_use]
    pub const fn discovery(&self) -> Option<&orion_discovery::Discovery> {
        self.discovery.as_ref()
    }

    /// What is running, in a line: for the log and for `systemctl status`.
    #[must_use]
    pub fn summary(&self) -> String {
        let mut line = format!("serving {}", self.socket.display());
        if let Some(addr) = self.peer_addr {
            line.push_str(&format!(" and {addr}"));
        }
        line.push_str(&format!(" ({})", self.parts.join(", ")));
        line
    }
}
