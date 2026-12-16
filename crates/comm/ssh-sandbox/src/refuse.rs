//! A connection the board will not take, answered as SSH answers one: this side's
//! identification line, then a DISCONNECT with a code and a reason, the plain packet that
//! goes before any key exchange. Nothing the client sends is read. The reasons are a few
//! fixed words; the client has not said who it is.

use std::io::Write as _;
use std::net::{Shutdown, TcpStream};
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::Interest;
use tokio::runtime::Handle;

/// Why a connection is turned away.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The SSH way in is off: only the login helper says so.
    #[cfg_attr(not(feature = "login-helper"), allow(dead_code))]
    Off,
    /// As many connections as there may be already are.
    Full,
    /// No child could be started for it.
    Unable,
}

impl Refusal {
    /// The DISCONNECT code (RFC 4253, 11.1).
    const fn code(self) -> u32 {
        match self {
            // SSH_DISCONNECT_SERVICE_NOT_AVAILABLE
            Self::Off => 7,
            // SSH_DISCONNECT_TOO_MANY_CONNECTIONS
            Self::Full => 12,
            // SSH_DISCONNECT_BY_APPLICATION
            Self::Unable => 11,
        }
    }

    const fn reason(self) -> &'static str {
        match self {
            Self::Off => "the SSH way in is off",
            Self::Full => "too many connections",
            Self::Unable => "the board cannot take this connection now",
        }
    }
}

/// This side's identification line.
const IDENTIFICATION: &[u8] = b"SSH-2.0-Orion\r\n";

/// How long a refused connection is kept for the client to read the reason and go.
const LINGER: Duration = Duration::from_secs(2);

/// The most refused connections kept at once; past it one is closed as soon as it is told.
const MOST_LINGERING: usize = 16;

static LINGERING: AtomicUsize = AtomicUsize::new(0);

/// What a refused client is sent: the identification line and one DISCONNECT, in the plain
/// binary packet form (no cipher, no MAC, padded to 8).
pub(crate) fn message(refusal: Refusal) -> Vec<u8> {
    let reason = refusal.reason().as_bytes();
    let mut payload = vec![1_u8]; // SSH_MSG_DISCONNECT
    payload.extend_from_slice(&refusal.code().to_be_bytes());
    payload.extend_from_slice(&(reason.len() as u32).to_be_bytes());
    payload.extend_from_slice(reason);
    payload.extend_from_slice(&0_u32.to_be_bytes()); // no language tag
    // Length, padding length, payload and padding: a multiple of 8, with 4 or more padding.
    let mut padding = 8 - (5 + payload.len()) % 8;
    if padding < 4 {
        padding += 8;
    }
    let mut out = IDENTIFICATION.to_vec();
    out.extend_from_slice(&((1 + payload.len() + padding) as u32).to_be_bytes());
    out.push(padding as u8);
    out.extend_from_slice(&payload);
    out.resize(out.len() + padding, 0);
    out
}

/// Tells `client` why, and keeps the connection until the client goes, for up to
/// [`LINGER`]. A connection closed with what the client sent still unread is reset by the
/// kernel, and a client that is still writing sees the reset and not the reason; its going
/// is seen here without reading a byte of what it sent.
pub(crate) fn refuse(runtime: &Handle, client: OwnedFd, refusal: Refusal) {
    let mut stream = TcpStream::from(client);
    let told = stream
        .set_nonblocking(false)
        .and_then(|()| stream.set_write_timeout(Some(LINGER)))
        .and_then(|()| stream.write_all(&message(refusal)))
        .and_then(|()| stream.shutdown(Shutdown::Write));
    if told.is_err() {
        return;
    }
    if LINGERING.fetch_add(1, Ordering::Relaxed) < MOST_LINGERING {
        runtime.block_on(async move {
            let Ok(stream) = stream
                .set_nonblocking(true)
                .and_then(|()| tokio::net::TcpStream::from_std(stream))
            else {
                return;
            };
            let _ = tokio::time::timeout(LINGER, async {
                loop {
                    let Ok(ready) = stream.ready(Interest::READABLE).await else {
                        return;
                    };
                    if ready.is_read_closed() || ready.is_error() {
                        return;
                    }
                    // Bytes came, not the end: forgotten unread, and waited on again.
                    let _ = stream.try_io(Interest::READABLE, || {
                        Err::<(), _>(std::io::ErrorKind::WouldBlock.into())
                    });
                }
            })
            .await;
        });
    }
    LINGERING.fetch_sub(1, Ordering::Relaxed);
}
