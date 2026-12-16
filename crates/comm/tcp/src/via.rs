//! Passing a connection through to a board this node hears on a link of its own, so a computer
//! on another of its links reaches that board as if it were plugged in there.
//!
//! - **Only to boards this node can name.** What [`PassTo`] gives for a name: the boards it
//!   hears announced, and those it is told where to find. Never an address the caller names.
//! - **Nothing read, nothing trusted.** Once connected, the bytes go both ways as they are.
//!   The caller then begins a session with the board itself: a signed one proves the board's
//!   key end to end, and this node can neither read its secret nor change a frame.
//! - **Not with security on, yet.** A node with security on refuses to pass anything: it
//!   would pass for a caller it has not checked.
//! - **Bounded.** At most [`MOST_PASSED`] at once; the connection to the board is made within
//!   the handshake's time. One that ends ends only itself.

use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use orion_net_handshake::{MODE_VIA, STATUS_OK, STATUS_REFUSED, preamble};
use orion_server::Security;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

use crate::{TcpConnection, TcpOptions, begin, refused, tune};

/// Where the board of a name is: every address to try, in order. None for a name this node
/// does not know.
pub type PassTo = Rc<dyn Fn(&str) -> Vec<SocketAddr>>;

/// The most connections passed through at once.
pub const MOST_PASSED: usize = 32;

/// The longest board name.
const MOST_NAME: usize = 63;

/// A board resolver and one limit shared by all the listeners that use its clones.
#[derive(Clone)]
pub struct Passing {
    to: PassTo,
    room: Arc<Semaphore>,
}

impl From<PassTo> for Passing {
    fn from(to: PassTo) -> Self {
        Self {
            to,
            room: Arc::new(Semaphore::new(MOST_PASSED)),
        }
    }
}

impl std::fmt::Debug for Passing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Passing({} free)", self.room.available_permits())
    }
}

/// The slot belongs to the handshake first, then to the pair for its whole lifetime.
pub(crate) struct Passed {
    caller: TcpStream,
    board: TcpStream,
    _slot: OwnedSemaphorePermit,
}

impl Passed {
    /// Carries bytes both ways until either end closes or fails: then both are closed, so a
    /// caller that went does not leave its board's connection held.
    pub(crate) async fn carry(mut self) {
        carry(self.caller.split(), self.board.split()).await;
    }
}

/// Per-direction copy buffer for pass-through forwarding so 64 KiB bulk frames cross in one
/// read+write cycle instead of eight 8 KiB `tokio::io::copy` iterations.
const CARRY_BUF: usize = 64 * 1024;

/// Use borrowed TCP halves in production and in-memory halves in the regression test.
async fn carry(
    (caller_in, mut caller_out): (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    (board_in, mut board_out): (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
) {
    let mut caller_in = BufReader::with_capacity(CARRY_BUF, caller_in);
    let mut board_in = BufReader::with_capacity(CARRY_BUF, board_in);
    tokio::select! {
        _ = tokio::io::copy_buf(&mut caller_in, &mut board_out) => {}
        _ = tokio::io::copy_buf(&mut board_in, &mut caller_out) => {}
    }
}

/// Refuses, saying why.
async fn refuse(stream: &mut (impl AsyncWrite + Unpin), why: &str) -> io::Result<()> {
    let why = &why.as_bytes()[..why.floor_char_boundary(255)];
    let mut said = Vec::with_capacity(2 + why.len());
    said.push(STATUS_REFUSED);
    said.push(why.len() as u8);
    said.extend_from_slice(why);
    stream.write_all(&said).await
}

/// Reserve before replying. Waiting for a name or a dial must not let simultaneous
/// handshakes pass the limit. Cancellation and every refusal drop the reservation.
async fn route(
    caller: &mut (impl AsyncRead + AsyncWrite + Unpin),
    security: Security,
    passing: Option<&Passing>,
) -> io::Result<(OwnedSemaphorePermit, String, Vec<SocketAddr>)> {
    let passing = match passing {
        _ if security == Security::On => {
            refuse(caller, "this node passes nothing through: security is on").await?;
            return Err(refused("a pass-through was refused: security is on"));
        }
        None => {
            refuse(caller, "this node passes nothing through").await?;
            return Err(refused("a pass-through was refused: none is served here"));
        }
        Some(passing) => passing,
    };
    let Ok(slot) = passing.room.clone().try_acquire_owned() else {
        refuse(caller, "this node is passing as many as it takes").await?;
        return Err(refused("a pass-through was refused: as many as it takes"));
    };
    caller.write_all(&[STATUS_OK]).await?;
    let mut len = [0_u8; 1];
    caller.read_exact(&mut len).await?;
    let mut name = [0_u8; MOST_NAME];
    let Some(name) = name
        .get_mut(..usize::from(len[0]))
        .filter(|name| !name.is_empty())
    else {
        refuse(caller, "a board's name is 1 to 63 bytes").await?;
        return Err(refused("a pass-through named no board"));
    };
    caller.read_exact(name).await?;
    let Ok(name) = std::str::from_utf8(name) else {
        refuse(caller, "a board's name is text").await?;
        return Err(refused("a pass-through named no board"));
    };
    let addresses = (passing.to)(name);
    if addresses.is_empty() {
        refuse(caller, &format!("no board named {name} is heard here")).await?;
        return Err(refused("a pass-through named a board not heard here"));
    }
    Ok((slot, name.to_owned(), addresses))
}

/// The server's side after the preamble asked for a pass-through.
pub(crate) async fn pass(
    mut caller: TcpStream,
    options: &TcpOptions,
    passing: Option<&Passing>,
) -> io::Result<Passed> {
    let (slot, name, addresses) = route(&mut caller, options.security, passing).await?;
    let mut last = None;
    for addr in addresses {
        match TcpStream::connect(addr).await {
            Ok(board) => {
                let _ = board.set_nodelay(true);
                tune(&caller);
                tune(&board);
                caller.write_all(&[STATUS_OK]).await?;
                return Ok(Passed {
                    caller,
                    board,
                    _slot: slot,
                });
            }
            Err(error) => last = Some((addr, error)),
        }
    }
    let why = last.map_or_else(String::new, |(addr, error)| {
        format!("{name} at {addr} did not answer: {error}")
    });
    refuse(&mut caller, &why).await?;
    Err(refused("a pass-through could not reach its board"))
}

/// What a node that refused said, after its status.
async fn why(stream: &mut TcpStream) -> io::Error {
    let mut len = [0_u8; 1];
    let mut text = [0_u8; 255];
    let said = match stream.read_exact(&mut len).await {
        Ok(_) => {
            let text = &mut text[..usize::from(len[0])];
            match stream.read_exact(text).await {
                Ok(_) => String::from_utf8_lossy(text).into_owned(),
                Err(_) => String::from("refused"),
            }
        }
        Err(_) => String::from("refused"),
    };
    refused(&said)
}

/// Connects to the board named `board` through the node at `relay`, then begins a session
/// with that board as [`crate::connect`] does with a node: signed with security on, and the
/// board must prove it holds `expect` if that is given.
///
/// # Errors
///
/// - `PermissionDenied`: the node passes nothing through, does not know the board, could not
///   reach it (each said in the node's words), or the board refused as in [`crate::connect`].
/// - `TimedOut`: it all took longer than the handshake may.
pub async fn connect_via(
    relay: SocketAddr,
    board: &str,
    options: &TcpOptions,
    expect: Option<[u8; 32]>,
) -> io::Result<TcpConnection> {
    if options.security == Security::Off && expect.is_some() {
        return Err(refused(
            "a board's key can only be checked on a signed session",
        ));
    }
    let passed = async {
        let mut stream = TcpStream::connect(relay).await?;
        let _ = stream.set_nodelay(true);
        stream.write_all(&preamble(MODE_VIA)).await?;
        let mut status = [0_u8; 1];
        stream.read_exact(&mut status).await?;
        if status[0] != STATUS_OK {
            return Err(why(&mut stream).await);
        }
        let name = board.as_bytes();
        let len = u8::try_from(name.len())
            .ok()
            .filter(|len| (1..=MOST_NAME as u8).contains(len))
            .ok_or_else(|| refused("a board's name is 1 to 63 bytes"))?;
        let mut asked = [0_u8; 1 + MOST_NAME];
        asked[0] = len;
        asked[1..1 + name.len()].copy_from_slice(name);
        stream.write_all(&asked[..1 + name.len()]).await?;
        stream.read_exact(&mut status).await?;
        if status[0] != STATUS_OK {
            return Err(why(&mut stream).await);
        }
        begin(stream, options, expect).await
    };
    timeout(options.handshake, passed)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn the_pair_carries_both_directions_unchanged_and_releases_the_other_end() {
        for close_client in [true, false] {
            let (mut client, caller) = duplex(64);
            let (board, mut sensor) = duplex(64);
            let relay = carry(tokio::io::split(caller), tokio::io::split(board));
            let talk = async {
                let hello = preamble(orion_net_handshake::MODE_SIGNED);
                client.write_all(&hello).await.expect("hello");
                let mut got = [0; orion_net_handshake::PREAMBLE_LEN];
                sensor.read_exact(&mut got).await.expect("received");
                assert_eq!(got, hello);
                sensor.write_all(b"\0\xff").await.expect("reply");
                assert_eq!(client.read_u16().await.expect("received"), 255);
                let (close, mut other) = if close_client {
                    (client, sensor)
                } else {
                    (sensor, client)
                };
                drop(close);
                assert_eq!(other.read(&mut got).await.expect("eof"), 0);
            };
            timeout(std::time::Duration::from_secs(2), async {
                tokio::join!(relay, talk);
            })
            .await
            .expect("a closed end must free the pair");
        }
    }

    #[tokio::test]
    async fn only_the_heard_board_is_dialled_and_security_refuses_before_the_name() {
        let at = SocketAddr::from(([192, 0, 2, 1], 9200));
        let to: PassTo = Rc::new(move |name| if name == "cam" { vec![at] } else { vec![] });
        let passing = Passing::from(to);
        for (security, name, status) in [
            (Security::On, &b""[..], STATUS_REFUSED),
            (Security::Off, b"\x00", STATUS_OK),
            (Security::Off, b"\x01\xff", STATUS_OK),
            (Security::Off, b"\x03bad", STATUS_OK),
            (Security::Off, b"\x03cam", STATUS_OK),
        ] {
            let (mut client, mut controller) = duplex(256);
            client.write_all(name).await.expect("name");
            client.shutdown().await.expect("sent");
            let result = route(&mut controller, security, Some(&passing)).await;
            assert_eq!(client.read_u8().await.expect("status"), status);
            if name == b"\x03cam" {
                let (_, board, addresses) = result.expect("passed");
                assert_eq!(board, "cam");
                assert_eq!(addresses, [at]);
            } else {
                assert_eq!(
                    result.expect_err("denied").kind(),
                    io::ErrorKind::PermissionDenied
                );
                if status == STATUS_OK {
                    assert_eq!(client.read_u8().await.expect("refusal"), STATUS_REFUSED);
                }
            }
            assert_eq!(passing.room.available_permits(), MOST_PASSED);
        }
    }

    #[tokio::test]
    async fn waiting_for_a_name_counts_across_listeners_and_cancellation_frees_the_slot() {
        let to: PassTo = Rc::new(|_| vec![]);
        let first = Passing::from(to);
        let second = first.clone();
        let _others = first
            .room
            .try_acquire_many((MOST_PASSED - 1) as u32)
            .expect("other sessions");
        let (mut client, mut controller) = duplex(256);
        {
            let pending = route(&mut controller, Security::Off, Some(&first));
            tokio::pin!(pending);
            tokio::select! {
                _ = &mut pending => panic!("still waiting for a name"),
                response = client.read_u8() => {
                    assert_eq!(response.expect("first accepted"), STATUS_OK);
                    let (mut next, mut other) = duplex(256);
                    next.shutdown().await.expect("no name");
                    let _ = route(&mut other, Security::Off, Some(&second)).await;
                    assert_eq!(next.read_u8().await.expect("full"), STATUS_REFUSED);
                }
            }
        }
        assert_eq!(first.room.available_permits(), 1);
    }
}
