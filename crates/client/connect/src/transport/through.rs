//! A session with a board through a node that hears it on a link of its own
//! ([`crate::Address::Through`]): the node is asked to pass the connection on to the board of
//! that name, and the handshake is then the board's, end to end.

use std::io::{Read, Write};
use std::time::Duration;

use orion_identity::Identity;
use orion_net_handshake::{MODE_VIA, STATUS_OK, preamble};

use super::{Transport, dial, hello_late};
use crate::error::ClientError;

/// The longest board name a node takes.
pub(crate) const MOST_BOARD: usize = 63;

impl Transport {
    /// Connects to the node at `host`, has it pass the connection on to `board`, and begins a
    /// session with that board as [`Transport::network`] does with a node.
    pub(crate) fn through(
        host: &str,
        board: &str,
        expect: Option<&[u8; 32]>,
        identity: Option<&Identity>,
        timeout: Duration,
    ) -> Result<Self, ClientError> {
        let len = u8::try_from(board.len())
            .ok()
            .filter(|len| (1..=MOST_BOARD as u8).contains(len))
            .ok_or(ClientError::Protocol("a board's name is 1 to 63 bytes"))?;
        let mut stream = dial(host, timeout)?;
        request(&mut stream, board, len)?;
        Self::begin(stream, expect, identity)
    }
}

fn request(stream: &mut (impl Read + Write), board: &str, len: u8) -> Result<(), ClientError> {
    stream.write_all(&preamble(MODE_VIA)).map_err(hello_late)?;
    answered(stream)?;
    let mut asked = [0_u8; 1 + MOST_BOARD];
    asked[0] = len;
    asked[1..1 + board.len()].copy_from_slice(board.as_bytes());
    stream
        .write_all(&asked[..1 + board.len()])
        .map_err(hello_late)?;
    answered(stream)?;
    Ok(())
}

/// The node's answer: go on, or why not, in its words.
fn answered(stream: &mut impl Read) -> Result<(), ClientError> {
    let mut status = [0_u8; 1];
    stream.read_exact(&mut status).map_err(hello_late)?;
    if status[0] == STATUS_OK {
        return Ok(());
    }
    let mut len = [0_u8; 1];
    let mut why = [0_u8; 255];
    let said = match stream.read_exact(&mut len) {
        Ok(()) => {
            let why = &mut why[..usize::from(len[0])];
            match stream.read_exact(why) {
                Ok(()) => String::from_utf8_lossy(why).into_owned(),
                Err(_) => String::from("the node refused to pass the connection on"),
            }
        }
        // A node from before pass-through closes on a mode it does not know.
        Err(_) => String::from("the node does not pass connections on"),
    };
    // Session::connect retries I/O failures. A refusal is an answer, not a lost link.
    Err(ClientError::refused(orion_types::Error::Denied, &said))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[derive(Default)]
    struct Script {
        replies: &'static [u8],
        sent: Vec<u8>,
    }

    impl Read for Script {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            self.replies.read(out)
        }
    }

    impl Write for Script {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.sent.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn only_an_accepting_controller_gets_the_name_and_only_a_ready_board_gets_the_session() {
        for (replies, sent, reason) in [
            (&b"\x02\x04deny"[..], &b"ORTC\x02\x01"[..], Some("deny")),
            (b"\0\x02\x04gone", b"ORTC\x02\x01\x03cam", Some("gone")),
            (b"\0\0rest", b"ORTC\x02\x01\x03cam", None),
        ] {
            let mut stream = Script {
                replies,
                ..Script::default()
            };
            let result = request(&mut stream, "cam", 3);
            assert_eq!(stream.sent, sent);
            if let Some(reason) = reason {
                let refusal = result.expect_err("refusal");
                assert!(!refusal.may_retry());
                assert!(refusal.to_string().contains(reason));
            } else {
                result.expect("passed");
                assert_eq!(stream.replies, b"rest");
            }
        }
    }
}
