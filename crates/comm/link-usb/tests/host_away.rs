//! The host going away lets every file of a gadget's endpoints go, so the function can be reset,
//! and the link is served again over the endpoints offered once the function is back.

use std::fs::{File, OpenOptions};
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use orion_msg_session::LinkTransport;
use orion_wire::kind;
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};

use crate::usb::{Device, Owner, ROOT, board, device_sessions, run, until};

/// The most the host going away may take for the link to let go of every file: the threads
/// holding them are woken by the error itself.
const LET_GO: Duration = Duration::from_secs(2);

/// A pseudo-terminal standing in for an endpoint the host reads from the board: its master,
/// blocking as an endpoint is, for the board to read; its other end, raw, for the device to
/// write; and that end's path, gone once nothing holds the master.
fn endpoint() -> (OwnedFd, File, PathBuf) {
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("openpt");
    grantpt(&master).expect("grantpt");
    unlockpt(&master).expect("unlockpt");
    let path = PathBuf::from(
        ptsname(&master, Vec::new())
            .expect("ptsname")
            .into_string()
            .expect("path"),
    );
    let other = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("the other end");
    let mut tio = rustix::termios::tcgetattr(&other).expect("tcgetattr");
    tio.make_raw();
    rustix::termios::tcsetattr(&other, rustix::termios::OptionalActions::Now, &tio).expect("raw");
    (master, other, path)
}

async fn within(what: &str, mut done: impl FnMut() -> bool) {
    let since = Instant::now();
    while !done() {
        assert!(since.elapsed() < LET_GO, "{what} after {LET_GO:?}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// How the host goes away in a round: the endpoint read fails with `EAGAIN`, as one does
/// after `ESHUTDOWN` until the host is back, or with `EIO`.
#[derive(Clone, Copy, Debug)]
enum Away {
    Again,
    Io,
}

#[test]
fn the_host_away_lets_every_endpoint_file_go_and_the_link_is_served_again_when_offered() {
    run(async {
        let board = board();
        let mut owner = Owner::open(board.connector.connect(ROOT)).await;
        for (round, away) in [(1_u64, Away::Again), (2, Away::Io)] {
            // The endpoints offered with an end descriptor, and a session over them.
            let (board_writes_from, board_writes) = rustix::pipe::pipe().expect("pipe");
            let (end, offerer_end) = rustix::pipe::pipe().expect("pipe");
            let (board_reads, device_writes, gone) = match away {
                Away::Again => {
                    let (board_reads, device_writes) = rustix::pipe::pipe().expect("pipe");
                    (board_reads, device_writes, None)
                }
                Away::Io => {
                    let (master, other, path) = endpoint();
                    (master, OwnedFd::from(other), Some(path))
                }
            };
            let flag = board_reads.try_clone().expect("dup");
            let mut device = Device::over(board_writes_from, device_writes);
            assert_eq!(
                owner
                    .offer(
                        "usb0",
                        LinkTransport::Endpoints,
                        vec![board_reads, board_writes, end]
                    )
                    .await,
                Ok(kind::LINK_TAKEN)
            );
            device.hello().await;
            device.ping(round).await;
            assert_eq!(device_sessions(&board), 1);

            // The host goes away and the endpoint's read fails.
            let Device { rx, tx, .. } = device;
            let tx = match away {
                Away::Again => {
                    // Reads that would wait fail with `EAGAIN` from now on; a byte ends the
                    // read in flight, and the next one fails.
                    rustix::io::ioctl_fionbio(&flag, true).expect("non-blocking");
                    drop(flag);
                    tx.try_write(b"\0").expect("a byte");
                    Some(tx)
                }
                Away::Io => {
                    drop(flag);
                    drop(tx);
                    None
                }
            };
            // Every file the link holds is let go within the bound: the endpoint it read, the
            // one it wrote (the device reads its end), and the end descriptor (the offerer's
            // end can no longer be written).
            within(&format!("{away:?}: the endpoint read still held"), || {
                match (&gone, &tx) {
                    // A terminal's path goes with the last holder of its master.
                    (Some(path), _) => !path.exists(),
                    // A pipe nobody reads can no longer be written.
                    (None, Some(tx)) => matches!(
                        tx.try_write(b"\0"),
                        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe
                    ),
                    (None, None) => unreachable!("a pipe's writer is kept"),
                }
            })
            .await;
            let mut byte = [0_u8; 1];
            within(
                &format!("{away:?}: the endpoint written still held"),
                || matches!(rx.try_read(&mut byte), Ok(0)),
            )
            .await;
            within(&format!("{away:?}: the end descriptor still held"), || {
                rustix::io::write(&offerer_end, b"x").is_err()
            })
            .await;
            until("the session over", || device_sessions(&board) == 0).await;
        }

        // The function is back, and its holder offers the endpoints again: served again.
        let (mut again, handle) = Device::endpoints();
        assert_eq!(
            owner.offer("usb0", LinkTransport::Endpoints, handle).await,
            Ok(kind::LINK_TAKEN)
        );
        again.hello().await;
        again.ping(3).await;
        assert_eq!(device_sessions(&board), 1);
        assert_eq!((board.stats)().opens, 3);
    });
}

#[test]
fn endpoints_offered_non_blocking_are_made_blocking_so_nothing_yet_is_not_the_host_away() {
    run(async {
        let board = board();
        let mut owner = Owner::open(board.connector.connect(ROOT)).await;
        let (mut device, handle) = Device::endpoints();
        let flags: Vec<OwnedFd> = handle
            .iter()
            .map(|fd| fd.try_clone().expect("dup"))
            .collect();
        for fd in &flags {
            rustix::io::ioctl_fionbio(fd, true).expect("non-blocking");
        }
        assert_eq!(
            owner.offer("usb0", LinkTransport::Endpoints, handle).await,
            Ok(kind::LINK_TAKEN)
        );
        // Nothing has come yet, and the link waits for it: the hello finds it there. (Let go,
        // the link's ends would still be open here, in `flags`: the wait is bounded.)
        tokio::time::timeout(Duration::from_secs(5), device.hello())
            .await
            .expect("the link let the endpoints go when nothing had come yet");
        device.ping(1).await;
        for fd in &flags {
            let status = rustix::fs::fcntl_getfl(fd).expect("flags");
            assert!(!status.contains(rustix::fs::OFlags::NONBLOCK), "{status:?}");
        }
        assert_eq!(device_sessions(&board), 1);
    });
}
