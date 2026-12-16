//! The threaded stream, over a pseudo-terminal opened as blocking files: what Windows' COM
//! ports go through, run here on the one system the gate has.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use orion_link_serial::{ByteStream, ThreadedStream};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use rustix::termios::{OptionalActions, tcgetattr, tcsetattr};

fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, test);
}

/// A pseudo-terminal: the master, and the slave's path, the slave raw so bytes cross as sent.
fn pty() -> (File, PathBuf) {
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("openpt");
    grantpt(&master).expect("grantpt");
    unlockpt(&master).expect("unlockpt");
    let path = PathBuf::from(
        ptsname(&master, Vec::new())
            .expect("ptsname")
            .into_string()
            .expect("path"),
    );
    (File::from(master), path)
}

fn open_raw(path: &Path) -> File {
    let slave = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("slave");
    let mut tio = tcgetattr(&slave).expect("tcgetattr");
    tio.make_raw();
    tcsetattr(&slave, OptionalActions::Now, &tio).expect("tcsetattr");
    slave
}

/// How many of this process's descriptors are open on `path`.
fn open_on(path: &Path) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .expect("fds")
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target == path)
        .count()
}

#[test]
fn bytes_cross_both_ways_and_a_hang_up_ends_the_reading() {
    let (mut master, path) = pty();
    let slave = open_raw(&path);
    let writer = slave.try_clone().expect("dup");
    run(async move {
        let stream = ThreadedStream::new("pty", slave, writer).expect("stream");
        // More than a ring holds, so both threads wait for room on the way.
        let sent: Vec<u8> = (0..40_000_u32).map(|i| (i % 251) as u8).collect();
        let mut wrote = 0;
        let echo = std::thread::spawn({
            let mut master = master.try_clone().expect("dup");
            let len = sent.len();
            move || {
                let mut got = vec![0_u8; len];
                master.read_exact(&mut got).expect("master reads");
                got
            }
        });
        while wrote < sent.len() {
            wrote += stream.write(&sent[wrote..]).await.expect("write");
        }
        assert_eq!(echo.join().expect("echo"), sent);

        master.write_all(b"from the device").expect("master writes");
        let mut got = Vec::new();
        let mut buf = [0_u8; 64];
        while got.len() < 15 {
            let n = stream.read(&mut buf).await.expect("read");
            assert!(n > 0, "ended early");
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, b"from the device");

        drop(master);
        let ended = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut buf))
            .await
            .expect("the hang-up ends the reading");
        assert!(matches!(ended, Ok(0) | Err(_)), "{ended:?}");
    });
}

#[test]
fn a_stream_let_go_closes_its_port_once_its_reader_wakes() {
    let (mut master, path) = pty();
    let slave = open_raw(&path);
    let writer = slave.try_clone().expect("dup");
    run(async move {
        let stream = ThreadedStream::new("pty", slave, writer).expect("stream");
        assert_eq!(open_on(&path), 2);
        drop(stream);
        // The writer goes at once; the reader at its next return, which a byte makes now.
        master.write_all(b"x").expect("wake the reader");
        let since = Instant::now();
        while open_on(&path) != 0 {
            assert!(
                since.elapsed() < Duration::from_secs(10),
                "the port is still open"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
}
