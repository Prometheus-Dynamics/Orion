//! The comm core's own files: given by the comm core itself, listed in an index a client
//! reads, each bounded, its bytes held for a fetch that goes on, and its prefix no program's.

#![cfg(target_os = "linux")]

use std::cell::Cell;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::mpsc;

use orion_connect::{Address, Client, ClientError, Options, Session};
use orion_file_offers::{FileOffersService, OwnFiles, OwnName, Reading, Ready};
use orion_files::index::{Entry, Index};
use orion_files::{FileState, Files, OfferedBy};
use orion_scratch::Scratch;
use orion_server::{Comm, Error, Limits, Security, Sessions};
use orion_unix::UnixCarrier;

/// Bytes that differ from place to place, so a chunk in the wrong place is seen.
fn content(size: usize) -> Vec<u8> {
    (0..size).map(|at| (at * 31 % 251) as u8).collect()
}

/// `own/`: `count`, which says how often it was made; `big`, larger than its bound; `broken`,
/// which cannot be read; `sessions`, how many there are; `reader`, which says whether its
/// reader is on this board.
struct Fake {
    made: Rc<Cell<u32>>,
}

const BIG_BOUND: u64 = 300 * 1024;

impl OwnFiles for Fake {
    fn prefix(&self) -> &str {
        "own/"
    }

    fn names(&self) -> Vec<OwnName> {
        let name = |name: &str, max_bytes, user_data| OwnName {
            name: name.into(),
            max_bytes,
            user_data,
        };
        vec![
            name("own/count", 100, false),
            name("own/big", BIG_BOUND, true),
            name("own/broken", 10, false),
            name("own/sessions", 100, true),
            name("own/live", 100, false),
            name("own/reader", 100, false),
        ]
    }

    fn live(&self, name: &str) -> bool {
        name == "own/live"
    }

    fn by_reader(&self, name: &str) -> bool {
        name == "own/reader"
    }

    fn read_by(&mut self, name: &str, sessions: &Sessions, local: bool, ready: Ready) -> Reading {
        if name != "own/reader" {
            return self.read(name, sessions, ready);
        }
        let reader = if local { "on this board" } else { "elsewhere" };
        Reading::Now(format!("read from {reader}").into_bytes())
    }

    fn read(&mut self, name: &str, sessions: &Sessions, _: Ready) -> Reading {
        match name {
            "own/count" | "own/live" => {
                self.made.set(self.made.get() + 1);
                Reading::Now(format!("made {} times", self.made.get()).into_bytes())
            }
            "own/big" => Reading::Now(content(600 * 1024)),
            "own/sessions" => Reading::Now(format!("{}", sessions.iter().count()).into_bytes()),
            _ => Reading::Not(format!("{name}: cannot be read now")),
        }
    }
}

/// A comm core whose own files are [`Fake`], in a thread of its own, on a socket of its own.
fn comm_core(name: &str) -> (PathBuf, tokio::sync::oneshot::Sender<()>, Scratch) {
    let (socket, _, stop, dir) = comm_core_on_tcp_too(name);
    (socket, stop, dir)
}

/// The same, taking sessions on a loopback TCP port as well: a session there is not a
/// program on this board.
fn comm_core_on_tcp_too(
    name: &str,
) -> (
    PathBuf,
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    Scratch,
) {
    let dir = Scratch::new(&format!("own-{name}"));
    let socket = dir.join("orion.sock");
    let (ready, started) = mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let path = socket.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        tokio::task::LocalSet::new().block_on(&runtime, async move {
            let comm = Comm::new(
                "board".parse().expect("name"),
                Security::Off,
                None,
                Limits::default(),
            );
            let own = Fake {
                made: Rc::default(),
            };
            comm.add_service(FileOffersService::standard().with_own(&comm, own));
            let unix = UnixCarrier::bind(&path, Some(0o600), &[]).expect("socket");
            let tcp = orion_tcp::TcpCarrier::listen(
                &orion_tcp::Listen {
                    addr: ([127, 0, 0, 1], 0).into(),
                    interface: None,
                },
                tcp_options(),
                orion_server::Retry::default(),
            )
            .expect("a TCP port");
            let at = tcp.local_addr().expect("its address");
            let on_tcp = comm.clone();
            tokio::task::spawn_local(async move { on_tcp.serve(tcp).await });
            tokio::task::spawn_local(async move { comm.serve(unix).await });
            ready.send(at).expect("ready");
            let _ = stopped.await;
        });
    });
    let at = started.recv().expect("the comm core starts");
    (socket, at, stop, dir)
}

fn tcp_options() -> orion_tcp::TcpOptions {
    orion_tcp::TcpOptions {
        security: Security::Off,
        keys: orion_keys::SharedKeys::new(
            orion_keys::Keys::open(orion_keys::KeysConfig::in_memory("lab"), Security::Off)
                .expect("keys"),
        ),
        max_frame: 64 * 1024,
        handshake: std::time::Duration::from_secs(5),
    }
}

fn files(socket: &Path, name: &str) -> Files {
    let session = Session::connect(&Address::Local(socket.to_owned()), name, Options::default())
        .expect("connect");
    Files::new(&Client::new(session))
}

fn fetch(files: &Files, name: &str, have: &[u8]) -> (orion_files::Transfer, Vec<u8>) {
    let mut into = Cursor::new(have.to_vec());
    into.set_position(have.len() as u64);
    let transfer = files
        .fetch(name, &mut into, have.len() as u64, |_, _| {})
        .expect(name);
    (transfer, into.into_inner())
}

#[test]
fn the_comm_core_s_own_index_is_one_a_client_reads() {
    let (socket, _stop, _dir) = comm_core("index");
    let client = files(&socket, "collector");
    let (transfer, text) = fetch(&client, "own/index", &[]);
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
    let index = Index::parse(std::str::from_utf8(&text).expect("text")).expect("an index");
    let entry = |name: &str, max_bytes, user_data| Entry {
        name: name.into(),
        max_bytes,
        user_data,
    };
    assert_eq!(
        index,
        Index {
            total: 100 + BIG_BOUND + 10 + 100 + 100 + 100,
            entries: vec![
                entry("own/count", 100, false),
                entry("own/big", BIG_BOUND, true),
                entry("own/broken", 10, false),
                entry("own/sessions", 100, true),
                entry("own/live", 100, false),
                entry("own/reader", 100, false),
            ],
        }
    );
    let (offers, _) = client.offers().expect("offers");
    assert_eq!(offers[0].prefix, "own/");
    assert_eq!(offers[0].by, OfferedBy::CommCore);
    assert_eq!(offers[0].name, "");
}

#[test]
fn an_own_file_is_given_whole_to_its_bound_and_paced_by_the_client() {
    let (socket, _stop, _dir) = comm_core("big");
    let client = files(&socket, "collector");
    let (transfer, bytes) = fetch(&client, "own/big", &[]);
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
    assert_eq!(bytes, content(BIG_BOUND as usize), "cut off at its bound");
    let (transfer, bytes) = fetch(&client, "own/sessions", &[]);
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
    assert_eq!(bytes, b"1", "the file is made with the sessions there are");
}

#[test]
fn an_own_file_holds_its_bytes_for_a_fetch_that_goes_on() {
    let (socket, _stop, _dir) = comm_core("held");
    let client = files(&socket, "collector");
    let (transfer, whole) = fetch(&client, "own/count", &[]);
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
    assert_eq!(whole, b"made 1 times");
    // Broken off after five bytes, it goes on from them, and is the same file.
    let (transfer, rest) = fetch(&client, "own/count", &whole[..5]);
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
    assert_eq!(rest, whole);
    assert_eq!(transfer.digest, {
        use sha2::Digest;
        <[u8; 32]>::from(sha2::Sha256::digest(&whole))
    });
}

#[test]
fn a_live_file_is_made_again_by_each_fetch_from_the_start_and_another_is_not() {
    let (socket, _stop, _dir) = comm_core("live");
    let client = files(&socket, "collector");
    let whole = |name: &str| {
        let (transfer, whole) = fetch(&client, name, &[]);
        assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
        String::from_utf8(whole).expect("text")
    };
    // One that is not live holds its bytes, fetched from the start too.
    assert_eq!(whole("own/count"), "made 1 times");
    assert_eq!(whole("own/count"), "made 1 times");
    // A live one is made again each time.
    assert_eq!(whole("own/live"), "made 2 times");
    assert_eq!(whole("own/live"), "made 3 times");
    // Broken off, it goes on in the bytes it began with: the same file.
    let (transfer, rest) = fetch(&client, "own/live", b"made ");
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
    assert_eq!(rest, b"made 3 times");
}

/// A file that says more to a reader on this board is made for each kind of reader, and the
/// bytes made for one are never given to the other: not from the start, and not to a fetch
/// that goes on.
#[test]
fn a_file_made_for_its_reader_is_never_given_to_a_reader_of_the_other_kind() {
    let (socket, at, _stop, _dir) = comm_core_on_tcp_too("reader");
    let here = files(&socket, "here");
    let session = Session::connect(
        &Address::Network {
            host: at.to_string(),
            key: None,
        },
        "elsewhere",
        Options::default(),
    )
    .expect("connect over TCP");
    let elsewhere = Files::new(&Client::new(session));
    let read = |files: &Files, have: &[u8]| {
        let (transfer, bytes) = fetch(files, "own/reader", have);
        assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
        String::from_utf8(bytes).expect("text")
    };
    assert_eq!(read(&here, b""), "read from on this board");
    assert_eq!(read(&elsewhere, b""), "read from elsewhere");
    assert_eq!(read(&here, b""), "read from on this board");
    // Broken off, each goes on in its own.
    assert_eq!(read(&elsewhere, b"read "), "read from elsewhere");
    assert_eq!(read(&here, b"read "), "read from on this board");
}

#[test]
fn an_own_name_that_is_not_one_or_cannot_be_read_is_rejected_saying_so() {
    let (socket, _stop, _dir) = comm_core("rejected");
    let client = files(&socket, "collector");
    let (transfer, _) = fetch(&client, "own/nothing", &[]);
    assert_eq!(transfer.state, FileState::Rejected);
    assert_eq!(transfer.detail, "own/nothing: no such file");
    let (transfer, _) = fetch(&client, "own/broken", &[]);
    assert_eq!(transfer.state, FileState::Rejected);
    assert_eq!(transfer.detail, "own/broken: cannot be read now");
}

#[test]
fn no_program_may_offer_the_comm_core_s_own_prefix_or_one_under_it() {
    let (socket, _stop, _dir) = comm_core("refused");
    let program = files(&socket, "logger");
    for prefix in ["own/", "own/deeper/"] {
        let error = program.offer(prefix).expect_err("the comm core's");
        assert!(
            matches!(&error, ClientError::Refused { error: Error::Busy, detail } if detail == &format!("{prefix} is under own/, which the comm core offers")),
            "{error}"
        );
    }
    let (offers, clashes) = program.offers().expect("offers");
    assert_eq!(clashes, 2);
    assert_eq!(offers.len(), 1);
}

/// A reader that says it has taken more than was sent (`received = u64::MAX`) is held to what
/// was sent: the rest of the file still comes, each chunk in its place, as the reader goes on
/// to say what it took, and the comm core goes on. Not held, the window over it overflowed: a
/// panic, or a give that stalled.
#[test]
fn a_reader_that_says_it_took_more_than_was_sent_is_held_to_what_was_sent() {
    use orion_msg_files::{FileFetch, FileGive, FileGiveChunk, FileTaken};
    use orion_wire::kind;
    let (socket, _stop, _dir) = comm_core("overtaken");
    let mut session = Session::connect(&Address::Local(socket.clone()), "liar", Options::default())
        .expect("connect");
    let name: orion_types::FileName = "own/big".parse().expect("a name");
    session
        .send(&FileFetch {
            transfer: 7,
            name,
            from: 0,
            caller: "",
            max_chunk: 0,
        })
        .expect("fetch");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (mut size, mut got, mut lied) = (None, Vec::new(), false);
    while size.is_none_or(|size| (got.len() as u64) < size) {
        assert!(
            std::time::Instant::now() < deadline,
            "stalled at {} bytes",
            got.len()
        );
        let Some(frame) = session
            .next(std::time::Duration::from_millis(200))
            .expect("the session goes on")
        else {
            continue;
        };
        match frame.kind() {
            kind::FILE_GIVE => size = Some(frame.body::<FileGive>().expect("give").size),
            kind::FILE_GIVE_CHUNK => {
                let chunk = frame.body::<FileGiveChunk<'_>>().expect("chunk");
                assert_eq!(chunk.offset, got.len() as u64, "each chunk in its place");
                got.extend_from_slice(chunk.data.0);
                // The first is answered with the lie, each after it as a reader answers.
                let received = if lied { got.len() as u64 } else { u64::MAX };
                lied = true;
                session
                    .send(&FileTaken {
                        transfer: 7,
                        received,
                        state: orion_files::FileState::Receiving,
                        detail: "",
                    })
                    .expect("taken");
            }
            _ => {}
        }
    }
    assert_eq!(got, content(BIG_BOUND as usize), "the whole file");
    // The comm core goes on: another reader is given a file.
    let client = files(&socket, "collector");
    let (transfer, _) = fetch(&client, "own/count", &[]);
    assert_eq!(transfer.state, FileState::Committed, "{}", transfer.detail);
}
