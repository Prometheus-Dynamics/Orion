//! A node from before the additive level is asked for nothing whose meaning it would change by
//! not knowing it: each such call says so, naming the feature and both levels, and sends nothing.

#![cfg(target_os = "linux")]

use std::os::unix::net::UnixStream;
use std::time::Duration;

use orion::actions::{ActionCall, Target};
use orion::topics::{OnSubscribe, TopicDecl};
use orion::{ClientError, Error, Feature, Options, Orion, Session, fields};
use orion_stubs::older::OlderNode;
use orion_wire::{INTERFACE_REVISION, kind};

struct Half(UnixStream);

impl orion::LinkRead for Half {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(&mut self.0, into)
    }
}

impl orion::LinkWrite for Half {
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        std::io::Write::write_all(&mut self.0, bytes)
    }
}

fn older() -> (OlderNode, Orion) {
    let (node, link) = OlderNode::start(INTERFACE_REVISION);
    let write = Half(link.try_clone().expect("the link again"));
    let options = Options {
        timeout: Duration::from_millis(500),
        ..Options::default()
    };
    let session = Session::over(Half(link), write, None, "tool", options).expect("older node");
    (node, Orion::over(session))
}

fn names(error: &Error, feature: Feature) -> bool {
    let level = |error: &ClientError| matches!(error, ClientError::Level { feature: f, needs: 1, node: 0 } if *f == feature);
    match error {
        Error::Client(error) => level(error),
        Error::Topic(orion::topics::TopicError::Client(error)) => level(error),
        Error::Topic(_) => false,
    }
}

#[test]
fn an_older_node_is_asked_for_nothing_it_would_get_wrong() {
    let (node, orion) = older();
    let decl = |on_subscribe| TopicDecl {
        name: "tank.level",
        fields: &fields![litres: Float "l"],
        history: 8,
        expiry_ms: 0,
        max_payload: 8,
        on_subscribe,
    };

    // Subscribers that start from the newest values: an older node would start them from now.
    let error = orion
        .declare(&decl(OnSubscribe::Latest))
        .expect_err("latest");
    assert!(names(&error, Feature::SubscribeFromLatest), "{error:?}");
    assert!(error.to_string().contains("level 1"), "{error}");

    // A shell: an older node would never answer.
    let error = orion.shell("root", None, None).expect_err("shell");
    assert!(names(&error, Feature::Shell), "{error:?}");

    // A detached run: an older node would let it run with no limit, unseen.
    let call = |detached| ActionCall {
        name: "set",
        target: Target::Resource("fan.left".parse().expect("a name")),
        args: &[],
        deadline_ms: 1_000,
        detached,
    };
    let error = orion.run(&call(true)).expect_err("detached");
    assert!(names(&error, Feature::DetachedRun), "{error:?}");
    assert!(node.heard().is_empty(), "sent: {:?}", node.heard());

    // What an older node knows is still asked: the same topic from now, a run that is not
    // detached.
    let _ = orion.declare(&decl(OnSubscribe::FromNow));
    let _ = orion.run(&call(false));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(node.heard(), [kind::TOPIC_DECLARE, kind::ACTION_RUN]);
}

/// A board one level below writes based on a version: everything else works with it, and a
/// write based on a version is not sent to it, because it would write whatever is there.
#[test]
fn a_level_6_board_takes_plain_writes_and_is_never_sent_one_based_on_a_version() {
    use orion::records::{RecordClass, RecordEntry};
    use orion::types::HlcTimestamp;
    use orion::workloads::{RestartPolicy, Workload};

    let dir = orion_scratch::Scratch::new("older-level-6");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 6,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    let based_on = |error: &ClientError| {
        matches!(
            error,
            ClientError::Level {
                feature: Feature::BasedOn,
                needs: 7,
                node: 6
            }
        )
    };
    let workload = Workload {
        name: "nightly",
        kind: "script",
        spec: b"tidy",
        node: None,
        restart: RestartPolicy::Never,
    };

    // A plain put and a plain remove: as ever. Its status has no stamp: zero.
    orion.workloads().put(&workload).expect("sent");
    let told = orion
        .workloads()
        .wait("nightly", Duration::from_secs(10), |_| true)
        .expect("not refused")
        .expect("told where it is");
    assert_eq!(told.stamp, HlcTimestamp::ZERO);

    // Based on a version: not sent, saying why.
    let stamp = HlcTimestamp::new(5, 0, 1);
    let error = orion
        .workloads()
        .put_based_on(&workload, &[], stamp)
        .expect_err("not sent");
    assert!(based_on(&error), "{error:?}");
    assert!(error.to_string().contains("level 7"), "{error}");
    let error = orion
        .workloads()
        .remove_based_on("nightly", false, stamp)
        .expect_err("not sent");
    assert!(based_on(&error), "{error:?}");

    // The same for a record: a stamp on an entry is not sent; none is.
    let entry = |stamp| RecordEntry {
        class: RecordClass::Node,
        key: "elsewhere",
        stamp,
        deleted: true,
        value: orion::records::Bytes(&[]),
    };
    let error = orion.records().put(&[entry(stamp)]).expect_err("not sent");
    assert!(based_on(&error), "{error:?}");
    // Plain, it is sent: whatever the board says of it, it is not a matter of level.
    if let Err(error) = orion.records().put(&[entry(HlcTimestamp::ZERO)]) {
        assert!(!matches!(error, ClientError::Level { .. }), "{error:?}");
    }
}

/// A board one level below history: a subscriber that asks for none is as ever, and one that
/// asks for some is not sent, because that board would send from now on as if nothing were
/// asked.
#[test]
fn a_level_7_board_is_never_asked_for_history() {
    use orion::topics::{Back, Cursor};

    let dir = orion_scratch::Scratch::new("older-level-7");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 7,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    let history = |error: &Error| {
        let level = |error: &ClientError| {
            matches!(
                error,
                ClientError::Level {
                    feature: Feature::History,
                    needs: 8,
                    node: 7
                }
            )
        };
        match error {
            Error::Client(error) | Error::Topic(orion::topics::TopicError::Client(error)) => {
                level(error)
            }
            Error::Topic(_) => false,
        }
    };
    let asks = [
        Back {
            within: Duration::from_secs(1),
            ..Back::default()
        },
        Back {
            count: 1,
            ..Back::default()
        },
        Back {
            after: Some(Cursor::default()),
            ..Back::default()
        },
    ];
    for back in asks {
        let error = orion
            .subscribe_back("tank.level", &back)
            .expect_err("not sent");
        assert!(history(&error), "{error:?}");
        assert!(error.to_string().contains("level 8"), "{error}");
    }
    // Asking for nothing from history is a plain subscribe.
    orion
        .subscribe_back("tank.level", &Back::default())
        .expect("plain");
}

/// A board one level below watches: a watch on a prefix is not sent to it, saying it needs
/// level 9, and the session goes on, subscribing to topics one by one as ever.
#[test]
fn a_level_8_board_is_never_asked_to_watch_a_prefix() {
    let dir = orion_scratch::Scratch::new("older-level-8");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 8,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    let error = orion.watch("tank.").expect_err("not sent");
    let level = |error: &ClientError| {
        matches!(
            error,
            ClientError::Level {
                feature: Feature::TopicWatch,
                needs: 9,
                node: 8
            }
        )
    };
    let refused = match &error {
        Error::Client(error) | Error::Topic(orion::topics::TopicError::Client(error)) => {
            level(error)
        }
        Error::Topic(_) => false,
    };
    assert!(refused, "{error:?}");
    assert!(error.to_string().contains("level 9"), "{error}");
    orion.subscribe("tank.level").expect("plain");
}

/// A board one level below stopped workloads: a workload is not stopped, started or put
/// stopped there, since it would take the put as one to run; a plain put is as ever.
#[test]
fn a_level_9_board_is_never_asked_to_keep_a_workload_stopped() {
    use orion::workloads::{RestartPolicy, Workload};

    let dir = orion_scratch::Scratch::new("older-level-9");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 9,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    let level = |error: &ClientError| {
        matches!(
            error,
            ClientError::Level {
                feature: Feature::StoppedWorkload,
                needs: 10,
                node: 9
            }
        )
    };
    let workload = Workload {
        name: "camera",
        kind: "script",
        spec: b"run",
        node: None,
        restart: RestartPolicy::Never,
    };
    let error = orion
        .workloads()
        .put_stopped(&workload, &[])
        .expect_err("not sent");
    assert!(level(&error), "{error:?}");
    assert!(error.to_string().contains("level 10"), "{error}");
    let error = orion.workloads().stop("camera").expect_err("not sent");
    assert!(level(&error), "{error:?}");
    let error = orion.workloads().start("camera").expect_err("not sent");
    assert!(level(&error), "{error:?}");
    // Nothing reached the board: there is no such workload there.
    orion
        .workloads()
        .put(&workload)
        .expect("a plain put is sent");
    let told = orion
        .workloads()
        .wait("camera", Duration::from_secs(10), |_| true)
        .expect("not refused")
        .expect("told where it is");
    assert_eq!(told.state, orion::workloads::WorkloadState::Pending);
}

/// A board one level below the host name is never asked to set it.
#[test]
fn a_level_10_board_is_never_asked_its_host_name_or_to_set_it() {
    let dir = orion_scratch::Scratch::new("older-level-10");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 10,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    for name in [Some(Some("left")), Some(None), None] {
        let error = match name {
            Some(name) => orion.set_host_name(name),
            None => orion.host_name(),
        }
        .expect_err("not sent");
        assert!(
            matches!(
                &error,
                Error::Client(ClientError::Level {
                    feature: Feature::HostName,
                    needs: 11,
                    node: 10
                })
            ),
            "{name:?}: {error:?}"
        );
        assert!(error.to_string().contains("level 11"), "{error}");
    }
}

/// A board one level below live NT4 config is never asked for it or to set it.
#[cfg(feature = "board-config")]
#[test]
fn a_level_11_board_is_never_asked_for_or_sent_nt4_config() {
    let dir = orion_scratch::Scratch::new("older-level-11");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 11,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    let update = orion::node::Nt4ConfigUpdate {
        server: Some("10.0.0.2"),
        ..Default::default()
    };
    for error in [
        orion.nt4_config().expect_err("ask"),
        orion.set_nt4_config(&update).expect_err("set"),
        orion.reset_nt4_config().expect_err("reset"),
    ] {
        assert!(
            matches!(
                &error,
                Error::Client(ClientError::Level {
                    feature: Feature::Nt4Config,
                    needs: 12,
                    node: 11
                })
            ),
            "{error:?}"
        );
        assert!(error.to_string().contains("level 12"), "{error}");
    }
}

/// A board one level below mapping fragments is never sent one.
#[cfg(feature = "board-config")]
#[test]
fn a_level_12_board_is_never_sent_an_nt4_fragment() {
    let dir = orion_scratch::Scratch::new("older-level-12");
    let board = orion_stubs::Board::start_with(
        &dir,
        orion_stubs::Options {
            level: 12,
            ..orion_stubs::Options::default()
        },
    );
    let orion =
        Orion::connect(&orion::Address::Local(board.socket().to_owned()), "tool").expect("connect");
    let error = orion
        .set_nt4_fragment("addon-keys", &["addon.result:v=double@/Addon/v"], &[])
        .expect_err("sent");
    assert!(
        matches!(
            &error,
            Error::Client(ClientError::Level {
                feature: Feature::Nt4Fragment,
                needs: 13,
                node: 12
            })
        ),
        "{error:?}"
    );
    assert!(error.to_string().contains("level 13"), "{error}");
}
