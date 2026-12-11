//! An app on a board with its security on: it offers a resource of its own with actions on it,
//! reads, publishes and runs what admits it, and changes nothing else.

use std::path::Path;
use std::time::{Duration, Instant};

use orion::actions::{ActionCall, ActionDecl, Admits, Outcome, Policy, Registration, Request};
use orion::provider::{Resource, ResourceState};
use orion::records::{Bytes, RecordClass, RecordEntry};
use orion::types::{Error, HlcTimestamp};
use orion::{Address, ClientError, Options, Orion, Roles, Session};
use orion_config::Security;
use orion_msg_actions::{Register, Run, Target};
use orion_msg_records::{LeaseRecord, Put};
use orion_node_app::NodeSettings;
use orion_scratch::Scratch;
use orion_stubs::Board;
use orion_wire::List;
use orion_wire::body::encode_fields;

use super::leases::{Answer, Logic, answer, settings};

fn connect(socket: &Path, name: &str) -> Orion {
    let options = Options {
        roles: Roles::CLIENT.and(Roles::PROVIDER),
        ..Options::default()
    };
    Orion::connect_with(&Address::Local(socket.to_owned()), name, options).expect("connect")
}

fn secured(dir: &Path) -> NodeSettings {
    let mut settings = settings(dir);
    settings.config.security = Security::On;
    settings
}

/// Offers `name`, once node logic is there.
fn offer(orion: &Orion, name: &str) -> Result<Resource, ClientError> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let describing = orion.provider().resource(name, "thing").expect("name");
        let published = describing.publish(ResourceState::Ready);
        match published.map_err(ClientError::from) {
            Err(ClientError::Refused {
                error: Error::Unavailable,
                ..
            }) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            other => return other,
        }
    }
}

fn on(resource: &str) -> Target {
    Target::Resource(resource.parse().expect("name"))
}

fn act(
    orion: &Orion,
    name: &str,
    target: Target,
    admits: Admits,
) -> Result<Registration, orion::Error> {
    let decl = ActionDecl {
        name,
        target,
        description: "",
    };
    orion.register_action(&decl, Policy::new(admits))
}

fn denied<T>(result: Result<T, orion::Error>) -> bool {
    matches!(
        result,
        Err(orion::Error::Client(ClientError::Refused {
            error: Error::Denied,
            ..
        }))
    )
}

/// Runs `name` on `target` as `caller`, with `owner` answering if it gets there.
fn runs(
    caller: &Orion,
    owner: &mut Registration,
    name: &str,
    target: Target,
) -> Result<Outcome, ClientError> {
    let call = ActionCall {
        name,
        target,
        args: b"",
        deadline_ms: 5_000,
        detached: false,
    };
    let mut run = caller.run(&call).expect("sent");
    if let Some(Request::Run { call, .. }) = owner.wait(Duration::from_millis(500)).expect("owner")
    {
        owner
            .finish(call, Outcome::Succeeded, b"", "")
            .expect("finish");
    }
    run.finish(Duration::from_secs(10)).map(|done| done.outcome)
}

/// Puts one record and says what came of it.
fn put(session: &mut Session, class: RecordClass, key: &str, value: &[u8], gone: bool) -> Answer {
    let entries = [RecordEntry {
        class,
        key,
        stamp: HlcTimestamp::ZERO,
        deleted: gone,
        value: Bytes(value),
    }];
    let seq = session
        .send(&Put {
            records: List::new(&entries),
        })
        .expect("send");
    answer(session, seq)
}

fn refused_as_denied(answer: &Answer) -> bool {
    matches!(answer, Answer::Refused(code, _) if *code == Error::Denied.code())
}

#[test]
fn an_app_offers_what_is_its_own_runs_what_admits_it_and_changes_nothing_else() {
    let dir = Scratch::new("node-apps");
    if std::os::unix::fs::MetadataExt::uid(&std::fs::metadata("/proc/self").expect("me")) == 0 {
        // Root is never an app.
        return;
    }
    let board = Board::start_with(
        &dir,
        orion_stubs::Options {
            for_node: true,
            security: Security::On,
            apps: true,
            ..orion_stubs::Options::default()
        },
    );
    let _logic = Logic::start(secured(&dir));
    let driver = connect(board.socket(), "camera-driver");
    let app = connect(&board.app_socket(), "addon");

    // The board's own camera, with an action for programs on the board and one for apps too.
    let camera = offer(&driver, "cam.front").expect("offer");
    let mut focus = act(&driver, "focus", on("cam.front"), Admits::LOCAL).expect("register");
    let both = Admits::LOCAL.and(Admits::APP);
    let mut look = act(&driver, "look", on("cam.front"), both).expect("register");

    // The app has a resource of its own, and programs on the board run the action on it.
    let _own = offer(&app, "addon.one").expect("its own");
    let mut beep = act(&app, "beep", on("addon.one"), Admits::LOCAL).expect("its own");
    assert_eq!(
        runs(&driver, &mut beep, "beep", on("addon.one")).expect("ran"),
        Outcome::Succeeded
    );
    // It sees the board's.
    let seen = app.resources("").expect("read");
    assert!(seen.iter().any(|found| found.name.as_str() == "cam.front"));

    // It runs what admits apps, and nothing that admits programs on the board alone.
    assert_eq!(
        runs(&app, &mut look, "look", on("cam.front")).expect("ran"),
        Outcome::Succeeded
    );
    let refused = runs(&app, &mut focus, "focus", on("cam.front"));
    assert!(
        matches!(
            refused,
            Err(ClientError::Refused {
                error: Error::Denied,
                ..
            })
        ),
        "{refused:?}"
    );

    // It offers no action on what is not its own.
    let anyone = Admits::ANYONE;
    let board_node = Target::Node("board".parse().expect("name"));
    assert!(denied(act(&app, "reboot", board_node, anyone)));
    assert!(denied(act(&app, "zoom", on("cam.front"), anyone)));

    // It writes no record but its own resource's: no lease, no node, no one else's resource.
    let address = Address::Local(board.app_socket());
    let mut session = Session::connect(&address, "addon", Options::default()).expect("connect");
    let mut lease = vec![0_u8; 128];
    let len = encode_fields(
        &LeaseRecord {
            resource: "cam.front".parse().expect("name"),
            holder: "addon",
            expires_ms: 0,
            label: "",
        },
        &mut lease,
    )
    .expect("encode");
    for (class, key, value, gone) in [
        (RecordClass::Lease, "cam.front", &lease[..len], false),
        (RecordClass::Lease, "cam.front", &[][..], true),
        (RecordClass::Lease, "addon.new", &lease[..len], false),
        (RecordClass::Node, "other", &[][..], false),
        (RecordClass::Node, "other", &[][..], true),
        (RecordClass::Resource, "cam.front", &[][..], true),
    ] {
        let said = put(&mut session, class, key, value, gone);
        assert!(refused_as_denied(&said), "{class:?} {key}: {said:?}");
    }

    // Nothing of its is carried to another board, whose door would see this board and not the
    // app: not even under a registration of its own that is about to be refused.
    let right = Target::Node("right".parse().expect("name"));
    session
        .send(&Register {
            name: "wipe".parse().expect("name"),
            target: right.clone(),
            policy: Policy::new(anyone),
            description: "",
            keep_ms: 0,
        })
        .expect("send");
    let seq = session
        .send(&Run {
            call: 1,
            name: "wipe".parse().expect("name"),
            target: right,
            args: Bytes(b""),
            deadline_ms: 0,
            detached: false,
            on_behalf: 0,
        })
        .expect("send");
    let said = answer(&mut session, seq);
    assert!(refused_as_denied(&said), "{said:?}");

    // It does not take on another program's resource while that program is away.
    drop((camera, focus, look, driver));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let found = app.resources("cam.").expect("read");
        if found.iter().all(|r| r.state == ResourceState::Lost) {
            break;
        }
        assert!(Instant::now() < deadline, "{found:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    let taken = offer(&app, "cam.front");
    assert!(
        matches!(
            taken,
            Err(ClientError::Refused {
                error: Error::Denied,
                ..
            })
        ),
        "{taken:?}"
    );
    assert!(denied(act(&app, "focus", on("cam.front"), anyone)));
}
