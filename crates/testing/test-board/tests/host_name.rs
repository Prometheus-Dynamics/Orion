//! The board's host name, set over a session: kept in its state directory and said in
//! `orion/state`, the name it had from its image still answered beside it. With security on,
//! only an operator granted `name.set`, and on the board only root and the users `name.uids`
//! lists.

use std::time::Duration;

use orion::{Address, Identity, Orion};
use orion_test_board::{Granted, Options, Security, TestBoard};

/// The `host name` line of the board's `orion/state`.
fn line(orion: &Orion) -> String {
    let mut text = std::io::Cursor::new(Vec::new());
    let into: &mut dyn orion::files::Target = &mut text;
    orion
        .files()
        .start_fetch("orion/state", into, 0)
        .expect("fetch")
        .finish(|_, _| {})
        .expect("fetched");
    String::from_utf8_lossy(text.get_ref())
        .lines()
        .find(|line| line.starts_with("host name: "))
        .expect("a host name line")
        .to_owned()
}

/// The test's own user id.
fn me() -> u32 {
    use std::os::unix::fs::MetadataExt as _;
    std::fs::metadata("/proc/self").expect("/proc/self").uid()
}

#[test]
fn a_name_is_set_kept_and_said_and_the_board_set_back() {
    let board = TestBoard::start("host-name");
    let orion = board.connect("tool").expect("connect");
    let file = board.dir().join("state/host-name");
    let now = orion.set_host_name(Some("Left")).expect("set");
    assert_eq!(now.name, "left", "taken as lowercase");
    assert!(!now.default.is_empty());
    // This board has no login helper: the name is kept and announced, and that is said.
    assert_eq!(now.said, "hostname not set: no login helper");
    // Asked, the same, and asking changes nothing.
    assert_eq!(orion.host_name().expect("asked"), now);
    assert_eq!(orion.host_name().expect("asked again"), now);
    assert_eq!(
        std::fs::read_to_string(&file).expect("kept"),
        format!("name left\ndefault {}\n", now.default)
    );
    assert_eq!(
        line(&orion),
        format!(
            "host name: left (set; from the image {}; node name board); hostname not set: no login helper",
            now.default
        )
    );

    // Not one label: refused in words, nothing kept.
    for bad in ["left.local", "-left", "two words"] {
        let refused = orion.set_host_name(Some(bad)).expect_err(bad);
        assert!(
            refused.to_string().contains("is not a host name"),
            "{refused}"
        );
    }
    assert!(
        std::fs::read_to_string(&file)
            .expect("kept")
            .starts_with("name left\n")
    );

    // Set back: the name from the image, and nothing kept.
    let back = orion.set_host_name(None).expect("set back");
    assert_eq!(back.name, now.default);
    assert!(!file.exists());
    assert_eq!(orion.host_name().expect("asked"), back);
    // Said at once: the board's state is made again for each reader.
    let said = line(&orion);
    assert_eq!(
        said,
        format!(
            "host name: {} (from the image); hostname not set: no login helper",
            now.default
        )
    );
}

#[test]
fn with_security_on_only_the_granted_and_the_listed_may_set_it_and_any_may_ask_it() {
    let (granted, other, bare) = (
        Identity::generate(),
        Identity::generate(),
        Identity::generate(),
    );
    let grant = |key: [u8; 32], actions: Vec<String>| Granted {
        key,
        read: true,
        actions,
    };
    let (granted_key, other_key, bare_key) = (granted.public(), other.public(), bare.public());
    let options = |conf: String| Options {
        security: Security::On,
        network: true,
        conf,
        granted: vec![
            grant(granted_key, vec!["name.set".to_owned()]),
            grant(other_key, Vec::new()),
            // An operator granted nothing, not even reading.
            Granted {
                key: bare_key,
                read: false,
                actions: Vec::new(),
            },
        ],
        ..Options::default()
    };
    let board = TestBoard::start_with("host-name-on", options(String::new()));
    let network = Address::Network {
        host: board.network().expect("network way in").to_string(),
        key: None,
    };
    let operator = |identity: Identity| {
        Orion::connect_with(
            &network,
            "laptop",
            orion::Options {
                identity: Some(identity),
                timeout: Duration::from_secs(10),
                ..orion::Options::default()
            },
        )
        .expect("an operator")
    };
    let refused = operator(other)
        .set_host_name(Some("left"))
        .expect_err("not granted");
    assert!(
        refused.to_string().contains("needs the grant name.set"),
        "{refused}"
    );
    operator(granted)
        .set_host_name(Some("left"))
        .expect("granted");
    // Asking needs no grant.
    let asked = operator(bare).host_name().expect("asked with no grant");
    assert_eq!(asked.name, "left");
    // A program on the board: refused unless its user is listed (root always may).
    if me() != 0 {
        let refused = board
            .connect("app")
            .expect("connect")
            .set_host_name(Some("right"))
            .expect_err("not listed");
        assert!(
            refused.to_string().contains("not in name.uids"),
            "{refused}"
        );
        let asked = board.connect("app").expect("connect").host_name();
        assert_eq!(asked.expect("asked, not listed").name, "left");
    }
    drop(board);
    let board = TestBoard::start_with(
        "host-name-listed",
        options(format!("name.uids = {}\n", me())),
    );
    let app = board.connect("app").expect("connect");
    let first = line(&app);
    assert!(first.ends_with("(from the image)"), "{first}");
    let now = app.set_host_name(Some("right")).expect("listed");
    assert_eq!(now.name, "right");
}

#[test]
fn orion_name_sets_shows_and_clears_it() {
    let board = TestBoard::start("host-name-ctl");
    let ctl = |line: &str| {
        let mut words = vec!["--address".to_owned(), board.socket().display().to_string()];
        words.extend(line.split_whitespace().map(str::to_owned));
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = orion_ctl::run(&words, &mut out, &mut err);
        let text = |bytes: Vec<u8>| String::from_utf8(bytes).expect("text");
        (code, text(out), text(err))
    };
    let (code, out, err) = ctl("name set left");
    assert_eq!((code, err.as_str()), (0, ""), "{out}");
    assert!(out.starts_with("host name   left\nfrom image  "), "{out}");
    assert!(
        out.ends_with("not done    hostname not set: no login helper\n"),
        "{out}"
    );
    let (code, out, _) = ctl("name show");
    assert_eq!(code, 0);
    assert!(out.starts_with("host name   left\nfrom image  "), "{out}");
    let (code, out, _) = ctl("name clear");
    assert_eq!(code, 0);
    assert!(!out.starts_with("host name   left"), "{out}");
    let (code, out, _) = ctl("name show");
    assert_eq!(code, 0);
    assert!(!out.starts_with("host name   left"), "{out}");
    assert!(out.contains("\nfrom image  "), "{out}");
    let (code, _, err) = ctl("name set left.local");
    assert_eq!(code, 1);
    assert!(err.contains("is not a host name"), "{err}");
}
