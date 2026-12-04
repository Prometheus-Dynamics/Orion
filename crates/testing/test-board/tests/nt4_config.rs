//! Live NT4 gateway configuration policy and state-file reporting: with security on, only an
//! operator granted `nt4.set`, root, or a local user listed in `nt4.uids` may change NT4
//! configuration; anyone on the board or any operator may ask without a grant.

use std::time::Duration;

use orion::node::Nt4ConfigUpdate;
use orion::{Address, Identity, Orion};
use orion_test_board::{Granted, Options, Security, TestBoard};

fn me() -> u32 {
    use std::os::unix::fs::MetadataExt as _;
    std::fs::metadata("/proc/self").expect("/proc/self").uid()
}

fn state_text(orion: &Orion) -> String {
    let mut text = std::io::Cursor::new(Vec::new());
    let into: &mut dyn orion::files::Target = &mut text;
    orion
        .files()
        .start_fetch("orion/state", into, 0)
        .expect("fetch")
        .finish(|_, _| {})
        .expect("fetched");
    String::from_utf8_lossy(text.get_ref()).into_owned()
}

#[test]
fn with_security_on_only_granted_operators_and_listed_local_users_may_configure_nt4() {
    let (granted, other) = (Identity::generate(), Identity::generate());
    let grant = |key: [u8; 32], actions: Vec<String>| Granted {
        key,
        read: true,
        actions,
    };
    let (granted_key, other_key) = (granted.public(), other.public());
    let options = |conf: String| Options {
        security: Security::On,
        network: true,
        conf,
        granted: vec![
            grant(granted_key, vec!["nt4.set".to_owned()]),
            grant(other_key, Vec::new()),
        ],
        ..Options::default()
    };

    let board = TestBoard::start_with("nt4-policy", options(String::new()));
    let network = Address::Network {
        host: board.network().expect("network way in").to_string(),
        key: None,
    };
    let connect_op = |id: Identity| {
        Orion::connect_with(
            &network,
            "op",
            orion::Options {
                identity: Some(id),
                timeout: Duration::from_secs(5),
                ..orion::Options::default()
            },
        )
        .expect("connect operator")
    };
    let update = Nt4ConfigUpdate {
        server: Some("127.0.0.1:5810"),
        name: Some("board-op"),
        period_ms: Some(25),
        max_payload: Some(512),
        publish: &["tank.level:litres=double@/Tank/level"],
        accept: &[],
    };

    // Unlisted non-root local user may read, but cannot set.
    let local = board.connect("local-tool").expect("local connect");
    let before = local.nt4_config().expect("local ask");
    assert_eq!(before.mode, "off");
    assert!(!before.overridden);
    if me() != 0 {
        let refused = local.set_nt4_config(&update).expect_err("unlisted local");
        assert!(refused.to_string().contains("nt4.uids"), "{refused}");
    }

    // Operator without `nt4.set` may read, but cannot set or reset.
    let ungranted = connect_op(other);
    assert_eq!(ungranted.nt4_config().expect("op ask").mode, "off");
    let refused = ungranted
        .set_nt4_config(&update)
        .expect_err("op without grant");
    assert!(
        refused.to_string().contains("needs the grant nt4.set"),
        "{refused}"
    );
    let refused_reset = ungranted
        .reset_nt4_config()
        .expect_err("reset without grant");
    assert!(
        refused_reset
            .to_string()
            .contains("needs the grant nt4.set"),
        "{refused_reset}"
    );

    // Operator WITH `nt4.set` succeeds and `orion/state` reflects the live config.
    let allowed = connect_op(granted);
    let now = allowed.set_nt4_config(&update).expect("granted op set");
    assert_eq!(now.mode, "client");
    assert_eq!(now.server, "127.0.0.1:5810");
    assert_eq!(now.name, "board-op");
    assert!(now.overridden);
    assert!(
        state_text(&local).contains("nt4: client 127.0.0.1:5810"),
        "{}",
        state_text(&local)
    );

    let reset = allowed.reset_nt4_config().expect("granted op reset");
    assert_eq!(reset.mode, "off");
    assert!(!reset.overridden);
    drop((allowed, ungranted, local, board));

    // A local user listed in `nt4.uids` may configure NT4 with security on.
    let board2 = TestBoard::start_with("nt4-uids", options(format!("nt4.uids = {}\n", me())));
    let local2 = board2.connect("listed-local").expect("local2");
    let now2 = local2.set_nt4_config(&update).expect("listed local set");
    assert_eq!(now2.mode, "client");
    assert!(now2.overridden);
}
