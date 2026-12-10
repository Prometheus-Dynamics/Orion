//! What is declared, changed while the responder runs: what went is said goodbye to, and
//! nothing else; what is new is announced; an alias still declared keeps its claim.

use std::net::Ipv4Addr;
use std::time::{Duration, Instant};

use orion_mdns::packet::{Message, Name};
use orion_mdns::{Announce, Claim, Interface, ORION, Reach, Responder, Send, Service};

fn service(kind: &'static str, port: u16) -> Service {
    Service {
        kind: kind.into(),
        port,
        txt: vec![b"path=/".to_vec()],
        reach: Reach::everywhere(),
    }
}

/// Everything `responder` sends from now until `end`, alone on its network.
fn run(responder: &mut Responder, now: &mut Instant, end: Instant) -> Vec<Message> {
    let mut sent = Vec::new();
    loop {
        let due = responder.due().max(*now);
        if due > end {
            *now = end;
            return sent;
        }
        *now = due;
        sent.extend(responder.poll(due).into_iter().map(|send| send.message));
    }
}

/// The names `messages` say something of, with each record's TTL.
fn named(messages: &[Message]) -> Vec<(String, u32)> {
    messages
        .iter()
        .flat_map(|message| &message.answers)
        .map(|record| (dotted(&record.name), record.ttl))
        .collect()
}

fn dotted(name: &Name) -> String {
    name.0
        .iter()
        .map(|label| String::from_utf8_lossy(label).into_owned())
        .collect::<Vec<_>>()
        .join(".")
}

#[test]
fn a_service_and_an_alias_declared_again_go_and_come_and_the_rest_stays() {
    let start = Instant::now();
    let mut now = start;
    let mut responder = Responder::new(
        Announce {
            name: "board".to_owned(),
            tag: "0001".to_owned(),
            services: vec![service(ORION, 9200), service("_http._tcp", 5800)],
            aliases: vec!["camera".to_owned(), "kept".to_owned()],
        },
        start,
        7,
    );
    responder.interfaces(
        vec![Interface {
            name: "eth0".to_owned(),
            index: 2,
            v4: vec![Ipv4Addr::new(10, 0, 0, 1)],
            v6: Vec::new(),
        }],
        start,
    );
    run(&mut responder, &mut now, start + Duration::from_secs(5));
    assert!(responder.up());
    assert!(
        responder
            .aliases()
            .iter()
            .all(|(_, claim)| *claim == Claim::Held)
    );

    // `camera` and the web page go; `gauge` and a socket come; `kept` and the board's own stay.
    // A service of the comm core's own type, given with the declared ones, is not taken.
    let goodbye: Vec<Send> = responder.declare(
        vec![service(ORION, 1), service("_ws._tcp", 8000)],
        vec!["kept".to_owned(), "gauge".to_owned()],
        now,
    );
    let said = named(
        &goodbye
            .into_iter()
            .map(|send| send.message)
            .collect::<Vec<_>>(),
    );
    assert!(said.iter().all(|(_, ttl)| *ttl == 0), "{said:?}");
    let mut names: Vec<&str> = said.iter().map(|(name, _)| name.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(
        names,
        [
            "_http._tcp.local",
            "_services._dns-sd._udp.local",
            "board._http._tcp.local",
            "camera.local",
        ],
        "only what went is said goodbye to"
    );

    let end = now + Duration::from_secs(5);
    let after = run(&mut responder, &mut now, end);
    let told = named(&after);
    for name in [
        "board._ws._tcp.local",
        "gauge.local",
        "board._orion._tcp.local",
    ] {
        assert!(
            told.iter().any(|(said, ttl)| said == name && *ttl > 0),
            "{name} announced: {told:?}"
        );
    }
    assert!(
        !told
            .iter()
            .any(|(said, ttl)| (said == "camera.local" || said.contains("_http")) && *ttl > 0),
        "{told:?}"
    );
    assert!(
        !after
            .iter()
            .flat_map(|message| &message.answers)
            .any(|record| matches!(&record.data, orion_mdns::packet::Data::Srv { port: 1, .. })),
        "the own service kept its port"
    );
    let mut aliases = responder.aliases();
    aliases.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        aliases,
        [
            ("gauge".to_owned(), Claim::Held),
            ("kept".to_owned(), Claim::Held)
        ]
    );
}
