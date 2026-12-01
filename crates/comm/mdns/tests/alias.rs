//! Names a board also answers to: claimed apart from its own, never renamed, and tried again
//! when the board that has one lets it go. Boards on one network, without sockets: what each
//! sends, the others hear.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use orion_mdns::packet::{A, Data, IN, Message, Name, Question};
use orion_mdns::{ASK_AGAIN, Announce, Claim, Interface, ORION, Reach, Responder, Service};

/// A board `name` at 10.0.0.`last`, which also answers to `aliases`.
fn board(name: &str, last: u8, aliases: &[&str], start: Instant) -> Responder {
    let mut responder = Responder::new(
        Announce {
            name: name.to_owned(),
            tag: format!("{last:04x}"),
            services: vec![Service {
                kind: ORION.into(),
                port: 9200,
                txt: Vec::new(),
                reach: Reach::everywhere(),
            }],
            aliases: aliases.iter().map(|&alias| alias.to_owned()).collect(),
        },
        start,
        u64::from(last) * 7919,
    );
    responder.interfaces(
        vec![Interface {
            name: "eth0".to_owned(),
            index: 2,
            v4: vec![Ipv4Addr::new(10, 0, 0, last)],
            v6: Vec::new(),
        }],
        start,
    );
    responder
}

/// Boards on one network, and the time.
struct Network {
    boards: Vec<(u8, Responder)>,
    now: Instant,
}

impl Network {
    fn new(start: Instant) -> Self {
        Self {
            boards: Vec::new(),
            now: start,
        }
    }

    fn add(&mut self, name: &str, last: u8, aliases: &[&str]) {
        self.boards
            .push((last, board(name, last, aliases, self.now)));
    }

    /// Board at 10.0.0.`last`.
    fn at(&self, last: u8) -> &Responder {
        &self
            .boards
            .iter()
            .find(|(at, _)| *at == last)
            .expect("a board")
            .1
    }

    /// Carries `message` from 10.0.0.`from` to every other board.
    fn carry(&mut self, from: u8, message: &Message) {
        let now = self.now;
        let sender = SocketAddr::from(([10, 0, 0, from], orion_mdns::PORT));
        for (last, board) in &mut self.boards {
            if *last != from {
                board.heard(2, sender, message, now);
            }
        }
    }

    /// Runs every board for `time`, each message heard by the others as it is sent.
    fn run(&mut self, time: Duration) {
        let end = self.now + time;
        loop {
            let Some(due) = self.boards.iter().map(|(_, b)| b.due()).min() else {
                return;
            };
            let due = due.max(self.now);
            if due > end {
                self.now = end;
                return;
            }
            self.now = due;
            for at in 0..self.boards.len() {
                let (from, sent) = {
                    let (last, board) = &mut self.boards[at];
                    (*last, board.poll(due))
                };
                for send in sent {
                    self.carry(from, &send.message);
                }
            }
        }
    }

    /// Board `last` stops: its goodbye is heard, and it is gone.
    fn leave(&mut self, last: u8) {
        let at = self
            .boards
            .iter()
            .position(|(at, _)| *at == last)
            .expect("a board");
        let (_, board) = self.boards.remove(at);
        for send in board.goodbye() {
            self.carry(last, &send.message);
        }
    }

    /// Board `last` takes the name `name`, keeping `keep`: its goodbye for what it had is
    /// heard.
    fn rename(&mut self, last: u8, name: &str, keep: Option<&str>) {
        let now = self.now;
        let (_, board) = self
            .boards
            .iter_mut()
            .find(|(at, _)| *at == last)
            .expect("a board");
        let goodbye = board.rename(name, keep, now);
        for send in goodbye {
            self.carry(last, &send.message);
        }
    }

    /// Board `last` is gone without a word (unplugged).
    fn pulled(&mut self, last: u8) {
        self.boards.retain(|(at, _)| *at != last);
    }

    /// Who answers a question for `host`'s address: the addresses said.
    fn ask(&mut self, host: &str) -> Vec<[u8; 4]> {
        let name = Name::dotted(host).expect("a name");
        let question = Message {
            questions: vec![Question {
                name: name.clone(),
                kind: A,
                class: IN,
            }],
            ..Message::default()
        };
        let asker = SocketAddr::from(([10, 0, 0, 200], orion_mdns::PORT));
        let now = self.now + Duration::from_secs(2);
        let mut said = Vec::new();
        for (_, board) in &mut self.boards {
            board.heard(2, asker, &question, now);
            for send in board.poll(now + Duration::from_millis(200)) {
                for record in send.message.answers {
                    if let Data::A(address) = record.data
                        && record.name == name
                    {
                        said.push(address);
                    }
                }
            }
        }
        self.now = now + Duration::from_millis(200);
        said.sort_unstable();
        said
    }
}

fn claim(network: &Network, last: u8, alias: &str) -> Claim {
    network
        .at(last)
        .aliases()
        .into_iter()
        .find(|(name, _)| name == alias)
        .expect("the alias")
        .1
}

#[test]
fn an_alias_is_probed_for_then_answered_beside_the_boards_own_name() {
    let mut network = Network::new(Instant::now());
    network.add("board-1", 1, &["camera"]);
    assert_eq!(claim(&network, 1, "camera"), Claim::Probing);
    network.run(Duration::from_secs(3));
    assert_eq!(claim(&network, 1, "camera"), Claim::Held);
    assert_eq!(network.ask("camera.local"), [[10, 0, 0, 1]]);
    assert_eq!(network.ask("board-1.local"), [[10, 0, 0, 1]]);
}

#[test]
fn a_second_board_does_not_claim_an_alias_another_holds_and_keeps_its_own_name() {
    let mut network = Network::new(Instant::now());
    network.add("board-1", 1, &["camera"]);
    network.run(Duration::from_secs(3));
    network.add("board-2", 2, &["camera"]);
    network.run(Duration::from_secs(5));
    assert_eq!(claim(&network, 1, "camera"), Claim::Held);
    assert_eq!(claim(&network, 2, "camera"), Claim::Taken);
    // Not renamed: the second board's own name answers, the alias only from the first.
    assert_eq!(network.at(2).name(), "board-2");
    assert!(network.at(2).up());
    assert_eq!(network.ask("camera.local"), [[10, 0, 0, 1]]);
    assert_eq!(network.ask("board-2.local"), [[10, 0, 0, 2]]);
    // Still not claimed after it asks again: the first still answers.
    network.run(ASK_AGAIN * 2);
    assert_eq!(claim(&network, 2, "camera"), Claim::Taken);
}

#[test]
fn an_alias_let_go_with_a_goodbye_is_claimed_by_the_board_that_waited() {
    let mut network = Network::new(Instant::now());
    network.add("board-1", 1, &["camera"]);
    network.run(Duration::from_secs(3));
    network.add("board-2", 2, &["camera"]);
    network.run(Duration::from_secs(5));
    network.leave(1);
    // At once, not at its next question: within one probing.
    network.run(Duration::from_secs(2));
    assert_eq!(claim(&network, 2, "camera"), Claim::Held);
    assert_eq!(network.ask("camera.local"), [[10, 0, 0, 2]]);
}

#[test]
fn an_alias_whose_board_is_gone_without_a_word_is_claimed_once_unanswered() {
    let mut network = Network::new(Instant::now());
    network.add("board-1", 1, &["camera"]);
    network.run(Duration::from_secs(3));
    network.add("board-2", 2, &["camera"]);
    network.run(Duration::from_secs(5));
    network.pulled(1);
    network.run(Duration::from_secs(5));
    assert_eq!(
        claim(&network, 2, "camera"),
        Claim::Taken,
        "not before it asks"
    );
    network.run(ASK_AGAIN);
    assert_eq!(claim(&network, 2, "camera"), Claim::Held);
}

#[test]
fn of_two_boards_probing_for_an_alias_at_once_one_holds_it() {
    let mut network = Network::new(Instant::now());
    network.add("board-1", 1, &["camera"]);
    network.add("board-2", 2, &["camera"]);
    network.run(Duration::from_secs(6));
    let claims = [claim(&network, 1, "camera"), claim(&network, 2, "camera")];
    assert_eq!(
        claims.iter().filter(|c| **c == Claim::Held).count(),
        1,
        "{claims:?}"
    );
    assert_eq!(
        claims.iter().filter(|c| **c == Claim::Taken).count(),
        1,
        "{claims:?}"
    );
    assert_eq!(network.ask("camera.local").len(), 1);
    // Each still has its own name.
    assert_eq!(network.ask("board-1.local"), [[10, 0, 0, 1]]);
    assert_eq!(network.ask("board-2.local"), [[10, 0, 0, 2]]);
}

#[test]
fn a_held_alias_says_goodbye_with_the_rest() {
    let mut network = Network::new(Instant::now());
    network.add("board-1", 1, &["camera"]);
    network.run(Duration::from_secs(3));
    let bye = network.at(1).goodbye();
    let named: Vec<String> = bye
        .iter()
        .flat_map(|send| &send.message.answers)
        .filter(|record| record.ttl == 0)
        .map(|record| record.name.to_string())
        .collect();
    assert!(
        named.iter().any(|name| name == "camera.local."),
        "{named:?}"
    );
}

#[test]
fn a_renamed_board_answers_to_its_new_name_and_to_the_name_it_had() {
    let mut network = Network::new(Instant::now());
    network.add("board-5a1e", 1, &["camera"]);
    network.run(Duration::from_secs(3));
    network.rename(1, "left", Some("board-5a1e"));
    assert!(!network.at(1).up(), "probing for the new name");
    network.run(Duration::from_secs(3));
    assert_eq!(network.at(1).name(), "left");
    assert_eq!(claim(&network, 1, "board-5a1e"), Claim::Held);
    assert_eq!(network.ask("left.local"), [[10, 0, 0, 1]]);
    assert_eq!(network.ask("board-5a1e.local"), [[10, 0, 0, 1]]);
    assert_eq!(network.ask("camera.local"), [[10, 0, 0, 1]], "as declared");
    // Back to the name it had: nothing kept beside it.
    network.rename(1, "board-5a1e", None);
    network.run(Duration::from_secs(3));
    assert_eq!(network.ask("board-5a1e.local"), [[10, 0, 0, 1]]);
    assert!(network.ask("left.local").is_empty());
}

#[test]
fn two_boards_renamed_alike_still_answer_apart_by_the_names_they_had() {
    let mut network = Network::new(Instant::now());
    network.add("board-0001", 1, &[]);
    network.add("board-0002", 2, &[]);
    network.run(Duration::from_secs(3));
    network.rename(1, "left", Some("board-0001"));
    network.rename(2, "left", Some("board-0002"));
    network.run(Duration::from_secs(8));
    // The name is one board's; the other renames as a lost name does.
    let names = [network.at(1).name(), network.at(2).name()];
    assert!(names.contains(&"left"), "{names:?}");
    assert_ne!(names[0], names[1]);
    assert_eq!(network.ask("left.local").len(), 1);
    assert_eq!(network.ask("board-0001.local"), [[10, 0, 0, 1]]);
    assert_eq!(network.ask("board-0002.local"), [[10, 0, 0, 2]]);
}

#[test]
fn the_name_a_board_had_is_kept_though_another_answers_for_it() {
    let mut network = Network::new(Instant::now());
    // Another board that says the name is its alias, wrongly: it is this board's own.
    network.add("other", 2, &["board-0001"]);
    network.run(Duration::from_secs(3));
    network.add("board-0001", 1, &[]);
    network.run(Duration::from_secs(8));
    network.rename(1, "left", Some("board-0001"));
    network.run(Duration::from_secs(5));
    assert_eq!(claim(&network, 1, "board-0001"), Claim::Held);
    assert!(network.ask("board-0001.local").contains(&[10, 0, 0, 1]));
}
