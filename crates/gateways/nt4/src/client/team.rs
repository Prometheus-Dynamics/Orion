//! Team discovery is opt-in. Each reconnect starts a new race between the conventional
//! address and the hosts heard over mDNS. Only an NT4 WebSocket upgrade wins.
use std::collections::HashSet;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use orion_mdns::packet::{A, AAAA, Data, FLUSH, IN, Message, Name, PTR, Question, SRV};
use orion_mdns::{PORT, interfaces, socket};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// A team selector has its own syntax so literal servers, including 10.x.y.2, stay literal.
///
/// # Errors
///
/// An invalid team number after the `team/` prefix.
pub fn team_number(host: &str) -> Result<Option<u16>, &'static str> {
    let Some(number) = host.strip_prefix("team/") else {
        return Ok(None);
    };
    number
        .parse::<u16>()
        .ok()
        .filter(|n| (1..=25599).contains(n) && number.bytes().all(|b| b.is_ascii_digit()))
        .map(Some)
        .ok_or("team number must be in 1..=25599")
}

/// The conventional team address is always a candidate, even without multicast.
fn direct_ip(team: u16) -> Ipv4Addr {
    Ipv4Addr::new(10, (team / 100) as u8, (team % 100) as u8, 2)
}

/// The fixed address for services that use the team number independently of NT4.
#[must_use]
pub fn team_address(host: &str) -> Option<Ipv4Addr> {
    team_number(host).ok().flatten().map(direct_ip)
}

// Bound both the retained answers and the number of concurrent handshakes per attempt.
const LIMIT: usize = 32;

struct Browse {
    service: Name,
    instances: Vec<Name>,
    hosts: Vec<(Name, u16)>,
    addresses: Vec<(Name, IpAddr)>,
}

impl Browse {
    fn new(team: u16, port: u16) -> Self {
        let hosts = [
            format!("roboRIO-{team}-FRC.local"),
            "robot.local".to_owned(),
        ]
        .map(|host| (Name::dotted(&host).expect("host"), port));
        Self {
            service: Name::dotted("_networktables._tcp.local").expect("service"),
            instances: Vec::new(),
            hosts: hosts.into(),
            addresses: Vec::new(),
        }
    }

    fn instance(&self, name: &Name) -> bool {
        name.0.len() == self.service.0.len() + 1
            && name.0[1..]
                .iter()
                .zip(&self.service.0)
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
    }

    fn question(&self) -> Vec<u8> {
        let mut ask = Message::default();
        let mut add = |name: &Name, kind| {
            ask.questions.push(Question {
                name: name.clone(),
                kind,
                class: IN,
            });
        };
        add(&self.service, PTR);
        for name in &self.instances {
            add(name, SRV);
        }
        for (host, _) in &self.hosts {
            add(host, A);
            add(host, AAAA);
        }
        ask.write()
    }

    /// Answers may come in any order or in separate responses. Records on two different
    /// interfaces are never combined. A service can name a host other than either alias.
    fn hear(&mut self, packet: &[u8], index: u32) -> Vec<SocketAddr> {
        let Ok(message) = Message::read(packet) else {
            return vec![];
        };
        if !message.response {
            return vec![];
        }
        let records = message
            .answers
            .iter()
            .chain(&message.additional)
            .filter(|r| r.ttl > 0 && r.class & !FLUSH == IN);
        for r in records.clone() {
            match &r.data {
                Data::Ptr(name) if r.name == self.service && self.instance(name) => {
                    if self.instances.len() < LIMIT && !self.instances.contains(name) {
                        self.instances.push(name.clone());
                    }
                }
                Data::Srv { port, target, .. }
                    if *port != 0 && self.instance(&r.name) && !target.0.is_empty() =>
                {
                    let entry = (target.clone(), *port);
                    if self.hosts.len() < LIMIT && !self.hosts.contains(&entry) {
                        self.hosts.push(entry);
                    }
                }
                _ => {}
            }
        }
        for r in records {
            let ip = match r.data {
                Data::A(bytes) => IpAddr::from(bytes),
                Data::Aaaa(bytes) => IpAddr::from(bytes),
                _ => continue,
            };
            let ip = ip.to_canonical();
            if ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_loopback()
                || matches!(ip, IpAddr::V4(ip) if ip.is_broadcast())
            {
                continue;
            }
            let entry = (r.name.clone(), ip);
            if self.addresses.len() < LIMIT * 2 && !self.addresses.contains(&entry) {
                self.addresses.push(entry);
            }
        }
        let mut found = Vec::new();
        for (host, port) in &self.hosts {
            for (name, ip) in &self.addresses {
                if name == host {
                    let addr = socket::scoped(SocketAddr::new(*ip, *port), index);
                    if !found.contains(&addr) {
                        found.push(addr);
                    }
                }
            }
        }
        found
    }
}

async fn listen(
    socket: UdpSocket,
    group: SocketAddr,
    index: u32,
    mut browse: Browse,
    tx: mpsc::Sender<SocketAddr>,
) {
    let mut asked = tokio::time::interval(Duration::from_secs(1));
    asked.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sent = HashSet::new();
    let mut buf = [0u8; 9000];
    loop {
        tokio::select! {
            _ = asked.tick() => {
                if socket.send_to(&browse.question(), group).await.is_err() { return; }
            }
            packet = socket.recv_from(&mut buf) => {
                let Ok((len, from)) = packet else { return };
                if from.port() != PORT { continue }
                for addr in browse.hear(&buf[..len], index) {
                    if sent.insert(addr) && tx.send(addr).await.is_err() { return; }
                }
            }
        }
    }
}

pub(super) async fn connect<T, F, Fut>(team: u16, port: u16, dial: F) -> io::Result<T>
where
    T: Send + 'static,
    F: Fn(SocketAddr) -> Fut,
    Fut: Future<Output = io::Result<T>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(LIMIT);
    let mut links = JoinSet::new();
    // A missing or restricted multicast interface never prevents a direct connection.
    for link in interfaces(&[]).unwrap_or_default() {
        let i = link.index;
        if !link.v4.is_empty()
            && let Ok(s) = socket::open(&link.name, i)
        {
            links.spawn(listen(
                s,
                socket::group(),
                i,
                Browse::new(team, port),
                tx.clone(),
            ));
        }
        if !link.v6.is_empty()
            && let Ok(s) = socket::open_v6(&link.name, i)
        {
            links.spawn(listen(
                s,
                socket::group_v6(i),
                i,
                Browse::new(team, port),
                tx.clone(),
            ));
        }
    }
    drop(tx);
    // Dropping both JoinSets on success, timeout or shutdown cancels every losing attempt.
    first(team, port, rx, dial).await
}

async fn first<T, F, Fut>(
    team: u16,
    port: u16,
    mut rx: mpsc::Receiver<SocketAddr>,
    dial: F,
) -> io::Result<T>
where
    T: Send + 'static,
    F: Fn(SocketAddr) -> Fut,
    Fut: Future<Output = io::Result<T>> + Send + 'static,
{
    let direct = SocketAddr::new(direct_ip(team).into(), port);
    let mut attempts = JoinSet::new();
    let mut tried = HashSet::from([direct]);
    attempts.spawn(dial(direct));
    let mut listening = true;
    let mut last = io::Error::from(io::ErrorKind::NotFound);
    while listening || !attempts.is_empty() {
        tokio::select! {
            next = rx.recv(), if listening => match next {
                Some(addr) if tried.insert(addr) => {
                    attempts.spawn(dial(addr));
                    listening = tried.len() < LIMIT;
                }
                Some(_) => {}
                None => listening = false,
            },
            Some(done) = attempts.join_next(), if !attempts.is_empty() => match done {
                Ok(Ok(socket)) => return Ok(socket),
                Ok(Err(error)) => last = error,
                Err(error) => last = io::Error::other(error),
            }
        }
    }
    Err(last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use orion_mdns::packet::Record;
    use std::cell::RefCell;

    fn record(name: &str, data: Data) -> Record {
        Record {
            name: Name::dotted(name).expect("name"),
            data,
            class: IN | FLUSH,
            ttl: 120,
        }
    }

    fn response(answers: Vec<Record>) -> Vec<u8> {
        Message {
            response: true,
            answers,
            ..Message::default()
        }
        .write()
    }

    #[tokio::test]
    async fn only_mdns_reaches_the_server_while_the_team_address_stalls() {
        let mut link = Browse::new(6390, 5810);
        let query = Message::read(&link.question()).expect("query");
        assert!(
            query
                .questions
                .iter()
                .any(|q| q.kind == PTR && q.name == link.service)
        );
        for name in ["robot.local", "roboRIO-6390-FRC.local"] {
            for kind in [A, AAAA] {
                assert!(
                    query
                        .questions
                        .iter()
                        .any(|q| q.kind == kind && q.name == Name::dotted(name).expect("host"))
                );
            }
        }
        let service = "table._networktables._tcp.local";
        let mut packet = response(vec![record(
            "_networktables._tcp.local",
            Data::Ptr(Name::dotted(service).expect("instance")),
        )]);
        assert!(link.hear(&packet, 7).is_empty());
        assert!(
            Message::read(&link.question())
                .expect("query")
                .questions
                .iter()
                .any(|q| q.kind == SRV && q.name == Name::dotted(service).expect("instance"))
        );
        packet = response(vec![record(
            service,
            Data::Srv {
                priority: 0,
                weight: 0,
                port: 5910,
                target: Name::dotted("controller.local").expect("host"),
            },
        )]);
        assert!(link.hear(&packet, 7).is_empty());
        let reply = response(vec![
            record("elsewhere.local", Data::A([192, 0, 2, 3])),
            record("robot.local", Data::A([192, 0, 2, 4])),
            record("CONTROLLER.local", Data::A([172, 31, 209, 222])),
        ]);
        let addrs = link.hear(&reply, 7);
        let server: SocketAddr = "172.31.209.222:5910".parse().expect("address");
        assert_eq!(addrs, ["192.0.2.4:5810".parse().expect("alias"), server]);
        let (tx, rx) = mpsc::channel(8);
        for at in addrs.iter().chain(&addrs) {
            tx.send(*at).await.expect("answer");
        }
        drop(tx);
        let attempted = RefCell::new(Vec::new());
        let dial = |at: SocketAddr| {
            attempted.borrow_mut().push(at);
            async move {
                if at == server {
                    Ok(at)
                } else if at.ip() == Ipv4Addr::new(10, 63, 90, 2) {
                    std::future::pending().await
                } else {
                    Err(io::ErrorKind::InvalidData.into())
                }
            }
        };
        let chosen = tokio::time::timeout(Duration::from_secs(1), first(6390, 5810, rx, dial))
            .await
            .expect("discovery must not wait for the team IP")
            .expect("joined");
        assert_eq!(chosen, server);
        assert_eq!(
            attempted.borrow().as_slice(),
            ["10.63.90.2:5810".parse().expect("team"), addrs[0], server]
        );
    }

    #[tokio::test]
    async fn direct_connection_does_not_wait_for_an_announcement() {
        assert_eq!(team_address("team/254"), Some(Ipv4Addr::new(10, 2, 54, 2)));
        assert_eq!(team_address("10.2.54.2"), None);
        let (_tx, rx) = mpsc::channel(1);
        let chosen = tokio::time::timeout(
            Duration::from_secs(1),
            first(254, 5810, rx, |at| async move { Ok(at) }),
        )
        .await
        .expect("no mDNS delay")
        .expect("joined");
        assert_eq!(chosen.to_string(), "10.2.54.2:5810");
    }

    #[test]
    fn a_scoped_host_answer_is_usable_only_on_its_link() {
        let mut link = Browse::new(6390, 5810);
        let mut old = record("robot.local", Data::A([192, 0, 2, 5]));
        old.ttl = 0;
        let reply = response(vec![
            old,
            record("robot.local", Data::A([127, 0, 0, 1])),
            record("roboRIO-123-FRC.local", Data::A([192, 0, 2, 6])),
            record(
                "roborio-6390-frc.local",
                Data::Aaaa(std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 2).octets()),
            ),
        ]);
        assert!(link.hear(&[0; 2], 3).is_empty());
        assert_eq!(
            link.hear(&reply, 3),
            ["[fe80::2%3]:5810".parse::<SocketAddr>().expect("scoped")]
        );
    }
}
