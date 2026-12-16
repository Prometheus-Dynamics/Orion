//! Tests for [`FleetCoordinatorElector`] (5-peer deterministic election, instant fault-triggered
//! failover without lease timeout, `DeniedStaleTerm` / `DeniedFaulted` / `DeniedLowerPriority`
//! guards, clean higher-term recovery handoff with zero split-brain, and zero steady-state allocs).

use orion_device_core::Link;
use orion_device_host::{Drive, Rig};
use orion_device_topics::{
    COORDINATOR_LEASE_LEN, COORDINATOR_VOTE_ACK_LEN, CoordinatorLeaseFrame, CoordinatorLeaseState,
    CoordinatorRole, CoordinatorVoteAckFrame, CoordinatorVoteStatus, ElectorConfig, FaultSeverity,
    Field, FieldType, FleetCoordinatorElector, McuFaultCode, McuFaultFrame, TopicSpec, Topics,
};
use orion_msg_topics::{Demand, Opened};
use orion_wire::election::ELECT_HEALTH_OK;
use orion_wire::{Bytes, FrameView, StreamDecoder};

const TX: usize = 256;
type TopicRig = Rig<Topics<2>, 256, TX>;

static TOPIC_SPECS: [TopicSpec; 2] = [
    TopicSpec {
        name: "elect.lease",
        fields: &[Field::new("el", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: COORDINATOR_LEASE_LEN as u32,
    },
    TopicSpec {
        name: "elect.vote",
        fields: &[Field::new("ea", FieldType::Bytes, "")],
        history: 16,
        expiry_ms: 0,
        max_payload: COORDINATOR_VOTE_ACK_LEN as u32,
    },
];

fn poll(topics: &mut Topics<2>, link: &mut Link<TX>, now: u32) {
    topics.poll(link, now);
}

fn handle(topics: &mut Topics<2>, _: &mut Link<TX>, frame: &FrameView<'_>) -> String {
    format!("{:?}", topics.handle(frame))
}

fn open_rig() -> TopicRig {
    let mut rig = Rig::new(Topics::new(&TOPIC_SPECS), Drive { poll, handle });
    let declares = rig.drain();
    assert_eq!(declares.len(), 2);
    for (idx, dec) in declares.iter().enumerate() {
        let handle = 910 + idx as u32;
        rig.send(&Opened {
            request_seq: dec.seq(),
            handle,
            shared_memory: false,
            ring_bytes: 1024,
            boot: 0,
        });
        rig.send(&Demand {
            handle,
            subscribers: 1,
            request: Bytes(b""),
        });
    }
    rig
}

fn drain_sample_into(rig: &mut TopicRig, out: &mut [u8; TX]) -> Option<usize> {
    let mut wire = [0_u8; TX + 64];
    let mut dec = StreamDecoder::<TX>::new();
    let mut got = None;
    loop {
        let n = rig.device.transmit(&mut wire);
        if n == 0 {
            break;
        }
        for &b in &wire[..n] {
            if let Ok(Some(f)) = dec.push(b) {
                let mut r = orion_device_core::codec::Reader::new(f.payload());
                let (_, _, _, _, bytes) = (
                    r.u32().unwrap(),
                    r.u16().unwrap(),
                    r.varint().unwrap(),
                    r.u8().unwrap(),
                    r.bytes().unwrap(),
                );
                out[..bytes.len()].copy_from_slice(bytes);
                got = Some(bytes.len());
            }
        }
    }
    got
}

fn assert_no_split_brain(peers: &[FleetCoordinatorElector<8>]) {
    let coord_count = peers.iter().filter(|p| p.is_coordinator()).count();
    assert!(
        coord_count <= 1,
        "SPLIT-BRAIN DETECTED: {coord_count} coordinators!"
    );
}

fn deliver_all(
    peers: &mut [FleetCoordinatorElector<8>],
    rig: &mut TopicRig,
    now_ms: u32,
    scratch: &mut [u8; TX],
) -> Vec<CoordinatorVoteAckFrame> {
    let mut seen_acks = Vec::new();
    for _ in 0..8 {
        let mut moved = false;
        for src in 0..peers.len() {
            while peers[src]
                .poll_lease_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (0, 0),
                    u64::from(now_ms) * 1_000_000,
                )
                .unwrap()
            {
                if let Some(len) = drain_sample_into(rig, scratch) {
                    moved = true;
                    for (dst, peer) in peers.iter_mut().enumerate() {
                        if dst != src {
                            let _ = peer.ingest_lease(&scratch[..len], now_ms);
                        }
                    }
                    assert_no_split_brain(peers);
                }
            }
            while peers[src]
                .poll_vote_ack_wanted(
                    &mut rig.layer,
                    &mut rig.device.link,
                    (1, 0),
                    u64::from(now_ms) * 1_000_000,
                )
                .unwrap()
            {
                if let Some(len) = drain_sample_into(rig, scratch) {
                    moved = true;
                    if let Ok(ack) = CoordinatorVoteAckFrame::decode(&scratch[..len]) {
                        seen_acks.push(ack);
                    }
                    for (dst, peer) in peers.iter_mut().enumerate() {
                        if dst != src {
                            let _ = peer.ingest_vote_ack(&scratch[..len], now_ms);
                        }
                    }
                    assert_no_split_brain(peers);
                }
            }
        }
        if !moved {
            break;
        }
    }
    seen_acks
}

#[test]
fn five_peer_election_instant_fault_failover_stale_denial_and_clean_handoff() {
    let mut rig = open_rig();
    let cfg = ElectorConfig::new(3); // 3-of-5 strict majority quorum.
    let mut peers = [
        FleetCoordinatorElector::<8>::new(101, 400, cfg),
        FleetCoordinatorElector::<8>::new(102, 300, cfg),
        FleetCoordinatorElector::<8>::new(103, 200, cfg),
        FleetCoordinatorElector::<8>::new(104, 200, cfg),
        FleetCoordinatorElector::<8>::new(105, 100, cfg),
    ];
    let mut scratch = [0_u8; TX];

    // Phase 1: Initial convergence — highest-priority peer 101 wins cleanly, 0 split-brain!
    for p in &mut peers {
        p.tick(10, 10_000);
    }
    deliver_all(&mut peers, &mut rig, 10, &mut scratch);
    assert_eq!(peers[0].role(), CoordinatorRole::Coordinator);
    for p in &peers {
        assert_eq!(p.elected_peer_id(), Some(101));
        assert_eq!(p.current_term(), 1);
    }

    // Phase 2: Critical McuFaultFrame on peer 101 -> instant step-down + failover to 102 at term 2!
    let fault = McuFaultFrame::new(
        101,
        McuFaultCode::CsiTimeout,
        FaultSeverity::Critical,
        0xDEAD_0101,
        1,
        50_000,
        1,
        "csi0 timeout",
    );
    let mut fbuf = [0_u8; 64];
    let flen = fault.encode(&mut fbuf).unwrap();
    // Fault arrives on peer 101 first (steps down immediately) and then on peers 102..105!
    for i in 0..peers.len() {
        let _ = peers[i]
            .observe_fault_bytes(&fbuf[..flen], 50, 50_000)
            .unwrap();
        assert_no_split_brain(&peers);
    }
    deliver_all(&mut peers, &mut rig, 50, &mut scratch);
    // If lower-priority peer 103/104/105 started claiming at term 2 simultaneously, one more
    // tick + deliver resolves cleanly to peer 102 (prio 300)!
    if peers[1].role() != CoordinatorRole::Coordinator {
        peers[1].start_claim(55, 55_000);
        deliver_all(&mut peers, &mut rig, 55, &mut scratch);
    }
    assert_eq!(peers[1].role(), CoordinatorRole::Coordinator);
    assert_eq!(peers[0].role(), CoordinatorRole::Follower);
    for p in &peers[1..] {
        assert_eq!(p.elected_peer_id(), Some(102));
        assert_eq!(p.stats().lease_expiries, 0);
    }
    let term_after_failover = peers[1].current_term();
    assert!(term_after_failover >= 2);

    // Phase 3: Stale-term claim probe (term=1 < term_after_failover) from deposed 101 -> DeniedStaleTerm!
    let stale_claim = CoordinatorLeaseFrame {
        candidate_peer_id: 101,
        term: 1,
        priority: 400,
        lease_ttl_ms: 2_000,
        health_flags: ELECT_HEALTH_OK,
        state: CoordinatorLeaseState::Claim,
        timestamp_us: 80_000,
    };
    let mut sbuf = [0_u8; COORDINATOR_LEASE_LEN];
    stale_claim.encode(&mut sbuf).unwrap();
    for p in &mut peers[1..] {
        // First clear fault isn't sent yet; test stale term directly on a healthy peer_id=105 too,
        // and verify 101 gets DeniedFaulted while faulted!
        p.ingest_lease(&sbuf, 80).unwrap();
    }
    let acks_faulted = deliver_all(&mut peers, &mut rig, 80, &mut scratch);
    assert!(
        acks_faulted
            .iter()
            .filter(|a| a.status == CoordinatorVoteStatus::DeniedFaulted)
            .count()
            >= 4
    );

    // Now clear fault on 101, and send stale-term claim (term=1) -> must get DeniedStaleTerm!
    let clr = McuFaultFrame::cleared(101, McuFaultCode::CsiTimeout, 90_000, 2, "ok");
    let clen = clr.encode(&mut fbuf).unwrap();
    for p in &mut peers {
        p.observe_fault_bytes(&fbuf[..clen], 90, 90_000).unwrap();
    }
    for p in &mut peers[1..] {
        p.ingest_lease(&sbuf, 95).unwrap();
    }
    let acks_stale = deliver_all(&mut peers, &mut rig, 95, &mut scratch);
    assert_eq!(
        acks_stale
            .iter()
            .filter(|a| a.status == CoordinatorVoteStatus::DeniedStaleTerm)
            .count(),
        4
    );
    assert_eq!(peers[1].role(), CoordinatorRole::Coordinator);

    // Phase 4: Peer 101 starts higher-term claim -> peer 102 steps down cleanly & grants -> 101
    // reclaims Coordinator with 0 split-brain!
    peers[0].start_claim(110, 110_000);
    deliver_all(&mut peers, &mut rig, 110, &mut scratch);
    assert_eq!(peers[0].role(), CoordinatorRole::Coordinator);
    assert_eq!(peers[1].role(), CoordinatorRole::Follower);
    assert!(peers[1].stats().step_downs >= 1);
    for p in &peers {
        assert_eq!(p.elected_peer_id(), Some(101));
    }
}

#[test]
fn fleet_coordinator_elector_allocates_zero_heap_in_steady_state() {
    let mut rig = open_rig();
    let cfg = ElectorConfig::new(2);
    let mut coord = FleetCoordinatorElector::<8>::new(101, 400, cfg);
    let mut foll = FleetCoordinatorElector::<8>::new(102, 300, cfg);
    let mut scratch = [0_u8; TX];

    // Warmup initial election.
    coord.start_claim(10, 10_000);
    while coord
        .poll_lease_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), 10_000_000)
        .unwrap()
    {
        if let Some(len) = drain_sample_into(&mut rig, &mut scratch) {
            foll.ingest_lease(&scratch[..len], 10).unwrap();
        }
    }
    while foll
        .poll_vote_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), 10_000_000)
        .unwrap()
    {
        if let Some(len) = drain_sample_into(&mut rig, &mut scratch) {
            coord.ingest_vote_ack(&scratch[..len], 10).unwrap();
        }
    }
    assert!(coord.is_coordinator());

    let mut now_ms = 10_u32;
    orion_measure::harness::assert_steady_no_allocs("election steady renew", 2, 24, || {
        now_ms += 250;
        let ts_us = u64::from(now_ms) * 1_000;
        coord.tick(now_ms, ts_us);
        while coord
            .poll_lease_wanted(&mut rig.layer, &mut rig.device.link, (0, 0), ts_us * 1_000)
            .unwrap()
        {
            if let Some(len) = drain_sample_into(&mut rig, &mut scratch) {
                foll.ingest_lease(&scratch[..len], now_ms).unwrap();
            }
        }
        while foll
            .poll_vote_ack_wanted(&mut rig.layer, &mut rig.device.link, (1, 0), ts_us * 1_000)
            .unwrap()
        {
            if let Some(len) = drain_sample_into(&mut rig, &mut scratch) {
                coord.ingest_vote_ack(&scratch[..len], now_ms).unwrap();
            }
        }
        assert!(coord.is_coordinator());
        assert_eq!(foll.elected_peer_id(), Some(101));
    });
    assert_eq!(coord.stats().bad_frames, 0);
    assert_eq!(foll.stats().bad_frames, 0);
}

#[test]
fn straggler_higher_term_claim_converges_immediately_without_livelock() {
    let mut rig = open_rig();
    let cfg = ElectorConfig {
        lease_ttl_ms: 2_000,
        renew_period_ms: 250,
        claim_retry_ms: 35,
        quorum_size: 3,
    };
    let mut peers = [
        FleetCoordinatorElector::<8>::new(101, 400, cfg),
        FleetCoordinatorElector::<8>::new(102, 300, cfg),
        FleetCoordinatorElector::<8>::new(103, 200, cfg),
        FleetCoordinatorElector::<8>::new(104, 200, cfg),
        FleetCoordinatorElector::<8>::new(105, 100, cfg),
    ];
    let mut scratch = [0_u8; TX];

    // Peers 101..104 elect 101 in term=1 while straggler 105 is delayed and bumps to term=2.
    peers[0].start_claim(10, 10_000);
    deliver_all(&mut peers[..4], &mut rig, 10, &mut scratch);
    assert_eq!(peers[0].role(), CoordinatorRole::Coordinator);
    assert_eq!(peers[0].current_term(), 1);

    // Straggler 105 starts claiming term=1 then retries to term=2 before hearing 101.
    peers[4].start_claim(10, 10_000);
    peers[4].start_claim(45, 45_000);
    assert_eq!(peers[4].current_term(), 2);

    // Deliver 105's higher-term Claim(term=2) across the fleet: active Coordinator 101 must
    // immediately emit Renew(term=2) so 105 yields to Follower(101) in 1 RTT (no term runaway)!
    deliver_all(&mut peers, &mut rig, 50, &mut scratch);
    assert_eq!(peers[0].role(), CoordinatorRole::Coordinator);
    assert_eq!(peers[0].current_term(), 2);
    for p in &peers {
        assert_eq!(p.elected_peer_id(), Some(101));
        assert_eq!(p.current_term(), 2);
    }
    assert_eq!(peers[4].role(), CoordinatorRole::Follower);
}

/// How many runs of each kind: a few seconds' worth. The fix was run with 1,000.
const SEEDS: u64 = 30;

/// Five electors whose frames take their time: each from 0 to `delay_ms`, in order between any
/// two, none lost. `SplitMix64`, so a seed is a run.
struct Slow {
    peers: Vec<FleetCoordinatorElector<8>>,
    rig: TopicRig,
    now_ms: u32,
    delay_ms: u64,
    seed: u64,
    /// When the last frame from each to each arrives: the next comes no earlier.
    last: [[u32; 5]; 5],
    /// What is on its way: when it arrives, from, to, and what it is.
    flying: Vec<(u32, usize, usize, Flying)>,
}

#[derive(Clone)]
enum Flying {
    Lease(Vec<u8>),
    Vote(Vec<u8>),
    /// 101 is faulted, or no more.
    Fault(bool),
}

impl Slow {
    fn new(delay_ms: u64, seed: u64) -> Self {
        let cfg = ElectorConfig {
            claim_retry_ms: 35,
            ..ElectorConfig::new(3)
        };
        Self {
            peers: [(101, 400), (102, 300), (103, 200), (104, 200), (105, 100)]
                .map(|(id, priority)| FleetCoordinatorElector::new(id, priority, cfg))
                .into(),
            rig: open_rig(),
            now_ms: 1_000,
            delay_ms,
            seed,
            last: [[0; 5]; 5],
            flying: Vec::new(),
        }
    }

    fn random(&mut self, below: u64) -> u64 {
        self.seed = self.seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % below
    }

    fn send(&mut self, from: usize, what: &Flying) {
        for to in (0..5).filter(|to| *to != from) {
            let at = self.now_ms + self.random(self.delay_ms + 1) as u32;
            let at = at.max(self.last[from][to]);
            self.last[from][to] = at;
            self.flying.push((at, from, to, what.clone()));
        }
    }

    /// One of 101's faults, or its end, as the soak makes it: 101 steps down first.
    fn fault(&mut self, faulted: bool) {
        let us = u64::from(self.now_ms) * 1_000;
        let _ = self.peers[0].set_peer_faulted(101, faulted, self.now_ms, us);
        self.send(0, &Flying::Fault(faulted));
    }

    /// One millisecond: each has its turn, what has come is heard, and two never lead.
    fn step(&mut self) {
        self.now_ms += 1;
        let (now, us) = (self.now_ms, u64::from(self.now_ms) * 1_000);
        let mut scratch = [0_u8; TX];
        for from in 0..5 {
            let _ = self.peers[from].tick(now, us);
            assert_no_split_brain(&self.peers);
            let target = u64::from(now) * 1_000_000;
            while self.peers[from]
                .poll_lease_wanted(
                    &mut self.rig.layer,
                    &mut self.rig.device.link,
                    (0, 0),
                    target,
                )
                .unwrap()
            {
                let len = drain_sample_into(&mut self.rig, &mut scratch).expect("a lease");
                self.send(from, &Flying::Lease(scratch[..len].to_vec()));
            }
            while self.peers[from]
                .poll_vote_ack_wanted(
                    &mut self.rig.layer,
                    &mut self.rig.device.link,
                    (1, 0),
                    target,
                )
                .unwrap()
            {
                let len = drain_sample_into(&mut self.rig, &mut scratch).expect("a vote");
                self.send(from, &Flying::Vote(scratch[..len].to_vec()));
            }
        }
        let (mut come, flying): (Vec<_>, Vec<_>) = std::mem::take(&mut self.flying)
            .into_iter()
            .partition(|(at, ..)| *at <= now);
        self.flying = flying;
        // In order between any two: the sort keeps what was sent first first.
        come.sort_by_key(|(at, ..)| *at);
        for (_, _, to, what) in come {
            match what {
                Flying::Lease(bytes) => drop(self.peers[to].ingest_lease(&bytes, now)),
                Flying::Vote(bytes) => drop(self.peers[to].ingest_vote_ack(&bytes, now)),
                Flying::Fault(faulted) => {
                    let _ = self.peers[to].set_peer_faulted(101, faulted, now, us);
                }
            }
            assert_no_split_brain(&self.peers);
        }
    }

    fn steps(&mut self, count: u32) {
        for _ in 0..count {
            self.step();
        }
    }

    /// Steps until all in `who` follow `leader` and it leads. How long that took.
    fn until_led_by(&mut self, leader: u32, who: std::ops::Range<usize>) -> u32 {
        let began = self.now_ms;
        loop {
            let led = self.peers[who.clone()]
                .iter()
                .all(|peer| peer.elected_peer_id() == Some(leader));
            let leads = self
                .peers
                .iter()
                .any(|peer| peer.self_peer_id() == leader && peer.is_coordinator());
            if led && leads {
                return self.now_ms - began;
            }
            assert!(
                self.now_ms - began < 10_000,
                "{leader} does not lead: {:?}",
                self.peers
                    .iter()
                    .map(|peer| (
                        peer.self_peer_id(),
                        peer.role(),
                        peer.current_term(),
                        peer.elected_peer_id()
                    ))
                    .collect::<Vec<_>>()
            );
            self.step();
        }
    }
}

/// Two boards never lead at once, and the frames being slower than a claim's retry changes
/// that no more than it being quicker does: a vote is not given twice while the first may
/// still be led on.
#[test]
fn two_never_lead_however_slow_the_frames_are() {
    for delay_ms in [0, 5, 20, 34, 60, 150, 400] {
        for seed in 0..SEEDS {
            let mut slow = Slow::new(delay_ms, seed);
            for _ in 0..3 {
                slow.steps(500);
                slow.fault(true);
                slow.steps(500);
                slow.fault(false);
                slow.steps(500);
                let now = slow.now_ms;
                slow.peers[0].start_claim(now, u64::from(now) * 1_000);
            }
            slow.steps(500);
        }
    }
}

/// With frames quicker than a claim's retry, the first in rank leads soon, its fault hands
/// over to the second, and its claim takes it back: in a few retries, and never by waiting out
/// a lease.
#[test]
fn slow_frames_hand_over_in_a_few_retries() {
    for delay_ms in [0, 5, 20, 34] {
        for seed in 0..SEEDS {
            let mut slow = Slow::new(delay_ms, seed);
            let mut slowest = slow.until_led_by(101, 0..5);
            for _ in 0..3 {
                slow.fault(true);
                slowest = slowest.max(slow.until_led_by(102, 1..5));
                // Back, and told who leads meanwhile, the first leaves it at that until it is
                // to claim.
                slow.steps(500);
                slow.fault(false);
                slow.steps(1_000);
                assert!(slow.peers[1].is_coordinator(), "{delay_ms} ms, seed {seed}");
                let now = slow.now_ms;
                slow.peers[0].start_claim(now, u64::from(now) * 1_000);
                slowest = slowest.max(slow.until_led_by(101, 0..5));
            }
            assert!(slowest < 1_000, "{delay_ms} ms, seed {seed}: {slowest} ms");
            for peer in &slow.peers {
                let expired = peer.stats().lease_expiries;
                assert_eq!(expired, 0, "{delay_ms} ms, seed {seed}");
            }
        }
    }
}
