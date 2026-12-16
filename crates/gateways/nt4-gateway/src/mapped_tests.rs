//! The gateway's turn against an NT4 side that records what it was given.

use super::*;
use orion_broker::BrokerConfig;

/// What the gateway set on the NT4 side: the value, its sample time and whether it was to
/// be kept.
#[derive(Default)]
struct Recorded(Vec<(f64, u64, bool)>);

impl Far for Recorded {
    fn set(
        &mut self,
        _at: usize,
        _entry: &Entry,
        value: orion_nt4::Value,
        at_ns: u64,
        _first: bool,
    ) -> bool {
        let orion_nt4::Value::Double(value) = value else {
            return false;
        };
        self.0.push((value, at_ns, false));
        true
    }

    fn set_kept(
        &mut self,
        _at: usize,
        _entry: &Entry,
        value: orion_nt4::Value,
        at_ns: u64,
        _first: bool,
    ) -> bool {
        let orion_nt4::Value::Double(value) = value else {
            return false;
        };
        self.0.push((value, at_ns, true));
        true
    }

    fn withdraw(&mut self, _at: usize, _entry: &Entry) {}
}

/// A table with topic `src` (one float field `v`, `history` deep) mapped by `rule`.
fn mapped(rule: &str, history: u32) -> (Mapped, LocalPublisher) {
    let topics = Rc::new(RefCell::new(Topics::new(
        "board".parse().expect("node"),
        BrokerConfig::default(),
    )));
    let publisher =
        LocalPublisher::declare(&topics, "src", &[("v", FieldType::Float, "")], history, 8)
            .expect("declare");
    let entry: Entry = rule.parse().expect("rule");
    let mapped = Mapped::new(&topics, vec![entry], &[], 1024).expect("mapped");
    (mapped, publisher)
}

/// Publishes samples `from..=to`, sample `n` holding `n` at `n` ms.
fn publish(publisher: &mut LocalPublisher, from: u64, to: u64) {
    for n in from..=to {
        let time = SampleTime::from_nanos(n * 1_000_000);
        publisher
            .publish(time, &[(FieldId(0), &(n as f64).to_le_bytes())])
            .expect("publish");
    }
}

#[test]
fn a_field_marked_every_sends_each_sample_in_order_with_its_own_time() {
    let (mut mapped, mut publisher) = mapped("*src:v=double@/v", 64);
    let mut far = Recorded::default();
    publish(&mut publisher, 1, 1);
    mapped.turn(&mut far);
    publish(&mut publisher, 2, 11);
    mapped.turn(&mut far);
    let want: Vec<(f64, u64, bool)> = (1..=11).map(|n| (n as f64, n * 1_000_000, true)).collect();
    assert_eq!(far.0, want);
    assert_eq!(mapped.counters().sent, 11);
    assert_eq!(mapped.counters().skipped, 0);
}

#[test]
fn an_unmarked_field_sends_only_its_newest() {
    let (mut mapped, mut publisher) = mapped("src:v=double@/v", 64);
    let mut far = Recorded::default();
    publish(&mut publisher, 1, 1);
    mapped.turn(&mut far);
    publish(&mut publisher, 2, 11);
    mapped.turn(&mut far);
    assert_eq!(far.0, [(1.0, 1_000_000, false), (11.0, 11_000_000, false)]);
}

#[test]
fn the_first_turn_sends_only_the_newest_and_replays_no_history() {
    let (mut mapped, mut publisher) = mapped("*src:v=double@/v", 64);
    let mut far = Recorded::default();
    publish(&mut publisher, 1, 5);
    mapped.turn(&mut far);
    assert_eq!(far.0, [(5.0, 5_000_000, true)]);
}

#[test]
fn a_burst_over_the_bound_is_skipped_and_counted_and_the_newest_goes_once_the_bound_allows() {
    let (mut mapped, mut publisher) = mapped("*src:v=double@/v", 64);
    let mut far = Recorded::default();
    publish(&mut publisher, 1, 1);
    mapped.turn(&mut far);
    far.0.clear();
    publish(&mut publisher, 2, 61);
    mapped.turn(&mut far);
    // The first turn spent one of the burst; time between the turns may have given it
    // back, never more than the burst.
    let sent = far.0.len() as u64;
    let burst = EVERY_BURST as u64;
    assert!((burst - 1..=burst).contains(&sent), "{sent} sent");
    let values: Vec<f64> = far.0.iter().map(|sent| sent.0).collect();
    let newest: Vec<f64> = (62 - sent..=61).map(|n| n as f64).collect();
    assert_eq!(values, newest);
    assert_eq!(mapped.counters().skipped, 60 - sent);
    // With the budget spent, a turn at once holds the newest until the bound allows one, a
    // 250th of a second later at most: then it goes, however often turns come.
    far.0.clear();
    publish(&mut publisher, 62, 70);
    mapped.turn(&mut far);
    assert!(
        far.0.last().is_none_or(|sent| sent.0 == 70.0),
        "{:?}",
        far.0
    );
    if far.0.is_empty() {
        let due = mapped
            .marked_due(Instant::now())
            .expect("held, and due later");
        assert!(due <= Instant::now() + Duration::from_millis(5));
        std::thread::sleep(due.saturating_duration_since(Instant::now()));
        mapped.turn_marked(&mut far);
    }
    assert_eq!(far.0.last().map(|sent| sent.0), Some(70.0));
    assert_eq!(mapped.marked_due(Instant::now()), None);
}

#[test]
fn samples_written_over_before_a_turn_are_counted_missed() {
    let (mut mapped, mut publisher) = mapped("*src:v=double@/v", 8);
    let mut far = Recorded::default();
    publish(&mut publisher, 1, 1);
    mapped.turn(&mut far);
    far.0.clear();
    publish(&mut publisher, 2, 21);
    mapped.turn(&mut far);
    let values: Vec<f64> = far.0.iter().map(|sent| sent.0).collect();
    assert_eq!(values, (14..=21).map(|n| n as f64).collect::<Vec<_>>());
    assert_eq!(mapped.counters().missed, 12);
}

/// An NT4 side that records which places were set and which names withdrawn.
#[derive(Default)]
struct Places {
    set: Vec<(usize, String)>,
    withdrawn: Vec<(usize, String)>,
}

impl Far for Places {
    fn set(
        &mut self,
        at: usize,
        entry: &Entry,
        _value: orion_nt4::Value,
        _at_ns: u64,
        _first: bool,
    ) -> bool {
        self.set.push((at, entry.nt_name.clone()));
        true
    }

    fn withdraw(&mut self, at: usize, entry: &Entry) {
        self.withdrawn.push((at, entry.nt_name.clone()));
    }
}

#[test]
fn a_field_whose_rule_is_unchanged_carries_on_through_a_reconfigure() {
    let (mut mapped, mut publisher) = mapped("src:v=double@/v", 8);
    let rule = |text: &str| -> Entry { text.parse().expect("rule") };
    let mut far = Places::default();
    publish(&mut publisher, 1, 1);
    mapped.turn(&mut far);
    assert_eq!(far.set, [(0, "/v".to_owned())]);

    // Another field goes before it: it carries on, at its new place, and is not sent again.
    let origins = mapped
        .reconfigure(
            vec![rule("src:v=double@/w"), rule("src:v=double@/v")],
            &[],
            1024,
            &mut far,
            None,
        )
        .expect("reconfigure");
    assert_eq!(origins, [None, Some(0)]);
    assert!(far.withdrawn.is_empty(), "{:?}", far.withdrawn);
    far.set.clear();
    mapped.turn(&mut far);
    assert_eq!(far.set, [(0, "/w".to_owned())]);

    // It goes: withdrawn at the place it had; the other carries on.
    let origins = mapped
        .reconfigure(vec![rule("src:v=double@/w")], &[], 1024, &mut far, None)
        .expect("reconfigure");
    assert_eq!(origins, [Some(0)]);
    assert_eq!(far.withdrawn, [(1, "/v".to_owned())]);

    // A new NT4 side has none of them: each is sent again.
    mapped.resend_all();
    far.set.clear();
    mapped.turn(&mut far);
    assert_eq!(far.set, [(0, "/w".to_owned())]);
}

#[test]
fn a_time_on_the_server_s_clock_is_read_on_this_board_s_and_a_wrong_one_is_now() {
    let ns = |at: SampleTime| i128::from(at.as_nanos());
    // The server's clock 7 s ahead of this board's.
    let base_us = 7_000_000;
    let server_now_us = || (SampleTime::now().as_nanos() / 1_000) as i64 + base_us;
    let before = ns(SampleTime::now());
    // 50 ms before the server's now: 50 ms before this board's.
    let at = ns(taken_at(server_now_us() - 50_000, base_us));
    let after = ns(SampleTime::now());
    assert!(
        at >= before - 50_001_000 && at <= after - 49_999_000,
        "{at} not 50 ms before {before}..{after}"
    );
    // Ahead of now, over a minute before it, or past what i64 holds: now.
    for (at_us, base_us) in [
        (server_now_us() + 1_000_000, base_us),
        (server_now_us() - STAMP_WITHIN_US - 1, base_us),
        (i64::MIN, i64::MAX),
        (i64::MAX, i64::MIN),
    ] {
        let before = ns(SampleTime::now());
        let at = ns(taken_at(at_us, base_us));
        assert!(
            at >= before && at <= ns(SampleTime::now()),
            "{at_us} with {base_us}"
        );
    }
}

#[test]
fn a_value_taken_from_nt4_is_published_with_the_time_it_is_given() {
    let topics = Rc::new(RefCell::new(Topics::new(
        "board".parse().expect("node"),
        BrokerConfig::default(),
    )));
    let accepted: Entry = "panel:v=double@/panel/v".parse().expect("rule");
    let mut mapped = Mapped::new(&topics, Vec::new(), &[accepted], 1024).expect("mapped");
    let at = SampleTime::from_nanos(123_456_789);
    mapped.take("/panel/v", &orion_nt4::Value::Double(2.0), at);
    let topics = topics.borrow();
    let name: TopicName = "panel".parse().expect("name");
    let topic = topics
        .find(&name)
        .and_then(|id| topics.get(id))
        .expect("topic");
    let ring = topic.ring.as_ref().expect("ring");
    let mut reader = Reader::attach(ring.read_fd().expect("fd")).expect("reader");
    let sample = reader.latest(FieldId(0)).expect("sample");
    assert_eq!(sample.time, at);
}

#[test]
fn a_change_of_subscribers_or_wakers_sends_nothing_again() {
    for rule in ["src:v=double@/v", "*src:v=double@/v"] {
        let (mut mapped, mut publisher) = mapped(rule, 8);
        let mut far = Recorded::default();
        publish(&mut publisher, 1, 3);
        mapped.turn(&mut far);
        let sent = far.0.len();
        assert!(sent > 0, "{rule}: nothing sent");
        // Someone subscribes, or a waker comes: the topic's epoch moves, its ring does not.
        let topics = mapped.topics().clone();
        let id = topics
            .borrow()
            .find(&"src".parse().expect("name"))
            .expect("topic");
        topics.borrow_mut().get_mut(id).expect("topic").epoch += 1;
        mapped.turn(&mut far);
        assert_eq!(far.0.len(), sent, "{rule}: sent again: {:?}", far.0);
        publish(&mut publisher, 4, 4);
        mapped.turn(&mut far);
        assert_eq!(far.0.last().map(|sent| sent.0), Some(4.0), "{rule}");
    }
}
