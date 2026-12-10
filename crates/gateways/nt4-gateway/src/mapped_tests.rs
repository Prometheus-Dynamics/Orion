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
fn a_burst_over_the_bound_is_skipped_and_counted_but_the_newest_goes() {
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
    // With the budget spent, the next turn at once still sends the newest.
    far.0.clear();
    publish(&mut publisher, 62, 70);
    mapped.turn(&mut far);
    assert_eq!(far.0.last().map(|sent| sent.0), Some(70.0));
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
