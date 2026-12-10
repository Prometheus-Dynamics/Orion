//! A field marked `*` is sent when it gets a sample, with no period at all, from a program in
//! the comm core or out of it; within its bound however fast it is published; and the gateway
//! wakes no more than once a millisecond however many fields are due.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use orion_broker::{BrokerConfig, LocalPublisher, Topics};
use orion_msg_topics::FieldType;
use orion_nt4_gateway::{CommSlot, Entry, Far, Mapped, WAKE_FLOOR, Waking};
use orion_server::{Comm, Limits, Security};
use shm_ring::{FieldId, SampleTime};

/// What the gateway set, and when.
#[derive(Default)]
struct Sent(Vec<(f64, Instant)>);

impl Far for Sent {
    fn set(
        &mut self,
        _at: usize,
        _entry: &Entry,
        value: orion_nt4::Value,
        _at_ns: u64,
        _first: bool,
    ) -> bool {
        if let orion_nt4::Value::Double(value) = value {
            self.0.push((value, Instant::now()));
        }
        true
    }

    fn set_kept(
        &mut self,
        at: usize,
        entry: &Entry,
        value: orion_nt4::Value,
        at_ns: u64,
        first: bool,
    ) -> bool {
        self.set(at, entry, value, at_ns, first)
    }

    fn withdraw(&mut self, _at: usize, _entry: &Entry) {}
}

/// A board's topics and comm core, a topic `cam` with one float `v`, and a gateway mapping it
/// marked `*`, turning only when woken: it has no period.
struct Rig {
    publisher: LocalPublisher,
    mapped: Rc<RefCell<Mapped>>,
    sent: Rc<RefCell<Sent>>,
    _comm: Comm,
}

fn rig() -> Rig {
    let topics = Rc::new(RefCell::new(Topics::new(
        "board".parse().expect("node"),
        BrokerConfig::default(),
    )));
    let comm = Comm::new(
        "board".parse().expect("node"),
        Security::Off,
        None,
        Limits::default(),
    );
    let publisher = LocalPublisher::declare(&topics, "cam", &[("v", FieldType::Float, "")], 64, 8)
        .expect("declare");
    let entry: Entry = "*cam:v=double@/cam".parse().expect("rule");
    let mapped = Rc::new(RefCell::new(
        Mapped::new(&topics, vec![entry], &[], 1024).expect("mapped"),
    ));
    let sent = Rc::new(RefCell::new(Sent::default()));
    let slot = CommSlot::default();
    *slot.borrow_mut() = Some(comm.downgrade());
    let mut waking = Waking::new(&topics, slot);
    let (gateway, into) = (mapped.clone(), sent.clone());
    tokio::task::spawn_local(async move {
        loop {
            waking.tell(&gateway.borrow());
            waking.due(&gateway).await;
            gateway.borrow_mut().turn_marked(&mut *into.borrow_mut());
        }
    });
    Rig {
        publisher,
        mapped,
        sent,
        _comm: comm,
    }
}

fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, test);
}

fn publish(publisher: &mut LocalPublisher, value: f64) {
    publisher
        .publish(SampleTime::now(), &[(FieldId(0), &value.to_le_bytes())])
        .expect("publish");
}

/// Waits until `value` was sent, for as long as `limit`.
async fn sent(rig: &Rig, value: f64, limit: Duration) -> bool {
    let from = Instant::now();
    while from.elapsed() < limit {
        if rig.sent.borrow().0.iter().any(|(v, _)| *v == value) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    false
}

#[test]
fn a_sample_is_sent_when_it_is_published_with_no_period() {
    run(async {
        let mut rig = rig();
        // The gateway tells the publisher of its doorbell and sleeps on it.
        tokio::time::sleep(Duration::from_millis(20)).await;
        publish(&mut rig.publisher, 1.0);
        assert!(
            sent(&rig, 1.0, Duration::from_secs(10)).await,
            "a sample of a field marked * was not sent: nothing woke the gateway"
        );
        // Asleep again after a quiet spell, and woken again.
        tokio::time::sleep(Duration::from_millis(50)).await;
        publish(&mut rig.publisher, 2.0);
        assert!(sent(&rig, 2.0, Duration::from_secs(10)).await);
        let values: Vec<f64> = rig.sent.borrow().0.iter().map(|(v, _)| *v).collect();
        assert_eq!(values, [1.0, 2.0]);
    });
}

#[test]
fn the_mapping_is_not_held_while_the_gateway_waits_out_its_floor() {
    run(async {
        let mut rig = rig();
        tokio::time::sleep(Duration::from_millis(20)).await;
        publish(&mut rig.publisher, 1.0);
        let from = Instant::now();
        while rig.sent.borrow().0.is_empty() {
            assert!(
                from.elapsed() < Duration::from_secs(10),
                "nothing woke the gateway"
            );
            tokio::task::yield_now().await;
        }
        // Due within the floor of that turn: the gateway waits it out.
        publish(&mut rig.publisher, 2.0);
        let wait = Instant::now();
        while wait.elapsed() < WAKE_FLOOR / 2 && rig.sent.borrow().0.len() < 2 {
            tokio::task::yield_now().await;
            // Meanwhile the gateway's other work, a period's turn or a reconfigure, has it.
            assert!(
                rig.mapped.try_borrow_mut().is_ok(),
                "the mapping is held through the wait"
            );
        }
        assert!(sent(&rig, 2.0, Duration::from_secs(10)).await);
    });
}
