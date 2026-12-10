//! Each case asserts on how the bound ended and on usable time, never on the clock: these run
//! on a shared machine too.

use super::*;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

const LIMIT: Duration = Duration::from_millis(300);

/// One case at a time: a bound reads every thread of the process, other cases' too.
static ONE: Mutex<()> = Mutex::new(());

fn one() -> std::sync::MutexGuard<'static, ()> {
    ONE.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[test]
fn what_is_sent_in_time_comes_back() {
    let _one = one();
    let (send, receive) = mpsc::channel();
    send.send(7).expect("send");
    assert_eq!(Bound::new(LIMIT).recv(&receive), Ok(7));
}

#[test]
fn a_dropped_sender_ends_the_wait() {
    let _one = one();
    let (send, receive) = mpsc::channel::<()>();
    drop(send);
    let over = Bound::new(LIMIT).recv(&receive).expect_err("nothing sent");
    assert_eq!(over.kind, Kind::Gone, "{over}");
}

#[test]
fn a_wait_on_nothing_is_stalled() {
    let _one = one();
    let (_send, receive) = mpsc::channel::<()>();
    let over = Bound::new(LIMIT).recv(&receive).expect_err("nothing sent");
    assert_eq!(over.kind, Kind::Stalled, "{over}");
    assert!(over.usable >= LIMIT, "{over}");
}

#[test]
fn a_test_at_work_past_its_limit_is_slow() {
    let _one = one();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                std::hint::spin_loop();
            }
        });
        let (_send, receive) = mpsc::channel::<()>();
        let over = Bound::new(LIMIT).recv(&receive).expect_err("nothing sent");
        stop.store(true, Ordering::Relaxed);
        // At work, never stalled. On a machine so busy the loop got less than a tenth of a
        // processor it is starved, which is also right: the usable time is then short.
        match over.kind {
            Kind::Slow => assert!(over.usable >= LIMIT, "{over}"),
            Kind::Starved => assert!(over.usable < LIMIT, "{over}"),
            _ => panic!("{over}"),
        }
    });
}

const SECOND: u64 = 1_000_000_000;

/// A run in synthetic `schedstat` lines: each thread's lines, `run wait slices`, at the bound's start
/// and at its end. Fed to a bound as it would read them from `/proc`.
fn recorded(lines: &[(u32, &str, &str)]) -> Bound {
    let mut bound = Bound::new(Duration::from_secs(90));
    bound.first.clear();
    bound.ran.clear();
    bound.waited = Duration::ZERO;
    for (tid, start, _) in lines {
        bound.saw(*tid, schedstat(start).expect("a line"));
    }
    for (tid, _, end) in lines {
        bound.saw(*tid, schedstat(end).expect("a line"));
    }
    bound
}

fn ended(bound: &Bound, wall: u64) -> Option<Kind> {
    let ran = Duration::from_nanos(bound.ran.values().sum::<u64>());
    judge(bound.limit, Duration::from_secs(wall), bound.waited, ran)
}

/// The starvation the bound is for, shaped like the I104 gate's (docs/flakes.md): at 91 s on
/// the clock the browser's thread has waited 80 s ready to run and run 9 s; the test's own
/// thread slept. A wall bound of 90 s fails it; it has used 11 s of the 90 it may.
#[test]
fn a_starved_run_is_given_the_time_it_could_use() {
    let _one = one();
    let run = [
        (100, "5000000 1000000 10", "6000000 2000000 20"),
        (
            200,
            "1000000000 500000000 100",
            &format!("{} {} 900", SECOND * 10, SECOND * 80 + 500_000_000),
        ),
    ];
    let bound = recorded(&run);
    assert_eq!(bound.waited, Duration::from_secs(80));
    assert_eq!(ended(&bound, 91), None, "11 s usable of 90");
    // Still at it with nothing more read: at 170 s it has used its 90 and is slow.
    assert_eq!(ended(&bound, 170), Some(Kind::Slow));
}

/// A run that never got a processor: at ten times the limit on the clock it ends, starved.
#[test]
fn a_run_that_never_gets_a_processor_is_starved() {
    let _one = one();
    let run = [(
        300,
        "0 0 0",
        &format!("{} {} 5", SECOND, SECOND * 880) as &str,
    )];
    let bound = recorded(&run);
    assert_eq!(
        ended(&bound, 899),
        None,
        "19 s usable, short of the wall limit"
    );
    assert_eq!(ended(&bound, 900), Some(Kind::Starved));
}

/// Only a wait since the bound started counts: a thread that waited before is not owed it.
#[test]
fn a_wait_before_the_start_is_not_counted() {
    let _one = one();
    let late = format!("{} {} 9", SECOND * 2, SECOND * 500);
    let bound = recorded(&[(400, &late, &late)]);
    assert_eq!(bound.waited, Duration::ZERO);
    assert_eq!(
        ended(&bound, 90),
        Some(Kind::Stalled),
        "nothing ran since the start"
    );
}

/// The sync this is for (docs/flakes.md): a soak's teardown took 2.5 s of the 2 s it may, all of
/// it node logic's threads blocked on the disk behind other jobs' writes.
#[test]
fn time_blocked_on_the_disk_is_not_the_test_s() {
    let _one = one();
    let mut bound = recorded(&[]);
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let nothing = schedstat("0 0 0").expect("a line");
    for ms in (0..=2400).step_by(50) {
        bound.saw_blocked(500, at(ms), true);
        bound.saw(500, nothing);
    }
    assert_eq!(bound.waited, Duration::from_millis(2400));
    // Running at a reading: not known blocked before it, nor until the next.
    bound.saw_blocked(500, at(2450), false);
    bound.saw_blocked(500, at(9000), true);
    bound.saw(500, nothing);
    assert_eq!(bound.waited, Duration::from_millis(2400));
    // And its wait for a processor is beside it, one thread's own.
    bound.saw(500, (0, SECOND));
    bound.saw(501, nothing);
    assert_eq!(bound.waited, Duration::from_millis(3400));
}

#[test]
fn a_stat_line_is_read_for_its_state() {
    assert!(blocked("12 (orion-audit) D 1 12 12 0"));
    assert!(blocked("12 (odd) S name) D 1 12 12 0"));
    assert!(!blocked("12 (odd) D name) S 1 12 12 0"));
    assert!(!blocked("12 (orion-audit) R 1 12 12 0"));
    assert!(!blocked(""));
}

#[test]
fn a_schedstat_line_is_read_as_run_and_wait() {
    assert_eq!(schedstat("123 456 7\n"), Some((123, 456)));
    assert_eq!(schedstat("123"), None);
    assert_eq!(schedstat(""), None);
}

/// A child's threads are read with the test's own: the browser's wait is the one that counts.
/// The child sleeps; nothing is loaded.
#[test]
fn a_child_s_threads_are_read() {
    let _one = one();
    let Ok(mut child) = std::process::Command::new("sleep").arg("30").spawn() else {
        println!("no sleep: not run");
        return;
    };
    let bound = Bound::new(LIMIT);
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        bound.first.contains_key(&child.id()),
        "the child's thread was not read"
    );
}
