//! The time sync against real sockets on loopback and a clock that records what it is asked.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use orion_scratch::Scratch;
use tokio::net::UdpSocket;

use crate::config::{TimeConfig, TimeMode};
use crate::discipline::{Clock, KernelClock, implausible};
use crate::operator::OperatorTime;
use crate::sntp::{self, ServedClock};
use crate::sync::{FIRST_POLL, LOST_AFTER, SAVED_TIME_FILE, ServedState, Syncer, best_sample};

const S: i64 = 1_000_000_000;
const MS: i64 = 1_000_000;

/// Records what the sync asks of the clock instead of changing it.
#[derive(Default)]
pub(crate) struct FakeClock {
    pub(crate) steps: RefCell<Vec<i64>>,
    pub(crate) nudges: RefCell<Vec<i64>>,
    pub(crate) unsyncs: std::cell::Cell<usize>,
}

impl Clock for FakeClock {
    fn step(&self, offset_ns: i64) -> std::io::Result<()> {
        self.steps.borrow_mut().push(offset_ns);
        Ok(())
    }

    fn nudge(&self, offset_ns: i64, _max_error_ns: i64) -> std::io::Result<()> {
        self.nudges.borrow_mut().push(offset_ns);
        Ok(())
    }

    fn unsync(&self) -> std::io::Result<()> {
        self.unsyncs.set(self.unsyncs.get() + 1);
        Ok(())
    }
}

fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, test);
}

fn temp(name: &str) -> Scratch {
    Scratch::new(&format!("time-{name}"))
}

fn config(mode: TimeMode, servers: Vec<String>) -> TimeConfig {
    TimeConfig {
        mode,
        servers,
        synced_file: None,
        rtc: None,
        ..TimeConfig::default()
    }
}

fn syncer(
    config: TimeConfig,
    clock: &Rc<FakeClock>,
    saved: Option<PathBuf>,
    timesyncd: bool,
) -> Syncer {
    Syncer::new(
        config,
        clock.clone(),
        ServedState::default(),
        saved,
        timesyncd,
    )
}

async fn poll(syncer: &mut Syncer) {
    let result = best_sample(
        &syncer.config.servers,
        &OperatorTime::default(),
        None,
        None,
        syncer.but.as_deref(),
        syncer.config.nt4_host.as_deref(),
    )
    .await;
    syncer.apply(result);
}

/// An Orion node serving a clock `ahead_ns` off, as the network's reference.
async fn peer_source(ahead_ns: i64) -> SocketAddr {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
    let addr = socket.local_addr().expect("addr");
    tokio::task::spawn_local(sntp::serve(
        socket,
        || ServedClock::Authority,
        move || sntp::NtpTime::from_unix_ns(sntp::unix_now_ns() + i128::from(ahead_ns)),
    ));
    addr
}

#[test]
fn a_board_behind_its_peer_steps_after_two_agreeing_samples() {
    run(async {
        // A board with no clock battery: about 1.9 h behind the node that serves its clock.
        let behind = 6_840 * S;
        let source = peer_source(behind).await.to_string();
        let clock = Rc::new(FakeClock::default());
        let dir = temp("step");
        let saved = dir.join(SAVED_TIME_FILE);
        let mut syncer = syncer(
            config(TimeMode::Discipline, vec![source.clone()]),
            &clock,
            Some(saved.clone()),
            false,
        );
        poll(&mut syncer).await;
        assert_eq!(syncer.status.last_action, "waiting for a second sample");
        assert!(clock.steps.borrow().is_empty());
        assert_eq!(syncer.poll, FIRST_POLL);
        poll(&mut syncer).await;
        let steps = clock.steps.borrow().clone();
        assert_eq!(steps.len(), 1, "{:?}", syncer.status);
        // Loopback answers in well under 100 ms even on a loaded machine.
        assert!(
            (steps[0] - behind).abs() < S / 10,
            "stepped {} ns",
            steps[0]
        );
        assert!(syncer.status.synced);
        assert_eq!(syncer.status.stratum, Some(10));
        assert_eq!(syncer.status.source.as_deref(), Some(source.as_str()));
        assert!(saved.exists(), "the synchronized time is saved");
        assert!(syncer.poll >= Duration::from_secs(64));
    });
}

#[test]
fn report_mode_measures_and_never_touches_the_clock() {
    run(async {
        let source = peer_source(3 * S).await.to_string();
        let clock = Rc::new(FakeClock::default());
        let mut syncer = syncer(config(TimeMode::Report, vec![source]), &clock, None, false);
        for _ in 0..2 {
            poll(&mut syncer).await;
        }
        assert_eq!(syncer.status.last_action, "would step");
        assert!(!syncer.status.synced);
        assert!(clock.steps.borrow().is_empty() && clock.nudges.borrow().is_empty());
        let offset = syncer.status.offset_ns.expect("offset");
        assert!((offset - 3 * S).abs() < S / 10, "{offset}");
    });
}

#[test]
fn discipline_only_reports_while_timesyncd_runs() {
    let clock = Rc::new(FakeClock::default());
    let syncer = syncer(
        config(TimeMode::Discipline, vec!["127.0.0.1:9".to_owned()]),
        &clock,
        None,
        true,
    );
    assert!(!syncer.disciplining);
    assert_eq!(syncer.status.mode, "report");
}

#[test]
fn a_clock_behind_the_saved_time_moves_forward_to_it() {
    let dir = temp("saved");
    let saved = dir.join(SAVED_TIME_FILE);
    let ahead_ms = 3_600_000_i64;
    let now_ms = (sntp::unix_now_ns() / 1_000_000) as i64;
    std::fs::write(&saved, (now_ms + ahead_ms).to_string()).expect("write");
    let clock = Rc::new(FakeClock::default());
    let mut syncer = syncer(
        config(TimeMode::Discipline, vec!["127.0.0.1:9".to_owned()]),
        &clock,
        Some(saved.clone()),
        false,
    );
    syncer.restore_saved_time();
    let steps = clock.steps.borrow().clone();
    assert_eq!(steps.len(), 1);
    assert!((steps[0] / 1_000_000 - ahead_ms).abs() < 5_000, "{steps:?}");
    // A clock ahead of the saved time is left alone.
    std::fs::write(&saved, (now_ms - ahead_ms).to_string()).expect("write");
    syncer.restore_saved_time();
    assert_eq!(clock.steps.borrow().len(), 1);
}

#[test]
fn an_unanswered_server_is_an_error_and_the_poll_backs_off() {
    run(async {
        // Nothing listens on the discard port of loopback.
        let clock = Rc::new(FakeClock::default());
        let mut syncer = syncer(
            config(TimeMode::Report, vec!["127.0.0.1:9".to_owned()]),
            &clock,
            None,
            false,
        );
        poll(&mut syncer).await;
        assert!(syncer.status.error.is_some());
        assert!(syncer.poll >= FIRST_POLL && syncer.poll <= Duration::from_secs(64));
    });
}

#[test]
fn a_tcp_source_answers_like_the_udp_one() {
    run(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::task::spawn_local(sntp::serve_tcp(
            listener,
            || ServedClock::Synced(2),
            move || sntp::NtpTime::from_unix_ns(sntp::unix_now_ns() + i128::from(5 * S)),
        ));
        let (source, sample) = best_sample(
            &[format!("tcp://{addr}")],
            &OperatorTime::default(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("sample");
        assert_eq!(source, format!("tcp://{addr}"));
        assert!((sample.offset_ns - 5 * S).abs() < S / 10, "{sample:?}");
        assert_eq!(sample.stratum, 2);
    });
}

const NOW_MS: i64 = 1_800_000_000_000;
const DAY: i64 = 86_400_000;

#[test]
fn a_source_before_the_floor_is_refused_from_every_source() {
    assert!(implausible(1_000, None, false).is_some());
    assert!(implausible(1_000, None, true).is_some());
    // A clock on a 2025 date.
    assert!(implausible(1_750_000_000_000, Some(NOW_MS), false).is_some());
    assert_eq!(implausible(NOW_MS, None, false), None);
}

#[test]
fn only_a_fleet_peer_is_held_to_the_saved_time() {
    let saved = Some(NOW_MS);
    assert!(implausible(NOW_MS - 2 * DAY, saved, true).is_some());
    assert!(implausible(NOW_MS + 401 * DAY, saved, true).is_some());
    // A peer within bounds, the RTC a little fast or the board off for months, is normal.
    assert_eq!(implausible(NOW_MS + 90 * DAY, saved, true), None);
    assert_eq!(implausible(NOW_MS - 3_600_000, saved, true), None);
    // Internet NTP or the managing computer is believed however long the board was off.
    assert_eq!(implausible(NOW_MS + 500 * DAY, saved, false), None);
    assert_eq!(implausible(NOW_MS - 2 * DAY, saved, false), None);
}

#[test]
fn a_wrong_peer_is_passed_over_for_the_next_source() {
    run(async {
        // The first peer is about a month behind the last synchronized time.
        let wrong = peer_source(-30 * 24 * 3600 * S).await;
        let right = peer_source(0).await;
        let saved = (sntp::unix_now_ns() / 1_000_000) as i64;
        let servers = vec![format!("peer://{wrong}"), right.to_string()];
        let (source, _) = best_sample(
            &servers,
            &OperatorTime::default(),
            None,
            Some(saved),
            None,
            None,
        )
        .await
        .expect("the second source answers");
        assert_eq!(source, right.to_string());
    });
}

#[test]
fn the_synced_file_follows_the_sync_state() {
    let dir = temp("synced");
    let flag = dir.join("time-synced");
    let mut config = config(TimeMode::Discipline, Vec::new());
    config.synced_file = Some(flag.clone());
    let clock = Rc::new(FakeClock::default());
    let mut syncer = syncer(config, &clock, None, false);
    let sample = |offset_ns| sntp::Sample {
        offset_ns,
        delay_ns: 1_000_000,
        stratum: 2,
    };
    syncer.apply(Err("no server answered".to_owned()));
    assert!(!flag.exists(), "not synced yet");
    syncer.apply(Ok(("a".to_owned(), sample(1_000_000))));
    assert!(flag.exists(), "synced");
    assert_eq!(*clock.nudges.borrow(), [1_000_000]);
    syncer.set_synced_file(false);
    assert!(!flag.exists(), "sync lost");
}

#[test]
fn the_first_correction_is_a_jump_and_a_later_one_is_gradual() {
    let clock = Rc::new(FakeClock::default());
    let mut syncer = syncer(
        config(TimeMode::Discipline, Vec::new()),
        &clock,
        None,
        false,
    );
    let say = |syncer: &mut Syncer, offset_ns| {
        let sample = sntp::Sample {
            offset_ns,
            delay_ns: 1_000_000,
            stratum: 2,
        };
        syncer.apply(Ok(("a".to_owned(), sample)));
    };
    // A third of a second ahead, at once: it is the first this board hears of the time.
    let before = shm_ring::SampleTime::now().as_nanos();
    say(&mut syncer, -322 * MS);
    let after = shm_ring::SampleTime::now().as_nanos();
    assert_eq!(*clock.steps.borrow(), [-322 * MS]);
    assert!(clock.nudges.borrow().is_empty() && !syncer.slewing());
    assert_eq!(syncer.status.last_action, "stepped");
    assert!(syncer.status.synced);
    let jump = syncer.status.jump.expect("a jump");
    assert_eq!((syncer.status.jumps, jump.by_ns), (1, -322 * MS));
    assert!((before..=after).contains(&jump.at_ns), "{jump:?}");

    // Later, a tenth of a second out: a little at a time, and all of it.
    say(&mut syncer, 100 * MS + 7);
    assert_eq!(syncer.status.last_action, "slewed");
    while syncer.slewing() {
        syncer.nudge();
    }
    let nudges = clock.nudges.borrow().clone();
    assert_eq!(nudges.iter().sum::<i64>(), 100 * MS + 7);
    assert_eq!(nudges.len(), 101);
    assert!(nudges.iter().all(|by| (0..=MS).contains(by)), "{nudges:?}");
    assert_eq!((clock.steps.borrow().len(), syncer.status.jumps), (1, 1));

    // Measured again while it lasts, what is left is what was measured last.
    clock.nudges.borrow_mut().clear();
    say(&mut syncer, -50 * MS);
    syncer.nudge();
    say(&mut syncer, -3 * MS);
    while syncer.slewing() {
        syncer.nudge();
    }
    assert_eq!(*clock.nudges.borrow(), [-MS; 5]);

    // A clock that has lost its sources is not moved, which would call it synchronized.
    say(&mut syncer, 50 * MS);
    for _ in 0..LOST_AFTER {
        syncer.apply(Err("no server answered".to_owned()));
    }
    assert!(!syncer.slewing());
}

#[test]
fn a_clock_that_starts_right_does_not_jump() {
    let clock = Rc::new(FakeClock::default());
    let mut syncer = syncer(
        config(TimeMode::Discipline, Vec::new()),
        &clock,
        None,
        false,
    );
    let sample = sntp::Sample {
        offset_ns: MS / 2,
        delay_ns: 1_000_000,
        stratum: 2,
    };
    syncer.apply(Ok(("a".to_owned(), sample)));
    assert_eq!(*clock.nudges.borrow(), [MS / 2]);
    assert!(clock.steps.borrow().is_empty());
    assert_eq!((syncer.status.jumps, syncer.status.jump), (0, None));
}

#[test]
fn a_clock_this_board_synchronized_is_served_one_stratum_down() {
    let served = ServedState::default();
    assert_eq!(served.served(true), ServedClock::Authority);
    let clock = Rc::new(FakeClock::default());
    let mut syncer = Syncer::new(
        config(TimeMode::Discipline, Vec::new()),
        clock,
        served.clone(),
        None,
        false,
    );
    syncer.apply(Ok((
        "a".to_owned(),
        sntp::Sample {
            offset_ns: 1_000,
            delay_ns: 1_000,
            stratum: 2,
        },
    )));
    assert_eq!(served.served(false), ServedClock::Synced(3));
    assert_eq!(served.served(true), ServedClock::Synced(3));
}

#[test]
fn a_clock_behind_the_hardware_clock_moves_forward_to_it_and_1970_is_no_floor() {
    let dir = temp("rtc");
    let rtc = dir.join("since_epoch");
    let saved = dir.join(SAVED_TIME_FILE);
    let now_s = (sntp::unix_now_ns() / 1_000_000_000) as i64;
    let mut config = config(TimeMode::Discipline, vec!["127.0.0.1:9".to_owned()]);
    config.rtc = Some(rtc.clone());
    let clock = Rc::new(FakeClock::default());
    let mut syncer = syncer(config, &clock, Some(saved.clone()), false);
    // A hardware clock an hour ahead, and a saved time a minute ahead: the later one wins.
    std::fs::write(&rtc, format!("{}\n", now_s + 3_600)).expect("write");
    std::fs::write(&saved, ((now_s + 60) * 1000).to_string()).expect("write");
    syncer.restore_saved_time();
    let steps = clock.steps.borrow().clone();
    assert_eq!(steps.len(), 1);
    assert!((steps[0] / 1_000_000_000 - 3_600).abs() < 5, "{steps:?}");
    // The saved time is still the anchor for peers, not the hardware clock.
    assert_eq!(syncer.saved_ms, Some((now_s + 60) * 1000));
    // After power-up with no battery: 1970, no floor; the saved time is used.
    std::fs::write(&rtc, "4\n").expect("write");
    syncer.restore_saved_time();
    let steps = clock.steps.borrow().clone();
    assert_eq!(steps.len(), 2);
    assert!((steps[1] / 1_000_000_000 - 60).abs() < 5, "{steps:?}");
    // Neither ahead: nothing moves.
    std::fs::remove_file(&saved).expect("remove");
    syncer.restore_saved_time();
    assert_eq!(clock.steps.borrow().len(), 2);
}

#[test]
fn the_kernel_hears_unsynchronized_at_start_and_when_the_sources_go_quiet() {
    let served = ServedState::default();
    let clock = Rc::new(FakeClock::default());
    let mut syncer = Syncer::new(
        config(TimeMode::Discipline, vec!["127.0.0.1:9".to_owned()]),
        clock.clone(),
        served.clone(),
        None,
        false,
    );
    // What a run before this one left is not believed.
    syncer.restore_saved_time();
    assert_eq!(clock.unsyncs.get(), 1);
    let sample = sntp::Sample {
        offset_ns: 1_000,
        delay_ns: 1_000,
        stratum: 2,
    };
    syncer.apply(Ok(("a".to_owned(), sample)));
    assert!(syncer.status.synced);
    for _ in 1..LOST_AFTER {
        syncer.apply(Err("no server answered".to_owned()));
    }
    assert!(syncer.status.synced, "a few quiet polls are not a loss");
    assert_eq!(clock.unsyncs.get(), 1);
    assert_eq!(served.served(true), ServedClock::Synced(3));
    syncer.apply(Err("no server answered".to_owned()));
    assert!(!syncer.status.synced);
    assert_eq!(syncer.status.last_action, "lost its sources");
    assert_eq!(clock.unsyncs.get(), 2);
    // Served as unsynchronized: a board serving as the authority is that again.
    assert_eq!(served.served(true), ServedClock::Authority);
    // More quiet polls tell the kernel nothing more; an answer syncs again.
    syncer.apply(Err("no server answered".to_owned()));
    assert_eq!(clock.unsyncs.get(), 2);
    syncer.apply(Ok(("a".to_owned(), sample)));
    assert!(syncer.status.synced);
    assert_eq!(clock.nudges.borrow().len(), 2);
}

#[test]
fn reporting_never_tells_the_kernel_anything() {
    let clock = Rc::new(FakeClock::default());
    let mut syncer = syncer(
        config(TimeMode::Report, vec!["127.0.0.1:9".to_owned()]),
        &clock,
        None,
        false,
    );
    syncer.restore_saved_time();
    for _ in 0..=LOST_AFTER {
        syncer.apply(Err("no server answered".to_owned()));
    }
    assert_eq!(clock.unsyncs.get(), 0);
}

#[test]
fn what_others_say_of_the_clock() {
    let status = Rc::new(std::cell::RefCell::new(crate::TimeStatus {
        mode: "discipline",
        last_action: "none",
        error: Some("10.0.0.1:123: no answer".to_owned()),
        ..crate::TimeStatus::default()
    }));
    let view = crate::TimeView {
        status: status.clone(),
        servers: vec!["operator".to_owned(), "10.0.0.1:123".to_owned()].into(),
        measuring: true,
    };
    assert_eq!(view.word(), Some("unset"));
    assert_eq!(
        view.state_line(),
        "clock: not set (sources tried: operator, 10.0.0.1:123; last: 10.0.0.1:123: no answer)\n"
    );
    {
        let mut status = status.borrow_mut();
        status.synced = true;
        status.source = Some("10.0.0.1:123".to_owned());
        status.error = None;
    }
    assert_eq!(view.word(), Some("synced"));
    assert_eq!(view.state_line(), "clock: synced from 10.0.0.1:123\n");
    status.borrow_mut().mode = "report";
    status.borrow_mut().synced = false;
    assert!(
        view.state_line()
            .starts_with("clock: not set (time.sync = report; sources tried: operator, "),
        "{}",
        view.state_line()
    );
    let off = crate::TimeView {
        measuring: false,
        ..view.clone()
    };
    assert_eq!(off.word(), None);
    // Before the first poll.
    status.borrow_mut().error = None;
    status.borrow_mut().last_action = "none";
    let fresh = view;
    assert!(
        fresh.state_line().ends_with("; last: not asked yet)\n"),
        "{}",
        fresh.state_line()
    );
    assert_eq!(off.state_line(), "");
}

#[test]
fn once_synchronized_a_far_step_waits_for_a_second_source_and_one_alone_never_steps() {
    run(async {
        let far = 5 * 3_600 * S;
        let first = peer_source(far).await.to_string();
        let second = peer_source(far).await.to_string();
        let clock = Rc::new(FakeClock::default());
        let synced = sntp::Sample {
            offset_ns: 1_000,
            delay_ns: 1_000,
            stratum: 2,
        };

        // One source alone, saying the clock is five hours behind: asked again and again,
        // it moves nothing, and the board says why.
        let mut alone = syncer(
            config(TimeMode::Discipline, vec![first.clone()]),
            &clock,
            None,
            false,
        );
        alone.apply(Ok((first.clone(), synced)));
        for _ in 0..4 {
            poll(&mut alone).await;
        }
        assert!(clock.steps.borrow().is_empty(), "{:?}", alone.status);
        let said = alone.status.error.clone().unwrap_or_default();
        assert!(
            said.contains("no other source agrees") && said.contains(&first),
            "{:?}",
            alone.status
        );

        // With a second source that agrees: the first says it, the second is asked, and the
        // clock steps on the second's word.
        let mut both = syncer(
            config(TimeMode::Discipline, vec![first.clone(), second.clone()]),
            &clock,
            None,
            false,
        );
        both.apply(Ok((first.clone(), synced)));
        poll(&mut both).await;
        assert_eq!(both.status.last_action, "waiting for a second source");
        assert_eq!(both.but.as_deref(), Some(first.as_str()));
        assert!(clock.steps.borrow().is_empty());
        poll(&mut both).await;
        assert_eq!(both.status.last_action, "stepped", "{:?}", both.status);
        assert_eq!(both.status.source.as_deref(), Some(second.as_str()));
        let steps = clock.steps.borrow().clone();
        assert_eq!(steps.len(), 1);
        assert!((steps[0] - far).abs() < S / 10, "{steps:?}");
    });
}

#[test]
fn the_default_routes_gateway_is_read_from_the_kernels_table() {
    use crate::sync::gateway_in;
    let routes = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n\
        wlan0\t00000000\t0101A8C0\t0003\t0\t0\t600\t00000000\t0\t0\t0\n\
        eth0\t00000000\t0122220A\t0003\t0\t0\t100\t00000000\t0\t0\t0\n\
        eth0\t0022220A\t00000000\t0001\t0\t0\t100\t00FFFFFF\t0\t0\t0\n";
    // The one with the lowest metric: 10.34.34.1, not 192.168.1.1.
    assert_eq!(
        gateway_in(routes),
        Some("10.34.34.1".parse().expect("addr"))
    );
    // A network with no way out, as a field network often is: none.
    let local = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\n\
        eth0\t0022220A\t00000000\t0001\t0\t0\t100\t00FFFFFF\n";
    assert_eq!(gateway_in(local), None);
    assert_eq!(gateway_in(""), None);
}

#[test]
fn the_nt4_server_is_asked_as_an_ntp_server_and_a_source_that_is_not_there_is_passed_over() {
    run(async {
        let far_host = peer_source(2 * S).await.to_string();
        // `gateway` on a machine whose gateway serves no time, or that has none, and then
        // `nt4`: the first is passed over, quietly, and the second answers.
        let servers = vec!["gateway".to_owned(), "nt4".to_owned()];
        let (source, sample) = best_sample(
            &servers,
            &OperatorTime::default(),
            None,
            None,
            None,
            Some(&far_host),
        )
        .await
        .expect("the nt4 server answers");
        assert_eq!(source, "nt4");
        assert!((sample.offset_ns - 2 * S).abs() < S / 10, "{sample:?}");
        // Held to the build's date as any server is, not to the saved time as a peer is.
        let saved = (sntp::unix_now_ns() / 1_000_000) as i64 + 30 * 86_400_000;
        let far = best_sample(
            &servers[1..],
            &OperatorTime::default(),
            None,
            Some(saved),
            None,
            Some(&far_host),
        )
        .await;
        assert!(far.is_ok(), "{far:?}");
    });
}

#[test]
fn boards_with_no_time_do_not_take_each_others_and_call_it_synced() {
    run(async {
        // A camera that has not synchronized serves its clock as unsynchronized.
        let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let camera = socket.local_addr().expect("addr").to_string();
        tokio::task::spawn_local(sntp::serve(
            socket,
            || ServedClock::Unsynced,
            sntp::NtpTime::now,
        ));
        let clock = Rc::new(FakeClock::default());
        let mut other = syncer(
            config(TimeMode::Discipline, vec![format!("peer://{camera}")]),
            &clock,
            None,
            false,
        );
        for _ in 0..3 {
            poll(&mut other).await;
        }
        assert!(!other.status.synced);
        assert!(clock.steps.borrow().is_empty() && clock.nudges.borrow().is_empty());
        let said = other.status.error.clone().unwrap_or_default();
        assert!(said.contains("not synchronized"), "{said}");
    });
}

/// The wall clock (`Realtime`) or the sample clock, less the counter no correction changes
/// (`CLOCK_MONOTONIC_RAW`): read between two reads of it, the closest of some.
fn against_raw(read: impl Fn() -> i64) -> i64 {
    let raw = || {
        let now = rustix::time::clock_gettime(rustix::time::ClockId::MonotonicRaw);
        now.tv_sec * S + now.tv_nsec
    };
    let one = || {
        let before = raw();
        let clock = read();
        let after = raw();
        (after - before, clock - before.midpoint(after))
    };
    let (_, apart) = (0..20).map(|_| one()).min().expect("a reading");
    apart
}

fn wall_against_raw() -> i64 {
    against_raw(|| i64::try_from(sntp::unix_now_ns()).expect("this century"))
}

fn samples_against_raw() -> i64 {
    against_raw(|| i64::try_from(shm_ring::SampleTime::now().as_nanos()).expect("uptime"))
}

/// The sync with the kernel's own clock: run by `scripts/clock-vm.sh`, in a machine of its own.
#[test]
#[ignore = "moves this machine's clock: as root, in a virtual machine (scripts/clock-vm.sh)"]
fn samples_keep_their_spacing_whatever_the_sync_does_to_the_wall_clock() {
    /// More than reading two clocks is out by; the kernel's own slew of either offset below
    /// moves the sample clock further than this in a fifth of a second.
    const NEAR: i64 = 200_000;
    let mut syncer = Syncer::new(
        config(TimeMode::Discipline, Vec::new()),
        Rc::new(KernelClock),
        ServedState::default(),
        None,
        false,
    );
    let say = |syncer: &mut Syncer, offset_ns| {
        let sample = sntp::Sample {
            offset_ns,
            delay_ns: 1_000_000,
            stratum: 2,
        };
        syncer.apply(Ok(("a".to_owned(), sample)));
    };
    let (wall, samples) = (wall_against_raw(), samples_against_raw());
    // Samples taken over this long, each as far from the one before as the raw counter says.
    let held = |when: &str, ticks: u32, tick: &mut dyn FnMut()| {
        for _ in 0..ticks {
            tick();
            std::thread::sleep(Duration::from_millis(10));
            let off = samples_against_raw() - samples;
            assert!(off.abs() < NEAR, "{when}: samples {off} ns off");
        }
    };
    held("before any correction", 50, &mut || {});

    say(&mut syncer, -322 * MS);
    assert_eq!(syncer.status.last_action, "stepped", "{:?}", syncer.status);
    let moved = wall_against_raw() - wall;
    assert!((moved + 322 * MS).abs() < NEAR, "jumped {moved} ns");
    let jump = syncer.status.jump.expect("a jump");
    held("after the jump", 200, &mut || {});
    // Told apart by the sample time of the jump: one taken now is after it.
    assert!(shm_ring::SampleTime::now().as_nanos() > jump.at_ns);

    say(&mut syncer, 100 * MS);
    assert!(syncer.slewing(), "{:?}", syncer.status);
    held("while the wall clock is slewed", 200, &mut || {
        if syncer.slewing() {
            syncer.nudge();
        }
    });
    assert!(!syncer.slewing() && syncer.status.synced);
    let moved = wall_against_raw() - wall;
    assert!((moved + 222 * MS).abs() < NEAR, "moved {moved} ns in all");
    println!(
        "samples moved {} ns, and the wall clock {moved} ns, against the raw counter",
        samples_against_raw() - samples
    );
}
