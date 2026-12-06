//! With the real client: a subscriber across the network reads what a program on the board
//! publishes, with the same code as a subscriber on the board.

use std::time::{Duration, Instant};

use orion::topics::{FieldId, Next, OnSubscribe, SampleTime, Status, Subscriber, TopicDecl};
use orion::{Address, Orion, fields};
use orion_stubs::Board;

/// Everything a subscriber does, wherever it is: wait for samples and take them in order.
fn read(subscriber: &mut Subscriber, want: usize) -> Vec<(u64, f64)> {
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while seen.len() < want {
        assert!(
            Instant::now() < deadline,
            "only {} of {want} samples",
            seen.len()
        );
        subscriber.wait(Duration::from_millis(50)).expect("wait");
        loop {
            match subscriber.next() {
                Next::Sample(sample) => seen.push((
                    sample.time.as_nanos(),
                    f64::from_le_bytes(sample.payload.try_into().expect("a float")),
                )),
                Next::Empty => break,
                Next::Skipped(lost) => panic!("lost {lost}"),
            }
        }
    }
    seen
}

#[test]
fn a_subscriber_across_the_network_reads_as_one_on_the_board_does() {
    let board = Board::start("outbound-network");
    let on_board = Address::Local(board.socket().to_owned());
    let across: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");

    let sensor = Orion::connect(&on_board, "sensor").expect("connect");
    let mut level = sensor
        .declare(&TopicDecl {
            name: "tank.level",
            fields: &fields![litres: Float "l"],
            history: 256,
            expiry_ms: 0,
            max_payload: 8,
            on_subscribe: Default::default(),
        })
        .expect("declare");

    let near = Orion::connect(&on_board, "panel").expect("connect");
    let far = Orion::connect(&across, "dashboard").expect("connect over the network");
    let mut near_reading = near.subscribe("tank.level").expect("subscribe");
    let mut far_reading = far.subscribe("tank.level").expect("subscribe");
    assert_eq!(far_reading.status(), Status::Live);

    // The publisher knows of both, and does nothing different for either.
    let before = Instant::now();
    while level.subscribers() < 2 {
        assert!(before.elapsed() < Duration::from_secs(5));
        level.poll().expect("poll");
        std::thread::sleep(Duration::from_millis(1));
    }
    let expected: Vec<(u64, f64)> = (1..=200_u64)
        .map(|step| (step, step as f64 * 0.5))
        .collect();
    for (time, litres) in &expected {
        level
            .publish(
                FieldId(0),
                SampleTime::from_nanos(*time),
                &litres.to_le_bytes(),
            )
            .expect("publish");
        if time % 20 == 0 {
            // A publisher that does other things between samples.
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    assert_eq!(read(&mut near_reading, 200), expected);
    assert_eq!(read(&mut far_reading, 200), expected);
    // The newest value is there to ask for, on both.
    for reading in [&mut near_reading, &mut far_reading] {
        let latest = reading.latest(FieldId(0)).expect("a latest value");
        assert_eq!(latest.time.as_nanos(), 200);
    }

    // It goes on: what is published later arrives later.
    level
        .publish(
            FieldId(0),
            SampleTime::from_nanos(201),
            &100.5_f64.to_le_bytes(),
        )
        .expect("publish");
    assert_eq!(read(&mut far_reading, 1), [(201, 100.5)]);
}

#[test]
fn a_subscriber_across_the_network_is_given_the_newest_of_each_field_when_the_topic_asks() {
    let board = Board::start("outbound-latest");
    let on_board = Address::Local(board.socket().to_owned());
    let across: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");
    let sensor = Orion::connect(&on_board, "sensor").expect("connect");
    let declare = |name, on_subscribe| TopicDecl {
        name,
        fields: &fields![left: Float "l", right: Float "l", spare: Float "l"],
        history: 16,
        expiry_ms: 60_000,
        max_payload: 8,
        on_subscribe,
    };
    let mut latest = sensor
        .declare(&declare("tank.latest", OnSubscribe::Latest))
        .expect("declare");
    let mut from_now = sensor
        .declare(&declare("tank.now", OnSubscribe::FromNow))
        .expect("declare");
    let now = SampleTime::now().as_nanos();
    for publisher in [&mut latest, &mut from_now] {
        for (field, time, value) in [
            (0, now - 3, 1.0_f64),
            (0, now - 2, 2.0),
            (1, now - 1, 3.0),
            // Long expired: not given.
            (2, 1, 9.0),
        ] {
            publisher
                .publish(
                    FieldId(field),
                    SampleTime::from_nanos(time),
                    &value.to_le_bytes(),
                )
                .expect("publish");
        }
    }

    let far = Orion::connect(&across, "dashboard").expect("connect over the network");
    let mut given = far.subscribe("tank.latest").expect("subscribe");
    assert_eq!(read(&mut given, 2), [(now - 2, 2.0), (now - 1, 3.0)]);
    let mut nothing = far.subscribe("tank.now").expect("subscribe");
    std::thread::sleep(Duration::from_millis(200));
    for reading in [&mut given, &mut nothing] {
        reading.wait(Duration::from_millis(50)).expect("wait");
        assert!(matches!(reading.next(), Next::Empty), "nothing more");
    }

    // Then it goes on as any subscription does.
    latest
        .publish(
            FieldId(1),
            SampleTime::from_nanos(now),
            &4.0_f64.to_le_bytes(),
        )
        .expect("publish");
    from_now
        .publish(
            FieldId(1),
            SampleTime::from_nanos(now),
            &4.0_f64.to_le_bytes(),
        )
        .expect("publish");
    assert_eq!(read(&mut given, 1), [(now, 4.0)]);
    assert_eq!(read(&mut nothing, 1), [(now, 4.0)]);
}

#[test]
fn a_healthy_shm_burst_past_outbox_limit_delivers_all_samples_over_tcp() {
    let board = Board::start("outbound-burst");
    let on_board = Address::Local(board.socket().to_owned());
    let across: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");

    let sensor = Orion::connect(&on_board, "camera").expect("connect");
    let mut frames = sensor
        .declare(&TopicDecl {
            name: "camera.burst",
            fields: &fields![frame: Bytes ""],
            history: 128,
            expiry_ms: 0,
            max_payload: 4096,
            on_subscribe: Default::default(),
        })
        .expect("declare");

    // Synchronously burst 64 x 4 KiB = 256 KiB (2x the 128 KiB default `outbound.max_bytes`)
    // directly into shared memory while the TCP subscriber drains concurrently.
    const BURST: u32 = 64;
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let far = Orion::connect(&across, "viewer").expect("connect tcp");
        let mut sub = far.subscribe("camera.burst").expect("subscribe");
        assert_eq!(sub.status(), Status::Live);
        ready_tx.send(()).expect("ready");
        let mut seen = Vec::with_capacity(BURST as usize);
        let deadline = Instant::now() + Duration::from_secs(5);
        while seen.len() < BURST as usize && Instant::now() < deadline {
            sub.wait(Duration::from_millis(50)).expect("wait");
            loop {
                match sub.next() {
                    Next::Sample(sample) => {
                        let seq = u32::from_le_bytes(sample.payload[..4].try_into().expect("u32"));
                        seen.push(seq);
                    }
                    Next::Empty => break,
                    Next::Skipped(lost) => panic!("client ring skipped {lost}"),
                }
            }
        }
        seen
    });
    ready_rx.recv().expect("subscriber ready");
    let wait_start = Instant::now();
    while frames.subscribers() < 1 {
        assert!(wait_start.elapsed() < Duration::from_secs(5));
        frames.poll().expect("poll");
        std::thread::sleep(Duration::from_millis(1));
    }

    let mut payload = [0xAB_u8; 4096];
    for seq in 0..BURST {
        payload[..4].copy_from_slice(&seq.to_le_bytes());
        frames
            .publish(
                FieldId(0),
                SampleTime::from_nanos(u64::from(seq) + 1),
                &payload,
            )
            .expect("publish");
    }

    let seen = reader.join().expect("reader thread");
    assert_eq!(
        seen,
        (0..BURST).collect::<Vec<_>>(),
        "synchronous 256 KiB SHM burst should deliver all 64 frames without false drops (got {})",
        seen.len()
    );
}

fn proc_schedstat_totals() -> (u64, u64) {
    let mut cpu_ns = 0_u64;
    let mut slices = 0_u64;
    if let Ok(entries) = std::fs::read_dir("/proc/self/task") {
        for entry in entries.flatten() {
            if let Ok(text) = std::fs::read_to_string(entry.path().join("schedstat")) {
                let mut parts = text.split_whitespace();
                let c: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let _w: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let s: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                cpu_ns += c;
                slices += s;
            }
        }
    }
    (cpu_ns, slices)
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn bench_steady_state_fanout() {
    let board = Board::start("fanout-bench");
    let on_board = Address::Local(board.socket().to_owned());
    let across: Address = format!("orion+tcp://{}", board.network())
        .parse()
        .expect("address");

    let producer = Orion::connect(&on_board, "vision-sim").expect("connect");
    let mut detections = producer
        .declare(&TopicDecl {
            name: "detections",
            fields: &fields![frame: Bytes ""],
            history: 64,
            expiry_ms: 0,
            max_payload: 512,
            on_subscribe: Default::default(),
        })
        .expect("declare detections");
    let mut imu = producer
        .declare(&TopicDecl {
            name: "board.imu",
            fields: &fields![sample: Bytes ""],
            history: 64,
            expiry_ms: 0,
            max_payload: 128,
            on_subscribe: Default::default(),
        })
        .expect("declare imu");
    let mut preview = producer
        .declare(&TopicDecl {
            name: "preview",
            fields: &fields![jpeg: Bytes ""],
            history: 16,
            expiry_ms: 0,
            max_payload: 32 * 1024,
            on_subscribe: Default::default(),
        })
        .expect("declare preview");

    const TICKS: u32 = 600;
    const PREVIEW_EVERY: u32 = 4;
    const SUBS: usize = 3;
    const EXPECT_DET: u32 = TICKS;
    const EXPECT_IMU: u32 = TICKS;
    const EXPECT_PREV: u32 = TICKS / PREVIEW_EVERY;

    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let mut readers = Vec::with_capacity(SUBS);
    for idx in 0..SUBS {
        let addr = across.clone();
        let tx = ready_tx.clone();
        readers.push(std::thread::spawn(move || {
            let client = Orion::connect(&addr, &format!("viewer-{idx}")).expect("connect tcp");
            let mut s_det = client.subscribe("detections").expect("sub det");
            let mut s_imu = client.subscribe("board.imu").expect("sub imu");
            let mut s_prev = client.subscribe("preview").expect("sub prev");
            tx.send(()).expect("ready");
            let (mut n_det, mut n_imu, mut n_prev) = (0_u32, 0_u32, 0_u32);
            let deadline = Instant::now() + Duration::from_secs(10);
            while (n_det < EXPECT_DET || n_imu < EXPECT_IMU || n_prev < EXPECT_PREV)
                && Instant::now() < deadline
            {
                let mut got = false;
                while let Next::Sample(_) = s_det.next() {
                    n_det += 1;
                    got = true;
                }
                while let Next::Sample(_) = s_imu.next() {
                    n_imu += 1;
                    got = true;
                }
                while let Next::Sample(_) = s_prev.next() {
                    n_prev += 1;
                    got = true;
                }
                if !got {
                    let _ = s_det.wait(Duration::from_millis(1));
                }
            }
            (n_det, n_imu, n_prev)
        }));
    }
    for _ in 0..SUBS {
        ready_rx.recv().expect("sub ready");
    }
    while detections.subscribers() < SUBS as u32
        || imu.subscribers() < SUBS as u32
        || preview.subscribers() < SUBS as u32
    {
        let _ = detections.poll();
        let _ = imu.poll();
        let _ = preview.poll();
        std::thread::sleep(Duration::from_millis(1));
    }

    let det_buf = [0x11_u8; 512];
    let imu_buf = [0x22_u8; 128];
    let prev_buf = [0x33_u8; 32 * 1024];

    let (cpu0, slices0) = proc_schedstat_totals();
    let t0 = Instant::now();
    for tick in 0..TICKS {
        let ts = SampleTime::from_nanos(u64::from(tick) * 8_333_333 + 1);
        detections
            .publish(FieldId(0), ts, &det_buf)
            .expect("pub det");
        imu.publish(FieldId(0), ts, &imu_buf).expect("pub imu");
        if tick % PREVIEW_EVERY == 0 {
            preview
                .publish(FieldId(0), ts, &prev_buf)
                .expect("pub prev");
        }
        // ~1 kHz steady-state pacing without overflowing default 128 KiB outbox.
        std::thread::sleep(Duration::from_micros(600));
    }
    let counts: Vec<_> = readers
        .into_iter()
        .map(|h| h.join().expect("reader join"))
        .collect();
    let wall = t0.elapsed();
    let (cpu1, slices1) = proc_schedstat_totals();
    let cpu_ms = (cpu1.saturating_sub(cpu0)) as f64 / 1_000_000.0;
    let total_frames: u64 = counts
        .iter()
        .map(|(a, b, c)| u64::from(*a) + u64::from(*b) + u64::from(*c))
        .sum();
    println!(
        "Fanout bench ({SUBS} TCP subs, {total_frames} frames delivered): wall={:.2}ms | proc_cpu={:.2}ms ({:.2} us/frame) | sched_slices={}",
        wall.as_secs_f64() * 1_000.0,
        cpu_ms,
        (cpu_ms * 1_000.0) / total_frames.max(1) as f64,
        slices1.saturating_sub(slices0),
    );
    for (idx, got) in counts.iter().enumerate() {
        assert_eq!(*got, (EXPECT_DET, EXPECT_IMU, EXPECT_PREV), "sub {idx}");
    }
}
