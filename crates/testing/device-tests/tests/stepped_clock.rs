//! Unit tests for the shared deterministic `SteppedClock` used by multi-board fleet soaks.

use std::time::Duration;

use orion_device_topics::{
    FleetDirectory, FleetDirectoryConfig, FleetEvent, FleetNodeState, HealthBeacon, health_reset,
};

use super::common::clock::{SteppedClock, UsableTimer, fleet_descriptor};

#[test]
fn stepped_clock_freezes_while_any_participant_is_starved_and_resumes_on_drop() {
    let clock = SteppedClock::start(Duration::from_millis(5));
    let mut dir_clk = clock.register();
    let mut board_clk = clock.register();

    let mut dir = FleetDirectory::<4>::with_config(FleetDirectoryConfig {
        stale_ms: 50,
        dead_ms: 100,
        evict_dead_ms: 150,
    });
    let desc = fleet_descriptor(1, 1, &[1, 2, 3, 4, 5, 6], 1, 0xCAFE_0001, 0);
    let slot = match dir
        .observe_descriptor(dir_clk.now_ms(), desc)
        .expect("join")
    {
        FleetEvent::Joined { slot, .. } => slot,
        other => panic!("unexpected {other:?}"),
    };
    let _ = dir.observe_health(
        slot,
        dir_clk.now_ms(),
        HealthBeacon {
            uptime_ms: board_clk.now_ms(),
            reset_reason: health_reset::POWER_ON,
            boot_count: 1,
            free_ram_kb: 200,
            cpu_permille: 100,
            temp_cdeg: 3500,
            active_drops: 0,
            flags: 0,
        },
    );

    // Let one tick advance with both participants checking in.
    dir_clk.checkpoint();
    board_clk.checkpoint();
    std::thread::sleep(Duration::from_millis(15));
    let before_stall = clock.now_ms();
    assert!(before_stall >= 5, "clock should advance when all turn");

    // Simulate OS CPU starvation on `board_clk` for 120 ms (> stale_ms=50 & dead_ms=100) while
    // `dir_clk` keeps polling. `SteppedClock` must stay frozen so the live board is never
    // falsely marked Stale or Dead.
    for _ in 0..12 {
        dir_clk.checkpoint();
        let mut stale_or_dead = false;
        dir.poll(dir_clk.now_ms(), |ev| {
            if matches!(
                ev,
                FleetEvent::StateChanged { .. } | FleetEvent::Removed { .. }
            ) {
                stale_or_dead = true;
            }
        });
        assert!(!stale_or_dead, "starved board must not be falsely evicted");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        clock.now_ms(),
        before_stall,
        "clock must freeze while a registered participant is stalled"
    );
    assert_eq!(
        dir.get(slot).expect("present").state,
        FleetNodeState::Online
    );

    // Once the board genuinely leaves (guard dropped), the clock advances smoothly and
    // FleetDirectory evicts the departed board within usable time.
    drop(board_clk);
    let mut evicted = false;
    let mut timer = UsableTimer::new(Duration::from_secs(2));
    while !evicted {
        dir_clk.checkpoint();
        dir.poll(dir_clk.now_ms(), |ev| {
            if matches!(ev, FleetEvent::Removed { .. }) {
                evicted = true;
            }
        });
        timer.assert_within("departed board eviction");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(dir.len(), 0);
}
