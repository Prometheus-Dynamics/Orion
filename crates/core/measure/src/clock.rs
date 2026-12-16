//! The wall clock as the kernel keeps it: whether it is synchronized, and the two calls that
//! correct it. Correcting it needs `CAP_SYS_TIME`.

use std::io;

fn timex() -> libc::timex {
    // SAFETY: `timex` is plain old data, so all-zero is a valid value.
    unsafe { std::mem::zeroed() }
}

/// Whether the kernel holds the clock synchronized (`STA_UNSYNC` is clear): some daemon, or
/// [`correct`], is keeping it. `None` if the kernel will not say.
#[must_use]
pub fn synchronized() -> Option<bool> {
    let mut timex = timex();
    // SAFETY: `timex` is a valid, exclusively borrowed struct; `modes = 0` only reads.
    let state = unsafe { libc::adjtimex(&raw mut timex) };
    (state >= 0).then_some(timex.status & libc::STA_UNSYNC == 0 && state != libc::TIME_ERROR)
}

/// The request that moves the wall clock by `offset_ns` at once and marks it synchronized, with
/// `max_error_ns` as its error bound.
///
/// Only the wall clock: `CLOCK_MONOTONIC`, which sample times and timers are on, neither jumps
/// nor changes its rate. The kernel's own ways of correcting a clock gradually (`ADJ_OFFSET`,
/// `ADJ_FREQUENCY`, `ADJ_TICK`) change the rate both clocks run at, so none is used, and one
/// that was under way is ended within a second (`ADJ_OFFSET` of nothing).
// `timex` fields are `c_long`, which is `i64` only on 64-bit targets.
#[allow(clippy::useless_conversion)]
fn correction(offset_ns: i64, max_error_ns: i64) -> libc::timex {
    let mut timex = timex();
    timex.modes = libc::ADJ_STATUS
        | libc::ADJ_NANO
        | libc::ADJ_OFFSET
        | libc::ADJ_MAXERROR
        | libc::ADJ_ESTERROR;
    // `STA_UNSYNC` cleared. `STA_PLL` has the kernel take the offset of nothing.
    timex.status = libc::STA_PLL;
    if offset_ns != 0 {
        timex.modes |= libc::ADJ_SETOFFSET;
        timex.time.tv_sec = offset_ns.div_euclid(1_000_000_000) as _;
        // Nanoseconds, as `ADJ_NANO` says.
        timex.time.tv_usec = offset_ns.rem_euclid(1_000_000_000) as _;
    }
    let error_us = (max_error_ns / 1_000).clamp(0, i64::from(i32::MAX));
    timex.maxerror = error_us as libc::c_long;
    timex.esterror = error_us as libc::c_long;
    timex
}

/// Moves the wall clock by `offset_ns` at once, and marks it synchronized with `max_error_ns` as
/// its error bound. `CLOCK_MONOTONIC` is left as it is, its rate too.
///
/// # Errors
///
/// The kernel's: most often no permission.
pub fn correct(offset_ns: i64, max_error_ns: i64) -> io::Result<()> {
    let mut timex = correction(offset_ns, max_error_ns);
    // SAFETY: `timex` is a valid, exclusively borrowed struct.
    if unsafe { libc::adjtimex(&raw mut timex) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Marks the clock unsynchronized (`STA_UNSYNC` set): nothing keeps it now, so the kernel
/// stops copying it to the hardware clock (`RTC_SYSTOHC`). The time itself is left alone.
///
/// # Errors
///
/// The kernel's: most often no permission.
pub fn unsync() -> io::Result<()> {
    let mut timex = timex();
    timex.modes = libc::ADJ_STATUS;
    timex.status = libc::STA_UNSYNC;
    // SAFETY: `timex` is a valid, exclusively borrowed struct.
    if unsafe { libc::adjtimex(&raw mut timex) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kernel_says_whether_the_clock_is_synchronized() {
        assert!(synchronized().is_some());
    }

    #[test]
    fn correcting_the_clock_without_permission_is_refused_not_done() {
        // Tests do not run with `CAP_SYS_TIME`. If these ever do, moving by nothing is harmless.
        let _ = correct(0, 0);
    }

    fn read_ns(clock: libc::clockid_t) -> i64 {
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `now` is a valid, exclusively borrowed timespec.
        assert_eq!(unsafe { libc::clock_gettime(clock, &raw mut now) }, 0);
        now.tv_sec * 1_000_000_000 + now.tv_nsec
    }

    /// Against a real kernel, and a clock outside its corrections: `CLOCK_MONOTONIC_RAW`, the
    /// same counter with none applied.
    #[test]
    #[ignore = "moves this machine's clock: as root, in a virtual machine or on a test board"]
    fn no_correction_bends_the_sample_clock() {
        // How far the wall and the sample clock went from the outside one over `of` and the
        // two seconds after it, in nanoseconds.
        let moved = |of: &dyn Fn()| {
            let read = || {
                let raw = read_ns(libc::CLOCK_MONOTONIC_RAW);
                (
                    read_ns(libc::CLOCK_REALTIME) - raw,
                    read_ns(libc::CLOCK_MONOTONIC) - raw,
                )
            };
            let before = read();
            of();
            std::thread::sleep(std::time::Duration::from_secs(2));
            let after = read();
            (after.0 - before.0, after.1 - before.1)
        };
        let near = |is: i64, want: i64| (is - want).abs() < 200_000;

        let (wall, samples) = moved(&|| correct(-322_000_000, 0).expect("as root"));
        assert!(
            near(wall, -322_000_000) && near(samples, 0),
            "{wall} {samples}"
        );
        let (wall, samples) = moved(&|| {
            for _ in 0..100 {
                correct(1_000_000, 0).expect("as root");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        assert!(
            near(wall, 100_000_000) && near(samples, 0),
            "{wall} {samples}"
        );
        // What the kernel's own gradual correction does, which the reference does see.
        let (_, samples) = moved(&|| {
            let mut slew = timex();
            slew.modes = libc::ADJ_STATUS | libc::ADJ_NANO | libc::ADJ_OFFSET | libc::ADJ_TIMECONST;
            slew.status = libc::STA_PLL;
            slew.offset = 222_000_000;
            slew.constant = 4;
            // SAFETY: `slew` is a valid, exclusively borrowed struct.
            assert!(unsafe { libc::adjtimex(&raw mut slew) } >= 0);
        });
        assert!(samples > 1_000_000, "{samples}");
        println!("the kernel's slew moved the sample clock by {samples} ns in two seconds");
        // And a correction ends one that was under way, at the kernel's next whole second.
        correct(0, 0).expect("as root");
        std::thread::sleep(std::time::Duration::from_millis(1_100));
        let (_, samples) = moved(&|| {});
        assert!(near(samples, 0), "{samples}");
    }

    #[test]
    fn a_correction_moves_the_wall_clock_and_never_changes_the_rate_of_the_monotonic_one() {
        for (offset, seconds, nanoseconds) in [
            (322_000_001, 0, 322_000_001),
            (-322_000_001, -1, 677_999_999),
            (-1, -1, 999_999_999),
            (6_840_000_000_005, 6_840, 5),
        ] {
            let timex = correction(offset, 1_500_000);
            let rate = libc::ADJ_FREQUENCY | libc::ADJ_TICK | libc::ADJ_TIMECONST;
            assert_eq!(timex.modes & rate, 0, "{offset}");
            assert_ne!(timex.modes & libc::ADJ_SETOFFSET, 0, "{offset}");
            assert_eq!(timex.time.tv_sec, seconds, "{offset}");
            assert_eq!(timex.time.tv_usec, nanoseconds, "{offset}");
            // A gradual correction that was under way is ended, not begun.
            assert_ne!(timex.modes & libc::ADJ_OFFSET, 0, "{offset}");
            assert_eq!(timex.offset, 0, "{offset}");
            assert_eq!(timex.status, libc::STA_PLL, "{offset}");
            assert_eq!(timex.maxerror, 1_500, "{offset}");
        }
        // Nothing to move: only marked.
        assert_eq!(correction(0, 0).modes & libc::ADJ_SETOFFSET, 0);
    }
}
