# Measured

Figures worth quoting, each with how it was measured, so that one can be cited and measured
again. One taken on a board says which version ran on it.

## NT4: from a publish on the board to the robot program

Measured 2026-12-10 on a CM5 board, Orion `ca22c03c` against `8b48714b`, the version before
mapped topics could send every sample.

| NT4 form | Topics at 120 Hz | Reaching the robot program | p50 | p90 | p99 | Worst | Comm core CPU |
|---|---|---|---|---|---|---|---|
| Board joins the robot's server | 1 | 120.0 a second, all of them | 1.20 ms | 2.09 ms | 3.32 ms | 8.17 ms | 2.10 % |
| Board joins the robot's server | 2 | 240.1 a second, all of them | 1.10 ms | 1.82 ms | 2.85 ms | 8.06 ms | 2.80 % |
| Board serves | 1 | 120.0 a second, all of them | 0.38 ms | 1.34 ms | 2.62 ms | 7.43 ms | 2.50 % |
| Board serves | 2 | 240.1 a second, all of them | 1.19 ms | 2.15 ms | 2.85 ms | 6.76 ms | 3.50 % |
| Board serves, subscribed by prefix | 2 | 240.0 a second, all of them | 1.04 ms | 1.79 ms | 2.74 ms | 9.46 ms | 3.60 % |
| *Before:* board joins | 1 | 50.0 a second, the newest | 5.06 ms | 8.39 ms | 9.71 ms | 11.16 ms | 0.95 % |
| *Before:* board joins | 2 | 100.0 a second, the newest | 5.64 ms | 8.96 ms | 10.04 ms | 15.01 ms | 0.95 % |
| *Before:* board serves | 1 | 50.0 a second, the newest | 1.08 ms | 1.89 ms | 3.04 ms | 5.16 ms | 1.05 % |
| *Before:* board serves | 2 | 100.1 a second, the newest | 1.07 ms | 1.91 ms | 2.78 ms | 5.14 ms | 1.15 % |

In one line: **a value reaches the robot program in 0.4 to 1.2 ms at the median and within
3.4 ms 99 times in 100, and every sample of two 120 Hz topics arrives.**

What to know before quoting it:

- **It is not the time from the camera.** It starts when a program on the board publishes the
  value. Exposure and detection come before that.
- **The link was USB**, a board to a PC, and the PC was busy (load 98 to 134). The robot program
  is WPILib's own ntcore on that PC, not a roboRIO.
- **"Before, board serves" hides a wait.** That version stamped a value when it sent it, so up to
  20 ms spent waiting for the next send is not in its figures. The two versions are compared
  fairly where the board joins.
- **Where the board serves, the robot program's estimate of the board's clock is in the figure**:
  half of how uneven the path is. The one-topic run has values 0.06 ms early, so its 0.38 ms is
  that much too good.
- **CPU is of one core**, the comm core's whole process, its NT4 traffic included. It rose with
  2.4 times as many values sent.
- Each run is 30 seconds, taken once.

How: on the board a private comm core with `nt4.publish = *cam.result:v=double@/Cam/v` (and
`cam2.result` at `/Cam/v2`) and one source a topic, `orion topic publish cam.result v:float=1.5
--rate 120 --hold 60000`; on the PC `nt4-reference-check latency SERVER --listen 0.0.0.0 5810
--prefix /Cam/ --seconds 30`, or `--client BOARD 5810 --topic /Cam/v` where the board serves.
CPU is the process's user and system ticks over 20 s of it.

## Sample times across a correction of the wall clock

Measured 2026-12-10 in a virtual machine (two CPUs, Linux 7.3.8), not on a board: the comm core
in it with `time.sync = discipline`, its wall clock started 322 ms ahead, and the right time
first offered 25 s in. A 120 Hz topic goes to a robot program, WPILib's ntcore, on the host,
whose clock no correction touches. "Off" is how far the value's time, as the robot program has
it, moved from what it was before the correction.

| Correction | NT4 form | Off, worst | Back within 5 ms |
|---|---|---|---|
| *Before (`d0c292ac`):* 322 ms slewed by the kernel | Board serves | 341 ms | not in the 5 minutes watched |
| *Before (`d0c292ac`):* 322 ms slewed by the kernel | Board joins | 21 ms | 4 minutes |
| First correction: 322 ms at once | either | nothing seen (worst value 6 ms late, as with no correction) | was never off |
| Later correction: 100 ms over 100 s | either | nothing seen (worst value 5 ms late) | was never off |

An NT4 client keeps its best estimate of the server's clock and does not look again soon, so a
sample clock that had changed its rate left it wrong. Now the sample clock does not move: it kept
to within 0.001 ms of the kernel's raw clock through both kinds of correction, where before it
had fallen 337 ms behind. `no_correction_bends_the_sample_clock` (`orion-measure`, ignored
because it sets the clock) shows the same, and so does the sync itself, in
`samples_keep_their_spacing_whatever_the_sync_does_to_the_wall_clock` (`orion-time`):
`scripts/clock-vm.sh` runs both in a virtual machine, and the gate runs it.

## The wall clock's drift between two looks at the time

Measured 2026-12-10 on two CM5 boards for 110 minutes, against a PC kept by NTP, each board
read four times a second over USB. The most `time.sync` leaves between two looks is 1024 s.

| Clock | Board 1, worst over 1024 s | Board 2, worst over 1024 s |
|---|---|---|
| The board's crystal, corrected by nothing (what the sync leaves now) | 3.8 ms | 3.3 ms |
| *Before:* with the kernel's own correction of its rate | it had set none | 12.2 ms |

Part of that is the PC's: the two boards drifted 0.2 to 1.5 ms apart from each other over
1024 s. So the sync neither estimates the crystal's rate nor looks more often: what the
kernel's correction gave board 2 was a wander three times its crystal's. Both boards were
indoors and running; a board much colder or hotter may drift more.
