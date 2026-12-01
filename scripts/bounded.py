#!/usr/bin/env python3
"""Runs one gate step within its bounds, and leaves nothing of it running.

    bounded.py SECONDS LABEL [--cpu CPU_SECONDS] [--stall SECONDS] -- COMMAND...
    bounded.py --self-test

The step runs in a session and process group of its own, with /dev/null for input and a file
for its output and errors. The file is copied to this script's output as it grows. A process
the step leaves behind can hold that file, never the gate's own output, so it cannot keep the
gate's reader waiting.

This script is the step's subreaper (Linux). A process the step starts and leaves behind, even
one in a session of its own, becomes this script's child when its parent ends, so it can be
found. When the step ends with processes still running, or passes its bound, each process
under this script is sent TERM, and KILL a few seconds later if it is still running. Exit
status:

- past a bound: 124, with `TIMED OUT`, which bound, and what the step had used;
- ended, but processes it started were still running: 125, naming each (they are ended too);
- ended, but it left something in its TMPDIR: 125, naming each entry;
- otherwise the step's own.

Each step gets a TMPDIR of its own, empty, with a short name (a socket under it must fit in
107 bytes), under the TMPDIR this script was given. What a step makes there, it removes: one
gate's tests left 176 entries, 139 MB, in a shared one, and a full tmpfs fails unrelated steps
with errors that say nothing of it. Whatever is left is named, then removed.

A step has up to three bounds, and a report that says which it passed:

- slow: it used more than `--cpu` CPU seconds, its whole tree's (every process under this
  script, and what those that ended had used);
- stalled: its tree used no CPU for `--stall` seconds (under 0.1 CPU seconds in all): a hang,
  found in that time, however long its other bounds;
- SECONDS of fair-share time: a wide backstop. Each wall second counts min(1, CPUs / load1),
  the share of a CPU a runnable thread gets when the machine is shared (CPUs: this script's
  affinity; load1: /proc/loadavg), so at a load of 130 on 26 CPUs a step's bound is five times
  its wall seconds. A step blocked waiting on a lock is still stopped: its fair-share seconds
  run whether it uses the CPU or not. A hard stop at ten times SECONDS of wall time holds at
  any load.

A second in which a process under the step waits on the disk (state D) counts toward neither
its stall nor its fair share: the step is starved of I/O, not stuck, on a disk others share
(docs/flakes.md, I171). Only the hard stop bounds it then, and its report says how many seconds
it waited so, and the disk's pressure (/proc/pressure/io, `some` and `full`, avg60).

A step stopped at a bound says what it was: its fair-share and wall seconds, load1 when it
started and when it was stopped, and each process under it with its state (R running, S
sleeping, D waiting on the disk), the kernel function it waits in, its CPU and age, and any file
lock it waits for. A starved step shows R and CPU near its share; a blocked one, S or D and little.

A step that ends says the CPU seconds it used, and load1 when it started and ended.

TERM, INT or HUP to this script ends the step and every process under it the same way.

`ORION_BOUND_LOADAVG` and `ORION_BOUND_CPUS` set where the load is read and the CPUs it is shared
by, and `ORION_BOUND_PRESSURE` where the disk's pressure is: the self-test plants its own.
`ORION_BOUND_STATES`, a file, is read as the state of every process under the step, in place
of each one's own: the self-test's stand-in for a process waiting on the disk.

`--self-test` plants a sleeper, a process that ignores TERM, an orphan that holds the output,
a stop from outside, a step that leaves a file in its TMPDIR, a stalled step, one stalled waiting
for a file lock (its report names the file), a slow one, one
past its fair-share bound, one given longer under load, one at its hard stop, one waiting on the
disk past its stall and fair-share bounds, and one waiting on the disk until its hard stop, and
checks each ends within its bound with nothing left running, named as it ended.
"""

import ctypes
import shutil
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time

# Seconds between TERM and KILL. The self-test shortens it for its own runs.
GRACE = float(os.environ.get("ORION_BOUND_GRACE", "5"))
PR_SET_CHILD_SUBREAPER = 36
TICK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
# How often the step's CPU is read, and the least it must use in a stall bound to be moving.
SAMPLE = 1.0
MOVING = 0.1
# The hard stop, in wall seconds, as a multiple of a step's bound in fair-share seconds.
HARD = 10
LOADAVG = os.environ.get("ORION_BOUND_LOADAVG", "/proc/loadavg")
CPUS = int(os.environ.get("ORION_BOUND_CPUS") or len(os.sched_getaffinity(0)))
PRESSURE = os.environ.get("ORION_BOUND_PRESSURE", "/proc/pressure/io")
STATES = os.environ.get("ORION_BOUND_STATES")


class Bound(Exception):
    pass


class Watch:
    """What the step has used, and which bound it passed: read by a thread beside the wait."""

    def __init__(self, cpu, stall, bound):
        self.cpu, self.stall, self.bound = cpu, stall, bound
        self.used = 0.0
        self.fair = 0.0
        # Seconds a process under the step waited on the disk: neither stalled nor fair-share.
        self.disk = 0.0
        self.passed = None


def load1():
    """The 1-minute load, as /proc/loadavg says it; None when it cannot be read."""
    try:
        with open(LOADAVG) as file:
            return float(file.read().split()[0])
    except (OSError, IndexError, ValueError):
        return None


def pressure():
    """The disk's pressure as `some X% full Y%` (avg60), or `unknown` when it cannot be read."""
    said = {}
    try:
        with open(PRESSURE) as file:
            for line in file:
                kind, *fields = line.split()
                said[kind] = dict(field.split("=", 1) for field in fields).get("avg60")
    except (OSError, ValueError):
        pass
    if said.get("some") is None:
        return "unknown"
    return f"some {said['some']}% full {said.get('full', '?')}% (avg60)"


def on_disk(root):
    """Whether a process under ROOT waits on the disk (state D) now."""
    if STATES is not None:
        return read(STATES).strip().startswith("D")
    for pid in under(root):
        stat = read(f"/proc/{pid}/stat")
        if ")" in stat and stat[stat.rfind(")") + 2 :].startswith("D"):
            return True
    return False


def share(load):
    """The share of a CPU a runnable thread gets at LOAD on this script's CPUs, at most one."""
    return 1.0 if load is None or load <= CPUS else CPUS / load


class Stopped(Exception):
    def __init__(self, number):
        super().__init__(number)
        self.number = number


def become_subreaper():
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        return libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) == 0
    except (OSError, AttributeError):
        return False


def parents():
    """pid -> (parent pid, state) for every process."""
    found = {}
    if not os.path.isdir("/proc"):
        return found
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat", "rb") as file:
                stat = file.read()
        except OSError:
            continue
        fields = stat[stat.rindex(b")") + 2 :].split(None, 2)
        found[int(name)] = (int(fields[1]), fields[0])
    return found


def command_line(pid):
    """What PID runs. A process caught in exec reads empty for a moment, until its new
    arguments are set: it is read again, and named by its short name if it stays empty."""
    for _ in range(20):
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as file:
                line = file.read().replace(b"\0", b" ").decode(errors="replace").strip()
        except OSError:
            return "?"
        if line:
            return line
        time.sleep(0.005)
    try:
        with open(f"/proc/{pid}/comm") as file:
            return f"[{file.read().strip()}]"
    except OSError:
        return "?"


def under(root):
    """The live processes below ROOT, nearest first."""
    table = parents()
    children = {}
    for pid, (parent, _) in table.items():
        children.setdefault(parent, []).append(pid)
    out, todo = [], list(children.get(root, []))
    while todo:
        pid = todo.pop(0)
        if table[pid][1] != b"Z":
            out.append(pid)
        todo.extend(children.get(pid, []))
    return out


def anything_left(subreaper, group):
    """Whether a process of the step may still run: cheap, and never no when it is yes."""
    if subreaper:
        try:
            tasks = os.listdir("/proc/self/task")
        except OSError:
            return True
        for task in tasks:
            try:
                with open(f"/proc/self/task/{task}/children") as file:
                    if file.read().split():
                        return True
            except OSError:
                return True
        return False
    try:
        os.killpg(group, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def children_of(pid):
    found = []
    try:
        for task in os.listdir(f"/proc/{pid}/task"):
            with open(f"/proc/{pid}/task/{task}/children") as file:
                found.extend(int(child) for child in file.read().split())
    except OSError:
        pass
    return found


def tree_cpu(root):
    """CPU seconds used by everything under ROOT: each process below it, live or a zombie,
    with what it waited for, and what ROOT itself waited for. A process is counted by whoever
    waits for it, once. Only ROOT's tree is read, not every process on the machine: this runs
    every second, beside every step."""
    ticks, todo = 0, children_of(root)
    while todo:
        pid = todo.pop()
        try:
            with open(f"/proc/{pid}/stat", "rb") as file:
                stat = file.read()
        except OSError:
            continue
        ticks += sum(int(f) for f in stat[stat.rindex(b")") + 2 :].split()[11:15])
        todo.extend(children_of(pid))
    mine = os.times()
    return ticks / TICK + mine.children_user + mine.children_system


def watch(state, done):
    """Reads the step's CPU until DONE is set; past `--cpu`, or not moving for `--stall`,
    says which and raises the alarm, which ends the step."""
    me = os.getpid()
    moved_at, moved_from = time.monotonic(), 0.0
    last = moved_at
    while not done.wait(SAMPLE):
        state.used = max(state.used, tree_cpu(me))
        now = time.monotonic()
        if on_disk(me):
            # Starved of I/O, not stuck: the hard stop alone bounds it.
            state.disk += now - last
            moved_at, moved_from = now, state.used
        else:
            state.fair += (now - last) * share(load1())
        last = now
        if state.used - moved_from >= MOVING:
            moved_at, moved_from = now, state.used
        if state.cpu is not None and state.used > state.cpu:
            state.passed = "slow"
        elif state.stall is not None and now - moved_at >= state.stall:
            state.passed = "stalled"
        elif state.fair >= state.bound:
            state.passed = "backstop"
        else:
            continue
        os.kill(me, signal.SIGALRM)
        return


def reap():
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return


def send(group, pids, number):
    if group is not None:
        try:
            os.killpg(group, number)
        except (ProcessLookupError, PermissionError):
            pass
    for pid in pids:
        try:
            os.kill(pid, number)
        except (ProcessLookupError, PermissionError):
            pass


def read(path, binary=False):
    try:
        with open(path, "rb") as file:
            data = file.read()
    except OSError:
        return b"" if binary else ""
    return data if binary else data.decode(errors="replace").strip()


def lock_waits():
    """Each process waiting for a file lock, and the lock's device and inode, from
    /proc/locks: a waiter's line has `->` after its number."""
    waits = {}
    for line in read("/proc/locks").splitlines():
        fields = line.split()
        if len(fields) > 6 and fields[1] == "->":
            try:
                waits[int(fields[5])] = fields[6]
            except ValueError:
                pass
    return waits


def locked_file(pid, where):
    """Which of PID's open files is at WHERE (`major:minor:inode`, devices in hex)."""
    try:
        major, minor, inode = where.split(":")
        fds = os.listdir(f"/proc/{pid}/fd")
    except (OSError, ValueError):
        return where
    for fd in fds:
        try:
            st = os.stat(f"/proc/{pid}/fd/{fd}")
        except OSError:
            continue
        if (
            st.st_ino == int(inode)
            and os.major(st.st_dev) == int(major, 16)
            and os.minor(st.st_dev) == int(minor, 16)
        ):
            try:
                return os.readlink(f"/proc/{pid}/fd/{fd}")
            except OSError:
                break
    return where


def stalled_on(root):
    """What a stopped step was doing: each process under ROOT, its state, the kernel function
    it waits in, its own CPU seconds and its age, and its command; and each one waiting for a
    file lock (as cargo does for its build directory or its home), with the file."""
    lines, waits = [], lock_waits()
    try:
        uptime = float(read("/proc/uptime").split()[0])
    except (IndexError, ValueError):
        uptime = None
    for pid in under(root):
        stat = read(f"/proc/{pid}/stat")
        fields = stat[stat.rfind(")") + 2 :].split() if ")" in stat else []
        state = fields[0] if fields else "?"
        try:
            cpu = f"{(int(fields[11]) + int(fields[12])) / TICK:.1f}"
            age = f"{uptime - int(fields[19]) / TICK:.0f}" if uptime is not None else "?"
        except (IndexError, ValueError):
            cpu, age = "?", "?"
        wchan = read(f"/proc/{pid}/wchan") or "-"
        command = read(f"/proc/{pid}/cmdline", binary=True).replace(b"\0", b" ").decode(errors="replace").strip()
        lines.append(f"      {pid} {state} {wchan} {cpu} CPU-s {age} s {command[:200]}")
        if pid in waits:
            lines.append(f"        waits for a file lock: {locked_file(pid, waits[pid])}")
    if not any("waits for a file lock" in line for line in lines):
        lines.append("      no process under it waits for a file lock")
    return lines


def end_all(group):
    """TERM to the step's group and every process under this script; KILL to what is left."""
    me = os.getpid()
    send(group, under(me), signal.SIGTERM)
    deadline = time.monotonic() + GRACE
    while time.monotonic() < deadline:
        reap()
        if not under(me):
            return
        time.sleep(0.05)
    for _ in range(50):
        left = under(me)
        if not left:
            break
        send(group, left, signal.SIGKILL)
        time.sleep(0.02)
        reap()
    reap()


def copy(path, stop, out):
    """Copies the file at PATH to OUT as it grows, until STOP is set and all of it is copied."""
    with open(path, "rb") as file:
        while True:
            chunk = file.read(65536)
            if chunk:
                out.write(chunk)
                out.flush()
                continue
            if stop.is_set():
                return
            stop.wait(0.1)


def run(bound, label, command, cpu=None, stall=None):
    subreaper = become_subreaper()
    state = Watch(cpu, stall, bound)
    done = threading.Event()
    watcher = threading.Thread(target=watch, args=(state, done), daemon=True)

    def on_alarm(number, frame):
        # The watcher's alarm can land just as the step ends: it has ended, within its bounds.
        if not done.is_set():
            raise Bound()

    def on_stop(number, frame):
        raise Stopped(number)

    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(number, on_stop)
    signal.signal(signal.SIGALRM, on_alarm)

    log = tempfile.NamedTemporaryFile(prefix="orion-step.", delete=False)
    scratch = tempfile.mkdtemp(prefix="g")
    stop = threading.Event()
    copier = threading.Thread(target=copy, args=(log.name, stop, sys.stdout.buffer), daemon=True)
    group = None
    started = time.monotonic()
    load_start = load1()

    def drain():
        done.set()
        stop.set()
        if copier.is_alive():
            copier.join()

    try:
        try:
            # The hard stop; the fair-share bound is the watcher's.
            signal.alarm(bound * HARD)
            try:
                child = subprocess.Popen(
                    command,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    close_fds=True,
                    start_new_session=True,
                    env=dict(os.environ, TMPDIR=scratch),
                )
            except OSError as error:
                print(f"    {label}: cannot run {command[0]}: {error}", flush=True)
                return 127
            group = child.pid
            started = time.monotonic()
            # A bound or a stop raised while a thread starts leaves Python's thread table broken
            # and this script dead with the step still running: on a starved machine a short
            # bound can land there. Held until both have started, then raised here. Not before
            # the step starts: it would inherit them held.
            held = {signal.SIGALRM, signal.SIGTERM, signal.SIGINT, signal.SIGHUP}
            signal.pthread_sigmask(signal.SIG_BLOCK, held)
            try:
                copier.start()
                watcher.start()
            finally:
                signal.pthread_sigmask(signal.SIG_UNBLOCK, held)
            status = None
            while status is None:
                ended, raw = os.waitpid(-1, 0)
                if ended == child.pid:
                    status = os.waitstatus_to_exitcode(raw)
                    child.returncode = status
            done.set()
            used = max(state.used, tree_cpu(os.getpid()))
            left = []
            if anything_left(subreaper, group):
                left = [(pid, command_line(pid)) for pid in under(os.getpid())]
            if left:
                end_all(group)
            signal.alarm(0)
            drain()
            print(f"    {label}: {used:.1f} CPU-s", flush=True)
            print(f"    {label}: load1 {load_start} at start, {load1()} at end, on {CPUS} CPUs", flush=True)
            if state.disk > 0:
                print(f"    {label}: {state.disk:.0f} s waiting on the disk; its pressure {pressure()}", flush=True)
            if left:
                print(f"    {label}: ended, but left these running (now ended):", flush=True)
                for pid, line in left:
                    print(f"      {pid} {line[:200]}", flush=True)
                return 125
            files = sorted(os.listdir(scratch))
            if files:
                print(f"    {label}: ended, but left these in its TMPDIR (now removed):", flush=True)
                for name in files[:50]:
                    print(f"      {name}", flush=True)
                if len(files) > 50:
                    print(f"      and {len(files) - 50} more", flush=True)
                return 125
            return 128 - status if status < 0 else status
        except Bound:
            done.set()
            used = max(state.used, tree_cpu(os.getpid()))
            took = time.monotonic() - started
            load_stop = load1()
            seen = stalled_on(os.getpid())
            group_cpu = max(used, tree_cpu(os.getpid()))
            end_all(group)
            drain()
            how = "every process under it" if subreaper else "its process group"
            if state.passed == "slow":
                why = f"slow: {used:.1f} CPU-s used, past its bound of {cpu} CPU-s"
            elif state.passed == "stalled":
                why = f"stalled: no CPU used for {stall} s, {used:.1f} CPU-s in all"
            else:
                which = (
                    f"past its backstop of {bound} fair-share s"
                    if state.passed == "backstop"
                    else f"at its hard stop of {bound * HARD} s wall"
                )
                of = f" of its {cpu}" if cpu is not None else ""
                why = f"{which}, with {used:.1f} CPU-s used{of}"
            print(f"    {label}: TIMED OUT after {took:.0f} s, {why}; {how} ended", flush=True)
            print(
                f"    {label}: {state.fair:.1f} fair-share s in {took:.0f} s wall; load1 {load_start}"
                f" at start, {load_stop} at the stop, on {CPUS} CPUs; the step's CPU so far"
                f" {group_cpu:.1f} CPU-s",
                flush=True,
            )
            print(
                f"    {label}: {state.disk:.0f} s of it waiting on the disk, counted neither stalled"
                f" nor toward its fair share; the disk's pressure {pressure()}",
                flush=True,
            )
            print(f"    {label}: when it was stopped, under it (pid, state, waiting in, CPU, age, command):", flush=True)
            for line in seen or ["      nothing: it had ended"]:
                print(line, flush=True)
            return 124
        except Stopped as stopped:
            signal.alarm(0)
            end_all(group)
            drain()
            print(f"    {label}: stopped by signal {stopped.number}; everything under it ended", flush=True)
            return 128 + stopped.number
    finally:
        drain()
        log.close()
        os.unlink(log.name)
        shutil.rmtree(scratch, ignore_errors=True)


def self_test():
    """Each planted case at once, with a short grace: ends in time, nothing left running."""
    marker = f"orion-bounded-self-test-{os.getpid()}"
    # The load each case's bound reads is planted, on four CPUs: the machine's own would stretch
    # the cases' bounds as it does a step's. Idle unless a case names its own (`loads`, below).
    planted = tempfile.mkdtemp(prefix="orion-bounded-load-")

    def load_file(load):
        path = os.path.join(planted, f"{load}")
        with open(path, "w") as file:
            file.write(f"{load:.2f} {load:.2f} {load:.2f} 1/100 1\n")
        return path

    env = dict(os.environ, ORION_BOUND_GRACE="1", ORION_BOUND_CPUS="4", ORION_BOUND_LOADAVG=load_file(0))
    # The disk's pressure, planted; and for the cases on the disk, a state of D for each process
    # under the step, in place of the kernel's: a stand-in for a step blocked in an fsync.
    with open(os.path.join(planted, "pressure"), "w") as file:
        file.write("some avg10=1.00 avg60=17.37 avg300=1.00 total=1\nfull avg10=1.00 avg60=6.70 avg300=1.00 total=1\n")
    with open(os.path.join(planted, "states"), "w") as file:
        file.write("D\n")
    env["ORION_BOUND_PRESSURE"] = os.path.join(planted, "pressure")
    on_the_disk = {"waiting on the disk", "on the disk until its hard stop"}
    # On four CPUs: at 16 a second counts a quarter; at 4000, a thousandth, so only the hard stop ends it.
    loads = {"given longer under load": 16, "at its hard stop": 4000}
    me = [sys.executable, os.path.abspath(__file__)]
    cases = {
        # name: (bound, shell command, exit wanted, most seconds, what the output must hold);
        # a bound may carry the step's other bounds: "SECONDS --cpu N --stall N".
        "passes its status and output": (20, "echo out; echo err >&2; exit 3", 3, 10, "err"),
        "a sleeper": (1, f"exec -a {marker}-sleeper sleep 1000", 124, 6, "TIMED OUT"),
        "one that ignores TERM, in a session of its own": (
            1,
            f"setsid bash -c 'trap \"\" TERM; exec -a {marker}-deaf sleep 1000' & sleep 1000",
            124,
            7,
            "TIMED OUT",
        ),
        # The step ends, as a helper exiting under `set -e` would, leaving an orphan that holds
        # what was its output. The reader below must still see the end. The step ends only
        # once the orphan runs as the marker: caught still in exec, it would not be named so
        # (docs/flakes.md).
        "an orphan holding the output": (
            20,
            f"setsid bash -c 'exec -a {marker}-orphan sleep 1000' & "
            f"until grep -qa '^{marker}-orphan' /proc/$!/cmdline; do sleep 0.01; done; "
            "echo started; exit 0",
            125,
            6,
            marker,
        ),
        # Given an empty TMPDIR of its own, apart from this script's; what it leaves is named.
        "one that leaves a file in its TMPDIR": (
            20,
            f'[ "$TMPDIR" != "{tempfile.gettempdir()}" ] && [ -z "$(ls -A "$TMPDIR")" ] '
            f"&& touch \"$TMPDIR/{marker}-left\"",
            125,
            10,
            f"left these in its TMPDIR (now removed):\n      {marker}-left",
        ),
        # Its tree uses no CPU: ended at its stall bound, long before its others.
        "a stalled one": (
            "100 --cpu 100 --stall 2",
            f"exec -a {marker}-stalled sleep 1000",
            124,
            6,
            "stalled: no CPU used for 2 s",
        ),
        # Stalled waiting for a file lock another holds, as cargo waits for its build
        # directory: the report names the waiter and the file.
        "a stalled one waiting for a lock": (
            "100 --cpu 100 --stall 2",
            f'flock "$TMPDIR/{marker}-lock" sleep 1000 & sleep 0.3; '
            f'exec -a {marker}-locked flock "$TMPDIR/{marker}-lock" true',
            124,
            6,
            "waits for a file lock: ",
        ),
        # A child spins, under a parent that waits: the child's CPU counts.
        "a slow one": (
            "100 --cpu 1 --stall 100",
            f"bash -c 'exec -a {marker}-slow bash -c \"while :; do :; done\"'; true",
            124,
            6,
            "slow: ",
        ),
        # Within its CPU and moving, past its fair-share time: here, idle, its wall time.
        "past its fair-share bound": (
            "2 --cpu 100 --stall 100",
            f"exec -a {marker}-starved bash -c 'while :; do sleep 0.05; : $((i++)); done'",
            124,
            7,
            "past its backstop of 2 fair-share s",
        ),
        # Four seconds of wall at a quarter share are one fair-share second: within its two.
        "given longer under load": (
            "2 --cpu 100 --stall 100",
            f"exec -a {marker}-loaded sleep 4",
            0,
            10,
            "load1 16.0 at start",
        ),
        # Stopped at ten times its bound of wall, whatever the load; the report names its process.
        "at its hard stop": (
            "1 --cpu 100 --stall 100",
            f"exec -a {marker}-hard sleep 1000",
            124,
            14,
            f" s {marker}-hard",
        ),
        # Using no CPU for four seconds, past a stall bound of one, and past a fair-share bound of
        # one at no load: but on the disk all the while, so it ends as it would, and says so.
        "waiting on the disk": (
            "1 --cpu 100 --stall 1",
            f"exec -a {marker}-disk sleep 4",
            0,
            10,
            "s waiting on the disk; its pressure some 17.37% full 6.70% (avg60)",
        ),
        # On the disk for ever: the hard stop still ends it, and the report says the disk's part.
        "on the disk until its hard stop": (
            "1 --cpu 100 --stall 1",
            f"exec -a {marker}-disk-hard sleep 1000",
            124,
            14,
            "of it waiting on the disk, counted neither stalled nor toward its fair share; the disk's pressure some 17.37%",
        ),
        # A step that ends says what it used.
        "says what it used": (20, "exit 0", 0, 10, " CPU-s"),
    }
    # A case's time counts from when its step runs, seen by the name its process takes: on a
    # loaded machine the interpreter alone can take seconds to start (docs/flakes.md).
    starts = {
        "a sleeper": f"{marker}-sleeper",
        "one that ignores TERM, in a session of its own": f"{marker}-deaf",
        "an orphan holding the output": f"{marker}-orphan",
        "a stop from outside": f"{marker}-stop",
        "a stalled one": f"{marker}-stalled",
        "a stalled one waiting for a lock": f"{marker}-locked",
        "a slow one": f"{marker}-slow",
        "past its fair-share bound": f"{marker}-starved",
        "given longer under load": f"{marker}-loaded",
        "at its hard stop": f"{marker}-hard",
        "waiting on the disk": f"{marker}-disk",
        "on the disk until its hard stop": f"{marker}-disk-hard",
    }
    results, failures = {}, []

    def running(root, prefix):
        """Whether a process under ROOT runs with arguments that begin with PREFIX. Only
        ROOT's tree is read, never every process on the machine: it is asked every 10 ms."""
        todo = [root]
        while todo:
            pid = todo.pop()
            try:
                with open(f"/proc/{pid}/cmdline", "rb") as file:
                    if pid != root and file.read().startswith(prefix.encode()):
                        return True
                for task in os.listdir(f"/proc/{pid}/task"):
                    with open(f"/proc/{pid}/task/{task}/children") as file:
                        todo.extend(int(child) for child in file.read().split())
            except OSError:
                pass
        return False

    def tree(root):
        """ROOT and every process under it, now."""
        todo, seen = [root], []
        while todo:
            pid = todo.pop()
            seen.append(pid)
            try:
                for task in os.listdir(f"/proc/{pid}/task"):
                    with open(f"/proc/{pid}/task/{task}/children") as file:
                        todo.extend(int(child) for child in file.read().split())
            except OSError:
                pass
        return seen

    def waited_runnable(pid):
        """Seconds PID has spent ready to run but not running (its schedstat's second field)."""
        try:
            with open(f"/proc/{pid}/schedstat") as file:
                return int(file.read().split()[1]) / 1e9
        except (OSError, IndexError, ValueError):
            return 0.0

    def one(name, bound, script, stopped=False):
        start = time.monotonic()
        process = subprocess.Popen(
            me + str(bound).split(" ", 1)[:1] + [name] + str(bound).split()[1:] + ["--", "bash", "-c", script],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=dict(
                env,
                **({"ORION_BOUND_LOADAVG": load_file(loads[name])} if name in loads else {}),
                **({"ORION_BOUND_STATES": os.path.join(planted, "states")} if name in on_the_disk else {}),
            ),
        )
        if name in starts:
            waited = time.monotonic() + 30
            while (
                not running(process.pid, starts[name])
                and process.poll() is None
                and time.monotonic() < waited
            ):
                time.sleep(0.01)
            start = time.monotonic()
        if stopped:
            # Stopped once its step runs, which is after it can take the stop: a stop sent
            # before, while a loaded machine still starts it, would find no handler there
            # (docs/flakes.md).
            process.send_signal(signal.SIGTERM)
        # How long the case's processes were kept waiting by a busy machine: a case is held to
        # its seconds of the machine it was given, not of the clock, so the self-test says the
        # same thing at any load (docs/flakes.md). Each process's wait, the longest of them.
        # Counted from the case's start: a process's first reading is its wait before then.
        first, waits = {}, {}
        done = threading.Event()

        def sample():
            while not done.is_set():
                for pid in tree(process.pid):
                    now = waited_runnable(pid)
                    first.setdefault(pid, now)
                    waits[pid] = max(waits.get(pid, 0.0), now - first[pid])
                done.wait(0.01)

        sampler = threading.Thread(target=sample)
        sampler.start()
        # Read to the end of the output: this is what blocks if an orphan holds it.
        output = process.stdout.read().decode(errors="replace")
        status = process.wait()
        took = time.monotonic() - start
        done.set()
        sampler.join()
        results[name] = (status, took, max(waits.values(), default=0.0), output)

    threads = [
        threading.Thread(target=one, args=(name, bound, script))
        for name, (bound, script, _, _, _) in cases.items()
    ]
    stop_script = f"setsid bash -c 'exec -a {marker} sleep 1000' & exec -a {marker}-stop sleep 1000"
    threads.append(threading.Thread(target=one, args=("a stop from outside", 100, stop_script, True)))
    cases["a stop from outside"] = (100, stop_script, 128 + signal.SIGTERM, 7, "stopped by signal")
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
        if thread.is_alive():
            failures.append("a case did not end within 60 s: its output is held")
    for name, (_, _, want, most, holds) in cases.items():
        if name not in results:
            continue
        status, took, kept, output = results[name]
        if status != want:
            failures.append(f"{name}: exit {status}, not {want}: {output!r}")
        if took - kept > most:
            failures.append(f"{name}: took {took:.1f} s, {kept:.1f} s of it kept waiting, more than {most} s")
        if holds not in output:
            failures.append(f"{name}: output lacks {holds!r}: {output!r}")
    def says(pid):
        """PID's arguments, read once: every process on the machine is read, kernel threads
        among them, whose arguments are always empty."""
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as file:
                return file.read().decode(errors="replace")
        except OSError:
            return ""

    left = [pid for pid in parents() if marker in says(pid)]
    if left:
        failures.append(f"left running: {[command_line(pid) for pid in left]}")
        for pid in left:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    shutil.rmtree(planted, ignore_errors=True)
    if failures:
        print("self-test FAILED:", *failures, sep="\n  ")
        return 1
    print(f"step bounds self-test passed ({len(cases)} cases)")
    return 0


USAGE = "usage: bounded.py SECONDS LABEL [--cpu CPU_SECONDS] [--stall SECONDS] -- COMMAND..."


def main(argv):
    if argv == ["--self-test"]:
        return self_test()
    if len(argv) < 4 or not argv[0].isdigit() or int(argv[0]) < 1:
        print(USAGE, file=sys.stderr)
        return 2
    options, at = {}, 2
    while at + 1 < len(argv) and argv[at] in ("--cpu", "--stall") and argv[at] not in options:
        if not argv[at + 1].isdigit() or int(argv[at + 1]) < 1:
            print(f"{argv[at]} takes whole seconds, at least 1, not {argv[at + 1]!r}", file=sys.stderr)
            return 2
        options[argv[at]] = int(argv[at + 1])
        at += 2
    if at + 1 >= len(argv) or argv[at] != "--":
        print(USAGE, file=sys.stderr)
        return 2
    return run(int(argv[0]), argv[1], argv[at + 1 :], options.get("--cpu"), options.get("--stall"))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
