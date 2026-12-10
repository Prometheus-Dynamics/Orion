# Working on the Orion `dev` branch

`dev` carries the clean-slate rebuild of Orion. The rebuild was built on a branch named `next`,
which is now merged and deleted; the briefs in `docs/prs/` keep that name as history. Read
[`docs/design.md`](docs/design.md) first: it is the design everything here builds.

The planned list of PRs is built: [`TODO.md`](TODO.md) keeps it, and what is open is at its
end. Work now comes from the team's coordinator, an item at a time, and lands on `dev` directly.
Orion is one of nine repositories worked on together, one session each; the others pin a revision
of this one.

## If you are picking this up

1. Read [`docs/design.md`](docs/design.md).
2. Read the "Open" section of [`TODO.md`](TODO.md): what is not done, and what each item waits for.
3. A brief at `docs/prs/<id>.md` is the record of what a landed PR built and what proved it;
   `python3 scripts/pr-status.py` lists them. [`docs/lock.md`](docs/lock.md) says what changed
   since, change by change.

## Working here

- Work lands on `dev` by fast-forward: no pull requests, no force. A branch `pr/<id>` is for
  work kept aside.
- The code from before the rebuild (`main`, and `dev`'s history before it) is a reference only:
  read it with `git show <rev>:<path>`. Judge the work by what it does and what the product
  needs, never by what the old code had. Never check out another agent's checkout.
- Another repository is read as a reference, and is not added as a dependency unless the work
  says so. Something needed from another repository goes through the coordinator.
- Add a crate by creating its directory under `crates/<folder>/`. Name it `orion-<directory>`.
  Inherit shared dependencies with `workspace = true`, and declare any others in your own crate.
  The root `Cargo.toml` stays a glob.
- A change to a shared interface (the wire, a level, the C surface, a fleet message's format) is
  written in [`docs/lock.md`](docs/lock.md) in the change that makes it. The repositories that
  use it catch up afterward.
- A change lands when its checks pass on the tree to be committed. While developing that is
  `scripts/narrow.sh`: everything since the branch's upstream (commits not pushed included),
  the crates it touches with every crate that depends on them and their feature matrix, the
  size gate (reused from its keys when nothing it builds changed), the whole workspace when the root manifest, the lock file or the toolchain changed, and what
  reads the files outside the crates; a change to what moves the wall clock (`orion-time`,
  `orion-measure`) boots its tests in a virtual machine too (`scripts/clock-vm.sh`: qemu and a
  readable `/boot/vmlinuz`); a change to notes or a licence builds nothing. It does
  not stamp a tree that changed or a HEAD that moved while it ran. The whole gate,
  `scripts/gate.sh`, is for a release. Either stamps the tree, and the commit carries its
  `Gate-Lanes:` line. A local pass is enough: CI on GitHub is not waited on while developing.
- A run that would be long is said to the coordinator before it starts. In the whole gate,
  `--drop LANE:WHY` leaves out a lane the change does not touch.
- Push with `scripts/push.sh REMOTE BRANCH`, never `git push`. A gate that passes stamps the
  exact tree it checked, and the script refuses any commit to `dev` whose tree has no stamp:
  whoever lands runs the gate on the tree they will commit, and changes nothing until it ends.
  A working branch `pr/<id>` pushes without a stamp.
- The build lanes (the feature matrix, the no_std and other-system checks, the device sizes)
  skip an item that passed before on exactly its inputs (`scripts/lane-reuse.py`), and the
  gate prints a `Gate-Lanes:` line saying what each lane did. Put that line in the commit: the
  push refuses a commit whose stamp holds a line the message lacks. `--drop LANE:WHY` leaves a
  lane out, said so in the line. A lane 10 commits or 3 days past its last full run runs in full
  and cannot be dropped (`scripts/lanes-behind.sh`); `GATE_LANE_REUSE=0` runs every lane in
  full. A release needs every lane passed in full at its commit (`scripts/release-check.sh`).
- `scripts/check-changed.sh` runs the gate's own format, clippy, tests and feature matrix for the
  crates you changed and every crate that depends on them. `scripts/prune-target.sh --delete`,
  run right after a gate passes, removes what the gate's debug builds no longer use.

## Workers and landing

1. The landing gate is the proof. A worker does not run the full gate before pushing `pr/<id>`.
   It runs `scripts/check-changed.sh`, the fail-before proof for its change (the test goes red
   with the change undone or mutated, green with it), and fmt and clippy on what it touched.
   Nothing lands on a red gate.
2. Repeat runs are set by risk, and the count is stated in the commit: many runs only for a change
   to timing or concurrency; three for a join of branches that each passed, and for an ordinary
   change.
3. A red landing gate is read and given a named cause before anything else runs. Never rerun
   in hope. A flake is fixed by its cause and recorded in `docs/flakes.md`.
4. Concurrent heavy jobs (a gate, a check, a cross build) are capped to the cores they are
   given. One gate at a time on a machine. The machine is shared with the other repositories'
   sessions: heavy work runs at nice 19 with idle I/O (`scripts/work-env.sh`), at most six jobs,
   one build at a time. A gate held to a few processors runs its lanes after its tests
   (`GATE_LANE_SCHEDULE=lanes-after-tests`), so the tests that keep time are not starved by the
   lanes' builds.
5. A worker starts warm: it reuses a kept worktree and its target directory for its next item
   once the previous item has landed, or seeds a new one with `scripts/seed-target.sh`.
6. A brief names the exact base commit and the files in scope, and is small enough to finish in
   one context. Longer work hands off through a written state file.
7. Board runs go one runner per board, in parallel with software work.
- A crate with two or more integration-test files builds them as one binary: `autotests = false`,
  and `tests/all.rs` names each file as a module (a file that needs features has its `cfg` there).
  Add a new test file to `all.rs`; the gate fails a test file that nothing builds. Tests in one
  crate share a binary, so under plain `cargo test` they run as threads of one process: a test may
  not rely on being alone in its process (the global allocator, the environment, the current
  directory). nextest, which the gate uses, still runs each test in a process of its own. A test
  that runs its binary again names itself with `module_path!()`, and a nextest filter names a test
  by its whole name, `<file>::<test>`; the gate fails a filter that matches no test.
- A test's files go in an `orion_scratch::Scratch` (`crates/testing/scratch`), never straight
  under `std::env::temp_dir()`. It makes `orion-<name>-<pid>-<n>`, a new one each time, and
  removes it with everything in it when dropped, whether the test passed or panicked. Keep it
  for as long as anything uses what is in it: bind it to a name, or hold it in the struct
  that uses it, as its last field. A child process that writes temporary files of its own (a
  browser) gets its `TMPDIR` inside the scratch.
- A test that waits tens of seconds for a browser or another heavy child bounds the wait with
  an `orion_usable::Bound` (`crates/testing/usable`), not a wall-clock timeout: wall time less
  the longest any of its threads, or its children's, waited ready to run. On a loaded machine
  it is held to the time it could use; at ten times its limit on the clock it fails as starved.
  Its message says which it was: slow, stalled or starved.
- Each gate step carries, after its label, the slowest time it has taken in a gate that passed,
  here or in CI; its bound is three times that, at least a minute. Past it the step and all it
  started are ended and the gate fails, naming it. A step that ends with a process of its own
  still running fails too, and so does one that leaves anything in its TMPDIR: each step gets
  an empty one of its own. A step written without its number does not run. On a slower machine,
  `GATE_STEP_BOUND_SCALE=2` (a whole number) doubles every bound. A new step gets its slowest
  green time; a step that grows past a third of its bound has that number raised in the change
  that made it slower, with the reason.
- Start a new worktree's target directory with `scripts/seed-target.sh FROM TO`, from another
  worktree's: a copy, never a share, and on btrfs a clone that costs no space.
- A target directory belongs to one worktree. cargo decides what is fresh by file times, so
  one built from another worktree's files can hold crates taken as fresh for sources that are
  not yours. The gate refuses a target directory another worktree built in
  (`scripts/target-owner.sh`), and takes over one that was seeded, after giving your files
  the time now.

## Rules

- Orion is orchestration and interconnect. It does not know what a camera, a pose or a graph is,
  how to speak to hardware, or how to install anything on a particular board.
- No library needs another one in order to work. A bridge to another library is an optional
  feature, and Orion's core builds without them.
- One wire. Every carrier uses `crates/core/wire`: stable kind numbers, append-only bodies, one revision agreed
  at hello, recorded bytes in tests. The protocol is version 1.
- Every request passes the one check. A handler can only be called with a `Checked<T>`, and only
  the check can make one. Registering an action requires a policy. With security off the check
  costs nothing.
- `crates/comm/*` and `crates/node/*` never depend on each other. They share `crates/core/*`.
- Fast data does not go through a daemon. Topics are shared-memory rings that Orion sets up once.
  A publish takes no reply and no timer. With nobody watching, a publish is a memory write.
- Steady-state paths allocate nothing and copy nothing they don't have to.
- Failure rule: never give up, backoff capped at 5 to 10 s, no default auto-off, an easy manual off,
  auto-off only as a configured policy, backoff state visible. Access paths are never backed off.
- One bad connection, peer, provider or link never takes the rest down.
- `unsafe` only in `crates/core/measure`, the CRC
  instructions in `crates/core/wire/src/crc.rs`, `crates/client/capi`, `crates/device/*` ports, and
  the test executor's process spawn (`crates/testing/sample-executor/src/spawn.rs`), with a
  `SAFETY` comment on each block. `scripts/check-boundaries.sh` holds the list.
- Everything is behind features. Lean is the default. A recovery build has no node logic.
- Breaking other repositories is fine. They are not built here and they catch up afterward.
- Hardware you can't reach is marked `untested on board`. Don't hold work back for a board run.
- Timings count only when measured on the test board.
- Never claim something works without having run it. Report failures with their output.
- Never push tags. Never force-push `dev` or `main`. Releases, tags and
  version numbers are the user's.
- Orion is licensed GPL-2.0-or-later ([`LICENSE`](LICENSE)). Third-party code keeps its own.
- Don't estimate how long anything will take. Describe size by scope and risk.
- Names are allowed. What is not wanted is building something for one named product or board
  where it could be built generally. Prefer a role to a name (the camera library, the device
  library, the product) and keep a name where it is what makes the thing work. In the layers
  every product shares (`crates/core`, `crates/comm`, `crates/node`, `crates/client`) a product's
  or a board's name is still refused by `scripts/check-boundaries.sh`, which holds the list: a
  special case for one product would start there.
- The fleet layer (`crates/core/wire`'s fleet formats, `crates/device/topics`) is where a fleet
  of microcontroller boards agrees what it says: clock sync, health, events, parameters, updates,
  vision and motion data. To the comm core and node logic those are bytes in a topic's samples.
- Tests wait on state, not on the clock.
- One tree, `/mnt/nvme-wd/agy/wt/orion`, on `dev`: every edit, build, commit and push happens
  there, and no other worktree or clone is made. Every build and test goes through
  `/mnt/nvme-wd/coordinator/bin/run.sh orion <command>` from inside it: the warm build folder
  `/mnt/nvme-wd/agy/target/orion`, six jobs, the lowest CPU and disk priority. Nothing big goes
  on the Github HDD, in `/tmp` (it is RAM) or under `~/.cache`.

## Board runs

These need a real board, so they wait for a board slot from the coordinator. A board is flashed
only through the flasher (Atlas), with an image it has checked, and the `orion-recovery` binary
is never left out of an image. Board timings are reported from the board only.
