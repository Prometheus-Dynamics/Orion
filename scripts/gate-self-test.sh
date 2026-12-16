#!/usr/bin/env bash
# The gate's own wrappers, proved on planted failures: each run as the gate runs it (its
# functions, taken from scripts/gate.sh as they are, in a shell with the gate's `set -euo
# pipefail`), and again called where `-e` is ignored (`f || exit`), where a wrapper that leaned
# on `-e` would let the time it prints after a red command stand for a pass.
#
#   scripts/gate-self-test.sh [GATE]    GATE: the gate script to take the wrappers from
#
# Red is: a lane whose first, last or only step fails (also started after `&&`, and with its
# steps split on `--`); a step, a function step whose first command fails, a timed part (a
# function too). A failing lane item writes no pass record; a failing `once` command no stamp.
# Green is: lanes and steps of passing commands, every step run. Every case is checked by what
# it printed too, not by its status alone; a lane's line says when it started and ended, red or
# green. Records and stamps go to a git directory of its own.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
gate="${1:-scripts/gate.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
{
  echo 'part=""; declare -A dropped=(); STALL_SECONDS=60; schedule=parallel; deferred=(); unset GATE_TRACE_LANES GATE_CARGO_HOME'
  echo 'gate_began="$EPOCHREALTIME"'
  for name in seconds_since bounded step timed once lane lane_start start_deferred tests_step lane_steps join_lanes lane_item; do
    sed -n "/^$name() {/,/^}/p" "$gate" | grep -q . || { echo "gate-self-test: no $name() in $gate" >&2; exit 2; }
    sed -n "/^$name() {/,/^}/p" "$gate"
  done
  echo 'export -f once timed lane_item'
} > "$work/wrappers.sh"
git init -q --bare "$work/git"
failures=0
fail() { echo "FAIL: $*"; failures=$((failures + 1)); }

# run red|green LABEL BODY [MARKER...]: BODY in the gate's shell, at top level and inside an
# `-e`-ignored call; each must end as said and print every MARKER (a line, as a regex).
run() {
  local want="$1" label="$2" body="$3" where out status marker
  shift 3
  for where in top ignored; do
    out="$work/out"
    mkdir -p "$work/lanes"
    local call="$body"
    [ "$where" = top ] || call="planted() { $body; }; planted || exit \$?"
    status=0
    GIT_DIR="$work/git" bash -c "set -euo pipefail; . '$work/wrappers.sh'
      lane_logs='$work/lanes'; lane_pids=(); lane_names=()
      GATE_LANE_STATE_DIR='$work/lanes'; export GATE_LANE_STATE_DIR
      two_commands() { false; true; }; export -f two_commands
      $call" > "$out" 2>&1 || status=$?
    if [ "$want" = red ] && [ "$status" -eq 0 ]; then
      fail "$label ($where): passed"
    elif [ "$want" = green ] && [ "$status" -ne 0 ]; then
      fail "$label ($where): failed, status $status"
    fi
    for marker in "$@"; do
      grep -qE "$marker" "$out" || fail "$label ($where): no line '$marker'"
    done
    if [ "$want" = red ] && grep -q '^==> two' "$out"; then
      fail "$label ($where): a step ran after a red one"
    fi
  done
}

run red "a lane, its first step red" 'lane t one 1:1 false -- two 1:1 true; join_lanes' 'FAILED: one'
run red "a lane, its last step red" 'lane t one 1:1 true -- last 1:1 false; join_lanes' 'one: [0-9]+ s' 'FAILED: last'
run red "a lane, its only step red" 'lane t one 1:1 false; join_lanes' 'FAILED: one' \
  'lane t: started at [0-9.]+ s, ended at [0-9.]+ s$'
run red "a lane started after &&, its first step red" \
  '[ 1 -gt 0 ] && lane t one 1:1 false -- two 1:1 true; join_lanes' 'FAILED: one'
run red "a step" 'step one 1:1 false' '^==> one'
run red "a function step, its first command red, its last green" 'step one 1:1 two_commands' '^==> one'
run red "a timed part" 'timed one false' '^==> one'
run red "a timed function, its first command red, its last green" 'timed one two_commands' '^==> one'
run green "a lane of two green steps" 'lane t one 1:1 true -- two 1:1 true; join_lanes' \
  'one: [0-9]+ s' 'two: [0-9]+ s' 'lane t: started at [0-9.]+ s, ended at [0-9.]+ s$' \
  'the steps beside: [0-9]+ s \(waited from [0-9.]+ s to [0-9.]+ s\)'
run green "a step" 'step one 1:1 true' 'one: [0-9]+ s'
# GATE_LANE_SCHEDULE=matrix-after-tests: the matrix held, started when the tests step ends. A
# red tests step still lets it run to its end, and its red is printed.
run red "a lane held for after a red tests step, red itself" \
  'schedule=matrix-after-tests; lane matrix late 1:1 false; tests_step t 1:1 false' '^==> t' 'FAILED: late'
run red "a lane held for after a green tests step, red itself" \
  'schedule=matrix-after-tests; lane matrix late 1:1 false; tests_step t 1:1 true; join_lanes' 't: [0-9]+ s' 'FAILED: late'
run green "a lane held for after a green tests step" \
  'schedule=matrix-after-tests; lane matrix late 1:1 true; tests_step t 1:1 true; join_lanes' 'late: [0-9]+ s'
# GATE_LANE_SCHEDULE=lanes-after-tests: every lane held, each started when the tests step ends
# (a second later here, and no sooner) with all its steps, a label of two words among them; one
# of them red is printed.
run green "every lane held for after a green tests step" \
  'schedule=lanes-after-tests; lane a "first one" 1:1 true -- second 1:1 true; lane b other 1:1 true; tests_step t 1:1 sleep 1; join_lanes' \
  'first one: [0-9]+ s' 'second: [0-9]+ s' 'other: [0-9]+ s' 'lane a: started at [1-9]' 'lane b: started at [1-9]'
run red "every lane held for after a green tests step, one red" \
  'schedule=lanes-after-tests; lane a one 1:1 true; lane b late 1:1 false; tests_step t 1:1 true; join_lanes' 'one: [0-9]+ s' 'FAILED: late'
run red "every lane held for after a red tests step, one red" \
  'schedule=lanes-after-tests; lane a one 1:1 true; lane b late 1:1 false; tests_step t 1:1 false' '^==> t' 'FAILED: late'

# A pass record only after a pass: a red lane item writes none, a green one does.
printf 'red\tplanted-red\trun\ngreen\tplanted-green\trun\n' > "$work/lanes/state"
echo gate-self-test > "$work/lanes/state.lane"
run red "a lane item" "lane_item '$work/lanes/state' red red false"
run green "a lane item" "lane_item '$work/lanes/state' green green true"
[ ! -e "$work/git/orion-lane-records/gate-self-test/planted-red" ] || fail "a red lane item was recorded as passed"
[ -e "$work/git/orion-lane-records/gate-self-test/planted-green" ] || fail "a green lane item was not recorded"
# A `once` stamp only after a pass.
run red "a once command" "once '$gate' -- two_commands"
if compgen -G "$work/git/orion-lane-records/once-*" > /dev/null; then
  fail "a red once command was stamped as passed"
fi

# A file deleted but not staged stops the gate before it starts, naming the file; an edit not
# staged, an untracked file and a staged deletion do not.
sed -n "/^index_matches_worktree() {/,/^}/p" "$gate" > "$work/index.sh"
[ -s "$work/index.sh" ] || fail "no index_matches_worktree() in $gate"
(
  set -e
  cd "$work" && git init -q tree && cd tree
  printf 'one\n' > kept.rs && printf 'two\n' > gone.rs
  git add -A && git -c user.name=t -c user.email=t@t commit -qm planted
  printf 'edited\n' > kept.rs && printf 'new\n' > new.rs
  bash -c ". '$work/index.sh'; index_matches_worktree" 2> "$work/index.out" || echo "red with an edit and an untracked file"
  rm gone.rs
  if bash -c ". '$work/index.sh'; index_matches_worktree" 2> "$work/index.out"; then
    echo "green with a deletion not staged"
  fi
  grep -qx '  gone.rs' "$work/index.out" || echo "the deletion not named"
  git rm -q --cached gone.rs
  bash -c ". '$work/index.sh'; index_matches_worktree" 2> "$work/index.out" || echo "red with the deletion staged"
) > "$work/index.fails" 2>&1 || echo "the index case could not run" >> "$work/index.fails"
while read -r why; do fail "index_matches_worktree: $why"; done < "$work/index.fails"

# A gate that ends red keeps what its lanes said (GATE_KEEP_LOGS), the jobserver pipe left out,
# with the marker scripts/prune-kept-logs.sh looks for; a green one keeps nothing. The prune
# removes only what carries the marker.
sed -n "/^end_lanes() {/,/^}/p" "$gate" > "$work/end.sh"
[ -s "$work/end.sh" ] || fail "no end_lanes() in $gate"
(
  keep="$work/kept/gate-x"
  for end in 3 0; do
    logs="$work/end-$end"
    mkdir -p "$logs/state" && echo "a lane said this" > "$logs/size" && echo row > "$logs/state/tests"
    mkfifo "$logs/jobserver"
    bash -c "lane_pids=(); lane_logs='$logs'; GATE_KEEP_LOGS='$keep'; . '$work/end.sh'; trap end_lanes EXIT; exit $end" 2> /dev/null || true
    [ ! -e "$logs" ] || echo "exit $end: the lane logs were not removed"
  done
  runs=("$keep"/*/)
  [ "${#runs[@]}" -eq 1 ] || echo "kept ${#runs[@]} runs, not the red one alone"
  run="${runs[0]}"
  case "$run" in *-exit3/) ;; *) echo "the run kept is not named for exit 3: $run" ;; esac
  grep -qx "a lane said this" "$run/size" || echo "a lane's log was not kept"
  grep -qx row "$run/state/tests" || echo "the lane state was not kept"
  [ ! -e "$run/jobserver" ] || echo "the jobserver pipe was kept"
  [ -f "$run/.orion-gate-kept" ] || echo "no marker"
  mkdir "$keep/not-the-gates"
  scripts/prune-kept-logs.sh "$work/kept/gate-x.log" > /dev/null
  [ ! -e "$run" ] || echo "the prune left a kept run"
  [ -d "$keep/not-the-gates" ] || echo "the prune removed a directory without the marker"
) > "$work/end.fails" 2>&1 || echo "the kept-logs case could not run" >> "$work/end.fails"
while read -r why; do fail "kept lane logs: $why"; done < "$work/end.fails"

[ "$failures" -eq 0 ] || exit 1
echo "gate self-test passed"
