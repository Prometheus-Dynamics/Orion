#!/usr/bin/env bash
# The check for a landing while developing: what the change touches, and no more. The change is
# the tree as `git add -A` would commit it, measured from where it leaves what is landed (the
# merge base with the branch's upstream, or NARROW_BASE): a commit not pushed is in it as much
# as an edit not committed, since the stamp is of the tree, whatever commits carry it. It
# checks the crates that own a changed file and every workspace crate that depends on them
# (format, clippy with their tests, their tests and doctests, and the feature matrix of those
# with features); the whole workspace when what every crate builds with changed (the root
# manifest, the lock file, the toolchain, the cargo configuration); and what reads the files
# outside the crates (boundaries, links, the PR list, the lock file when a manifest changed,
# the scripts' own self-tests when a script changed). Then it stamps the tree for
# scripts/push.sh as the gate does, unless the tree or HEAD moved while it ran. A change to
# notes or a licence builds nothing and is stamped in seconds.
#
# The whole gate (scripts/gate.sh) is for a release: other systems, the board targets, the
# sizes and the fuzzing are its lanes, and CI's on every push.
#
#   scripts/narrow.sh [CRATE...]   CRATE: a crate to check besides those the change reaches
#
# The stamp holds the line the commit carries, which scripts/push.sh checks:
# `Gate-Lanes: narrow=passed(<crates changed>+<n>-dependents) matrix=passed(<n>-crates)`, the
# whole workspace as `narrow=passed(workspace)`, or `narrow=passed(no-crate)`. It ends
# `clock=passed` when the change reaches what moves the wall clock (scripts/clock-vm.sh).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

step() {
  local label="$1" start
  shift
  echo "==> $label"
  start=$SECONDS
  "$@"
  echo "    $label: $((SECONDS - start)) s"
}
# The tree as `git add -A` would commit it (the gate's own way, scripts/gate.sh).
tree_now() {
  local index
  index="$(mktemp)"
  cp "$(git rev-parse --git-dir)/index" "$index" 2> /dev/null || true
  GIT_INDEX_FILE="$index" git add -A > /dev/null 2>&1
  GIT_INDEX_FILE="$index" git write-tree
  rm -f "$index"
}

checked_tree="$(tree_now)"
head_at_start="$(git rev-parse HEAD)"
# Where the change leaves what is landed. Measured from HEAD, a commit made and not pushed would
# be out of it, and the stamp, which is of the tree, would pass it on unchecked.
upstream="${NARROW_BASE:-$(git rev-parse --abbrev-ref --symbolic-full-name '@{upstream}' 2> /dev/null || true)}"
[ -n "$upstream" ] || { echo "no upstream to measure the change from: set NARROW_BASE" >&2; exit 2; }
base="$(git merge-base HEAD "$upstream")"
mapfile -t changed < <(git diff --no-renames --name-only "$base" "$checked_tree")
echo "the change: ${#changed[@]} files since $(git log -1 --format=%h "$base") ($upstream)"

manifests=0 scripts=0 workspace=0 clock=0
for path in ${changed[@]+"${changed[@]}"}; do
  case "$path" in
    Cargo.toml | Cargo.lock | */Cargo.toml) manifests=1 ;;
  esac
  case "$path" in
    # What every crate builds with: none of them is checked by its own files alone.
    Cargo.toml | Cargo.lock | rust-toolchain.toml | rust-toolchain | .cargo/*) workspace=1 ;;
  esac
  case "$path" in
    scripts/* | .config/*) scripts=1 ;;
  esac
  case "$path" in
    # What moves the wall clock: tested on a real kernel, in a virtual machine.
    crates/comm/time/* | crates/core/measure/* | scripts/clock-vm.sh) clock=1 ;;
  esac
done

# The crates that own a changed file, the crates named, and every crate that depends on one.
owners=() named=()
crates=()
if [ "$workspace" -eq 0 ]; then
  listing="$(
    {
      [ "${#changed[@]}" -eq 0 ] || scripts/workspace.py affected --paths "${changed[@]}"
      [ $# -eq 0 ] || scripts/workspace.py affected --crates "$@"
    }
  )"
  mapfile -t crates < <(printf '%s\n' "$listing" | sed -e '/^!/d' -e '/^$/d' -e 's/ lib$//' | sort -u)
  for path in ${changed[@]+"${changed[@]}"}; do
    case "$path" in
      crates/*/*/*)
        manifest="$(echo "$path" | cut -d/ -f1-3)/Cargo.toml"
        [ -f "$manifest" ] && owners+=("$(sed -n '/^\[package\]/,/^\[/s/^name = "\(.*\)"/\1/p' "$manifest" | head -n 1)")
        ;;
    esac
  done
  named=("$@")
fi

step boundaries scripts/check-boundaries.sh
step links scripts/check-links.sh
step "pr list" scripts/pr-status.py --offline
step "notes are read by no build" scripts/code-key.sh --check
step "test files" scripts/check-test-filters.py --files
step "libraries built for their unit tests" scripts/workspace.py lib-tests
step "nothing built reads the gate's own variables" scripts/lane-reuse.py own-vars
step "tests read only what their key holds" scripts/lane-reuse.py reads
lockfile() { cargo metadata --locked --format-version 1 > /dev/null; }
if [ "$manifests" -eq 1 ]; then
  step lockfile lockfile
  step "one dep revision" scripts/check-one-dep-revision.sh
fi
if [ "$scripts" -eq 1 ]; then
  step "the gate's wrappers' self-test" scripts/gate-self-test.sh
  step "push guard" scripts/push.sh --self-test
fi

if [ "$workspace" -eq 1 ] || [ "${#crates[@]}" -gt 0 ]; then
  packages=()
  if [ "$workspace" -eq 1 ]; then
    echo "what every crate builds with changed: checking the whole workspace"
    packages=(--workspace)
    mapfile -t crates < <(cargo metadata --no-deps --format-version 1 \
      | python3 -c 'import json,sys; [print(p["name"]) for p in json.load(sys.stdin)["packages"]]' | sort)
    scope="workspace"
  else
    echo "checking ${#crates[@]} crates: ${crates[*]}"
    for crate in "${crates[@]}"; do
      packages+=(-p "$crate")
    done
    mapfile -t first < <(printf '%s\n' ${owners[@]+"${owners[@]}"} ${named[@]+"${named[@]}"} | sed '/^$/d' | sort -u)
    scope="$(IFS=,; echo "${first[*]}")+$((${#crates[@]} - ${#first[@]}))-dependents"
  fi
  if [ "$workspace" -eq 1 ]; then
    step format cargo fmt --all --check
  else
    step format cargo fmt --check "${packages[@]}"
  fi
  step clippy cargo clippy -q "${packages[@]}" --all-targets --all-features -- -D warnings
  if cargo nextest --version > /dev/null 2>&1; then
    step tests cargo nextest run "${packages[@]}" --all-features --no-tests=pass
  else
    step tests cargo test "${packages[@]}" --all-features
  fi
  doctested="$(scripts/workspace.py doctested "${crates[@]}")"
  mapfile -t libraries < <(printf '%s\n' "$doctested" | sed '/^none$/d')
  if [ "${#libraries[@]}" -gt 0 ]; then
    doc=()
    for crate in "${libraries[@]}"; do doc+=(-p "$crate"); done
    step doctests cargo test "${doc[@]}" --all-features --doc
  fi
  # Each crate with features built with none, with each alone, and with all: a use outside its
  # feature's cfg, or code the default build lacks, fails here and not in a lane later.
  featured="$(scripts/workspace.py featured "${crates[@]}")"
  if [ "$featured" = none ]; then
    matrix="matrix=none"
  else
    mapfile -t with_features <<< "$featured"
    step "feature matrix" scripts/feature-matrix.sh "${with_features[@]}"
    matrix="matrix=passed(${#with_features[@]}-crates)"
  fi
  # The sizes the size lane holds, here before landing: CI's size lane went red unseen for 19
  # pushes (I176). Each size whose inputs are unchanged is reused from its key, in seconds.
  step "size gate" scripts/size-gate.sh
  line="Gate-Lanes: narrow=passed($scope) $matrix size=passed"
else
  echo "no crate has a changed file: nothing to build"
  line="Gate-Lanes: narrow=passed(no-crate)"
fi
if [ "$clock" -eq 1 ]; then
  step "the sample clock on a real kernel" scripts/clock-vm.sh
  line+=" clock=passed"
fi

[ "$(tree_now)" = "$checked_tree" ] || { echo "the tree changed while the checks ran: not stamped" >&2; exit 1; }
# A commit made, or HEAD moved, while it ran: the change was measured from where HEAD was.
[ "$(git rev-parse HEAD)" = "$head_at_start" ] || { echo "HEAD moved while the checks ran: not stamped" >&2; exit 1; }
stamps="$(git rev-parse --git-dir)/orion-gate-passed"
mkdir -p "$stamps"
code_stamp="$stamps/code-$(scripts/code-key.sh "$checked_tree")"
# A code key the whole gate stamped keeps the gate's line: this run adds nothing to it.
[ -s "$code_stamp" ] || echo "$line" > "$code_stamp"
: > "$stamps/tree-$checked_tree"
echo "narrow checks passed; the tree is stamped. The commit carries this line:"
cat "$code_stamp"
