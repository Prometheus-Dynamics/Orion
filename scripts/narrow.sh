#!/usr/bin/env bash
# The check for a landing while developing: what the change touches, and no more. It checks the
# crates that own a changed file (format, clippy with their tests, their tests) and what reads
# the files outside the crates (boundaries, links, the PR list, the lock file when a manifest
# changed, the scripts' own self-tests when a script changed), then stamps the tree for
# scripts/push.sh as the gate does. A change to notes, to a licence or to a manifest's words
# builds nothing and is stamped in seconds.
#
# The whole gate (scripts/gate.sh) is for a release. A change that reaches further than its own
# crates' tests (a pin moved, an interface changed) names the crates that use it as arguments,
# and they are checked too.
#
#   scripts/narrow.sh [CRATE...]   the change against HEAD, as `git add -A` would commit it;
#                                  CRATE: a crate to check besides those with changed files
#
# The stamp holds the line the commit carries, which scripts/push.sh checks:
# `Gate-Lanes: narrow=passed(<crates>)`, or `narrow=passed(no-crate)`.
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
mapfile -t changed < <(git status --porcelain --untracked-files=all | cut -c4- | sed 's/.* -> //')

# The crates that own a changed file, by their package names, and the crates named.
mapfile -t crates < <(
  {
    printf '%s\n' "$@"
    for path in ${changed[@]+"${changed[@]}"}; do
      case "$path" in
        crates/*/*/*)
          manifest="$(echo "$path" | cut -d/ -f1-3)/Cargo.toml"
          [ -f "$manifest" ] && sed -n '/^\[package\]/,/^\[/s/^name = "\(.*\)"/\1/p' "$manifest" | head -n 1
          ;;
      esac
    done
  } | sed '/^$/d' | sort -u
)
manifests=0 scripts=0
for path in ${changed[@]+"${changed[@]}"}; do
  case "$path" in
    Cargo.toml | Cargo.lock | */Cargo.toml) manifests=1 ;;
  esac
  case "$path" in
    scripts/* | .config/*) scripts=1 ;;
  esac
done

step boundaries scripts/check-boundaries.sh
step links scripts/check-links.sh
step "pr list" scripts/pr-status.py --offline
step "notes are read by no build" scripts/code-key.sh --check
step "test files" scripts/check-test-filters.py --files
lockfile() { cargo metadata --locked --format-version 1 > /dev/null; }
if [ "$manifests" -eq 1 ]; then
  step lockfile lockfile
  step "one dep revision" scripts/check-one-dep-revision.sh
fi
if [ "$scripts" -eq 1 ]; then
  step "the gate's wrappers' self-test" scripts/gate-self-test.sh
  step "push guard" scripts/push.sh --self-test
fi

if [ "${#crates[@]}" -gt 0 ]; then
  echo "checking ${#crates[@]} crates: ${crates[*]}"
  packages=()
  for crate in "${crates[@]}"; do
    packages+=(-p "$crate")
  done
  step format cargo fmt --check "${packages[@]}"
  step clippy cargo clippy -q "${packages[@]}" --all-targets --all-features -- -D warnings
  if cargo nextest --version > /dev/null 2>&1; then
    step tests cargo nextest run "${packages[@]}" --all-features --no-tests=pass
  else
    step tests cargo test "${packages[@]}" --all-features
  fi
  line="Gate-Lanes: narrow=passed($(IFS=,; echo "${crates[*]}"))"
else
  echo "no crate has a changed file: nothing to build"
  line="Gate-Lanes: narrow=passed(no-crate)"
fi

[ "$(tree_now)" = "$checked_tree" ] || { echo "the tree changed while the checks ran: not stamped" >&2; exit 1; }
stamps="$(git rev-parse --git-dir)/orion-gate-passed"
mkdir -p "$stamps"
code_stamp="$stamps/code-$(scripts/code-key.sh "$checked_tree")"
# A code key the whole gate stamped keeps the gate's line: this run adds nothing to it.
[ -s "$code_stamp" ] || echo "$line" > "$code_stamp"
: > "$stamps/tree-$checked_tree"
echo "narrow checks passed; the tree is stamped. The commit carries this line:"
cat "$code_stamp"
