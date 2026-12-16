#!/usr/bin/env bash
# One revision of the shm crates' repository, everywhere. The shm crates (shm-ring and the rest)
# come from one git repository, pinned by `rev` in the root Cargo.toml; the repository is the
# one the root Cargo.toml's `shm-ring` is fetched from. Two revisions of it in
# one build would be two copies of each crate, with two ring layouts that cannot read each
# other's memory. This fails if:
#
#   - the root Cargo.toml pins that repository at more than one revision, or none;
#   - any Cargo.toml in git names it at another revision;
#   - any Cargo.lock in git (the workspace's, the examples', the fuzz targets') has a package
#     from it at another revision.
#
#   scripts/check-one-dep-revision.sh               check this tree
#   scripts/check-one-dep-revision.sh --self-test   prove it refuses a second revision
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Checks the tree at $1: prints what is wrong and returns 1, or prints the revision.
check() {
  local dir="$1" repo pinned file bad=0
  repo="$(grep '^shm-ring = ' "$dir/Cargo.toml" | grep -o 'git = "https://[^"]*"' | cut -d'"' -f2 || true)"
  repo="${repo#https://}"
  repo="${repo%.git}"
  if [ -z "$repo" ]; then
    echo "one-dep-revision: Cargo.toml has no shm-ring from git"
    return 1
  fi
  pinned="$(grep -F "$repo" "$dir/Cargo.toml" | grep -o 'rev = "[0-9a-f]*"' | sort -u | cut -d'"' -f2 || true)"
  if [ "$(printf '%s' "$pinned" | grep -c .)" -ne 1 ]; then
    echo "one-dep-revision: Cargo.toml pins $repo at $(printf '%s' "$pinned" | grep -c .) revisions: ${pinned//$'\n'/ }"
    return 1
  fi
  while IFS= read -r -d '' file; do
    if grep -F "$repo" "$dir/$file" | grep -o 'rev = "[0-9a-f]*"' | grep -v "\"$pinned\"" > /dev/null; then
      echo "one-dep-revision: $file names $repo at a revision other than $pinned"
      bad=1
    fi
  done < <(git -C "$dir" ls-files -z -- 'Cargo.toml' '*/Cargo.toml')
  while IFS= read -r -d '' file; do
    local other
    other="$(grep -o "git+https://$repo[^\"]*" "$dir/$file" | grep -v "#$pinned\$" | sort -u || true)"
    if [ -n "$other" ]; then
      echo "one-dep-revision: $file has $repo at another revision: ${other//$'\n'/ }"
      bad=1
    fi
  done < <(git -C "$dir" ls-files -z -- 'Cargo.lock' '*/Cargo.lock')
  [ "$bad" -eq 0 ] || return 1
  echo "one-dep-revision: $repo at $pinned"
}

if [ "${1:-}" = --self-test ]; then
  work="$(mktemp -d)"
  trap 'rm -rf -- "$work"' EXIT
  repo=example.org/shm/crates
  a=1111111111111111111111111111111111111111
  b=2222222222222222222222222222222222222222
  plant() {
    rm -rf -- "$work/t"
    mkdir -p "$work/t/ex"
    git -C "$work/t" init -q
    printf 'shm-ring = { git = "https://%s.git", rev = "%s" }\n' "$repo" "$1" > "$work/t/Cargo.toml"
    printf 'y = { git = "https://%s.git", rev = "%s" }\n' "$repo" "$2" >> "$work/t/Cargo.toml"
    printf 'z = { git = "https://%s.git", rev = "%s" }\n' "$repo" "$3" > "$work/t/ex/Cargo.toml"
    printf 'source = "git+https://%s.git?rev=%s#%s"\n' "$repo" "$4" "$4" > "$work/t/Cargo.lock"
    printf 'source = "git+https://%s.git?rev=%s#%s"\n' "$repo" "$5" "$5" > "$work/t/ex/Cargo.lock"
    git -C "$work/t" add -A
  }
  expect() {
    local want="$1" got=0
    shift
    plant "$@"
    check "$work/t" > "$work/out" || got=1
    if [ "$got" -ne "$want" ]; then
      echo "self-test FAILED: $* gave $got, expected $want"
      cat "$work/out"
      exit 1
    fi
  }
  expect 0 "$a" "$a" "$a" "$a" "$a"
  expect 1 "$a" "$b" "$a" "$a" "$a" # two pins in the root manifest
  expect 1 "$a" "$a" "$b" "$a" "$a" # another manifest at another revision
  expect 1 "$a" "$a" "$a" "$b" "$a" # the workspace's lock at another revision
  expect 1 "$a" "$a" "$a" "$a" "$b" # an example's lock at another revision
  echo "one-dep-revision self-test: ok"
  exit 0
fi

check "$root"
