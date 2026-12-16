#!/usr/bin/env bash
# Fetches the AdvantageScope dashboard's own NT4 client, unmodified, at a pinned commit, and
# the message-pack library at the version its lockfile pins, each checked against its hash.
# Prints the directory to give `nt4-reference-check dashboard advantagescope`.
#
#   advantagescope.sh [DIR]   DIR: where they go (default $NT4_REFERENCE_DIR, else
#                             /mnt/nvme-wd/agy/target/dashboards/advantagescope)
#
# Needs curl, node 22.6 or later (it runs the client's TypeScript with its types stripped)
# and npm.
set -euo pipefail
commit=52326bedb993da45aad28e2ff69548ac9e9f5200
nt4_sha256=a4399a67e171cf6908b7a3e93af67b5bd9be4c6d24838fa98e3e8c9d33ec24d7
msgpack=3.1.3
msgpack_integrity=sha512-47XIizs9XZXvuJgoaJUIE2lFoID8ugvc0jzSHP+Ptfk8nTbnR8g788wv48N03Kx0UkAv559HWRQ3yzOgzlRNUA==
dir="${1:-${NT4_REFERENCE_DIR:-/mnt/nvme-wd/agy/target}/dashboards/advantagescope}"
mkdir -p "$dir/src"
file="$dir/src/NT4.ts"
if ! echo "$nt4_sha256  $file" | sha256sum -c --status 2> /dev/null; then
  curl -sfL --max-time 120 -o "$file.part" \
    "https://raw.githubusercontent.com/Mechanical-Advantage/AdvantageScope/$commit/src/hub/dataSources/nt4/NT4.ts"
  echo "$nt4_sha256  $file.part" | sha256sum -c --status || {
    echo "advantagescope.sh: NT4.ts does not match its pinned sha256" >&2
    rm -f "$file.part"
    exit 1
  }
  mv "$file.part" "$file"
fi
if [ ! -f "$dir/package.json" ]; then
  printf '{"name":"advantagescope-check","private":true,"type":"module"}\n' > "$dir/package.json"
fi
(cd "$dir" && npm install --ignore-scripts --no-audit --no-fund --save-exact \
  "@msgpack/msgpack@$msgpack" > /dev/null)
grep -A3 '"node_modules/@msgpack/msgpack"' "$dir/package-lock.json" \
  | grep -qF "\"integrity\": \"$msgpack_integrity\"" || {
  echo "advantagescope.sh: @msgpack/msgpack is not the one AdvantageScope's lockfile pins" >&2
  exit 1
}
echo "$dir"
