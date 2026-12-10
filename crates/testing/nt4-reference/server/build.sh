#!/usr/bin/env bash
# Fetches WPILib's desktop ntcore (C++, linux x86-64), checks each file against its pinned
# sha256, and builds the reference NT4 server (server.cpp) against it. Prints the server's path.
#
#   build.sh [DIR]    DIR: where the downloads and the build go (default
#                     $NT4_REFERENCE_DIR, else /mnt/nvme-wd/agy/target/nt4-reference)
#
# Needs curl, unzip and a C++20 compiler (c++). Downloads only what is missing or wrong.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version=2026.2.1
dir="${1:-${NT4_REFERENCE_DIR:-/mnt/nvme-wd/agy/target/nt4-reference}}/v$version"
maven=https://frcmaven.wpi.edu/artifactory/release/edu/wpi/first
# name, Maven group path, sha256.
pins=(
  "ntcore-cpp-$version-headers.zip ntcore/ntcore-cpp 842552c7d7e9c757c28d4d2a58af29aa0e454106f5e07d997085196edda1b03a"
  "ntcore-cpp-$version-linuxx86-64.zip ntcore/ntcore-cpp e08fb2d1d161ae2d51780452f4be89ddb4875b44401562db409b8cbbebe508f9"
  "wpinet-cpp-$version-headers.zip wpinet/wpinet-cpp 30f5a6f0e0bf95437d498175669c4ef5e976d930b68031370b33f9bb8fa9458e"
  "wpinet-cpp-$version-linuxx86-64.zip wpinet/wpinet-cpp 6f77c03b8528a9c82a1e2df4141cfd65af8f6b7d3a2f92f250291f6546f388d9"
  "wpiutil-cpp-$version-headers.zip wpiutil/wpiutil-cpp edadccd3703e643ddbf06450cac82ce7ed9618527fb05c1bc972ddc4a89bff2b"
  "wpiutil-cpp-$version-linuxx86-64.zip wpiutil/wpiutil-cpp 49e325a290306a6a53a047312c38ff336056daaa1300eeaab6d2678a922efd18"
)
mkdir -p "$dir/zips" "$dir/inc" "$dir/lib"
for pin in "${pins[@]}"; do
  read -r file group sum <<< "$pin"
  zip="$dir/zips/$file"
  if ! echo "$sum  $zip" | sha256sum -c --status 2> /dev/null; then
    curl -sfL --max-time 600 -o "$zip.part" "$maven/$group/$version/$file"
    echo "$sum  $zip.part" | sha256sum -c --status || {
      echo "build.sh: $file does not match its pinned sha256" >&2
      rm -f "$zip.part"
      exit 1
    }
    mv "$zip.part" "$zip"
  fi
  case "$file" in
    *-headers.zip) unzip -qo "$zip" -d "$dir/inc" ;;
    *) unzip -qjo "$zip" 'linux/x86-64/shared/*.so' -d "$dir/lib" ;;
  esac
done
server="$dir/nt4-reference-server"
if [[ ! -x "$server" || "$here/server.cpp" -nt "$server" ]]; then
  c++ -std=c++20 -O1 -o "$server" "$here/server.cpp" -I"$dir/inc" -L"$dir/lib" \
    -lntcore -lwpinet -lwpiutil -Wl,-rpath,"$dir/lib" -pthread
fi
echo "$server"
