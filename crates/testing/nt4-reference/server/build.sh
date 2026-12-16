#!/usr/bin/env bash
# Fetches WPILib's desktop ntcore 2027 (C++, linux x86-64; 2027.0.0-alpha-8, the latest 2027
# release), checks each file against its pinned sha256, and builds the reference NT4 server (server.cpp) against it. Prints the server's path.
#
#   build.sh [DIR]    DIR: where the downloads and the build go (default
#                     $NT4_REFERENCE_DIR, else /mnt/nvme-wd/agy/target/nt4-reference)
#
# Needs curl, unzip and a C++23 compiler (c++). Downloads only what is missing or wrong.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version=2027.0.0-alpha-8
dir="${1:-${NT4_REFERENCE_DIR:-/mnt/nvme-wd/agy/target/nt4-reference}}/v$version"
maven=https://frcmaven.wpi.edu/artifactory/release/org/wpilib
# name, Maven group path, sha256.
pins=(
  "ntcore-cpp-$version-headers.zip ntcore/ntcore-cpp 4bb6e3ab53410f10e769c38102029d08ecaaf01425ab181929458f2f7a0f2b43"
  "ntcore-cpp-$version-linuxx86-64.zip ntcore/ntcore-cpp af3ed838b551c65e0b3c0e708824999dfb1dbbaafcc952a7c0245062efe0a5b2"
  "wpinet-cpp-$version-headers.zip wpinet/wpinet-cpp 151f22f6c0f2b4a7b174cc4a3957695c8b90c6ab095e66fd92985a3174c55ed0"
  "wpinet-cpp-$version-linuxx86-64.zip wpinet/wpinet-cpp 7a0ca32d89026506eeb7c127fb5609e8e2136a2b524c5d192bea3d0208573205"
  "wpiutil-cpp-$version-headers.zip wpiutil/wpiutil-cpp 30b8a860cee7b46992d0239a345260d9e7271f837a76b071e89c7ccf790f0c0f"
  "wpiutil-cpp-$version-linuxx86-64.zip wpiutil/wpiutil-cpp 61a07c9f8311a677cc540bd0a952ad088b56af06d1c4bed3bb675037bbc1c471"
  "datalog-cpp-$version-headers.zip datalog/datalog-cpp 918b3dbc155ede64d98bec4dc5014023a48a70a720d778142dc16a3ee9352d69"
  "datalog-cpp-$version-linuxx86-64.zip datalog/datalog-cpp 96f1bd18b1393f05941975dea9f2cba8b37de50f02416a4049bfdfa09d084057"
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
  c++ -std=c++23 -O1 -o "$server" "$here/server.cpp" -I"$dir/inc" -L"$dir/lib" \
    -lntcore -lwpinet -lwpiutil -ldatalog -Wl,-rpath,"$dir/lib" -pthread
fi
echo "$server"
