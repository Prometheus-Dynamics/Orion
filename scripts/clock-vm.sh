#!/usr/bin/env bash
# The tests that move the wall clock, against a real kernel: `orion-time`'s and
# `orion-measure`'s ignored ones, each test binary alone in a virtual machine of its own, so
# this machine's clock is never touched. Samples keep their spacing across a jump of the
# wall clock and a gradual correction, against the counter no correction changes.
#
#   scripts/clock-vm.sh              boots each, and fails unless its tests ran and passed
#   scripts/clock-vm.sh --inputs     the files that decide its result, one a line
#
# Needs qemu and this machine's own kernel image, readable: CLOCK_VM_KERNEL, or
# /boot/vmlinuz-<release>. Nothing else: the machine's files are the test binary, the libraries
# it loads and the few lines below that start it. Without /dev/kvm it still runs, slower.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if [ "${1:-}" = --inputs ]; then
  find crates/comm/time crates/core/measure -type f ! -name '*.md' | LC_ALL=C sort
  echo scripts/clock-vm.sh
  exit 0
fi
[ "$#" -eq 0 ] || { echo "usage: scripts/clock-vm.sh [--inputs]" >&2; exit 2; }

[ "$(uname -m)" = x86_64 ] || { echo "clock-vm: made for x86_64, and this is $(uname -m)" >&2; exit 1; }
kernel="${CLOCK_VM_KERNEL:-/boot/vmlinuz-$(uname -r)}"
[ -r "$kernel" ] || { echo "clock-vm: no kernel image to read at $kernel (set CLOCK_VM_KERNEL)" >&2; exit 1; }
for tool in qemu-system-x86_64 cpio; do
  command -v "$tool" > /dev/null || { echo "clock-vm: $tool is not installed" >&2; exit 1; }
done
[ -w /dev/kvm ] || echo "    no /dev/kvm to use: the machine is emulated"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mapfile -t built < <(cargo test -q -p orion-time -p orion-measure --all-features --lib --no-run --message-format=json \
  | python3 -c 'import json, sys
for line in sys.stdin:
    made = json.loads(line)
    if made.get("executable") and made.get("profile", {}).get("test"):
        print(made["target"]["name"], made["executable"])')
[ "${#built[@]}" -eq 2 ] || { echo "clock-vm: two test binaries expected: ${built[*]}" >&2; exit 1; }

# The machine's init: the tests, then a second for the console to say all they said before the
# machine ends, as it does when its init does (panic=-1, -no-reboot).
cat > "$work/init.rs" << 'RUST'
fn main() {
    let ended = std::process::Command::new("/tests")
        .args(["--ignored", "--nocapture", "--test-threads=1"])
        .status();
    println!("\nclock-vm: the tests ended: {ended:?}");
    std::thread::sleep(std::time::Duration::from_secs(1));
}
RUST
rustc --edition 2024 -o "$work/init" "$work/init.rs"

# boot NAME BINARY: BINARY's tests in a machine of their own.
boot() {
  local name="$1" binary="$2" root="$work/$1" library
  mkdir -p "$root"
  cp "$binary" "$root/tests"
  cp "$work/init" "$root/init"
  # What they load, where they look for it.
  ldd "$binary" "$work/init" | grep -o '/[^ ]*[^ :]' | grep '\.so' | sort -u | while read -r library; do
    mkdir -p "$root$(dirname "$library")"
    cp -L "$library" "$root$library"
  done
  (cd "$root" && find . | cpio -o -H newc --quiet) > "$work/$name.initrd"
  # Judged by what it said, and not by how the machine ended.
  timeout 240 qemu-system-x86_64 -accel kvm -accel tcg -cpu max -smp 2 -m 512 -nic none \
    -kernel "$kernel" -initrd "$work/$name.initrd" \
    -append "console=ttyS0 quiet panic=-1 rdinit=/init" \
    -display none -monitor none -serial "file:$work/$name.log" -no-reboot < /dev/null || true
  if ! tr -d '\r' < "$work/$name.log" | grep -qE '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' ||
    ! tr -d '\r' < "$work/$name.log" | grep -qF 'clock-vm: the tests ended: Ok(ExitStatus(unix_wait_status(0)))'; then
    echo "clock-vm: $name did not pass; its machine said:" >&2
    # Without the kernel's account of its init ending, which a pass has too.
    tr -d '\r' < "$work/$name.log" | sed '/Kernel panic - not syncing: Attempted to kill init/,$d' | tail -n 60 >&2
    return 1
  fi
  tr -d '\r' < "$work/$name.log" | grep -E '^test ' | sed "s/^/    $name: /"
}

pids=()
for one in "${built[@]}"; do
  boot "${one%% *}" "${one#* }" &
  pids+=("$!")
done
failed=0
for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
exit "$failed"
