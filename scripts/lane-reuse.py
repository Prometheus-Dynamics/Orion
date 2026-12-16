#!/usr/bin/env python3
"""Which items of the gate's build lanes passed before on exactly these inputs, and need not run.

    lane-reuse.py plan LANE STATE ITEM...    key each ITEM; STATE gets one line each: ITEM, key,
                                             `run` or `reused`. Prints what is reused.
    lane-reuse.py record STATE ITEM          ITEM passed: record its key (the gate only, after it
                                             passed)
    lane-reuse.py status LANE STATE          `passed`, or `passed(K-of-N-reused)`; and,
                                             if every item ran, records that the lane ran here
    lane-reuse.py behind [LANE...]           per lane, the commit it last ran in full at, and
                                             how far this checkout is past it
    lane-reuse.py --explain LANE ITEM        each input of ITEM's key
    lane-reuse.py binary-plan STATE ARTIFACTS
                                             the tests lane: of the items STATE has to run,
                                             those whose test binaries (ARTIFACTS: cargo's JSON
                                             of their build) passed before are reused; their
                                             binary keys go to STATE.bin
    lane-reuse.py binary-plan-item LANE STATE ITEM -- EXE...
                                             one item keyed by its binaries (the fuzz targets)
    lane-reuse.py own-vars                   fails if a Rust source (a build script, a test)
                                             reads one of the gate's own variables
    lane-reuse.py --self-test                in a copy of this tree, changes each kind of input
                                             and checks a key moves (or, for a note or a crate
                                             not built, that it does not)

Only lanes whose result is a function of their inputs are here: checks and builds (the feature
matrix, the no_std crates and the client on other systems, the device sizes). A lane that runs
tests runs every time. An item's key is a hash of everything its result depends on:

- every file, by content, of each workspace crate it builds (normal and build dependencies on
  every platform, and the dev-dependencies of a crate it lints with its tests);
- the lockfile's entry of each package it builds, so a dependency's change reruns only what
  builds it;
- the root manifest, the toolchain file, cargo's config files, the toolchain (`rustc -vV`,
  `cargo -V`, and clippy's for a lint), the C compiler, and the environment a build reads
  (scripts/size-key.py's list, `CARGO_INCREMENTAL` among them). A variable that names a file (a
  path, or a tool such as `RUSTC_WRAPPER` found on PATH) is keyed by that file's content too.
  The gate's own variables (`GATE_*`, `SIZE_GATE_*`) are never in a key, and `own-vars` checks
  that nothing built reads them;
- the item itself (its command line), and the scripts that run and judge it: scripts/gate.sh,
  this script, scripts/size-key.py, and the lane's own (feature-matrix.sh, same-features.py,
  device-size.sh). A change to any reruns the whole lane;
- for the device sizes, the stm32g4 example's files and the nightly that measures its stack.

The worktree's path is not in a key: the device sizes come out the same bytes from two target
directories (I45), and a key names inputs, not where they are built. So records are kept in the
repository's common git directory, shared by its worktrees: `orion-lane-records/LANE/KEY`, each
holding a line with the hash of the scripts above, which an older or hand-made record lacks and
so is never read as a pass.

A lane that selects no item fails (`plan` and `status`), never passes: only `--drop LANE:WHY`
leaves a lane out, and the gate's line says `not-run(WHY)`.

A lane reuses for as long as its inputs are the same: no lane runs in full here for having gone
some commits or days without one. Every run here must end within a minute at any load (the
one-minute rule, 2026-11-24), and a run in full is minutes of work whose result is already known.
What a key could miss is found elsewhere: CI runs every lane in full, with nothing reused, on every
push, and scripts/release-check.sh refuses a release that any lane did not pass in full at that
commit. GATE_LANE_REUSE=0 runs everything here. An item with no key (a kind this script does not
know) runs every time and is named; each lane says how many of its items had no key or were not
reused. `behind` still says when each lane last ran in full here.
"""

import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import time

FORMAT = "orion-lane-record 1"
LANES = ("matrix", "other-systems", "devices", "tests", "shipped", "clippy", "fuzz")
LANE_SCRIPTS = {
    "matrix": ["scripts/feature-matrix.sh"],
    "other-systems": ["scripts/same-features.py"],
    "devices": ["scripts/device-size.sh"],
    "tests": [".config/nextest.toml"],
    "shipped": [".config/nextest.toml", "scripts/shipped-features.py"],
    "clippy": [],
    "fuzz": ["scripts/fuzz-short.sh"],
}
# What a test may run that the machine has, not the repository: a test's key holds each one's
# content, so a new version runs the tests again.
PROGRAMS = (
    "sh", "bash", "unshare", "setpriv", "ip", "id", "kill", "ssh", "ssh-keygen", "scp", "sftp",
    "sshd", "bwrap", "readelf", "nm", "cc", "firefox", "chromium", "chromium-browser",
    "google-chrome",
)
# The browsers among them. A browser's name on PATH is often a launcher script (Fedora's
# /usr/bin/firefox) that runs the browser installed elsewhere: its digest stays when the browser
# is updated. A launcher's key holds the version the browser says it is, too (program_version).
BROWSERS = ("firefox", "chromium", "chromium-browser", "google-chrome")
# The notes: what scripts/code-key.sh leaves out. No build or test reads one.
NOTE = re.compile(r"(\.md$|^docs/|^LICENSE(-[^/]*)?$)")
# The variables a test reads that the build does not: the settings of the programs tests start
# (ORION_..., and the markers a test sets for itself when it runs itself again), whether the
# namespace tests must run, and the rest named below. A test run's key holds their values;
# `reads` fails on a variable a crate reads that neither this nor the build's own list covers.
TEST_ENV = re.compile(r"^(ORION_|NAMESPACE_TESTS$|UPDATE_VECTORS$|DRILL_|WATCHDOG_|NOTIFY_SOCKET$)")
# The gate's own variables: where it keeps its state, how it scales its bounds, whether it reuses.
# None changes what a build makes, and each gate sets some afresh, so none is in a key.
GATE_OWN = ("GATE_", "SIZE_GATE_")
# Variables that name a program, found on PATH when not given as a path.
TOOLS = {"RUSTC", "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "RUSTDOC", "CARGO", "CC", "CXX", "AR"}
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_size_key():
    spec = importlib.util.spec_from_file_location("size_key", os.path.join(ROOT, "scripts", "size-key.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


size_key = load_size_key()
digest, file_digest, run = size_key.digest, size_key.file_digest, size_key.run


def load_elf_key():
    spec = importlib.util.spec_from_file_location("elf_key", os.path.join(ROOT, "scripts", "elf-alloc-key.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Keys by what runs. A test binary's allocated sections (scripts/elf-alloc-key.py) are the code
# and data it runs with: a change that moves none of them (a comment, a doc line, code no test
# binary links) cannot change what its tests do. So a lane item whose source key moved is keyed
# again by its binaries, once built, and reused if those passed before. What a binary reads when
# it runs is in that key too: every file of each crate it builds that is not Rust source (a
# fixture, a page, a manifest), what its package says its tests read, the programs it may start,
# and the environment it reads. A package whose sources may reach outside the crates, or name a
# file by CARGO_MANIFEST_DIR at run time (its own sources among what it may read), is never
# keyed so: only its sources' key reuses it. Kept apart from the source keys: LANE-bin.
#
# CARGO_MANIFEST_DIR joined to a path inside a directory the package declares its tests read
# (DECLARED_JOIN, `declared`) names no source of its own: that directory's every file is in the
# key, by content.
BINARY_LANES = {"tests": "tests-bin", "fuzz": "fuzz-bin"}
RUNTIME_SOURCE = re.compile(r"CARGO_MANIFEST_DIR")
DECLARED_JOIN = re.compile(r'Path::new\(\s*env!\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*\)\s*\.join\(\s*"((?:[^"\\]|\\.)*)"\s*\)')


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()


def records():
    return os.path.join(git("rev-parse", "--path-format=absolute", "--git-common-dir"), "orion-lane-records")


def scripts_hash():
    names = ["scripts/gate.sh", "scripts/lane-reuse.py", "scripts/size-key.py"]
    return digest("".join(f"{name}\0{file_digest(os.path.join(ROOT, name))}\0" for name in names).encode())


_PROGRAM_DIGESTS = {}
_PROGRAM_VERSIONS = {}


def program_digest(path):
    """The digest of the program PATH names, read once in this process for each file as it
    stands: by its real path, device, inode, size, and change and modify times. A program can
    be large (CI's runner has a Chromium of 533 MB, under two names), and every key a process
    makes holds them all."""
    real = os.path.realpath(path)
    try:
        status = os.stat(real)
    except FileNotFoundError:
        return "absent"
    stands = (real, status.st_dev, status.st_ino, status.st_size, status.st_mtime_ns, status.st_ctime_ns)
    if stands not in _PROGRAM_DIGESTS:
        _PROGRAM_DIGESTS[stands] = file_digest(real)
    return _PROGRAM_DIGESTS[stands]


def program_version(path):
    """For a launcher script PATH names (it starts `#!`), what `PATH --version` says, read once in
    this process for the script as it stands; for a program that is not a script, "": its
    digest holds it."""
    real = os.path.realpath(path)
    try:
        status = os.stat(real)
        with open(real, "rb") as file:
            script = file.read(2) == b"#!"
    except OSError:
        return "absent"
    if not script:
        return ""
    stands = (real, status.st_dev, status.st_ino, status.st_size, status.st_mtime_ns, status.st_ctime_ns)
    if stands not in _PROGRAM_VERSIONS:
        try:
            said = subprocess.run([real, "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
            _PROGRAM_VERSIONS[stands] = f"{said.returncode} {said.stdout.strip()}"
        except (OSError, subprocess.TimeoutExpired) as error:
            _PROGRAM_VERSIONS[stands] = f"no version: {error!r}"
    return _PROGRAM_VERSIONS[stands]


def lock_entries():
    """(name, version) -> that package's entry in Cargo.lock, as written."""
    entries = {}
    with open(os.path.join(ROOT, "Cargo.lock")) as file:
        text = file.read()
    for block in text.split("[[package]]")[1:]:
        fields = dict(
            line.split(" = ", 1) for line in block.strip().splitlines() if " = " in line and not line.startswith(" ")
        )
        entries[(fields.get("name", "").strip('"'), fields.get("version", "").strip('"'))] = block.strip()
    return entries


class Keys(size_key.Workspace):
    def __init__(self):
        # size_key.Workspace's state, from one listing: a listing takes seconds.
        listed_before = os.environ.get("LANE_REUSE_METADATA")
        if listed_before:
            # The self-test only: the listing of a tree whose manifests, lockfile and toolchain
            # file are these, its root written as @ROOT@. Concurrent listings wait on cargo's
            # package-cache lock, one after another (30 at once: 23 s).
            with open(listed_before) as file:
                meta = json.loads(file.read().replace("@ROOT@", ROOT))
        else:
            listing = subprocess.run(
                ["cargo", "metadata", "--locked", "--format-version", "1"],
                cwd=ROOT,
                capture_output=True,
                text=True,
            )
            if listing.returncode != 0:
                sys.exit(f"lane-reuse.py: cargo metadata failed:\n{listing.stderr}")
            meta = json.loads(listing.stdout)
        self.root = ROOT
        self.packages = {p["id"]: p for p in meta["packages"]}
        self.members = set(meta["workspace_members"])
        self.by_name = {self.packages[i]["name"]: i for i in self.members}
        nodes = meta["resolve"]["nodes"]
        self.deps = {
            node["id"]: [dep["pkg"] for dep in node["deps"] if any(k["kind"] != "dev" for k in dep["dep_kinds"])]
            for node in nodes
        }
        self.with_dev = {node["id"]: [dep["pkg"] for dep in node["deps"]] for node in nodes}
        self.digests = {}
        self.shared_cache = None
        self.lock = lock_entries()
        self.common_cache = None
        # Every file git would see, listed once: a key reads only these, by directory.
        listed = subprocess.run(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
            cwd=ROOT,
            capture_output=True,
            check=True,
        ).stdout
        self.listed = sorted({name.decode() for name in listed.split(b"\0") if name})
        self.by_directory = {}

    def files(self, directory):
        if directory not in self.by_directory:
            prefix = directory.rstrip("/") + "/"
            out = []
            for name in self.listed:
                if name.startswith(prefix):
                    if name not in self.digests:
                        self.digests[name] = file_digest(os.path.join(ROOT, name))
                    out.append((name, self.digests[name]))
            self.by_directory[directory] = out
        return self.by_directory[directory]

    def packages_built(self, crates, dev=False):
        """Every package the crates build: theirs, and, with dev, their dev-dependencies'."""
        todo = [self.by_name[crate] for crate in crates]
        if dev:
            todo += [dep for crate in crates for dep in self.with_dev[self.by_name[crate]]]
        seen = set()
        while todo:
            current = todo.pop()
            if current not in seen:
                seen.add(current)
                todo.extend(self.deps.get(current, []))
        return seen

    def common(self):
        if self.common_cache is None:
            self.common_cache = self.common_inputs()
        return list(self.common_cache)

    def common_inputs(self):
        inputs = [("format", FORMAT), ("scripts", scripts_hash())]
        for name in ("Cargo.toml", "rust-toolchain.toml"):
            inputs.append((name, file_digest(os.path.join(ROOT, name))))
        # The Cargo home's config by content, not the home's path (size_key.NOT_IN_KEY).
        for path in size_key.cargo_configs(ROOT):
            inputs.append((f"cargo config {size_key.shown_config(path, ROOT)}", file_digest(path)))
        inputs.append(("rustc -vV", digest(version(["rustc", "-vV"]).encode())))
        inputs.append(("cargo -V", digest(version(["cargo", "-V"]).encode())))
        inputs.append(("cc --version", digest(version(["cc", "--version"]).encode())))
        env = sorted((name, value.replace(ROOT, "<root>"), named_file(name, value)) for name, value in key_environment())
        inputs.append(("environment", digest(json.dumps(env).encode())))
        return inputs

    def built(self, packages):
        inputs = []
        for package_id in sorted(packages, key=lambda i: (self.packages[i]["name"], self.packages[i]["version"])):
            package = self.packages[package_id]
            entry = self.lock.get((package["name"], package["version"]), "absent")
            inputs.append((f"Cargo.lock {package['name']} {package['version']}", digest(entry.encode())))
            if package_id in self.members:
                directory = os.path.relpath(os.path.dirname(package["manifest_path"]), ROOT)
                inputs.extend(self.files(directory))
        return inputs

    def inputs(self, lane, item):
        inputs = self.common()
        inputs.append(("lane", lane))
        inputs.append(("item", item))
        for script in LANE_SCRIPTS[lane]:
            inputs.append((script, file_digest(os.path.join(ROOT, script))))
        words = item.split()
        if lane == "matrix":
            # CRATE FLAGS...: `cargo check -p CRATE FLAGS`.
            inputs += self.built(self.packages_built([words[0]]))
        elif lane == "other-systems":
            # check|clippy TARGET CRATE,CRATE...: a no_std group checked, or the client linted
            # with its tests, for TARGET.
            kind, target, crates = words[0], words[1], words[2].split(",")
            inputs.append(("target", target))
            if kind == "clippy":
                if not hasattr(self, "clippy"):
                    self.clippy = run(["cargo", "clippy", "-V"], ROOT).strip()
                inputs.append(("clippy -V", self.clippy))
            inputs += self.built(self.packages_built(crates, dev=kind == "clippy"))
        elif lane == "devices" and item == "device-size":
            inputs += self.built(self.packages_built(["orion-device-probe"]))
            inputs += self.files("examples/stm32g4-device")
            # The nightly device-size.sh measures the stack with: its default, or STACK_TOOLCHAIN.
            with open(os.path.join(ROOT, "scripts", "device-size.sh")) as file:
                default = re.search(r'STACK_TOOLCHAIN:-([^}"]+)', file.read())
            toolchain = os.environ.get("STACK_TOOLCHAIN") or (default.group(1) if default else "nightly")
            stack = run(["rustup", "run", toolchain, "rustc", "-vV"], ROOT)
            inputs.append((f"{toolchain} rustc -vV", digest(stack.encode())))
            tools = run(["rustc", "--print", "sysroot"], ROOT).strip()
            for tool in ("rust-lld", "llvm-size"):
                path = os.path.join(tools, "lib", "rustlib", "x86_64-unknown-linux-gnu", "bin", tool)
                inputs.append((tool, file_digest(path)))
        elif lane == "fuzz":
            # fuzz-short runs: every target, its runs from short-runs.tsv. The fuzz crate (its own
            # workspace), every workspace crate it builds, the nightly that builds it and
            # cargo-fuzz.
            inputs += self.files("testing/fuzz")
            with open(os.path.join(ROOT, "testing", "fuzz", "Cargo.toml")) as file:
                named = re.findall(r'^([a-z0-9_-]+)\s*=\s*\{[^}]*path\s*=', file.read(), re.M)
            inputs += self.built(self.packages_built(named))
            inputs.append(("nightly rustc -vV", digest(run(["rustc", "+nightly", "-vV"], ROOT).encode())))
            inputs.append(("cargo fuzz --version", run(["cargo", "fuzz", "--version"], ROOT).strip()))
        elif lane in ("tests", "shipped", "clippy"):
            # PACKAGE [FLAGS...]: its tests run, or it is linted with its tests. Every crate its
            # tests build; every file outside the crates (pages, examples, the programs' own
            # files a test reads); the crates a package says its tests read
            # (`[package.metadata.orion] test-reads`, which `reads` checks); and, for a test
            # run, the programs on this machine it may start.
            package = words[0]
            inputs += self.built(self.packages_built([package], dev=True))
            # Every file outside the crates, for a package whose sources may reach one; for one
            # that names none, nothing outside its crates is read, and a script or a page
            # changed does not run its tests again (reaches_outside).
            if self.reaches_outside(package):
                inputs.append(("outside the crates", self.outside()))
            else:
                inputs.append(("outside the crates", "never reached"))
            for directory in self.test_reads(package):
                inputs.extend(self.files(directory))
            if lane == "clippy":
                if not hasattr(self, "clippy"):
                    self.clippy = run(["cargo", "clippy", "-V"], ROOT).strip()
                inputs.append(("clippy -V", self.clippy))
            else:
                inputs.append(("programs", self.programs()))
                inputs.append(("what the tests read of the environment", sorted(
                    (name, value) for name, value in os.environ.items() if TEST_ENV.match(name)
                )))
        else:
            raise NoKey(f"no key for {lane} item {item!r}")
        return inputs

    def binary_keyable(self, package):
        """Whether PACKAGE's tests can be keyed by their binaries: nothing they read at run time
        is left out of that key."""
        return not (self.reaches_outside(package) or self.names_own_sources(package))

    def names_own_sources(self, package):
        """Whether a Rust source of PACKAGE names a file by CARGO_MANIFEST_DIR at run time: its
        own sources among what it may read. Not a join to a path inside a directory it declares
        its tests read (DECLARED_JOIN): every file there is in its keys, by content."""
        home = os.path.relpath(os.path.dirname(self.packages[self.by_name[package]]["manifest_path"]), ROOT)
        said = [os.path.normpath(directory) for directory in self.test_reads(package)]
        kept = lambda match: "" if declared(match.group(1), home, said) else match.group(0)
        for name, _ in self.files(home):
            if name.endswith(".rs"):
                with open(os.path.join(ROOT, name), errors="replace") as file:
                    if RUNTIME_SOURCE.search(DECLARED_JOIN.sub(kept, file.read())):
                        return True
        return False

    def binary_inputs(self, lane, item, executables, read):
        """ITEM's key by its EXECUTABLES (paths) and the files READ at run time (name, digest)."""
        if not hasattr(self, "elf_key"):
            self.elf_key = load_elf_key()
        inputs = self.common()
        inputs.append(("lane", BINARY_LANES[lane]))
        inputs.append(("item", item))
        for script in LANE_SCRIPTS[lane] + ["scripts/elf-alloc-key.py"]:
            inputs.append((script, file_digest(os.path.join(ROOT, script))))
        for path in sorted(executables, key=os.path.basename):
            with open(path, "rb") as file:
                inputs.append((f"binary {os.path.basename(path)}", self.elf_key.alloc_key(file.read())))
        inputs += read
        return inputs

    def test_binary_inputs(self, package, executables):
        built = self.built(self.packages_built([package], dev=True))
        read = [(name, value) for name, value in built if not name.endswith(".rs")]
        for directory in self.test_reads(package):
            read.extend(self.files(directory))
        read.append(("programs", self.programs()))
        read.append(("what the tests read of the environment", sorted(
            (name, value) for name, value in os.environ.items() if TEST_ENV.match(name)
        )))
        return self.binary_inputs("tests", package, executables, read)

    def outside(self):
        """One digest of every file outside the crates but the notes and CI's own."""
        if not hasattr(self, "outside_cache"):
            names = [
                name
                for name in self.listed
                if not name.startswith(("crates/", ".github/")) and not NOTE.search(name)
            ]
            self.outside_cache = digest(
                "".join(f"{name}\0{file_digest(os.path.join(ROOT, name))}\0" for name in names).encode()
            )
        return self.outside_cache

    def reaches_outside(self, package):
        """Whether any Rust source of PACKAGE (library, tests, examples, build script) may reach
        a file outside the crates at run time: names a path outside them (a top-level entry
        other than crates/, or `..`), walks up (`.parent()`), finds its own binary or the
        target (`current_exe`, `CARGO_TARGET_TMPDIR`), or runs cargo. Broad on purpose: a
        package flagged wrongly only runs its tests more often. What it reads when compiled is
        held by its `.d` files (`depinfo`).

        A path inside a directory the package declares its tests read (`[package.metadata.orion]
        test-reads`) does not count: that directory is in its keys, by content (`declared`). A
        test that a path holds no `..` (`.contains("..")`) reads nothing (DOTDOT_CHECK)."""
        if not hasattr(self, "reaching"):
            self.reaching = {}
            tops = sorted({
                name.split("/")[0] for name in self.listed
                if not name.startswith("crates/") and not NOTE.search(name)
            })
            self.reach_tops = tops
        if package not in self.reaching:
            home = os.path.relpath(os.path.dirname(self.packages[self.by_name[package]]["manifest_path"]), ROOT)
            said = [os.path.normpath(directory) for directory in self.test_reads(package)]
            found = False
            for name, _ in self.files(home):
                if not name.endswith(".rs"):
                    continue
                with open(os.path.join(ROOT, name), errors="replace") as file:
                    text = DOTDOT_CHECK.sub("", RESPAWN.sub("", without_crate_modules(name, file.read())))
                if REACH.search(text) or any(
                    reaches(literal, self.reach_tops) and not declared(literal, home, said)
                    for literal in string_literals(text)
                ):
                    found = True
                    break
            self.reaching[package] = found
        return self.reaching[package]

    def test_reads(self, package):
        """The directories a package's tests read beyond what they build."""
        meta = (self.packages[self.by_name[package]].get("metadata") or {}).get("orion") or {}
        return list(meta.get("test-reads", []))

    def programs(self):
        if not hasattr(self, "programs_cache"):
            found = []
            for name in PROGRAMS:
                path = shutil.which(name) or ""
                found.append((name, path, program_digest(path) if path else ""))
                if path and name in BROWSERS:
                    found.append((f"{name} --version", program_version(path)))
            found.append(("kernel", os.uname().release))
            self.programs_cache = digest(json.dumps(found).encode())
        return self.programs_cache

    def key(self, lane, item):
        try:
            inputs = self.inputs(lane, item)
        except (KeyError, IndexError) as error:
            # A crate not in the workspace, or a line not of the lane's shape: nothing to key.
            raise NoKey(f"no key for {lane} item {item!r}: {error!r}") from error
        return digest(json.dumps(inputs).encode())


_VERSIONS = {}


def version(args):
    """What a tool says it is (ARGS run in ROOT), asked once in this process for each PATH,
    toolchain settings and toolchain file it could hear: a key holds it, and the self-test takes
    over fifty keys."""
    said = (tuple(args), ROOT, file_digest(os.path.join(ROOT, "rust-toolchain.toml")),
            *(os.environ.get(name, "") for name in ("PATH", "RUSTUP_TOOLCHAIN", "RUSTUP_HOME", "CARGO_HOME", "RUSTC", "CARGO", "CC")))
    if said not in _VERSIONS:
        _VERSIONS[said] = run(args, ROOT)
    return _VERSIONS[said]


class NoKey(Exception):
    pass


def key_environment():
    """The variables a build reads, as (name, value): never the gate's own."""
    return [
        (name, value)
        for name, value in os.environ.items()
        if (size_key.ENV.match(name) or name.startswith(("DEVICE_SIZE_", "STACK_TOOLCHAIN")))
        and name not in size_key.NOT_IN_KEY
        and not name.startswith(GATE_OWN)
    ]


def named_file(name, value):
    """The content digest of the file a variable names, or "" if it names none."""
    path = value if os.path.isabs(value) else os.path.join(ROOT, value)
    if value and not os.path.isfile(path) and name in TOOLS and os.sep not in value:
        path = shutil.which(value) or ""
    return file_digest(path) if value and os.path.isfile(path) else ""


def own_vars():
    """Every place a Rust source names one of the gate's own variables."""
    found = subprocess.run(
        ["git", "grep", "-nE", r"\b(SIZE_)?GATE_[A-Z_]+", "--", "*.rs"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    ).stdout.strip()
    if found:
        print("a Rust source reads the gate's own variables, which no key holds:", file=sys.stderr)
        print(found, file=sys.stderr)
        return 1
    print("no Rust source reads the gate's own variables")
    return 0


def record_path(lane, key):
    return os.path.join(records(), lane, key)


def passed_before(lane, key):
    try:
        with open(record_path(lane, key)) as file:
            return file.read() == f"{FORMAT} {scripts_hash()}\n"
    except OSError:
        return False


def last_full_run(lane):
    """(commit, seconds since) of the lane's last full run here, or None."""
    try:
        with open(os.path.join(records(), f"{lane}.ran")) as file:
            commit, when = file.read().split()
        return commit, time.time() - float(when)
    except (OSError, ValueError):
        return None


def behind(lane):
    """Why the lane must run in full, or None."""
    if os.environ.get("CI"):
        return "on CI"
    if os.environ.get("GATE_LANE_REUSE") == "0":
        return "GATE_LANE_REUSE=0"
    return None


def listing_kept(key):
    """Whether the tests lane kept a listing of the tests under KEY (`listing`)."""
    return os.path.exists(os.path.join(records(), "tests-list", key))


def plan(lane, state, items):
    if not items:
        # A lane that selects nothing checked nothing: it fails, and is never recorded as
        # passed. A lane left out on purpose is `--drop LANE:WHY`, which says not-run.
        sys.exit(f"lane-reuse.py: {lane} selected no item: nothing would be checked")
    keys = Keys()
    why = behind(lane)
    reused = 0
    with open(state, "w") as file:
        for item in items:
            try:
                key = keys.key(lane, item)
            except NoKey:
                # Runs every time, and is never recorded: said, so it is not taken for reuse.
                print(f"    no key: {item} (runs every time)")
                file.write(f"{item}\t-\trun\n")
                continue
            use = why is None and passed_before(lane, key)
            if use and lane == "tests" and not listing_kept(key):
                # Reused, its tests would be listed after by building it alone (`listing`),
                # outside the tests' build and bound: it runs instead, in that build.
                use = False
                print(f"    run: {item} (passed before on these inputs, with no listing of its tests kept)")
            reused += use
            file.write(f"{item}\t{key}\t{'reused' if use else 'run'}\n")
            if use:
                print(f"    reused: {item} (passed before on these inputs)")
    if why:
        print(f"    {lane} runs in full: {why}")
    print(f"    {lane}: {reused} of {len(items)} reused; {len(items) - reused} of {len(items)} items had no key or were not reused")
    return 0


def binary_plan(state, artifacts):
    """The tests lane, after its build: each item to run whose binaries passed before is reused."""
    keys = Keys()
    # Each package the build made something of, and its executables: none, for a library with
    # no tests of its own. Keyed over none, it is reused while all else its key holds stays; a
    # package the build made nothing of is not keyed, and runs.
    executables = {}
    with open(artifacts) as file:
        for line in file:
            try:
                message = json.loads(line)
            except ValueError:
                continue
            if message.get("reason") == "compiler-artifact":
                package = keys.packages.get(message["package_id"])
                if package:
                    made = executables.setdefault(package["name"], set())
                    if message.get("executable"):
                        made.add(message["executable"])
    why = behind("tests")
    rows = read_state(state)
    reused = 0
    with open(state + ".bin", "w") as binary:
        for row in rows:
            name, key, how = row
            package = name.split()[0]
            if how != "run" or key == "-" or package not in executables or not keys.binary_keyable(package):
                continue
            inputs = keys.test_binary_inputs(package, executables[package])
            binary_key = digest(json.dumps(inputs).encode())
            use = why is None and passed_before(BINARY_LANES["tests"], binary_key)
            binary.write(f"{name}\t{binary_key}\t{'reused' if use else 'run'}\n")
            if use:
                row[2] = "reused"
                reused += 1
                print(f"    reused: {name} (its test binaries passed before, the same in all they run)")
    with open(state + ".bin.lane", "w") as file:
        file.write(BINARY_LANES["tests"] + "\n")
    with open(state, "w") as file:
        for row in rows:
            file.write("\t".join(row) + "\n")
    print(f"    tests: {reused} more reused by their binaries")
    return 0


def binary_plan_item(lane, state, item, executables):
    """One item keyed by its binaries, and the files beside them it reads (the fuzz targets and
    their corpora: every file under testing/fuzz that is not Rust source)."""
    keys = Keys()
    read = [(name, value) for name, value in keys.files("testing/fuzz") if not name.endswith(".rs")]
    inputs = keys.binary_inputs(lane, item, executables, read)
    key = digest(json.dumps(inputs).encode())
    use = behind(lane) is None and passed_before(BINARY_LANES[lane], key)
    with open(state, "w") as file:
        file.write(f"{item}\t{key}\t{'reused' if use else 'run'}\n")
    with open(state + ".lane", "w") as file:
        file.write(BINARY_LANES[lane] + "\n")
    if use:
        print(f"    reused: {item} (its binaries passed before, the same in all they run)")
    return 0


def read_state(state):
    with open(state) as file:
        return [line.rstrip("\n").split("\t") for line in file if line.strip()]


def record(state, item):
    for name, key, _ in read_state(state):
        if name == item:
            break
    else:
        sys.exit(f"lane-reuse.py: {item!r} is not in {state}")
    if key == "-":
        return 0
    with open(state + ".lane") as file:
        lane = file.read().strip()
    path = record_path(lane, key)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "w") as file:
        file.write(f"{FORMAT} {scripts_hash()}\n")
    os.replace(path + ".tmp", path)
    return 0


def status(lane, state):
    rows = read_state(state)
    if not rows:
        sys.exit(f"lane-reuse.py: {lane} had no item: not passed")
    reused = sum(1 for _, _, how in rows if how == "reused")
    if reused == 0:
        os.makedirs(records(), exist_ok=True)
        with open(os.path.join(records(), f"{lane}.ran"), "w") as file:
            file.write(f"{git('rev-parse', 'HEAD')} {time.time()}\n")
        print("passed")
    else:
        print(f"passed({reused}-of-{len(rows)}-reused)")
    return 0


def nextest_list(packages):
    """The tests of PACKAGES, as nextest lists them now (their binaries built if they are not)."""
    command = ["cargo", "nextest", "list", "--all-features", "--message-format", "json"]
    for package in packages:
        command += ["-p", package]
    listed = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, text=True, check=True).stdout
    return json.loads(listed)["rust-suites"]


def keep_one(kept, key, mine):
    with open(os.path.join(kept, key + ".tmp"), "w") as file:
        json.dump(mine, file)
    os.replace(os.path.join(kept, key + ".tmp"), os.path.join(kept, key))


def listing(state, fresh, out, lister=nextest_list):
    """Every test of the tests lane: those that ran from FRESH (`cargo nextest list` of them);
    those reused, from what was kept when the same binaries or the same inputs last ran. Each
    listing is kept under the package's source key and, if it has one, its binary key: the same
    binary bytes hold the same tests. A package reused with neither kept is listed now, by
    LISTER: never skipped, and never filled from a listing of other binaries."""
    suites = {}
    ran = {}
    if fresh:
        with open(fresh) as file:
            ran = json.load(file)["rust-suites"]
    binary = {}
    if os.path.exists(state + ".bin"):
        binary = {name: key for name, key, _ in read_state(state + ".bin")}
    kept = os.path.join(records(), "tests-list")
    os.makedirs(kept, exist_ok=True)

    def keep(name, key, mine):
        for one in (key, binary.get(name)):
            if one and one != "-":
                keep_one(kept, one, mine)

    def of(listed, name):
        return {binary_id: suite for binary_id, suite in listed.items() if suite["package-name"] == name}

    unlisted = []
    for name, key, how in read_state(state):
        if how == "run":
            mine = of(ran, name)
            suites.update(mine)
            keep(name, key, mine)
            continue
        for one in (binary.get(name), key):
            if one and one != "-":
                try:
                    with open(os.path.join(kept, one)) as file:
                        mine = json.load(file)
                except OSError:
                    continue
                suites.update(mine)
                # Kept under both keys: one reused by its binaries now may be reused by its
                # source key next, with no build to key its binaries.
                for other in (key, binary.get(name)):
                    if other and other != "-" and not os.path.exists(os.path.join(kept, other)):
                        keep_one(kept, other, mine)
                break
        else:
            unlisted.append((name, key))
    if unlisted:
        print(f"    listed now, reused with no listing kept: {', '.join(name for name, _ in unlisted)}")
        now = lister([name for name, _ in unlisted])
        for name, key in unlisted:
            mine = of(now, name)
            suites.update(mine)
            keep(name, key, mine)
    with open(out, "w") as file:
        json.dump({"rust-suites": suites}, file)
    return 0


REACH = re.compile(r'\.parent\(\)|current_exe|CARGO_TARGET_TMPDIR|Command::new\(\s*"cargo"|env!\(\s*"CARGO"\s*\)')
LITERAL = re.compile(r'"((?:[^"\\]|\\.)*)"')
RAW_STRING = re.compile(r'(?:b|c)?r(#*)"')


_STRING_LITERALS = {}


def string_literals(text):
    """The strings of TEXT (string_literals_of), read once per text in this process."""
    if text not in _STRING_LITERALS:
        _STRING_LITERALS[text] = string_literals_of(text)
    return list(_STRING_LITERALS[text])


def string_literals_of(text):
    """The strings of Rust source TEXT, as the compiler reads them: plain, byte and C strings
    with their escapes, and raw strings (`r#"..."#`); never a char literal (`'"'`) or a
    lifetime. Every quote is paired with its own: one raw string with a quote in it would pair
    each later quote of the file with the wrong one, and a path after it would go unseen. In a
    comment, every quoted run counts (LITERAL): a doctest's paths among them."""
    out, i, n = [], 0, len(text)

    def ident(c):
        return c.isalnum() or c == "_"

    while i < n:
        c = text[i]
        if text.startswith("//", i):
            end = text.find("\n", i)
            end = n if end < 0 else end
            out += LITERAL.findall(text[i:end])
            i = end
            continue
        if text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            out += LITERAL.findall(text[i:j])
            i = j
            continue
        raw = RAW_STRING.match(text, i)
        if raw and (i == 0 or not ident(text[i - 1])):
            close = '"' + raw.group(1)
            end = text.find(close, raw.end())
            end = n if end < 0 else end
            out.append(text[raw.end():end])
            i = end + len(close)
            continue
        if c == '"' or (c in "bc" and text.startswith('"', i + 1) and (i == 0 or not ident(text[i - 1]))):
            j = i + (1 if c == '"' else 2)
            start = j
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(text[start:j])
            i = j + 1
            continue
        if c == "'":
            if text.startswith("\\", i + 1):
                end = text.find("'", i + 2)
                i = end + 1 if end >= 0 else n
            elif i + 2 < n and text[i + 2] == "'":
                i += 3
            else:
                i += 1  # a lifetime
            continue
        if ident(c):
            while i < n and ident(text[i]):
                i += 1
            continue
        i += 1
    return out


# A test that starts its own binary again, and nothing else of current_exe: the child is the
# same bytes the binary key holds, and its sources are these. Its path handed to another
# program, or a file found beside it, is judged as any other.
RESPAWN = re.compile(r'Command::new\(\s*std::env::current_exe\(\)\s*\.expect\(\s*"(?:[^"\\]|\\.)*"\s*\)\s*\)')
# A test that a path holds no `..`, as a server of files makes before it reads one: the string
# is no path, and names nothing.
DOTDOT_CHECK = re.compile(r'\.contains\(\s*"\.\."\s*\)')
PATH_MODULE = re.compile(r'#\s*\[\s*path\s*=\s*"((?:[^"\\]|\\.)*)"\s*\]')


def without_crate_modules(name, text):
    """TEXT, a Rust source at NAME, without each `#[path = "..."]` that names a file in the
    crates. That file is a module, compiled in: it is in the test binaries, and the dep-info
    check (`depinfo`) fails a test binary built from a crate its key does not hold. A path that
    leaves the crates stays, and is judged as any other: that check does not look there. A
    module's path is taken from the source's directory or from the directory named for the
    source (a module inside a file module); both must be in the crates."""
    crates = os.path.join(ROOT, "crates") + os.sep
    here = os.path.join(ROOT, os.path.dirname(name))
    bases = (here, os.path.join(here, os.path.splitext(os.path.basename(name))[0]))

    def kept(match):
        literal = match.group(1)
        if os.path.isabs(literal) or "\\" in literal:
            return match.group(0)
        if all(os.path.normpath(os.path.join(base, literal)).startswith(crates) for base in bases):
            return ""
        return match.group(0)

    return PATH_MODULE.sub(kept, text)


def declared(literal, home, said):
    """Whether LITERAL, a string naming a path outside the crates, names one inside a directory
    of SAID (a package's test-reads): taken from HOME, the package's directory (where cargo runs
    its tests and CARGO_MANIFEST_DIR points), or from the root of the repository."""
    for base in (home, ""):
        path = os.path.normpath(os.path.join(base, literal))
        if any(path == directory or path.startswith(directory + os.sep) for directory in said):
            return True
    return False


def reaches(literal, tops):
    """Whether a string in a source names a path outside the crates."""
    if literal == ".." or "../" in literal or "/.." in literal:
        return True
    return any(literal == top or literal.startswith(top + "/") or ("/" + top + "/") in literal for top in tops)


READS = re.compile(
    r'#\[path\s*=\s*"([^"]+)"\]|include_(?:str|bytes)!\(\s*"([^"]+)"|CARGO_MANIFEST_DIR"\)\)?\s*\.join\(\s*"([^"]+)"|concat!\(env!\("CARGO_MANIFEST_DIR"\),\s*"([^"]+)"'
)


ENV_READ = re.compile(r'(?:env::var(?:_os)?|env!|option_env!)\(\s*(?:"([A-Z_0-9]+)"|([A-Z_][A-Z_0-9]*)\s*\))')
ENV_CONST = re.compile(r'const ([A-Z_][A-Z_0-9]*): &str = "([^"]*)";')


def env_reads(text):
    """The variables a source reads by name: a literal, or a constant of the same file."""
    consts = dict(ENV_CONST.findall(text))
    for match in ENV_READ.finditer(text):
        yield match.group(1) or consts.get(match.group(2), match.group(2))


def reads():
    """Fails if a package's sources name a file outside what its key holds: another crate's
    directory that is not one it builds, and not one it says its tests read; or read a variable
    of the environment no key holds (TEST_ENV, and the build's own)."""
    keys = Keys()
    crates = os.path.join(ROOT, "crates")
    problems = []
    for package_id in sorted(keys.members):
        package = keys.packages[package_id]
        home = os.path.dirname(package["manifest_path"])
        allowed = [
            os.path.dirname(keys.packages[built]["manifest_path"])
            for built in keys.packages_built([package["name"]], dev=True)
            if built in keys.members
        ]
        allowed += [os.path.join(ROOT, directory) for directory in keys.test_reads(package["name"])]
        for name in keys.files(os.path.relpath(home, ROOT)):
            if not name[0].endswith(".rs"):
                continue
            path = os.path.join(ROOT, name[0])
            with open(path, errors="replace") as file:
                text = file.read()
            for variable in env_reads(text):
                if not (TEST_ENV.match(variable) or size_key.ENV.match(variable)):
                    problems.append(f"{name[0]}: reads ${variable}, which no key holds: add it to TEST_ENV")
            for match in READS.finditer(text):
                said = next(group for group in match.groups() if group)
                base = home if match.group(3) or match.group(4) else os.path.dirname(path)
                target = os.path.normpath(os.path.join(base, said.lstrip("/") if match.group(4) else said))
                if os.path.commonpath([target, crates]) != crates and target != os.path.dirname(crates) and not crates.startswith(target + os.sep):
                    continue  # outside the crates: in every test key
                if any(os.path.commonpath([target, where]) == where for where in allowed):
                    continue
                # The root itself: a walk of the crates, which `test-reads = ["crates"]` holds.
                if target == ROOT and "crates" in keys.test_reads(package["name"]):
                    continue
                problems.append(f"{name[0]}: {said!r} is {os.path.relpath(target, ROOT) or '.'}, which its key does not hold")
    if problems:
        print("a package reads what its tests' key does not hold; add it to its manifest's", file=sys.stderr)
        print("[package.metadata.orion] test-reads, or build what it reads:", file=sys.stderr)
        print("\n".join(problems), file=sys.stderr)
        return 1
    print("every package's tests read only what their key holds")
    return 0


def depinfo(state, fresh):
    """Fails if a test binary that ran was built from a file its package's key does not hold:
    every file in rustc's dep-info for it (BINARY.d, beside it) is in a crate its tests build,
    outside the crates, in what it says its tests read, or outside the repository (the
    registry's and the toolchain's, which Cargo.lock and the toolchain in the key pin)."""
    keys = Keys()
    with open(fresh) as file:
        suites = json.load(file)["rust-suites"]
    ran = {name for name, _, how in read_state(state) if how == "run"}
    crates = os.path.join(ROOT, "crates") + os.sep
    problems, read = [], 0
    for suite in suites.values():
        name = suite["package-name"]
        if name not in ran:
            continue
        allowed = [
            os.path.dirname(keys.packages[built]["manifest_path"]) + os.sep
            for built in keys.packages_built([name], dev=True)
            if built in keys.members
        ]
        allowed += [os.path.join(ROOT, directory) + os.sep for directory in keys.test_reads(name)]
        binary = suite["binary-path"]
        base = os.path.join(os.path.dirname(binary), os.path.basename(binary).split(".")[0] + ".d")
        try:
            with open(base) as file:
                text = file.read()
        except OSError:
            problems.append(f"{name}: no dep-info at {base}")
            continue
        read += 1
        for line in text.splitlines():
            if ":" not in line or line.startswith(" "):
                continue
            path = os.path.realpath(line.split(":", 1)[0].replace("\\ ", " "))
            if not path.startswith(crates):
                continue  # outside the crates: in every key, or not the repository's
            if not any(path.startswith(where) for where in allowed):
                problems.append(f"{name}: built from {os.path.relpath(path, ROOT)}, which its key does not hold")
    if problems:
        print("a test binary was built from what its key does not hold; declare it in its", file=sys.stderr)
        print("manifest's [package.metadata.orion] test-reads:", file=sys.stderr)
        print("\n".join(sorted(set(problems))), file=sys.stderr)
        return 1
    print(f"every test binary that ran was built from what its key holds ({read} read)")
    return 0


def manifest_dir_packages(keys):
    """The workspace packages a Rust source of which names a file by CARGO_MANIFEST_DIR at run
    time (Keys.names_own_sources)."""
    return sorted(keys.packages[i]["name"] for i in keys.members if keys.names_own_sources(keys.packages[i]["name"]))


def plan_self_test():
    """binary-plan end to end, in a copy of the tree that self_test made (ROOT): planted cargo
    artifacts and test state, records in the copy's own git directory, and what runs again
    after each change. Prints one line per case, then `plan self-test passed` or the failures."""
    import contextlib
    import io
    import tempfile

    work = tempfile.mkdtemp(prefix="orion-plan.")
    failures = []
    try:
        keys = Keys()
        leaf, other = "orion-device-probe", "orion-ctl"
        builds_leaf = [keys.packages[i]["name"] for i in keys.members
                       if keys.by_name[leaf] in keys.packages_built([keys.packages[i]["name"]], dev=True)
                       and keys.packages[i]["name"] != leaf]
        if builds_leaf:
            sys.exit(f"plan self-test: {leaf} is built by {builds_leaf}: pick a package nothing builds")
        six = manifest_dir_packages(keys)
        if not six:
            sys.exit("plan self-test: no package mentions CARGO_MANIFEST_DIR: plant one")
        # A package whose build makes no test executable (a library with no tests of its own).
        empty = "orion-msg-topics"
        # And one the build made nothing of, in the artifacts: not keyed by binaries it may have.
        unbuilt = "orion-msg-peers"
        for one in (empty, unbuilt):
            if not keys.binary_keyable(one):
                sys.exit(f"plan self-test: {one} is not keyed by its binaries: pick another with no tests")
        # Each package's executables: a test binary, and for the leaf a binary of its own its
        # tests run (named to sort after the test, so a key of the first alone would miss it).
        exes = {}
        for package in [leaf, other] + six:
            directory = os.path.join(work, "exe", package)
            os.makedirs(directory)
            exes[package] = [os.path.join(directory, "a-test")]
            shutil.copyfile(shutil.which("true"), exes[package][0])
        exes[leaf].append(os.path.join(work, "exe", leaf, "b-bin"))
        shutil.copyfile(shutil.which("true"), exes[leaf][1])
        artifacts = os.path.join(work, "artifacts")
        with open(artifacts, "w") as file:
            file.write("not json: cargo's other output\n")
            for package, paths in exes.items():
                package_id = keys.by_name[package]
                file.write(json.dumps({"reason": "compiler-artifact", "package_id": package_id, "executable": None}) + "\n")
                for path in paths:
                    file.write(json.dumps({"reason": "compiler-artifact", "package_id": package_id, "executable": path}) + "\n")
            file.write(json.dumps({"reason": "compiler-artifact", "package_id": keys.by_name[empty], "executable": None}) + "\n")
        state = os.path.join(work, "state")

        def plan(source="source"):
            with open(state, "w") as file:
                for package in [leaf, other, empty, unbuilt] + six:
                    file.write(f"{package}\t{source}-{package}\trun\n")
            with contextlib.redirect_stdout(io.StringIO()):
                binary_plan(state, artifacts)
            keyed = {name for name, _, _ in read_state(state + ".bin")}
            return {name: how for name, _, how in read_state(state)}, keyed

        def expect(label, runs, also=lambda got, keyed: None, source="source"):
            got, keyed = plan(source)
            for package in [leaf, other] + six:
                want = "run" if package in runs or package in six else "reused"
                if got[package] != want:
                    failures.append(f"{label}: {package} {got[package]}, not {want}")
            for package in six:
                if package in keyed:
                    failures.append(f"{label}: {package} mentions CARGO_MANIFEST_DIR, and was keyed by its binaries")
            also(got, keyed)
            if not any(f.startswith(label + ":") for f in failures):
                print(f"    plan: {label}: {', '.join(sorted(p for p in (leaf, other) if p in runs)) or 'nothing'} ran")

        def record_all():
            for name, _, _ in read_state(state + ".bin"):
                record(state + ".bin", name)

        # What the test filters' step does after the tests: the tests of those that ran, as
        # nextest lists them, kept for when they are reused.
        fresh = os.path.join(work, "fresh.json")
        listed = os.path.join(work, "listed.json")

        def suites_of(packages):
            return {f"{p}::all": {"package-name": p, "binary-id": f"{p}::all"} for p in packages}

        asked = []

        def lister(packages):
            asked.append(sorted(packages))
            return suites_of(packages)

        def list_after(ran):
            asked.clear()
            with open(fresh, "w") as file:
                json.dump({"rust-suites": suites_of(ran)}, file)
            with contextlib.redirect_stdout(io.StringIO()):
                listing(state, fresh, listed, lister)
            with open(listed) as file:
                return {suite["package-name"] for suite in json.load(file)["rust-suites"].values()}

        expect("nothing passed before", {leaf, other})
        list_after([leaf, other, empty] + six)
        record_all()
        expect("the same binaries, passed before", set())
        # No test executable: keyed over none, so it passed before and is reused, its tests
        # (none) not run again.
        got, keyed = plan()
        if got[empty] != "reused" or empty not in keyed:
            failures.append(f"a package with no test executable, passed before: {got[empty]}, keyed by its binaries: {empty in keyed}")
        else:
            print(f"    plan: no test executable, passed before: {empty} reused")
        if got[unbuilt] != "run" or unbuilt in keyed:
            failures.append(f"a package the build made nothing of: {got[unbuilt]}, keyed by its binaries: {unbuilt in keyed}")
        else:
            print(f"    plan: nothing built of it, in the artifacts: {unbuilt} ran")
        # A change that moves the source key and leaves the binaries (a comment): those reused
        # by their binaries alone never ran on this source key, and still have their tests listed.
        expect("the same binaries, the source key moved", set(), source="moved")
        try:
            got = list_after(six)
        except SystemExit as stop:
            failures.append(f"a package reused only by its binaries must yield a listing: {stop}")
        else:
            if {leaf, other} - got:
                failures.append(f"a package reused only by its binaries must yield a listing: {sorted({leaf, other} - got)} missing")
            elif asked:
                failures.append(f"reused by binaries with a listing kept under them, and listed again: {asked}")
            else:
                print("    plan: reused only by their binaries, still listed: " + ", ".join(sorted((leaf, other))))
        # Reused by their binaries, then by their source key with no build to key the binaries
        # (the next gate, nothing changed): the listing was kept under the source key too, and
        # nothing is built alone to list it.
        kept = os.path.join(records(), "tests-list")
        for one in (state, state + ".bin"):
            shutil.copyfile(one, one + ".before")
        with open(state, "w") as file:
            for package in (leaf, other):
                file.write(f"{package}\tmoved-{package}\treused\n")
        open(state + ".bin", "w").close()
        got = list_after([])
        if asked or {leaf, other} - got:
            failures.append(f"reused by its source key after by its binaries: listed alone {asked}, missing {sorted({leaf, other} - got)}")
        else:
            print("    plan: reused by binaries, then by source key: listed from what was kept")
        for one in (state, state + ".bin"):
            os.replace(one + ".before", one)
        # Passed before on its inputs with no listing kept (a gate stopped after the tests,
        # before their listing): it runs, in the tests' build, and is not built alone to list.
        inputs_key = keys.key("tests", leaf)
        passed = record_path("tests", inputs_key)
        os.makedirs(os.path.dirname(passed), exist_ok=True)
        with open(passed, "w") as file:
            file.write(f"{FORMAT} {scripts_hash()}\n")
        planned = os.path.join(work, "planned")

        def planned_how():
            with contextlib.redirect_stdout(io.StringIO()):
                globals()["plan"]("tests", planned, [leaf])
            return read_state(planned)[0][2]

        if os.path.exists(os.path.join(kept, inputs_key)):
            os.remove(os.path.join(kept, inputs_key))
        unkept = planned_how()
        keep_one(kept, inputs_key, {})
        listed_then = planned_how()
        os.remove(passed)
        os.remove(os.path.join(kept, inputs_key))
        if (unkept, listed_then) != ("run", "reused"):
            failures.append(f"passed on its inputs: with no listing kept it was {unkept} (run wanted); with one, {listed_then} (reused wanted)")
        else:
            print(f"    plan: passed on its inputs with no listing kept: {leaf} runs")
        # Neither key with a listing kept (records lost): listed now, never skipped.
        binary_keys = {name: key for name, key, _ in read_state(state + ".bin")}
        for one in (binary_keys[leaf], f"moved-{leaf}", f"source-{leaf}"):
            if os.path.exists(os.path.join(kept, one)):
                os.remove(os.path.join(kept, one))
        got = list_after(six)
        if asked != [[leaf]] or leaf not in got:
            failures.append(f"reused with no listing kept: asked {asked}, listed {leaf}: {leaf in got}")
        elif not os.path.exists(os.path.join(kept, binary_keys[leaf])):
            failures.append("a listing made now was not kept under the binary key")
        else:
            print(f"    plan: reused with no listing kept, listed now: {leaf}")
        fixture = os.path.join(ROOT, os.path.relpath(os.path.dirname(keys.packages[keys.by_name[leaf]]["manifest_path"]), ROOT), "tests", "planted-fixture.txt")
        made = not os.path.isdir(os.path.dirname(fixture))
        os.makedirs(os.path.dirname(fixture), exist_ok=True)
        with open(fixture, "w") as file:
            file.write("a fixture its tests read\n")
        try:
            expect(f"a fixture of {leaf}, which nothing else builds", {leaf})
        finally:
            os.remove(fixture)
            if made:
                os.rmdir(os.path.dirname(fixture))
        expect("the fixture taken away again", set())
        shutil.copyfile(shutil.which("false"), exes[leaf][1])
        try:
            expect(f"only the code of a binary {leaf}'s tests run", {leaf})
        finally:
            shutil.copyfile(shutil.which("true"), exes[leaf][1])
        os.environ["ORION_PLANTED"] = "changed"
        try:
            expect("a value of the environment the tests read", {leaf, other})
        finally:
            del os.environ["ORION_PLANTED"]
        os.environ["CI"] = "1"
        try:
            expect("on CI, where a lane runs in full", {leaf, other})
        finally:
            del os.environ["CI"]
        planted = os.path.join(ROOT, "crates/client/ctl/tests/all.rs")
        with open(planted) as file:
            before = file.read()
        # A new file, not through a hard link the self-test's other copies share.
        os.remove(planted)
        with open(planted, "w") as file:
            file.write(before + '\nconst _PLANTED: &str = env!("CARGO_MANIFEST_DIR");\n')
        try:
            expect(f"a seventh package, {other}, made to mention CARGO_MANIFEST_DIR", {other},
                   lambda got, keyed: other in keyed and failures.append(
                       f"{other} mentions CARGO_MANIFEST_DIR, and was keyed by its binaries"))
        finally:
            os.remove(planted)
            with open(planted, "w") as file:
                file.write(before)
        # A test binary that is not ELF: keyed by all of its bytes, so one byte changed runs it.
        with open(exes[leaf][0], "w") as file:
            file.write("#!/bin/sh\nexit 0\n")
        if load_elf_key().alloc_key(open(exes[leaf][0], "rb").read()) != "file-" + hashlib.sha256(b"#!/bin/sh\nexit 0\n").hexdigest():
            failures.append("a test binary not ELF was not keyed by all of its content")
        expect("a test binary that is not ELF, new", {leaf})
        record_all()
        expect("that binary, passed before", set())
        with open(exes[leaf][0], "w") as file:
            file.write("#!/bin/sh\nexit 1\n")
        expect("that binary, one byte changed", {leaf})
        print(f"    plan: on the source key alone: {', '.join(six)}")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    if failures:
        print("plan self-test FAILED:", *failures, sep="\n  ")
        return 1
    print("plan self-test passed")
    return 0


_SELF_TEST_JOBS = []


def _self_test_job(number):
    """One of the self-test's cases, in a worker forked from it."""
    return _SELF_TEST_JOBS[number]()


def explain_binary(package, executables):
    """PACKAGE's tests' key by EXECUTABLES, or why it has none."""
    keys = Keys()
    if not keys.binary_keyable(package):
        return "not keyed by its binaries"
    return "key " + digest(json.dumps(keys.test_binary_inputs(package, executables)).encode())


def self_test():
    """Each kind of input a test's key holds, changed in a copy of this tree: the key moves; a
    note, or a crate the package does not build, leaves it where it was. Each case has a copy of
    its own (hard links: a file a case changes is written anew, never through the link), and
    every case runs in this process, ROOT set to its copy: a process for each cost more in
    starting than in keying, and on CI's 4 cores 33 at once went past the CPU bound."""
    import tempfile

    global ROOT
    home = ROOT
    work = tempfile.mkdtemp(prefix="orion-keys.")
    copy = os.path.join(work, "tree")
    environ = dict(os.environ)
    failures = []
    try:
        listed = subprocess.run(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
            cwd=ROOT, capture_output=True, check=True,
        ).stdout.split(b"\0")
        for name in (n.decode() for n in listed if n):
            if os.path.isfile(os.path.join(ROOT, name)):
                os.makedirs(os.path.dirname(os.path.join(copy, name)), exist_ok=True)
                shutil.copy2(os.path.join(ROOT, name), os.path.join(copy, name))
        subprocess.run(["git", "init", "-q"], cwd=copy, check=True)
        shims = os.path.join(work, "bin")
        os.makedirs(shims)
        # Cargo homes (scripts/cargo-home.sh): one, a copy of it at another path, and one whose
        # config is another.
        homes = {}
        for tag, config in (("one", "[net]\noffline = true\n"), ("copy", "[net]\noffline = true\n"),
                            ("changed", "[net]\noffline = true\n[build]\nrustflags = [\"-Cdebuginfo=0\"]\n")):
            homes[tag] = os.path.join(work, f"cargo-home-{tag}")
            os.makedirs(homes[tag])
            with open(os.path.join(homes[tag], "config.toml"), "w") as file:
                file.write(config)
        for name in [n for n in os.environ if n == "CI" or n.startswith("GATE_")]:
            del os.environ[name]
        # One target for every listing: the copy's own would be made, empty, for each.
        os.environ["CARGO_TARGET_DIR"] = os.path.join(work, "target")
        # One listing for every case that leaves the manifests, the lockfile and the toolchain
        # file as they are; a case that changes one lists its own tree.
        listing = subprocess.run(
            ["cargo", "metadata", "--locked", "--format-version", "1"],
            cwd=copy, capture_output=True, text=True, check=True,
        ).stdout
        metadata = os.path.join(work, "metadata.json")
        with open(metadata, "w") as file:
            file.write(listing.replace(copy, "@ROOT@"))
        own_listing = re.compile(r"(^|/)(Cargo\.toml|Cargo\.lock|rust-toolchain\.toml)$")
        def in_copy(number, run, change=None, extra=None):
            """RUN() with ROOT a copy of the tree of its own, CHANGE made to it first, and the
            variables EXTRA set; all put back after."""
            global ROOT
            root = os.path.join(work, f"case-{number}")
            subprocess.run(["cp", "-al", copy, root], check=True)
            if change:
                change(root)
            before = dict(os.environ)
            os.environ.update(extra or {})
            if not (change and own_listing.search(change.name)):
                os.environ["LANE_REUSE_METADATA"] = metadata
            ROOT = root
            try:
                return run()
            finally:
                ROOT = home
                os.environ.clear()
                os.environ.update(before)

        def written(root, name, text):
            # A new file, not the hard-linked one: the other copies keep theirs.
            path = os.path.join(root, name)
            os.remove(path)
            with open(path, "w") as file:
                file.write(text)

        def touch(name, text="\n// changed by the keys' self-test\n"):
            def change(root):
                with open(os.path.join(root, name)) as file:
                    written(root, name, file.read() + text)
            change.name = name
            return change

        def both(*changes):
            def change(root):
                for one in changes:
                    one(root)
            change.name = next((one.name for one in changes if own_listing.search(one.name)), changes[0].name)
            return change

        def replace(name, old, new):
            def change(root):
                with open(os.path.join(root, name)) as file:
                    before = file.read()
                assert old in before, f"{name} lacks {old!r}"
                written(root, name, before.replace(old, new, 1))
            change.name = name
            return change

        keys = Keys()
        built = {
            os.path.relpath(os.path.dirname(keys.packages[i]["manifest_path"]), ROOT)
            for i in keys.packages_built(["orion-ctl"], dev=True) if i in keys.members
        }
        apart = sorted(
            os.path.relpath(os.path.dirname(keys.packages[i]["manifest_path"]), ROOT)
            for i in keys.members
        )
        apart = next(d for d in apart if d not in built)
        lock = re.search(r'name = "zeroize"\nversion = "[^"]+"\nsource = "[^"]+"\nchecksum = "([0-9a-f]+)"', open(os.path.join(copy, "Cargo.lock")).read())
        with open(os.path.join(shims, "ssh"), "w") as file:
            file.write("#!/bin/sh\nexit 0\n")
        os.chmod(os.path.join(shims, "ssh"), 0o755)
        # Two binaries of one name, other bytes: the key must move by what is in them, not the name.
        one, other = os.path.join(work, "one", "tests"), os.path.join(work, "other", "tests")
        for path, source in ((one, "true"), (other, "false")):
            os.makedirs(os.path.dirname(path))
            shutil.copyfile(shutil.which(source), path)
        key = lambda item: (lambda: Keys().key("tests", item))
        binary = lambda package, executable: (lambda: explain_binary(package, [executable]))

        def plan():
            import contextlib
            import io

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                status = plan_self_test()
            return status, out.getvalue()

        # Every case: (tag, what it computes, its change, its variables). Run below, then judged.
        jobs = [("base", key("orion-ctl"), None, None),
                # The same inputs in another copy, elsewhere: one key, wherever the tree is.
                ("base elsewhere", key("orion-ctl"), None, None)]
        cases = [
            ("a file of the crate itself", True, touch("crates/client/ctl/src/lib.rs"), None),
            ("a file of a crate it builds", True, touch("crates/client/orion/src/lib.rs"), None),
            ("a file of a crate only its tests build", True, touch("crates/testing/stubs/src/lib.rs"), None),
            # orion-ctl's sources name no path outside its crates: a page changed is not its.
            ("a file outside the crates, which it never reaches", False, touch("web/video-example/video.js"), None),
            ("the tests' own settings", True, touch(".config/nextest.toml", "\n# changed\n"), None),
            ("the gate", True, touch("scripts/gate.sh", "\n# changed\n"), None),
            ("the root manifest", True, touch("Cargo.toml", "\n# changed\n"), None),
            ("the toolchain file", True, touch("rust-toolchain.toml", "\n# changed\n"), None),
            # Its entry in the lockfile as written: a line added to it, which cargo reads past.
            ("a locked dependency it builds", lock is not None,
             lock and replace("Cargo.lock", lock.group(0), lock.group(0) + "\n# changed"), None),
            ("the build's environment", True, None, {"RUSTFLAGS": "-Cdebuginfo=0"}),
            ("the environment a test reads", True, None, {"NAMESPACE_TESTS": "changed"}),
            ("a program a test starts", True, None, {"PATH": shims + os.pathsep + os.environ.get("PATH", "")}),
            # Cargo's jobserver (GATE_LANE_SCHEDULE=shared-jobs): how many jobs at once, never what
            # is built; its FIFO's path is new in every gate.
            ("cargo's jobserver", False, None, {"CARGO_MAKEFLAGS": "-j4 --jobserver-auth=fifo:/tmp/planted-jobserver"}),
            ("a note", False, touch("docs/design.md", "\nchanged\n"), None),
            (f"a crate it does not build ({apart})", False, touch(os.path.join(apart, "Cargo.toml"), "\n# changed\n"), None),
        ]
        jobs += [(label, key("orion-ctl"), change, extra) for label, _, change, extra in cases]
        # One job, the three keys in turn (each home's own CARGO_HOME), as a gate in a new
        # process takes each.
        def cargo_homes():
            said = {}
            for tag, path in homes.items():
                os.environ["CARGO_HOME"] = path
                said[tag] = key("orion-ctl")()
            return said
        jobs += [("cargo homes", cargo_homes, None, None)]
        # A package that reads outside the crates only what it declares (the browser tests load
        # web/): what it declares is in its key, and nothing else outside the crates. An outside
        # read it does not declare: every file outside the crates again.
        web_rs = "crates/testing/web-tests/tests/client.rs"
        undeclared = touch(web_rs, '\nfn _planted() { let _ = std::fs::read("../../../scripts/gate.sh"); }\n')
        elsewhere = touch("examples/mcu-template/src/lib.rs")
        jobs += [("web base", key("orion-web-tests"), None, None),
                 ("web", key("orion-web-tests"), touch("web/video-example/video.js"), None),
                 ("web elsewhere", key("orion-web-tests"), elsewhere, None),
                 ("web undeclared base", key("orion-web-tests"), undeclared, None),
                 ("web undeclared", key("orion-web-tests"), both(undeclared, elsewhere), None),
                 ("web binary base", binary("orion-web-tests", one), None, None),
                 ("web binary", binary("orion-web-tests", one), touch("web/video-example/video.js"), None),
                 # Built output the tests read (the web client's bundle), as any file there.
                 ("web built", binary("orion-web-tests", one), touch("web/client/dist/orion.js"), None)]
        # The browser it starts, as a gate in a new process sees it: a launcher script on PATH (the
        # same PATH, which is in the key) handing off to a browser updated in place behind it, and
        # then another launcher there. One job, in order: the three keys.
        browser = os.path.join(work, "browser")
        os.makedirs(browser)
        def plant(name, text):
            path = os.path.join(browser, name)
            with open(path + ".new", "w") as file:
                file.write(text)
            os.chmod(path + ".new", 0o755)
            os.replace(path + ".new", path)
        def browsers():
            keyed = binary("orion-web-tests", one)
            said = []
            for name, text in ((None, None),
                               ("installed", "#!/bin/sh\necho Planted Firefox 2\n"),
                               ("firefox", '#!/bin/sh\nexec "$(dirname "$0")/installed" "$@" # another\n')):
                if name:
                    plant(name, text)
                _PROGRAM_VERSIONS.clear()
                said.append(keyed())
            return said
        plant("firefox", '#!/bin/sh\nexec "$(dirname "$0")/installed" "$@"\n')
        plant("installed", "#!/bin/sh\necho Planted Firefox 1\n")
        jobs += [("browsers", browsers, None, {"PATH": browser + os.pathsep + os.environ.get("PATH", "")})]
        # What a package says its tests read: any crate, for one that reads them all.
        jobs += [("stubs base", key("orion-stubs"), None, None),
                 ("stubs", key("orion-stubs"), touch(os.path.join(apart, "Cargo.toml"), "\n# changed\n"), None)]
        # By its binaries (binary-plan): what it runs, and the files it reads when it runs.
        binary_cases = [
            ("by its binaries: a Rust source of the crate itself", False, touch("crates/client/ctl/src/lib.rs"), one),
            ("by its binaries: a Rust source of a crate it builds", False, touch("crates/client/orion/src/lib.rs"), one),
            ("by its binaries: another binary of the same name", True, None, other),
            ("by its binaries: a manifest of a crate it builds", True,
             touch("crates/client/orion/Cargo.toml", "\n# changed\n"), one),
            ("by its binaries: the tests' own settings", True, touch(".config/nextest.toml", "\n# changed\n"), one),
            ("by its binaries: a note", False, touch("docs/design.md", "\nchanged\n"), one),
        ]
        jobs += [("binary base", binary("orion-ctl", one), None, None)]
        jobs += [(label, binary("orion-ctl", executable), change, None) for label, _, change, executable in binary_cases]
        # Every crate that reads a file by CARGO_MANIFEST_DIR today also reaches outside, so that
        # check is planted: in a crate that is otherwise keyed so.
        tests_rs = "crates/client/ctl/tests/all.rs"
        unkeyed = [
            ("orion-web-tests", "reads outside the crates what it does not declare", undeclared),
            # `..` to a path, not a test of a string: no exemption.
            ("orion-web-tests", "hands `..` to a path",
             touch(web_rs, '\nfn _planted() -> bool { std::path::Path::new("..").exists() }\n')),
            ("orion-web-tests", "joins CARGO_MANIFEST_DIR to what it does not declare",
             touch(web_rs, '\nfn _planted() -> std::path::PathBuf { std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/client.rs") }\n')),
            ("orion-ctl", "reads a file outside the crates that another package declares",
             touch(tests_rs, '\nfn _planted() { let _ = std::fs::read("../../../web/video-example/index.html"); }\n')),
            ("orion-ctl", "reads a file by CARGO_MANIFEST_DIR",
             touch(tests_rs, '\nconst _PLANTED: &str = env!("CARGO_MANIFEST_DIR");\n')),
            # A module by #[path] from outside the crates: no key holds it, nor does the
            # dep-info check look there.
            ("orion-ctl", "has a module by #[path] from outside the crates",
             touch(tests_rs, '\n#[path = "../../../../scripts/planted.rs"]\nmod planted;\n')),
            # The same path as a module below, read at run time: not a module.
            ("orion-ctl", "reads a file in the crates by a path that walks up",
             touch(tests_rs, '\nfn _planted() { let _ = std::fs::read("../../../comm/broker/tests/common/mod.rs"); }\n')),
            # A path outside the crates after a raw string with a quote in it: every string
            # read as the compiler reads them, so none is paired with the wrong quote.
            ("orion-ctl", "names a path outside the crates after a raw string with a quote in it",
             touch(tests_rs, '\nconst _PAGE: &str = r#"one " quote"#;\nfn _planted() { let _ = std::fs::read("../../../scripts/gate.sh"); }\n')),
            # Its own path handed to another program, or a file found beside it: not itself.
            ("orion-ctl", "hands its own path to another program",
             touch(tests_rs, '\nfn _planted() { let _ = std::process::Command::new("unshare").arg(std::env::current_exe().expect("this test")); }\n')),
            ("orion-ctl", "finds a file beside its own binary",
             touch(tests_rs, '\nfn _planted() { let _ = std::env::current_exe().map(|exe| exe.with_file_name("helper")); }\n')),
        ]
        jobs += [(f"unkeyed {number}", binary(package, one), change, None) for number, (package, _, change) in enumerate(unkeyed)]
        # What a package names, and still keyed by its binaries.
        keyed = [
            # It reads outside the crates only what it declares (test-reads = ["web"]).
            ("orion-web-tests", "reads outside the crates only what it declares", None),
            # A test that a path holds no `..`: no path.
            ("orion-ctl", "checks a path for `..`",
             touch(tests_rs, '\nfn _planted(path: &str) -> bool { path.contains("..") }\n')),
            # A module by #[path] from a crate: compiled in, so in its binaries, and the dep-info
            # check fails a crate its key does not hold.
            ("orion-ctl", "has a module by #[path] from a crate",
             touch(tests_rs, '\n#[path = "../../../comm/broker/tests/common/mod.rs"]\nmod planted;\n')),
            # Its own binary started again: the same bytes its key holds.
            ("orion-ctl", "starts its own binary again",
             touch(tests_rs, '\nfn _planted() { let _ = std::process::Command::new(std::env::current_exe().expect("this test")); }\n')),
        ]
        jobs += [(f"keyed {number}", binary(package, one), change, None) for number, (package, _, change) in enumerate(keyed)]
        jobs += [("plan", plan, None, None)]

        # A few workers, forked: each starts from this process, all it has read already. A
        # case each would cost more in starting than in keying (on CI's 4 cores, 33 processes
        # at once went past the CPU bound); one worker for all is slow at a high load.
        global _SELF_TEST_JOBS
        _SELF_TEST_JOBS = [(number, *job[1:]) for number, job in enumerate(jobs)]
        _SELF_TEST_JOBS = [lambda job=job: in_copy(*job) for job in _SELF_TEST_JOBS]
        import multiprocessing

        # Strings as the compiler reads them: each source, its strings.
        for source, strings in (
            ("let q = '\"'; let p = \"../x\";", ["../x"]),
            ("fn f<'a>(s: &'a str) { let p = \"../y\"; }", ["../y"]),
            ('let r = r##"a "# b"##; let p = "../z";', ['a "# b', "../z"]),
            ('let b = b"\\"q"; let p = "../w";', ['\\"q', "../w"]),
            ('/// let x = std::fs::read("../../web/a");\nfn g() {}', ["../../web/a"]),
            ('/* "../c" */ let s = "ok";', ["../c", "ok"]),
        ):
            if string_literals(source) != strings:
                failures.append(f"the strings of {source!r}: {string_literals(source)!r}, not {strings!r}")
        print("    strings as the compiler reads them: checked")
        # A program rewritten where it stands, same inode and size, is read again.
        program = os.path.join(shims, "planted-program")
        with open(program, "w") as file:
            file.write("#!/bin/sh\nexit 0\n")
        first = program_digest(program)
        with open(program, "w") as file:
            file.write("#!/bin/sh\nexit 1\n")
        later = os.stat(program).st_mtime_ns + 1_000_000_000
        os.utime(program, ns=(later, later))
        if program_digest(program) == first:
            failures.append("a program rewritten where it stands kept its digest")
        else:
            print("    a program rewritten where it stands: read again")
        os.remove(program)
        # Every program a key holds, read here once: each forked worker starts with them read. So
        # too the base's key, taken here first: each worker starts with its sources' strings and
        # the tools' versions read (string_literals, version).
        keys.programs()
        _self_test_job([job[0] for job in jobs].index("base"))
        with multiprocessing.get_context("fork").Pool(4) as pool:
            got = dict(zip((job[0] for job in jobs), pool.map(_self_test_job, range(len(jobs)), chunksize=1)))

        def check(label, moves, now, base):
            if (now != base) != moves:
                failures.append(f"{label}: the key {'did not move' if moves else 'moved'}")
            else:
                print(f"    {label}: {'moved' if moves else 'stayed'}")

        if got["base elsewhere"] != got["base"]:
            failures.append("the same inputs gave two keys")
        for label, moves, _, _ in cases:
            check(label, moves, got[label], got["base"])
        check("another copy of the Cargo home, its config the same", False,
              got["cargo homes"]["copy"], got["cargo homes"]["one"])
        check("the Cargo home's config", True, got["cargo homes"]["changed"], got["cargo homes"]["one"])
        check("a file in a directory a package declares its tests read", True, got["web"], got["web base"])
        check("a file outside the crates that a package does not declare", False, got["web elsewhere"], got["web base"])
        check("a file outside the crates, for a package with an outside read it does not declare", True,
              got["web undeclared"], got["web undeclared base"])
        check("by its binaries: a file in a directory a package declares its tests read", True,
              got["web binary"], got["web binary base"])
        check("by its binaries: built output in a directory a package declares its tests read", True,
              got["web built"], got["web binary base"])
        check("by its binaries: the browser it starts, updated behind the same launcher", True,
              got["browsers"][1], got["browsers"][0])
        check("by its binaries: another browser", True, got["browsers"][2], got["browsers"][1])
        check("a crate a package says its tests read", True, got["stubs"], got["stubs base"])
        for label, moves, _, _ in binary_cases:
            check(label, moves, got[label], got["binary base"])
        for number, (package, why, _) in enumerate(unkeyed):
            if got[f"unkeyed {number}"] != "not keyed by its binaries":
                failures.append(f"{package} {why}, and was keyed by its binaries")
            else:
                print(f"    by its binaries: {package} ({why}): not keyed so")
        for number, (package, why, _) in enumerate(keyed):
            if got[f"keyed {number}"] == "not keyed by its binaries":
                failures.append(f"{package} {why}, and was not keyed by its binaries")
            else:
                print(f"    by its binaries: {package} ({why}): keyed so")
        status, text = got["plan"]
        print(text, end="")
        if status != 0:
            failures.append("the plan self-test failed (above)")
    finally:
        ROOT = home
        os.environ.clear()
        os.environ.update(environ)
        shutil.rmtree(work, ignore_errors=True)
    if failures:
        print("keys self-test FAILED:", *failures, sep="\n  ")
        return 1
    print("keys self-test passed")
    return 0

def main(argv):
    if len(argv) >= 3 and argv[0] == "plan":
        with open(argv[2] + ".lane", "w") as file:
            file.write(argv[1] + "\n")
        return plan(argv[1], argv[2], argv[3:])
    if len(argv) >= 3 and argv[0] == "record":
        # One or more items, read from one state file.
        for item in argv[2:]:
            record(argv[1], item)
        return 0
    if len(argv) == 3 and argv[0] == "binary-plan":
        return binary_plan(argv[1], argv[2])
    if len(argv) >= 6 and argv[0] == "binary-plan-item" and argv[4] == "--":
        return binary_plan_item(argv[1], argv[2], argv[3], argv[5:])
    if len(argv) == 3 and argv[0] == "status":
        return status(argv[1], argv[2])
    if argv and argv[0] == "behind":
        for lane in argv[1:] or LANES:
            ran = last_full_run(lane)
            where = f"last full run at {ran[0][:12]}, {ran[1] / 3600:.1f} h ago" if ran else "no full run here"
            print(f"{lane}: {where}; {behind(lane) or 'may reuse'}")
        return 0
    if argv == ["own-vars"]:
        return own_vars()
    if argv == ["reads"]:
        return reads()
    if argv == ["--self-test"]:
        return self_test()
    if len(argv) == 3 and argv[0] == "depinfo":
        return depinfo(argv[1], argv[2])
    if len(argv) in (3, 4) and argv[0] == "listing":
        return listing(argv[1], argv[2] if len(argv) == 4 else "", argv[-1])
    if len(argv) >= 3 and argv[0] == "--explain-binary":
        # PACKAGE EXE...: its tests' key by those binaries, or why it has none.
        print(explain_binary(argv[1], argv[2:]))
        return 0
    if len(argv) == 3 and argv[0] == "--explain":
        keys = Keys()
        for label, value in keys.inputs(argv[1], argv[2]):
            print(f"{label}\t{value}")
        print("key", keys.key(argv[1], argv[2]))
        return 0
    print(__doc__.strip().splitlines()[2], file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
