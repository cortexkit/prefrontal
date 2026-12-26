"""Tests for the Cargo test gate's lane selection and remote runner.

On macOS, the gate sends Linux-compatible Rust library tests and real-daemon
acceptance tests to the Linux runner. Darwin-only tests, integration tests, and
a warm-up that signs and executes local test binaries stay on the Mac. The
warm-up must build exactly the binaries the local test lanes will use; building
the whole workspace for a package-scoped run used to waste time. The lane-plan
tests use a fake Cargo client to compare the binaries to warm with the tests to
run, without compiling them.

The orchestration tests run the real gate flow with each phase replaced by a
recording stub. They check that local checks, Rust tests, and real-daemon tests
overlap as intended, and that every started side reports its outcome.

Remote Rust tests pass only when the test runner summary reports at least one
test, all tests passed, no timeouts, and the remote command exits successfully.
A dropped runner connection is recovered by attaching to the same job with its
private secret file. The fake runner client tests remote requests, checkout
setup, recovery, timeouts, and error codes without invoking the real runner.
"""

import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GATE = ROOT / "scripts/rust-test-gate.sh"
SCOPE = "prefrontal-core-store"
# The agent shell (AFT) injects a command-scoped git hooks override through
# GIT_CONFIG_*; it must not reach the gate or the git calls that build fixture
# repositories.
STRIPPED = (
    "GATE_LOCAL",
    "GATE_REMOTE",
    "GATE_REMOTE_CLIENT",
    "GATE_REMOTE_CHECKOUT_ROOT",
    "GATE_REMOTE_HOST",
    "GATE_COMPANION_SIBLING",
    "GATE_COMPANION_BIN",
    "RUST_TEST_GATE_TEST_MODE",
    "RUST_TEST_GATE_CARGO_TIMEOUT_S",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_KEY_0",
    "GIT_CONFIG_VALUE_0",
)

# A representative `cargo nextest list --list-type binaries-only --message-format json`
# document for one library, with the binary path left to fill in.
NEXTEST_BINARY_LIST = {
    "rust-build-meta": {
        "target-directory": "/unused",
        "base-output-directories": ["debug"],
        "non-test-binaries": {},
        "linked-paths": [],
    },
    "rust-binaries": {
        "cortexkit-cow": {
            "binary-id": "cortexkit-cow",
            "binary-name": "cortexkit_cow",
            "package-id": "path+file:///unused/crates/cortexkit-cow#0.1.0",
            "kind": "lib",
            "binary-path": None,
            "build-platform": "target",
        }
    },
}


def clean_environment():
    return {key: value for key, value in os.environ.items() if key not in STRIPPED}


def run_gate(mode, *args, **env):
    with tempfile.TemporaryDirectory() as scratch:
        environment = clean_environment()
        environment.update(GATE_REMOTE_CLIENT="true", GATE_REMOTE_CHECKOUT_ROOT=f"{scratch}/remote",
                           GATE_REMOTE_HOST="Example Linux runner")
        environment.update(
            RUST_TEST_GATE_LOCK_ROOT=f"{scratch}/lock",
            RUST_TEST_GATE_TIMINGS_FILE=f"{scratch}/timings.jsonl",
            RUST_TEST_GATE_PHASE_STAMPS_FILE=f"{scratch}/stamps.jsonl",
            CARGO_TARGET_DIR=f"{scratch}/target",
            RUST_TEST_GATE_TEST_MODE=mode,
            **env,
        )
        return subprocess.run(
            ["bash", str(GATE), *args],
            cwd=ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=600,
        )


def executable(path, text):
    path.write_text(text)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def fake_cargo(folder, style="line"):
    """A cargo stand-in for the warm-up's `nextest list`: each call makes a new
    fake test binary and prints a binary list naming it, as one JSON line
    (style "line"), pretty-printed over many lines ("pretty"), or with no
    binaries at all ("empty")."""
    folder = Path(folder)
    document = json.loads(json.dumps(NEXTEST_BINARY_LIST))
    if style == "empty":
        document["rust-binaries"] = {}
    template = folder / "binary-list.json"
    template.write_text(json.dumps(document, indent=2 if style == "pretty" else None))
    return executable(
        folder / "cargo",
        rf"""#!/bin/sh
set -e
folder={str(folder)!r}
count=$(ls "$folder" | grep -c '^test-binary-' || true)
binary="$folder/test-binary-$count"
printf '#!/bin/sh\nexit 0\n' > "$binary"
chmod +x "$binary"
sed "s#null#\"$binary\"#" "$folder/binary-list.json"
""",
    )


def cargo_stub(folder, body):
    return executable(Path(folder) / "cargo", f"#!/bin/sh\nset -eu\n{body}\n")


class PublicAndExcludedLanes(unittest.TestCase):
    def test_without_the_overlay_gate_runs_only_public_tests_and_does_not_stamp(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            git(root, "init", "-q")
            (root / "scripts/ci").mkdir(parents=True)
            shutil.copyfile(ROOT / ".gitignore", root / ".gitignore")
            shutil.copyfile(GATE, root / "scripts/rust-test-gate.sh")
            for source in (ROOT / "scripts/ci").glob("public-test*"):
                shutil.copyfile(source, root / "scripts/ci" / source.name)
            trace = root / "cargo.log"
            cargo_stub(root, 'printf "%s\\n" "$*" >> "$GATE_FIXTURE_TRACE"')
            env = {**clean_environment(), "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                   "GATE_REMOTE": "1", "GATE_FIXTURE_TRACE": str(trace),
                   "RUST_TEST_GATE_STAMP_FILE": str(root / "last-green-head")}

            def invoke():
                return subprocess.run(["bash", "scripts/rust-test-gate.sh"], cwd=root, env=env,
                                      capture_output=True, text=True, timeout=30)

            result = invoke()
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Public selection only (no operator overlay)", result.stdout)
            self.assertIn("Skipped: sibling prebuild, sibling-dependent acceptance", result.stdout)
            phases = trace.read_text().splitlines()
            self.assertEqual(len([phase for phase in phases if phase.startswith("nextest run ")]), 1)
            self.assertTrue(any(phase.startswith("nextest run --locked --workspace --profile default --no-fail-fast --no-tests fail -E not (") for phase in phases))
            self.assertIn("test --locked --workspace --doc", phases)
            self.assertFalse((root / "last-green-head").exists())
            overlay = root / ".cortexkit/scripts/gate-overlay.sh"
            overlay.parent.mkdir(parents=True)
            overlay.write_text("GATE_LOCAL=1\nGATE_COMPANION_SIBLING=fixture-companion\n")
            result = invoke()
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Trusted daemon lane prerequisite missing", result.stdout + result.stderr)
            self.assertNotIn("Public selection only", result.stdout)
            self.assertFalse((root / "last-green-head").exists())

    def test_trusted_exclusions_require_the_exact_count_and_no_prerequisite_skip(self):
        count = int(subprocess.check_output(
            ["python3", "scripts/ci/public-tests.py", "exclusion-count"], cwd=ROOT, text=True,
        ))
        with tempfile.TemporaryDirectory() as scratch:
            for passed, skipped, expected in ((count, False, 0), (count - 1, False, 1), (count, True, 1)):
                with self.subTest(passed=passed, skipped=skipped):
                    skip_line = "echo 'A1 recorded skip: nats-server-absent'\n" if skipped else ""
                    stub = cargo_stub(scratch, f'''test "$LLMR_REQUIRE_ACCEPTANCE" = 1
case "$*" in *"-E (binary_id(="*) ;; *) exit 2 ;; esac
{skip_line}echo '     Summary [ 5.0s] {passed} tests run: {passed} passed' ''')
                    result = run_gate("excluded-nextest", str(stub))
                    self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                    if skipped:
                        self.assertIn("NATS prerequisite unavailable", result.stderr)
                    elif passed != count:
                        self.assertIn(f"expected {count} tests, got {passed}", result.stderr)


class LocalCargoTimeouts(unittest.TestCase):
    def test_a_sleeping_cargo_fails_the_metadata_probe_with_the_lock_diagnosis(self):
        with tempfile.TemporaryDirectory() as fakes:
            cargo_stub(fakes, "sleep 10")
            result = run_gate(
                "",
                PATH=f"{fakes}:{os.environ.get('PATH', '')}",
                RUST_TEST_GATE_CARGO_TIMEOUT_S="1",
            )

        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("cargo metadata probe (limit=1s", output)
        self.assertIn(
            "cargo is blocked, probably on its package-cache lock held by another cargo process",
            output,
        )
        self.assertIn("cargo processes", output)

    def test_a_local_cargo_phase_timeout_names_its_phase_and_limit(self):
        with tempfile.TemporaryDirectory() as fakes:
            cargo = cargo_stub(fakes, "sleep 10")
            result = run_gate(
                "local-cargo-phase",
                RUST_TEST_GATE_FAKE_CARGO=str(cargo),
                RUST_TEST_GATE_CARGO_TIMEOUT_S="1",
            )

        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn(
            "local cargo phase timed out: fixture local Cargo phase (limit=1s; "
            "override with RUST_TEST_GATE_CARGO_TIMEOUT_S)",
            output,
        )

    def test_a_fast_cargo_standin_passes_the_metadata_probe(self):
        with tempfile.TemporaryDirectory() as fakes:
            cargo = cargo_stub(fakes, "printf '{}\\n'")
            result = run_gate(
                "local-cargo-probe",
                RUST_TEST_GATE_FAKE_CARGO=str(cargo),
                RUST_TEST_GATE_CARGO_TIMEOUT_S="5",
            )

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


class CortexkitLayout(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.folder = Path(self.scratch.name)
        self.repo = self.folder / "prefrontal"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy2(GATE, self.repo / "scripts/rust-test-gate.sh")
        shutil.copy2(ROOT / ".gitignore", self.repo / ".gitignore")
        for path in (
            ".cortexkit/WORKER.md",
            ".cortexkit/prefrontal.jsonc",
            ".cortexkit/striatum.jsonc",
            ".cortexkit/release-notes/control.md",
            ".agents/skills/control/SKILL.md",
            ".cortexkit/rules/control.md",
        ):
            self.write(path, "fixture\n")
        git(self.repo, "init", "-q")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-q", "--no-verify", "-m", "layout fixture")

    def write(self, path, text):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)

    def run_check(self, **env):
        environment = clean_environment()
        environment.update(
            RUST_TEST_GATE_LOCK_ROOT=f"{self.folder}/lock",
            RUST_TEST_GATE_TIMINGS_FILE=f"{self.folder}/timings.jsonl",
            RUST_TEST_GATE_PHASE_STAMPS_FILE=f"{self.folder}/stamps.jsonl",
            CARGO_TARGET_DIR=f"{self.folder}/target",
            RUST_TEST_GATE_TEST_MODE="cortexkit-layout",
            **env,
        )
        return subprocess.run(
            ["bash", str(self.repo / "scripts/rust-test-gate.sh")],
            cwd=self.repo,
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
        )

    def install_git_stub(self, source):
        bin_dir = self.folder / "bin"
        bin_dir.mkdir(exist_ok=True)
        real_git = shutil.which("git")
        if real_git is None:
            raise RuntimeError("git executable is not available")
        executable(
            bin_dir / "git",
            source + f"\nexec {shlex.quote(real_git)} \"$@\"\n",
        )
        return f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"

    def test_allowlisted_paths_and_ignore_controls_pass(self):
        result = self.run_check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_bang_unignored_private_file_is_refused(self):
        with (self.repo / ".gitignore").open("a") as ignore:
            ignore.write("\n!.cortexkit/prefrontal/\n")
        path = ".cortexkit/prefrontal/private.md"
        self.write(path, "private\n")
        git(self.repo, "add", ".gitignore", path)
        ignored = subprocess.run(
            ["git", "-C", str(self.repo), "check-ignore", "-q", "--no-index", path],
            env=clean_environment(),
        )
        self.assertEqual(ignored.returncode, 1, "the fixture must be tracked but not ignored")

        result = self.run_check()

        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(path, result.stderr)
        self.assertIn("outside release-notes/", result.stderr)

    def test_cortexkit_git_listing_failure_fails_closed(self):
        path = self.install_git_stub('''#!/bin/sh
if [ "$#" -eq 3 ] && [ "$1" = "ls-files" ] && [ "$2" = "--" ] && [ "$3" = ".cortexkit" ]; then
  exit 2
fi''')
        result = self.run_check(PATH=path)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("could not list tracked files under .cortexkit", result.stderr)

    def test_reports_and_plans_keep_the_ignored_tracked_check(self):
        path = self.install_git_stub('''#!/bin/sh
if [ "$#" -eq 6 ] && [ "$1" = "ls-files" ] && [ "$2" = "-ci" ] \\
  && [ "$3" = "--exclude-standard" ] && [ "$4" = "--" ] \\
  && [ "$5" = "reports" ] && [ "$6" = "plans" ]; then
  printf '%s' "${RUST_TEST_GATE_FIXTURE_GIT_OUTPUT:-}"
  exit "${RUST_TEST_GATE_FIXTURE_GIT_STATUS:-0}"
fi''')
        for private_path in ("reports/private-investigation.md", "plans/private-design.md"):
            with self.subTest(path=private_path):
                result = self.run_check(
                    PATH=path,
                    RUST_TEST_GATE_FIXTURE_GIT_OUTPUT=f"{private_path}\n",
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(private_path, result.stderr)

        result = self.run_check(PATH=path, RUST_TEST_GATE_FIXTURE_GIT_STATUS="2")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("could not inspect ignored tracked private files", result.stderr)


def plan(scope=SCOPE, style="line", **env):
    with tempfile.TemporaryDirectory() as fakes:
        cargo = fake_cargo(fakes, style)
        result = run_gate(
            "lane-plan", "--scope", scope, RUST_TEST_GATE_FAKE_CARGO=str(cargo), **env
        )
    if result.returncode != 0:
        raise AssertionError(f"lane-plan failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout


def selections(output, pattern):
    return [
        (match.group(1), match.group(2))
        for match in re.finditer(pattern, output, re.MULTILINE)
    ]


def local_lanes(output):
    return selections(output, r"^local lane \[([^]]+)\]: cargo nextest run (.*)$")


def warm_builds(output):
    return selections(
        output,
        r"^ +warm-up build \[([^]]+)\]: cargo nextest list --list-type binaries-only --message-format json (.*)$",
    )


class RemotePlan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.output = plan(GATE_REMOTE="1")

    def test_warm_up_builds_exactly_the_local_lanes(self):
        lanes = local_lanes(self.output)
        self.assertTrue(lanes, self.output)
        self.assertEqual(warm_builds(self.output), lanes)
        for _, selection in warm_builds(self.output):
            self.assertNotIn("--workspace", selection)

    def test_warm_up_signs_and_warms_a_binary_from_every_lane(self):
        lanes = [label for label, _ in local_lanes(self.output)]
        per_lane = selections(self.output, r"^ +warm-up lane \[([^]]+)\]: (\d+) test binaries$")
        self.assertEqual([label for label, _ in per_lane], lanes, self.output)
        self.assertTrue(all(count == "1" for _, count in per_lane), per_lane)
        candidates = re.search(r"macOS warm candidates=(\d+) ", self.output)
        self.assertIsNotNone(candidates, self.output)
        self.assertEqual(int(candidates.group(1)), len(lanes))

    def test_library_lane_runs_remotely_and_only_darwin_tests_stay(self):
        remote = selections(self.output, r"^remote lane \[([^]]+)\]: cargo nextest run (.*)$")
        self.assertEqual(len(remote), 2, self.output)
        self.assertIn("-p prefrontal-core-module", remote[0][1])
        self.assertIn("--lib", remote[0][1].split())
        labels = [label for label, _ in local_lanes(self.output)]
        self.assertNotIn("library tests", labels)
        self.assertIn("Darwin-only library tests", labels)

    def test_each_darwin_rule_finds_its_known_test(self):
        rows = {}
        for line in self.output.splitlines():
            if line.startswith("darwin-only test: "):
                package, name, reasons, _ = line[len("darwin-only test: "):].split("\t")
                rows[name] = (package, reasons.split(","))
        expected = {
            # A test in a module whose `mod` declaration is macOS-only.
            "native_paths_match_self_and_reject_dead_pids_and_pipes": ("prefrontal-ground", "macos-module"),
            # A test carrying #[cfg(target_os = "macos")].
            "hydration_macos_clone_falls_back_only_for_unsupported_or_cross_device": ("prefrontal-ground", "macos-cfg"),
            # A test that branches on cfg!(target_os = "macos").
            "hydration_cow_file_matches_bytes_and_preserves_readonly_mode": ("prefrontal-ground", "macos-branch"),
            # A test of macOS dynamic-loader handling that names no cfg.
            "direct_launcher_repairs_dyld_path_and_preserves_compiler_arguments": ("prefrontal-ground", "macos-facility"),
        }
        filter_line = next(
            line for line in self.output.splitlines() if line.startswith("darwin filter: ")
        )
        for name, (package, reason) in expected.items():
            with self.subTest(name=name):
                self.assertIn(name, rows)
                self.assertEqual(rows[name][0], package)
                self.assertIn(reason, rows[name][1])
                self.assertIn(f"test(/(^|::){name}$/)", filter_line)


class LocalPlan(unittest.TestCase):
    def test_gate_local_runs_every_lane_here_and_warms_exactly_them(self):
        output = plan(GATE_LOCAL="1")
        self.assertNotIn("remote lane", output)
        lanes = local_lanes(output)
        self.assertIn("library tests", [label for label, _ in lanes])
        self.assertEqual(warm_builds(output), lanes)


class WarmUpBinaryList(unittest.TestCase):
    def run_plan(self, style):
        with tempfile.TemporaryDirectory() as fakes:
            cargo = fake_cargo(fakes, style)
            return run_gate(
                "lane-plan",
                "--scope",
                SCOPE,
                GATE_REMOTE="1",
                RUST_TEST_GATE_FAKE_CARGO=str(cargo),
            )

    def test_an_empty_binary_list_fails_the_warm_up(self):
        result = self.run_plan("empty")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("named no test binaries", result.stderr)
        self.assertNotIn("macOS warm candidates=", result.stdout)

    def test_a_pretty_printed_binary_list_still_parses(self):
        result = self.run_plan("pretty")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        candidates = re.search(r"macOS warm candidates=(\d+) ", result.stdout)
        self.assertIsNotNone(candidates, result.stdout)
        self.assertGreater(int(candidates.group(1)), 0)


class ProcessCratePlan(unittest.TestCase):
    """The gate must schedule library tests remotely and Darwin-only tests locally."""

    @classmethod
    def setUpClass(cls):
        cls.output = plan(scope="prefrontal-process", GATE_REMOTE="1")

    def test_library_tests_run_on_the_runner(self):
        remote = selections(self.output, r"^remote lane \[([^]]+)\]: cargo nextest run (.*)$")
        self.assertEqual(len(remote), 2, self.output)
        self.assertIn("-p prefrontal-process", remote[0][1])
        self.assertIn("--lib", remote[0][1].split())

    def test_macos_module_tests_run_in_the_darwin_lane(self):
        rows = [
            line.split("\t")
            for line in self.output.splitlines()
            if line.startswith("darwin-only test: prefrontal-process\t")
        ]
        self.assertTrue(rows, self.output)
        # Every test in the macOS-only module is kept here. (A Linux-only test
        # whose name mentions macOS may be listed too; its filter clause then
        # matches nothing on the Mac, which is harmless.)
        macos_rows = [row for row in rows if "src/macos.rs" in row[3]]
        self.assertGreaterEqual(len(macos_rows), 12, rows)
        self.assertTrue(all("macos-module" in row[2] for row in macos_rows), macos_rows)
        filter_line = next(
            line for line in self.output.splitlines() if line.startswith("darwin filter: ")
        )
        self.assertIn("package(=prefrontal-process)", filter_line)

    def test_macos_integration_targets_run_on_this_machine(self):
        lanes = dict(local_lanes(self.output))
        integration = lanes["default integration tests"].split()
        self.assertIn("prefrontal-process", integration)
        self.assertIn("no_fork", integration)


class RuntimeTestsPlan(unittest.TestCase):
    """The core library's tests in prefrontal-runtime-tests run in the library lanes, once."""

    PROGRAMS = ["consult_worktree", "lifecycle", "others", "runner", "spec_campaign"]

    def programs(self, selection):
        words = selection.split()
        return sorted(name for flag, name in zip(words, words[1:]) if flag == "--test")

    def test_a_library_change_runs_all_programs_on_the_runner(self):
        output = plan(scope="prefrontal-core-module", GATE_REMOTE="1")
        remote = selections(output, r"^remote lane \[([^]]+)\]: cargo nextest run (.*)$")
        self.assertIn("-p prefrontal-core-module -p prefrontal-runtime-tests", remote[0][1])
        self.assertIn("--lib", remote[0][1].split())
        self.assertEqual(self.programs(remote[0][1]), self.PROGRAMS)
        lanes = dict(local_lanes(output))
        # Its integration tests run once too, in the integration lane.
        self.assertEqual(self.programs(lanes["default integration tests"]), ["it"])
        for selection in (remote[0][1], lanes["default integration tests"], lanes["ignored e2e tests"]):
            # Bash 3 puts a backslash before the comma when it prints a command.
            self.assertIn("--features fault-seams,test-support", selection.replace("\\,", ","))
        # The tests that mean something only on macOS still run on this machine.
        self.assertIn("darwin-only test: prefrontal-runtime-tests\t", output)
        self.assertEqual(self.programs(lanes["Darwin-only library tests"]), self.PROGRAMS)
        self.assertIn("package(=prefrontal-runtime-tests)", output)

    def test_the_programs_alone_ask_for_no_library(self):
        lanes = dict(local_lanes(plan(scope="prefrontal-runtime-tests", GATE_LOCAL="1")))
        self.assertEqual(list(lanes), ["library tests", "default integration tests"])
        self.assertEqual(self.programs(lanes["default integration tests"]), ["it"])
        self.assertNotIn("--lib", lanes["library tests"].split())
        self.assertEqual(self.programs(lanes["library tests"]), self.PROGRAMS)


def events(path):
    rows = {}
    for line in Path(path).read_text().splitlines():
        name, kind, millis = line.split()
        rows[(name, kind)] = int(millis)
    return rows


class Orchestration(unittest.TestCase):
    """The real gate flow with recording stubs for every phase body."""

    def run_flow(self, sleep="", fail="", **env):
        with tempfile.TemporaryDirectory() as scratch:
            log = Path(scratch) / "events"
            result = run_gate(
                "orchestration",
                RUST_TEST_GATE_FIXTURE_EVENTS=str(log),
                RUST_TEST_GATE_FIXTURE_SLEEP=sleep,
                RUST_TEST_GATE_FIXTURE_FAIL=fail,
                **env,
            )
            return result, events(log)

    def test_parallel_e2e_and_libraries_overlap_local_lanes(self):
        result, seen = self.run_flow(
            sleep="remote_library_lane=4 remote_e2e_lane=4 warm_macos_test_binaries=1 run_repository_checks=1",
            GATE_REMOTE="1",
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        fmt_end = seen[("run_fmt_check", "end")]
        warm_end = seen[("warm_macos_test_binaries", "end")]
        e2e_start = seen[("run_ignored_e2e_tests", "start")]
        # Both background sides start after fmt and before this machine's
        # build is done.
        for first in ("remote_workspace_build", "remote_e2e_lane", "run_repository_checks"):
            self.assertGreaterEqual(seen[(first, "start")], fmt_end, first)
            self.assertLess(seen[(first, "start")], warm_end, first)
        self.assertLess(seen[("remote_library_lane", "start")], warm_end)
        # The repository checks end before the e2e lane starts.
        self.assertLessEqual(seen[("run_repository_checks", "end")], e2e_start)
        # This machine's lanes run while the runner's library lane runs.
        self.assertLess(e2e_start, seen[("remote_library_lane", "end")])
        self.assertLess(seen[("remote_e2e_lane", "start")], seen[("remote_library_lane", "end")])
        self.assertLess(seen[("remote_library_lane", "start")], seen[("remote_e2e_lane", "end")])
        self.assertIn("    e2e side (parallel real daemons on Example Linux runner): ok", result.stdout)
        self.assertIn("    this machine: ok", result.stdout)
        self.assertIn("    repository checks: ok", result.stdout)
        self.assertRegex(result.stdout, r"    runner side \(library lanes on [^)]+\): ok")
        self.assertNotIn(("build_local_lanes", "start"), seen, "Darwin warm-up already built the local lanes")

    def test_a_runner_failure_fails_a_gate_whose_local_lanes_pass(self):
        result, seen = self.run_flow(
            sleep="remote_library_lane=1", fail="remote_library_lane", GATE_REMOTE="1"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(("run_ignored_e2e_tests", "end"), seen)
        self.assertIn("    this machine: ok", result.stdout)
        self.assertRegex(
            result.stdout,
            r"    runner side \(library lanes on [^)]+\): FAILED at 'remote library tests'",
        )
        self.assertIn("failed=1", result.stdout)

    def test_a_parallel_e2e_failure_fails_the_gate_and_is_joined(self):
        result, seen = self.run_flow(sleep="remote_e2e_lane=2", fail="remote_e2e_lane", GATE_REMOTE="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(("remote_library_lane", "end"), seen)
        self.assertIn("e2e side (parallel real daemons on Example Linux runner): FAILED", result.stdout)
        self.assertIn("failed=1", result.stdout)

    def test_a_local_failure_still_waits_for_the_runner_verdict(self):
        result, seen = self.run_flow(
            sleep="remote_library_lane=2", fail="integration_lane", GATE_REMOTE="1"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn(("run_ignored_e2e_tests", "start"), seen)
        self.assertIn(("remote_library_lane", "end"), seen)
        self.assertIn("    this machine: FAILED at 'default integration tests'", result.stdout)
        self.assertRegex(result.stdout, r"    runner side \(library lanes on [^)]+\): ok")

    def test_a_repository_check_failure_stops_before_the_e2e_lane(self):
        result, seen = self.run_flow(fail="run_repository_checks", GATE_REMOTE="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn(("run_ignored_e2e_tests", "start"), seen)
        self.assertIn("    this machine: stopped (the repository checks failed)", result.stdout)
        self.assertIn(
            "    repository checks: FAILED at 'repository checks (fixture)'", result.stdout
        )

    def test_without_a_runner_every_library_test_runs_here(self):
        result, seen = self.run_flow(GATE_LOCAL="1")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(("local_library_lane", "end"), seen)
        self.assertNotIn(("remote_library_lane", "start"), seen)
        self.assertLessEqual(
            seen[("run_repository_checks", "end")], seen[("run_ignored_e2e_tests", "start")]
        )

    def test_private_state_probes_run_after_the_builds_in_both_gate_modes(self):
        for env in ({"GATE_REMOTE": "1"}, {"GATE_LOCAL": "1"}):
            with self.subTest(env=env):
                result, seen = self.run_flow(**env)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(("private_state_boundary", "start"), seen)
                start = seen[("private_state_boundary", "start")]
                for lane in ("local_library_lane", "remote_library_lane", "remote_e2e_lane", "run_ignored_e2e_tests"):
                    if (lane, "end") in seen:
                        self.assertGreaterEqual(start, seen[(lane, "end")])

    def test_a_private_state_probe_failure_fails_the_gate(self):
        result, seen = self.run_flow(fail="private_state_boundary", GATE_REMOTE="1")
        self.assertIn(("private_state_boundary", "end"), seen)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("FAILED", result.stdout)
        self.assertIn("private-state boundary", result.stdout)


def git(folder, *args):
    subprocess.run(
        ["git", "-C", str(folder), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        check=True,
        capture_output=True,
        env=clean_environment(),
    )


def commit_file(folder, name, text):
    (folder / name).write_text(text)
    git(folder, "add", name)
    git(folder, "commit", "-q", "--no-verify", "-m", name)


class E2eSiblingIdentity(unittest.TestCase):
    """The e2e memo key covers the insula and commons checkouts."""

    def key(self, insula):
        result = run_gate("e2e-identity", AI_PROVIDER_QUOTA_REPO=str(insula))
        key = re.search(r"^e2e identity key: ([0-9a-f]{64})$", result.stdout, re.MULTILINE)
        return result.returncode, key.group(1) if key else "", result.stderr

    def test_insula_and_commons_commits_change_the_key_and_a_dirty_insula_refuses(self):
        with tempfile.TemporaryDirectory() as parent:
            insula = Path(parent) / "insula"
            commons = Path(parent) / "commons"
            for repo in (insula, commons):
                repo.mkdir()
                git(repo, "init", "-q")
                commit_file(repo, "a.txt", "one")
            status, first, stderr = self.key(insula)
            self.assertEqual(status, 0, stderr)
            self.assertRegex(first, r"^[0-9a-f]{64}$")
            self.assertEqual(self.key(insula)[1], first)

            commit_file(insula, "a.txt", "two")
            second = self.key(insula)[1]
            self.assertNotEqual(second, first)

            commit_file(commons, "a.txt", "two")
            third = self.key(insula)[1]
            self.assertNotEqual(third, second)

            (insula / "a.txt").write_text("uncommitted")
            status, _, stderr = self.key(insula)
            self.assertNotEqual(status, 0)
            self.assertIn("dirty working tree: insula", stderr)


class E2eLaneSource(unittest.TestCase):
    def test_repository_checks_keep_rust_boundary_and_drop_plugin_lanes(self):
        source = GATE.read_text()
        body = source.split("run_repository_checks() {\n", 1)[1].split("\n}", 1)[0]
        for phase in (
            'run_phase "harness boundary" python3 scripts/harness-boundary.py --lane rust',
            'run_always_phase "Python tests" python3 scripts/python-tests.py unit',
            'run_phase "unreachable modules" unreachable_modules',
            'run_phase "census-drift" census_drift',
            'run_phase "test-support boundary" python3 scripts/test-support-boundary.py',
        ):
            self.assertIn(phase, body)
        self.assertNotRegex(source, r"typescript|TypeScript|bun (?:run|test)|packages/|surface.parity|module.op.kinds")

    def test_the_e2e_lane_requires_the_broca_acceptance_tests(self):
        source = GATE.read_text()
        lane = source[source.index('run_scaled_bounded_lane "nextest ignored e2e tests"'):]
        lane = lane[: lane.index("--run-ignored all")]
        self.assertIn("LLMR_REQUIRE_ACCEPTANCE=1", lane)

    def test_exactly_the_macos_lifetime_test_stays_local(self):
        output = plan(scope="prefrontal-core-module", GATE_REMOTE="1")
        lane = dict(local_lanes(output))["ignored e2e tests"]
        self.assertIn("common::host_rig::lifetime_tests::dropping_host_rig_mid_run_reaps_real_daemon", lane)
        self.assertIn("-E", lane)
        sources = ROOT / "crates/prefrontal-core-module/tests/e2e"
        macos = [(p.relative_to(sources), line.strip()) for p in sources.rglob("*.rs")
                 for line in p.read_text().splitlines() if 'cfg(target_os = "macos")' in line]
        self.assertEqual(macos, [(Path("common/host_rig.rs"), '#[cfg(target_os = "macos")]')])


class SummaryVerdict(unittest.TestCase):
    def verdict(self, text, status):
        with tempfile.NamedTemporaryFile("w", suffix=".log", delete=False) as log:
            log.write(text)
        try:
            return run_gate("summary-verdict", log.name, str(status)).returncode
        finally:
            os.unlink(log.name)

    def test_green_summary_and_exit_zero_passes(self):
        text = "     Summary [ 505.404s] 5489 tests run: 5489 passed (2 slow), 17 skipped\n"
        self.assertEqual(self.verdict(text, 0), 0)

    def test_failures_timeouts_empty_runs_and_missing_summaries_refuse(self):
        cases = {
            "failed": "     Summary [ 5.0s] 10 tests run: 9 passed, 1 failed, 2 skipped\n",
            "timed out": "     Summary [ 5.0s] 10 tests run: 9 passed, 1 timed out\n",
            "no tests": "     Summary [ 0.0s] 0 tests run: 0 passed, 3 skipped\n",
            "no summary": "error: could not compile\n",
        }
        for name, text in cases.items():
            with self.subTest(case=name):
                self.assertEqual(self.verdict(text, 0), 1)

    def test_green_summary_with_a_failed_exit_refuses(self):
        text = "     Summary [ 5.0s] 10 tests run: 10 passed\n"
        self.assertEqual(self.verdict(text, 101), 1)


class RemoteTransport(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.folder = Path(self.scratch.name)
        self.repo = self.folder / "prefrontal"
        self.repo.mkdir()
        git(self.repo, "init", "-q")
        commit_file(self.repo, ".gitignore", "target/\nnode_modules/\n")
        commit_file(self.repo, "Cargo.toml", '[package]\nname = "prefrontal-core-store"\nversion = "0.1.0"\n[lib]\npath = "lib.rs"\n')
        commit_file(self.repo, "lib.rs", "")
        commit_file(self.repo, "a.txt", "first commit")
        for name in ("subconscious", "fixture-companion", "commons", "broca", "striatum"):
            sibling = self.folder / name
            sibling.mkdir()
            git(sibling, "init", "-q")
            commit_file(sibling, "a.txt", name)
            commit_file(sibling, ".gitignore", "target/\nnode_modules/\n")
        self.checkouts = self.folder / "checkouts with spaces"
        self.lib = self.checkouts / "prefrontal-gate-lib/prefrontal"
        self.e2e = self.checkouts / "prefrontal-gate-e2e/prefrontal"
        self.calls = self.folder / "runner-calls.jsonl"
        self.config = self.folder / "runner-config.json"
        executable(
            self.folder / "example-runner-client",
            f"""#!{shlex.quote(sys.executable)}
import base64, json, os, subprocess, sys
from pathlib import Path
argv = sys.argv[1:]
with Path({str(self.calls)!r}).open('a') as calls:
    calls.write(json.dumps(argv) + '\\n')
config = json.loads(Path({str(self.config)!r}).read_text())
def lane_output(lane, attached=False):
    if lane in ('library', 'e2e'):
        print(config.get('attached_output' if attached else 'summary', '     Summary [ 5.0s] 10 tests run: 10 passed'))
    if lane == 'e2e' and not config.get('missing_artifact'):
        xml = '<testsuites><testsuite>' + ''.join('<testcase classname="core::e2e" name="t' + str(i) + '" time="1"/>' for i in range(10)) + '</testsuite></testsuites>'
        listing = {{'rust-suites': {{'core::e2e': {{'testcases': {{'t' + str(i): {{'filter-match': {{'status': 'matches'}}}} for i in range(10)}}}}}}}}
        print('PREFRONTAL_E2E_JUNIT=' + base64.b64encode(xml.encode()).decode())
        print('PREFRONTAL_E2E_LIST=' + base64.b64encode(json.dumps(listing).encode()).decode())

if argv[0] == 'attach':
    job_id = argv[1]
    lane = job_id.removeprefix('gate-job-').removesuffix('-201')
    secret_file = Path(argv[argv.index('--secret-file') + 1])
    if not secret_file.is_file():
        print('example-runner-client attach: unknown job or secret', file=sys.stderr)
        sys.exit(200)
    status = config.get(f'{{lane}}_attach', config.get('attach', 0))
    if status == 0:
        lane_output(lane, attached=True)
    else:
        print(f'example-runner-client attach failed for {{job_id}}', file=sys.stderr)
    sys.exit(status)

if argv[0] != 'run':
    sys.exit(204)
secret_file = Path(argv[argv.index('--secret-file') + 1])
if config.get('preexisting_secret'):
    secret_file.write_text('pre-existing fake secret')
if secret_file.exists():
    print('example-runner-client run: refusing existing secret file', file=sys.stderr)
    sys.exit(204)
fd = os.open(secret_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, b'never-log-this-secret')
os.close(fd)
if secret_file.stat().st_mode & 0o777 != 0o600:
    print('example-runner-client run: secret file mode is not 0600', file=sys.stderr)
    sys.exit(204)
command = argv[argv.index('--') + 1:]
if len(command) != 1:
    sys.exit(204)
script = command[0]
lane = 'prepare' if 'remote toolchain' in script else 'e2e' if '--profile e2e-linux' in script else 'build' if '--no-run' in script else 'library'
status = config.get(lane, 0)
if lane == 'prepare' and config.get('advance_live_sibling'):
    live = Path({str(self.folder / 'commons')!r})
    (live / 'a.txt').write_text('live checkout advanced after snapshot')
    subprocess.run(['git', '-C', str(live), 'add', 'a.txt'], check=True)
    subprocess.run(['git', '-C', str(live), '-c', 'user.name=t', '-c', 'user.email=t@example.invalid', 'commit', '-qm', 'advance'], check=True)
if status == 201:
    print('PARTIAL_RUN_OUTPUT')
    if config.get('missing_job_id') != lane:
        print(f'example-runner-client run: outcome unknown; job_id=gate-job-{{lane}}-201', file=sys.stderr)
else:
    lane_output(lane)
sys.exit(status)
""",
        )
        # Any accidental legacy transport must fail rather than reach a host.
        for name in ("ssh", "rsync", "ck"):
            executable(self.folder / name, "#!/bin/sh\necho unexpected legacy transport >&2\nexit 99\n")

    def invoke(self, action="library", config=None, scoped=True, **env):
        self.config.write_text(json.dumps(config or {}))
        self.calls.unlink(missing_ok=True)
        args = ("--scope", SCOPE) if scoped else ()
        result = run_gate(
            "remote-transport", action, *args,
            PATH=f"{self.folder}{os.pathsep}{os.environ['PATH']}",
            GATE_REMOTE="1",
            GATE_REMOTE_CHECKOUT_ROOT=str(self.checkouts),
            GATE_REMOTE_CLIENT=str(self.folder / "example-runner-client"),
            GATE_COMPANION_SIBLING="fixture-companion",
            GATE_COMPANION_BIN="example-companion-daemon",
            RUST_TEST_GATE_FIXTURE_REPO_ROOT=str(self.repo),
            **env,
        )
        calls = [json.loads(line) for line in self.calls.read_text().splitlines()] if self.calls.exists() else []
        return result, calls

    def head(self, repo):
        return subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], env=clean_environment(), text=True
        ).strip()

    def assert_secrets_removed(self, calls):
        secret_files = [
            Path(argv[argv.index("--secret-file") + 1])
            for argv in calls if "--secret-file" in argv
        ]
        self.assertTrue(secret_files, calls)
        for secret_file in secret_files:
            self.assertFalse(secret_file.exists(), secret_file)
            self.assertFalse(secret_file.parent.exists(), secret_file.parent)

    def test_each_lane_submits_one_job_with_explicit_timeout_environment_and_siblings(self):
        result, calls = self.invoke("runner", scoped=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("never-log-this-secret", result.stdout + result.stderr)
        self.assertEqual(len(calls), 3, calls)
        for argv, timeout, cpus in zip(calls, (900, 5400, 6300), (2, 8, 8)):
            self.assertEqual(argv[0], "run")
            secret_file = Path(argv[argv.index("--secret-file") + 1])
            self.assertTrue(secret_file.parent.name.startswith("rust-test-gate-remote."))
            self.assertEqual(argv[argv.index("--cwd") + 1], str(self.lib))
            self.assertEqual(argv[argv.index("--timeout") + 1], str(timeout))
            self.assertLess(timeout, 7200)
            self.assertEqual(argv[argv.index("--vcpus") + 1], str(cpus))
            # The runner's 2 GiB-per-vCPU default kills core builds; lanes ask for 4,
            # capped at the runner's 32 GiB job limit.
            self.assertEqual(argv[argv.index("--memory") + 1], str(min(cpus * 4, 32)))
            envs = [argv[i + 1] for i, value in enumerate(argv) if value == "--env"]
            self.assertEqual(envs, [f"CARGO_BUILD_JOBS={cpus}", f"NEXTEST_TEST_THREADS={cpus}"])
            self.assertNotIn("--net", argv[:argv.index("--")])
            siblings = [argv[i + 1] for i, value in enumerate(argv) if value == "--sibling"]
            self.assertEqual(siblings, [str(self.lib.parent / name) for name in ("subconscious", "fixture-companion", "commons", "broca", "striatum")])
            for snapshot in map(Path, siblings):
                self.assertTrue((snapshot / ".git").is_dir(), "every sibling needs self-contained Git metadata")
                self.assertEqual(self.head(snapshot), self.head(self.folder / snapshot.name))
            self.assertEqual(len(argv[argv.index("--") + 1:]), 1)
        self.assertIn("runner did not install dependencies", calls[0][-1])
        self.assertNotIn("bun install", calls[0][-1])
        self.assertIn("cargo nextest run --workspace --no-run", calls[1][-1])
        self.assertIn('"rust-test-gate:$TMPDIR/rust-test-gate-nextest.toml"', calls[2][-1])
        self.assertNotIn("max-threads = 1", calls[2][-1])
        self.assertIn("remote verdict: ok", result.stdout)
        self.assert_secrets_removed(calls)
        for checkout in (self.lib, self.e2e):
            self.assertTrue((checkout / ".git").is_dir(), "Remote workspace must have its own Git root")
            self.assertEqual(self.head(checkout), self.head(self.repo))
            detached = subprocess.run(["git", "-C", str(checkout), "symbolic-ref", "-q", "HEAD"], env=clean_environment())
            self.assertNotEqual(detached.returncode, 0)

    def test_nonzero_runner_codes_fail_even_with_a_green_library_summary(self):
        for status, message in ((200, "refused before start"), (202, "timed out"),
                                (203, "cancelled"), (204, "bad arguments"),
                                (143, "signal 15"), (101, "command failure"), (205, "command failure")):
            with self.subTest(status=status):
                result, calls = self.invoke(config={"library": status})
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(f"remote lane FAILED: {message}", result.stdout + result.stderr)
                self.assertIn(f"remote lane exited {status}", result.stdout + result.stderr)
                self.assertNotIn("remote verdict: ok", result.stdout)
                self.assertEqual(len(calls), 2, calls)

    def test_outcome_unknown_attaches_once_and_uses_the_replayed_output(self):
        attached_output = "ATTACHED_LIBRARY_OUTPUT\n     Summary [ 5.0s] 10 tests run: 10 passed"
        result, calls = self.invoke(
            config={"library": 201, "attached_output": attached_output}
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual([argv[0] for argv in calls], ["run", "run", "attach"], calls)
        self.assertEqual(calls[-1][1], "gate-job-library-201")
        self.assertEqual(
            calls[-1][calls[-1].index("--secret-file") + 1],
            calls[-2][calls[-2].index("--secret-file") + 1],
        )
        self.assertIn("ATTACHED_LIBRARY_OUTPUT", result.stdout)
        self.assertIn("remote verdict: ok", result.stdout)
        self.assertNotIn("never-log-this-secret", result.stdout + result.stderr)
        self.assertNotIn("never-log-this-secret", json.dumps(calls))
        self.assert_secrets_removed(calls)

    def test_attach_failure_is_named_and_fails_the_lane(self):
        result, calls = self.invoke(config={"library": 201, "attach": 200})
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual([argv[0] for argv in calls], ["run", "run", "attach"], calls)
        self.assertIn(
            "remote lane FAILED: attach failed for job gate-job-library-201 (exit=200)",
            result.stdout + result.stderr,
        )
        self.assertNotIn("remote verdict: ok", result.stdout)
        self.assert_secrets_removed(calls)

    def test_existing_secret_path_is_refused_and_cleaned(self):
        result, calls = self.invoke(config={"preexisting_secret": True})
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual([argv[0] for argv in calls], ["run"], calls)
        self.assertIn("refusing existing secret file", result.stdout + result.stderr)
        self.assert_secrets_removed(calls)

    def test_missing_job_id_after_connection_loss_fails_closed(self):
        result, calls = self.invoke(config={"library": 201, "missing_job_id": "library"})
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("outcome unknown (exit=201; no job id on stderr", result.stdout + result.stderr)
        self.assertEqual([argv[0] for argv in calls], ["run", "run"], calls)
        self.assert_secrets_removed(calls)

    def test_prepare_and_build_failures_preserve_the_runner_exit_code(self):
        for lane in ("prepare", "build"):
            for status in (200, 202, 203, 204, 143, 101):
                with self.subTest(lane=lane, status=status):
                    result, calls = self.invoke("build", config={lane: status})
                    self.assertEqual(result.returncode, status, result.stdout + result.stderr)
                    self.assertEqual(len(calls), 1 if lane == "prepare" else 2, calls)

    def test_stable_detached_checkouts_advance_to_the_exact_commit_and_keep_targets(self):
        result, _ = self.invoke("build")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for checkout in (self.lib, self.e2e):
            (checkout / "target").mkdir()
            (checkout / "target/warm-artifact").write_text("keep")
        commit_file(self.repo, "a.txt", "second commit")
        result, calls = self.invoke("build")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(calls), 2)
        for checkout in (self.lib, self.e2e):
            self.assertEqual(self.head(checkout), self.head(self.repo))
            self.assertEqual((checkout / "a.txt").read_text(), "second commit")
            self.assertEqual((checkout / "target/warm-artifact").read_text(), "keep")

    def test_live_sibling_movement_does_not_change_either_lane_snapshot(self):
        captured = self.head(self.folder / "commons")
        result, _ = self.invoke(config={"advance_live_sibling": True})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotEqual(self.head(self.folder / "commons"), captured)
        self.assertIn("commons\t" + captured, result.stdout)
        for checkout in (self.lib, self.e2e):
            self.assertEqual(self.head(checkout.parent / "commons"), captured)

    def test_dirty_sibling_snapshot_refuses_without_resetting_it(self):
        result, _ = self.invoke("prepare")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        path = self.e2e.parent / "commons/a.txt"
        path.write_text("unfinished work")
        result, calls = self.invoke("prepare")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, [])
        self.assertEqual(path.read_text(), "unfinished work")
        self.assertIn("sibling snapshot refused: dirty checkout", result.stdout + result.stderr)

    def test_clean_linked_siblings_migrate_to_independent_clones(self):
        for checkout in (self.lib, self.e2e):
            checkout.parent.mkdir(parents=True)
            for name in ("subconscious", "fixture-companion", "commons", "broca", "striatum"):
                snapshot = checkout.parent / name
                git(self.folder / name, "worktree", "add", "--detach", str(snapshot), "HEAD")
                self.assertTrue((snapshot / ".git").is_file())
        result, _ = self.invoke("prepare")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for checkout in (self.lib, self.e2e):
            for name in ("subconscious", "fixture-companion", "commons", "broca", "striatum"):
                snapshot = checkout.parent / name
                self.assertTrue((snapshot / ".git").is_dir())
                self.assertEqual(self.head(snapshot), self.head(self.folder / name))

    def test_dirty_linked_sibling_is_not_removed_during_migration(self):
        self.lib.parent.mkdir(parents=True)
        snapshot = self.lib.parent / "commons"
        git(self.folder / "commons", "worktree", "add", "--detach", str(snapshot), "HEAD")
        (snapshot / "a.txt").write_text("unfinished work")
        result, calls = self.invoke("prepare")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, [])
        self.assertTrue((snapshot / ".git").is_file())
        self.assertEqual((snapshot / "a.txt").read_text(), "unfinished work")
        self.assertIn("sibling snapshot refused: dirty checkout", result.stdout + result.stderr)

    def test_sibling_clones_fetch_new_heads_without_losing_ignored_targets(self):
        result, _ = self.invoke("prepare")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for checkout in (self.lib, self.e2e):
            target = checkout.parent / "commons/target"
            target.mkdir()
            (target / "warm-artifact").write_text("keep")
        commit_file(self.folder / "commons", "a.txt", "new sibling revision")
        result, _ = self.invoke("prepare")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for checkout in (self.lib, self.e2e):
            snapshot = checkout.parent / "commons"
            self.assertEqual(self.head(snapshot), self.head(self.folder / "commons"))
            self.assertEqual((snapshot / "target/warm-artifact").read_text(), "keep")

    def test_copied_sibling_clones_work_without_source_gitdirs(self):
        result, _ = self.invoke("prepare")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        copies = []
        for lane, checkout in enumerate((self.lib, self.e2e)):
            for name in ("subconscious", "fixture-companion", "commons", "broca", "striatum"):
                snapshot = checkout.parent / name
                copied = self.folder / f"synced-lane-{lane}" / name
                shutil.copytree(snapshot, copied)
                copies.append((copied, self.head(snapshot)))
        for name in ("subconscious", "fixture-companion", "commons", "broca", "striatum"):
            (self.folder / name / ".git").rename(self.folder / f"not-synced-{name}-gitdir")
        for copied, captured in copies:
            self.assertTrue((copied / ".git").is_dir())
            self.assertEqual(self.head(copied), captured)

    def test_dirty_library_e2e_and_source_checkouts_refuse_without_discarding_work(self):
        result, _ = self.invoke("prepare")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for checkout in (self.lib, self.e2e, self.repo):
            for name in ("a.txt", "untracked.txt"):
                with self.subTest(checkout=checkout.name, name=name):
                    path = checkout / name
                    old = path.read_text() if path.exists() else None
                    path.write_text("unfinished work")
                    result, calls = self.invoke("build")
                    self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertIn("dirty", result.stdout + result.stderr)
                    self.assertEqual(calls, [])
                    self.assertEqual(path.read_text(), "unfinished work")
                    if old is None:
                        path.unlink()
                    else:
                        path.write_text(old)

    def test_linked_workspace_refuses_instead_of_resolving_to_the_live_repository(self):
        self.lib.parent.mkdir(parents=True)
        git(self.repo, "worktree", "add", "--detach", str(self.lib), "HEAD")
        result, calls = self.invoke("prepare")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, [])
        self.assertIn("workspace must be an independent clone", result.stdout + result.stderr)

    def test_timeout_overrides_are_explicit_and_out_of_range_refuses_submission(self):
        result, calls = self.invoke("runner", scoped=False, GATE_REMOTE_PREPARE_TIMEOUT_S="30",
                                    GATE_REMOTE_BUILD_TIMEOUT_S="60", GATE_REMOTE_LIB_TIMEOUT_S="90")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual([argv[argv.index("--timeout") + 1] for argv in calls], ["30", "60", "90"])
        for timeout in ("0", "7201", "bad"):
            with self.subTest(timeout=timeout):
                result, calls = self.invoke("prepare", GATE_REMOTE_PREPARE_TIMEOUT_S=timeout)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("invalid remote lane timeout", result.stdout + result.stderr)
                self.assertEqual(calls, [])

    def test_runner_success_still_requires_a_strictly_green_nonempty_last_summary(self):
        green = "     Summary [ 5.0s] 10 tests run: 10 passed"
        for text in ("no summary", "     Summary [ 0.0s] 0 tests run: 0 passed",
                     "     Summary [ 5.0s] 10 tests run: 9 passed, 1 failed",
                     "     Summary [ 5.0s] 10 tests run: 9 passed, 1 timed out",
                     green + "\n     Summary [ 5.0s] 10 tests run: 9 passed"):
            with self.subTest(summary=text):
                result, calls = self.invoke(config={"summary": text})
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("remote verdict: FAILED", result.stdout + result.stderr)
                self.assertEqual(len(calls), 2)

    def test_parallel_e2e_transport_requires_timings_and_strict_summary(self):
        commit_file(self.repo, "Cargo.toml", '[package]\nname = "prefrontal-core-module"\nversion = "0.1.0"\n[lib]\npath = "lib.rs"\n[[test]]\nname = "e2e"\npath = "e2e.rs"\n')
        commit_file(self.repo, "e2e.rs", "")
        result, calls = self.invoke("e2e", scoped=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        argv = calls[-1]
        self.assertEqual(argv[argv.index("--cwd") + 1], str(self.e2e))
        self.assertEqual(argv[argv.index("--vcpus") + 1], "16")
        self.assertEqual(argv[argv.index("--timeout") + 1], "3600")
        # The acceptance test builds the pinned Broca engine, whose lockfile is not in
        # the snapshot, so only this lane asks the runner for network.
        self.assertIn("--net", argv[:argv.index("--")])
        self.assertTrue(all("--net" not in call[:call.index("--")] for call in calls[:-1]), calls)
        self.assertIn("--run-ignored all -j 16 --no-fail-fast", argv[-1])
        self.assertIn("unset SUBC_MODULE_ID SUBC_LAUNCH_NONCE SUBC_LAUNCH_NONCE_FD", argv[-1])
        self.assertIn("LLMR_REQUIRE_ACCEPTANCE=1", argv[-1])
        snapshot_command = next(line for line in argv[-1].splitlines() if line.startswith("bash scripts/e2e-git-snapshots.sh"))
        self.assertEqual(shlex.split(snapshot_command), [
            "bash", "scripts/e2e-git-snapshots.sh", "$PWD", "$PWD/../subconscious",
            "$PWD/../fixture-companion", "$PWD/../commons", "$PWD/../broca", "$PWD/../striatum",
        ])
        self.assertIn('export AI_PROVIDER_QUOTA_REPO="$PWD/../fixture-companion"', argv[-1])
        self.assertIn('fixture-companion:example-companion-daemon:$AI_PROVIDER_QUOTA_REPO', argv[-1])
        self.assertIn('striatum:ck-striatum:$PWD/../striatum', argv[-1])
        self.assertIn('export CORTEXKIT_CKDEV_ROOT="$PREFRONTAL_TEST_SIBLING_CACHE_ROOT/ckdev"', argv[-1])
        self.assertIn('mkdir -p -m 700 "$CORTEXKIT_CKDEV_ROOT"', argv[-1])
        prebuild_broca = '--ignored --exact manager_llm_runner_acceptance_e2e::gate_prebuild_pinned_broca'
        self.assertLess(argv[-1].index('--exact sibling_cache::tests::gate_prebuild_siblings'), argv[-1].index(prebuild_broca))
        self.assertLess(argv[-1].index(prebuild_broca), argv[-1].index('cargo nextest run --config'))
        self.assertLess(argv[-1].index('--exact sibling_cache::tests::gate_prebuild_siblings'),
                        argv[-1].index('run_excluded_nextest "$TMPDIR/excluded-nextest.log"'))
        self.assertIn("prepare_e2e_sibling_dependencies ()", argv[-1])
        self.assertIn("broca sibling has no installed dependencies", argv[-1])
        self.assertNotIn("export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER", argv[-1])
        self.assertIn("python3 scripts/e2e-runner-config.py", argv[-1])
        self.assertIn('cargo --config "$TMPDIR/e2e-cargo-config.toml" test', argv[-1])
        for subcommand in ("list", "run"):
            self.assertIn('cargo nextest ' + subcommand + ' --config "$TMPDIR/e2e-cargo-config.toml"', argv[-1])
        self.assertIn("10 selected, every test accounted for", result.stdout)
        for config in ({"e2e": 201, "attach": 200}, {"e2e": 202}, {"missing_artifact": True},
                       {"summary": "Summary [ 5s] 10 tests run: 9 passed, 1 timed out"}):
            with self.subTest(config=config):
                result, calls = self.invoke("e2e", config=config, scoped=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(
                    len(calls), 3 if config.get("e2e") == 201 else 2,
                    "a dropped connection attaches once instead of resubmitting the job",
                )


if __name__ == "__main__":
    unittest.main()
