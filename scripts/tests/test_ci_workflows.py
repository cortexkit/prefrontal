"""Regression contracts for the credential-free CI and its test accounting."""

import importlib.util
import itertools
import json
import os
import fnmatch
import re
import shlex
import subprocess
import tempfile
from textwrap import dedent
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CI = ROOT / ".github/workflows/ci.yml"
PINS = ROOT / "scripts/ci/read-tool-versions.sh"
ACCOUNTING = ROOT / "scripts/ci/public-tests.py"


def block(text, key, indent=0):
    """Read an indentation-delimited mapping without a third-party YAML parser."""
    lines = text.splitlines()
    marker = " " * indent + key + ":"
    start = lines.index(marker)
    end = start + 1
    while end < len(lines):
        line = lines[end]
        if line.strip() and not line.lstrip().startswith("#"):
            if len(line) - len(line.lstrip()) <= indent:
                break
        end += 1
    return "\n".join(lines[start:end])


def jobs(text):
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    section = block(text, "jobs")
    return {
        name: block(section, name, 2)
        for name in re.findall(r"^  ([\w-]+):$", section, re.MULTILINE)
    }


def steps(text, indent=6):
    starts = list(re.finditer(r"^" + " " * indent + r"- ", text, re.MULTILINE))
    return [
        text[start.start() : starts[index + 1].start() if index + 1 < len(starts) else len(text)]
        for index, start in enumerate(starts)
    ]


def step_using(text, action):
    return next(step for step in steps(text) if f"uses: {action}" in step)


def rust_toolchain():
    """Read rust-toolchain.toml's channel and components (tomllib needs Python 3.11)."""
    text = (ROOT / "rust-toolchain.toml").read_text()
    channel = re.search(r'(?m)^channel = "([^"]+)"$', text).group(1)
    components = re.search(r"(?m)^components = \[(.*)\]$", text).group(1)
    return {"channel": channel, "components": re.findall(r'"([^"]+)"', components)}


class CIWorkflows(unittest.TestCase):
    def test_nextest_archive_and_readers_require_the_documented_version(self):
        lanes = jobs(CI.read_text())
        installer = ROOT / "scripts/ci/install-nextest.sh"
        for lane in ("rust-build", "rust-test", "rust-checks"):
            self.assertIn("run: bash scripts/ci/install-nextest.sh", lanes[lane])
        version = re.search(r"^version=([0-9.]+)$", installer.read_text(), re.MULTILINE).group(1)
        self.assertIn(f"cargo install cargo-nextest --locked --version '={version}'", (ROOT / "README.md").read_text())
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, body in {
                "cargo": 'echo "release: $CURRENT"',
                "curl": 'echo fetched > "$CARGO_HOME/attempt"',
                "tar": 'exit 0',
            }.items():
                tool = root / name
                tool.write_text("#!/bin/sh\n" + body + "\n")
                tool.chmod(0o755)
            for current in (version, version + "0"):
                result = subprocess.run(["bash", str(installer)], capture_output=True,
                    env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                         "CURRENT": current, "CARGO_HOME": str(root)})
                self.assertEqual((root / "attempt").exists(), current != version)
                self.assertEqual(result.returncode == 0, current == version)

    def test_plugin_harness_workflow_and_rigs_are_retired(self):
        self.assertFalse((ROOT / ".github/workflows/harness-e2e.yml").exists())
        self.assertFalse((ROOT / ".github/workflows/lint/harness-e2e-stamp-mode.sh").exists())
        docker = ROOT / "tests/docker"
        self.assertEqual(
            sorted(str(path.relative_to(docker)) for path in docker.rglob("*") if path.is_file()),
            ["versions.env"],
            "only the tool pins read by surviving CI gates remain under tests/docker",
        )
        self.assertNotIn("run-rig-tests.sh", CI.read_text())

    def test_cargo_resolution_and_tests_are_locked(self):
        lanes = jobs(CI.read_text())
        rust = "\n".join(lanes[name] for name in ("rust-build", "rust-test", "rust-checks"))
        commands = re.findall(r"\bcargo (?:fetch|build|metadata|test|nextest archive)\b[^\n]*", rust)
        self.assertEqual(len(commands), 5, "fetch, archive, doctests, config-check build and metadata must remain present")
        for command in commands:
            self.assertIn("--locked", command)
        self.assertLess(lanes["rust-build"].index("cargo fetch --locked"), lanes["rust-build"].index("cargo nextest archive"))
        # Every crate runs one process per test, as scripts/rust-test-gate.sh does:
        # module tests set process-wide state that a shared test process leaks.
        self.assertIn("cargo nextest archive --locked --workspace", rust)
        self.assertIn("cargo test --locked --workspace --doc", rust)
        for command in re.findall(r"\bcargo test\b[^\n]*", CI.read_text()):
            self.assertIn("--doc", command, "plain cargo test would run module tests in one shared process")
        self.assertIn('DEPLOY_CONFIG_CORE_BIN="$target_dir/debug/ck-prefrontal"', rust)
        self.assertNotIn('DEPLOY_CONFIG_ROUTING_BIN', rust)
        self.assertIn('python3 scripts/python-tests.py native', rust)

    def test_rust_archive_is_built_once_and_every_partition_is_run(self):
        lanes = jobs(CI.read_text())
        self.assertEqual(set(lanes), {"rust-build", "rust-test", "rust-checks", "rust"})
        build, run, checks = (lanes[name] for name in ("rust-build", "rust-test", "rust-checks"))
        self.assertNotIn("needs:", build)
        self.assertNotIn("needs:", checks)
        self.assertIn("needs: rust-build", run)
        for job in (build, run, checks):
            self.assertIn("runs-on: ubuntu-latest", job)
        # The archive build and the checks job drop debug info and symbols. The
        # test partitions compile nothing and keep line tables.
        # Both have the same settings: the cache's key covers them, and Cargo
        # reuses a finished dependency only for the settings it was built with.
        for job in (build, checks):
            self.assertEqual(block(job, "env", 4).splitlines()[1:], [
                "      CARGO_PROFILE_DEV_DEBUG: 0",
                "      CARGO_PROFILE_TEST_DEBUG: 0",
                "      CARGO_PROFILE_DEV_STRIP: symbols",
            ])
        self.assertIn("CARGO_PROFILE_DEV_DEBUG: line-tables-only", run)
        self.assertEqual(re.findall(r"\bcargo nextest archive[^\n]*", CI.read_text()), [
            'cargo nextest archive --locked --workspace --archive-file "$RUNNER_TEMP/ci-rust-tests.tar.zst"',
        ])
        self.assertEqual(re.findall(r"\bcargo nextest run[^\n]*", CI.read_text()), [
            'cargo nextest run --profile default --archive-file "$RUNNER_TEMP/ci-rust-tests.tar.zst" --workspace-remap "$GITHUB_WORKSPACE" --extract-to "$GITHUB_WORKSPACE" --extract-overwrite --no-fail-fast --partition hash:${{ matrix.partition }}/8 --message-format libtest-json-plus -E "$public_filter" > "$RUNNER_TEMP/partition-${{ matrix.partition }}.jsonl"',
        ])
        self.assertIn("fail-fast: false", run)
        self.assertIn("partition: [1, 2, 3, 4, 5, 6, 7, 8]", block(block(run, "strategy", 4), "matrix", 6))
        self.assertNotRegex(run, r"\bcargo (?:build|test|metadata)\b")
        self.assertNotIn("Swatinem/rust-cache@", run)
        self.assertNotIn("--config-file", run, "archive runs must retain nextest.toml's scheduling and timeout rules")
        self.assertNotIn("--tool-config-file", run)
        upload = step_using(build, "actions/upload-artifact@")
        download = step_using(run, "actions/download-artifact@")
        self.assertIn("path: ${{ runner.temp }}/ci-rust-tests.tar.zst", upload)
        self.assertIn("path: ${{ runner.temp }}", download)
        self.assertIn("if-no-files-found: error", upload)
        self.assertIn("compression-level: 0", upload)
        self.assertIn("retention-days: 1", upload)
        # The documentation tests reuse the archive's libraries.
        self.assertLess(build.index("cargo nextest archive"), build.index("run: cargo test --locked --workspace --doc\n"))
        self.assertIn("stat -c %s", build)
        self.assertIn('tee -a "$GITHUB_STEP_SUMMARY"', build)
        self.assertIn("fallocate -l 8G /ci-swapfile", build)
        self.assertIn("free -m", build)
        self.assertIn("sleep 60", build)
        for fixture in ("mkfs.xfs -q -m reflink=1", 'echo "TMPDIR=/mnt/reflink"', "scripts/ci/install-nats-server.sh", "bun install --frozen-lockfile"):
            self.assertIn(fixture, run)
        for check in ("cargo fmt --all -- --check", "scripts/unreachable-modules.py", "scripts/python-tests.py native", "scripts/python-tests.py unit", "scripts/harness-boundary.py --lane rust"):
            self.assertIn(check, checks)

    def test_partial_reruns_reuse_unexpired_artifacts_and_replace_only_their_own(self):
        ci = CI.read_text()
        lanes = jobs(ci)
        self.assertNotIn("github.run_attempt", ci)
        upload = "actions/upload-artifact@"
        download = "actions/download-artifact@"
        for job, name, action, field in (
            ("rust-build", "rust-tests", upload, "name"),
            ("rust-test", "rust-tests", download, "name"),
            ("rust-build", "public-selection", upload, "name"),
            ("rust", "public-selection", download, "name"),
            ("rust-test", "public-partition-${{ matrix.partition }}", upload, "name"),
            ("rust", "public-partition-*", download, "pattern"),
        ):
            with self.subTest(job=job, artifact=name):
                matches = [step for step in steps(lanes[job])
                           if f"uses: {action}" in step and f"          {field}: {name}" in step.splitlines()]
                self.assertEqual(len(matches), 1)
                if action == upload:
                    self.assertIn("          overwrite: true", matches[0].splitlines())
                    self.assertIn("          retention-days: 1", matches[0].splitlines())

    def test_public_workflow_does_not_prepare_or_cache_siblings(self):
        for value in ("absorb-sibling-versions.sh", "prebuild-e2e-siblings.py", "PREFRONTAL_TEST_SIBLING_CACHE_ROOT"):
            self.assertNotIn(value, CI.read_text())

    def test_public_inventory_and_shard_accounting_are_required(self):
        lanes = jobs(CI.read_text())
        build, run, aggregate = (lanes[name] for name in ("rust-build", "rust-test", "rust"))
        self.assertIn("NEXTEST_PROFILE: default", build)
        self.assertIn('archive=(--archive-file "$RUNNER_TEMP/ci-rust-tests.tar.zst"', build)
        self.assertIn('cargo nextest list "${archive[@]}" --message-format json > "$RUNNER_TEMP/eligible.json"', build)
        self.assertIn('cargo nextest list "${archive[@]}" --message-format json -E "$public_filter" > "$RUNNER_TEMP/public.json"', build)
        self.assertIn('python3 scripts/ci/public-tests.py select "$RUNNER_TEMP/eligible.json" "$RUNNER_TEMP/public.json" "$RUNNER_TEMP/public-selection.json" | tee -a "$GITHUB_STEP_SUMMARY"', build)
        for lane in (build, run):
            self.assertIn('public_filter=$(python3 scripts/ci/public-tests.py filter)', lane)
        self.assertIn("NEXTEST_EXPERIMENTAL_LIBTEST_JSON: 1", run)
        self.assertIn('python3 scripts/ci/public-tests.py verify "$RUNNER_TEMP/test-accounting/public-selection.json" "$RUNNER_TEMP/test-accounting" --partitions 8 | tee -a "$GITHUB_STEP_SUMMARY"', aggregate)
        for lane, command in ((build, "select"), (aggregate, "verify")):
            step = next(s for s in steps(lane) if f"public-tests.py {command}" in s)
            self.assertLess(step.index("set -o pipefail"), step.index(f"public-tests.py {command}"))

    def test_aggregate_runs_the_verifier_for_the_complete_matrix_and_propagates_failure(self):
        lanes = jobs(CI.read_text())
        matrix = block(block(lanes["rust-test"], "strategy", 4), "matrix", 6)
        partitions = json.loads(re.search(r"partition: (\[.*\])", matrix).group(1))
        step = next(s for s in steps(lanes["rust"]) if "public-tests.py verify" in s)
        script = step.split("        run: |\n", 1)[1]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            reports = root / "test-accounting"
            summary = root / "summary"
            names = []
            for n in partitions:
                folder = reports / f"public-partition-{n}"
                folder.mkdir(parents=True)
                names.append(f"sample::it$test{n}")
                (folder / f"partition-{n}.jsonl").write_text(json.dumps({
                    "type": "test", "event": "ok", "name": names[-1],
                }))
            receipt = reports / "public-selection.json"

            def verify(selection):
                receipt.write_text(json.dumps(selection))
                return subprocess.run(
                    ["bash", "-e", "-c", script], cwd=ROOT, text=True, capture_output=True,
                    env={**os.environ, "RUNNER_TEMP": str(root), "GITHUB_STEP_SUMMARY": str(summary)},
                )

            good = verify(names)
            bad = verify(names + ["sample::it$never_completed"])
            with self.subTest("all reports"):
                self.assertEqual(good.returncode, 0, good.stderr)
                self.assertIn(f"Public nextest tests completed: {len(names)}", summary.read_text())
            with self.subTest("missing completion"):
                self.assertNotEqual(bad.returncode, 0, bad.stderr)
                self.assertIn("never_completed", bad.stderr)

    def test_a_runner_loses_its_sdks_only_when_it_is_short_of_disk(self):
        lanes = jobs(CI.read_text())
        script = "bash scripts/ci/ensure-free-disk.sh"
        for name, before in (("rust-build", "cargo fetch"), ("rust-checks", "uses: Swatinem/rust-cache@"),
                             ("rust-test", "uses: actions/download-artifact@")):
            self.assertLess(lanes[name].index(script), lanes[name].index(before))
        # A test may use the image's own Python or Node, so the jobs that run the
        # tests never delete the preinstalled languages.
        self.assertRegex(lanes["rust-test"], re.escape(script) + r" \d+\n")
        languages = {"/opt/hostedtoolcache", "/usr/lib/jvm", "/usr/share/miniconda"}
        for free, extra, sdks, toolchains in ((86, [], False, False), (29, [], True, False),
                                              (86, ["languages"], False, False), (29, ["languages"], True, True)):
            with self.subTest(free=free, extra=extra), tempfile.TemporaryDirectory() as temporary:
                trace = Path(temporary) / "trace"
                trace.touch()
                for command, body in {
                    "df": f'[ "$1" = -h ] || printf "Avail\\n  {free}\\n"\n',
                    "sudo": 'printf "%s\\n" "$@" >> "$CI_TRACE"\n',
                }.items():
                    path = Path(temporary) / command
                    path.write_text("#!/bin/sh\n" + body)
                    path.chmod(0o755)
                result = subprocess.run(
                    ["bash", str(ROOT / "scripts/ci/ensure-free-disk.sh"), "30", *extra],
                    env={**os.environ, "PATH": temporary + os.pathsep + os.environ["PATH"], "CI_TRACE": str(trace)},
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                removed = set(trace.read_text().split())
                self.assertEqual({"/usr/share/dotnet", "/usr/local/lib/android"} <= removed, sdks)
                self.assertEqual(bool(languages & removed), toolchains)
                self.assertEqual("::warning::" in result.stdout, free < 30)

    def test_rust_partitions_report_disk_usage_even_on_failure(self):
        run = jobs(CI.read_text())["rust-test"]
        partition = next(step for step in steps(run) if "name: Run workspace test partition" in step)
        script = partition.split("        run: |\n", 1)[1]
        script = "\n".join(line[10:] for line in script.splitlines())
        script = script.replace("${{ matrix.partition }}", "1")
        self.assertEqual(script.count('df -h / "$GITHUB_WORKSPACE" /mnt/memory "$TMPDIR"'), 2)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tools = root / "bin"
            tools.mkdir()
            for command, body in {
                "df": 'printf "disk\\n" >> "$CI_DISK_TRACE"\n',
                "cargo": 'printf "tests\\n" >> "$CI_DISK_TRACE"\nexit "$CI_TEST_EXIT"\n',
            }.items():
                path = tools / command
                path.write_text("#!/bin/sh\n" + body)
                path.chmod(0o755)
            trace = root / "trace"
            for exit_code in (0, 17):
                with self.subTest(exit_code=exit_code):
                    trace.write_text("")
                    result = subprocess.run(
                        ["bash", "-e", "-o", "pipefail", "-c", script],
                        cwd=ROOT,
                        env={
                            **os.environ,
                            "PATH": str(tools) + os.pathsep + os.environ["PATH"],
                            "RUNNER_TEMP": temporary,
                            "GITHUB_WORKSPACE": str(ROOT),
                            "TMPDIR": temporary,
                            "CI_DISK_TRACE": str(trace),
                            "CI_TEST_EXIT": str(exit_code),
                        },
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(result.returncode, exit_code, result.stdout + result.stderr)
                    self.assertEqual(trace.read_text().splitlines(), ["disk", "tests", "disk"])

    def test_rust_required_check_rejects_failed_cancelled_or_skipped_dependencies(self):
        aggregate = jobs(CI.read_text())["rust"]
        self.assertIn("name: rust", aggregate)
        self.assertIn("if: ${{ always() }}", aggregate)
        self.assertIn("needs: [rust-build, rust-test, rust-checks]", aggregate)
        for dependency in ("rust-build", "rust-test", "rust-checks"):
            self.assertIn(f"needs.{dependency}.result", aggregate)
        script = steps(aggregate)[0].split("        run: |\n", 1)[1]
        script = "\n".join(line[10:] for line in script.splitlines())
        for results in itertools.product(("success", "failure", "cancelled", "skipped", ""), repeat=3):
            with self.subTest(results=results):
                result = subprocess.run(
                    ["bash", "-euc", script],
                    cwd=ROOT,
                    env={**os.environ, **dict(zip(("BUILD_RESULT", "TEST_RESULT", "CHECKS_RESULT"), results))},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode == 0, results == ("success",) * 3, result.stdout + result.stderr)

    def test_triggers_match_local_merge_policy(self):
        triggers = block(CI.read_text(), "on")
        self.assertRegex(triggers, r"(?m)^  pull_request:$")
        self.assertRegex(triggers, r"(?m)^  push:\n    branches: \[main, 'next/\*\*'\]$")
        self.assertNotIn("merge_group:", triggers)

    def test_public_tree_scan_is_required_before_rust_build(self):
        build = jobs(CI.read_text())["rust-build"]
        checkout, scan, *_ = steps(build)
        self.assertIn("uses: actions/checkout@", checkout)
        self.assertEqual(scan.splitlines()[1:], ["        run: python3 scripts/check-public-tree.py"])

    def test_credentials_are_read_only_and_token_use_is_limited_to_same_run_downloads(self):
        ci = CI.read_text()
        self.assertEqual(block(ci, "permissions").strip(), "permissions:\n  contents: read")
        self.assertNotRegex(ci, r"\b(?:secrets|vars)\s*[.\[]")
        self.assertNotIn("actions/create-github-app-token@", ci)
        self.assertNotIn("CK_CI_APP", ci)
        self.assertNotIn("ci-siblings", ci)
        self.assertFalse((ROOT / ".github/actions/ci-siblings").exists())
        download_jobs = {"rust-test": 1, "rust": 2}
        token = "          github-token: ${{ github.token }}"
        run = "          run-id: ${{ github.run_id }}"
        self.assertEqual(len(re.findall(r"(?m)^    permissions:", ci)), len(download_jobs))
        self.assertEqual(len(re.findall(r"\bgithub\s*(?:\.\s*token\b|\[\s*['\"]token['\"]\s*\])", ci)), sum(download_jobs.values()))
        self.assertEqual(ci.count("${{ github.run_id }}"), sum(download_jobs.values()))
        for name, job in jobs(ci).items():
            download_steps = [step for step in steps(job) if "uses: actions/download-artifact@" in step]
            self.assertEqual(len(download_steps), download_jobs.get(name, 0))
            if download_steps:
                self.assertEqual(block(job, "permissions", 4).splitlines(), [
                    "    permissions:", "      contents: read", "      actions: read",
                ])
            for step in download_steps:
                inputs = block(step, "with", 8).rstrip().splitlines()[1:]
                keys = sorted(line.split(":", 1)[0].strip() for line in inputs)
                self.assertIn(keys, [
                    ["github-token", "name", "path", "run-id"],
                    ["github-token", "path", "pattern", "run-id"],
                ])
                self.assertIn(token, inputs)
                self.assertIn(run, inputs)
            checkouts = [step for step in steps(job) if "uses: actions/checkout@" in step]
            self.assertEqual(len(checkouts), 1)
            self.assertIn("persist-credentials: false", checkouts[0])
            self.assertNotRegex(checkouts[0], r"(?m)^\s+(?:repository|token|ssh-key):")
        self.assertNotRegex(ci, r"(?m)^\s+- uses: \./")

    def test_external_actions_are_immutable(self):
        for path in (CI, CI.with_name("macos.yml"), CI.with_name("windows.yml"), CI.with_name("service.yml"), CI.with_name("release.yml")):
            uses = re.findall(r"^\s+(?:- )?uses: (\S+)", path.read_text(), re.MULTILINE)
            self.assertTrue(uses)
            for action in uses:
                if not action.startswith("./"):
                    self.assertRegex(action, r"^[\w-]+/[\w-]+(?:/[\w.-]+)*@[0-9a-f]{40}$")

    def test_host_tools_consume_shared_version_pins(self):
        with tempfile.TemporaryDirectory() as temporary:
            fixture = Path(temporary)
            output = fixture / "outputs"
            pins = dict(re.findall(r"^(BUN_VERSION)=(.+)$", (ROOT / "tests/docker/versions.env").read_text(), re.MULTILINE))
            channel = rust_toolchain()["channel"]
            (fixture / "tests/docker").mkdir(parents=True)
            for rust, bun in ((channel, pins["BUN_VERSION"]), ("9.8.7", "6.5.4")):
                with self.subTest(rust=rust, bun=bun):
                    (fixture / "rust-toolchain.toml").write_text(f'[toolchain]\nchannel = "{rust}"\n')
                    (fixture / "tests/docker/versions.env").write_text(f"BUN_VERSION={bun}\n")
                    output.write_text("")
                    result = subprocess.run(
                        ["bash", str(PINS)], cwd=fixture,
                        env={**os.environ, "GITHUB_OUTPUT": str(output)}, capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(output.read_text(), f"rust-toolchain={rust}\nbun-version={bun}\n")
        for name, job in jobs(CI.read_text()).items():
            if name == "rust":
                continue
            setup_step = next(step for step in steps(job) if "run: bash scripts/ci/read-tool-versions.sh" in step)
            self.assertIn("id: inputs", setup_step)
            rust = step_using(job, "dtolnay/rust-toolchain@")
            self.assertIn("toolchain: ${{ steps.inputs.outputs.rust-toolchain }}", rust)
        for name in ("rust-test", "rust-checks"):
            job = jobs(CI.read_text())[name]
            bun = step_using(job, "oven-sh/setup-bun@")
            self.assertIn("bun-version: ${{ steps.inputs.outputs.bun-version }}", bun)

    def test_rust_toolchain_has_one_source(self):
        # CI once tested with an older compiler than the one that builds the
        # shipped binaries, and a stack-budget test passed locally while failing
        # in CI. Every consumer must follow rust-toolchain.toml.
        toolchain = rust_toolchain()
        channel = toolchain["channel"]
        self.assertRegex(channel, r"^\d+\.\d+\.\d+$", "pin an exact release, not a moving channel")
        versions = dict(re.findall(r"^(\w+)=(.*)$", (ROOT / "tests/docker/versions.env").read_text(), re.MULTILINE))
        self.assertEqual(versions["RUST_TOOLCHAIN"], channel, "tests/docker/versions.env disagrees with rust-toolchain.toml")
        for name, job in jobs(CI.read_text()).items():
            if name == "rust":
                continue
            rust = step_using(job, "dtolnay/rust-toolchain@")
            components = re.search(r"^\s+components: (.+)$", rust, re.MULTILINE).group(1)
            self.assertEqual(
                sorted(part.strip() for part in components.split(",")),
                sorted(toolchain["components"]),
                "CI must install the components rust-toolchain.toml lists",
            )

    def test_superseded_prs_cancel_and_every_job_is_bounded(self):
        text = CI.read_text()
        concurrency = block(text, "concurrency")
        self.assertIn("group: ${{ github.workflow }}-${{ github.event.pull_request.number || startsWith(github.ref, 'refs/heads/next/') && github.ref || github.sha }}", concurrency)
        self.assertIn("cancel-in-progress: ${{ github.event_name == 'pull_request' || startsWith(github.ref, 'refs/heads/next/') }}", concurrency)
        for name, job in jobs(text).items():
            timeout = re.search(r"(?m)^    timeout-minutes: ([0-9]+)$", job)
            assert timeout is not None, "every CI job needs a timeout"
            self.assertGreater(int(timeout[1]), 0)
            # The archive build needs room to save its cache after a cold build.
            self.assertLessEqual(int(timeout[1]), 75 if name == "rust-build" else 60)

    def test_cargo_driven_suites_restore_cache_without_serializing_jobs(self):
        lanes = jobs(CI.read_text())
        for name in ("rust-build", "rust-checks"):
            job = lanes[name]
            self.assertNotIn("needs:", job)
            cache = step_using(job, "Swatinem/rust-cache@")
            self.assertIn("prefix-key: public-rust-v2\n", cache)
            self.assertIn("shared-key: public-rust\n", cache)
            # With them, each lockfile change added another copy of every test
            # program, until the cache reached GitHub's limit of 10 GB and was gone.
            self.assertNotIn("cache-workspace-crates", cache)
            self.assertLess(job.index("dtolnay/rust-toolchain@"), job.index("uses: Swatinem/rust-cache@"))
        self.assertNotIn("save-if: false", step_using(lanes["rust-build"], "Swatinem/rust-cache@"))
        # rust-checks restores rust-build's cache but doesn't save its own: its
        # binary build made the post-step save run out of disk.
        self.assertIn("save-if: false", step_using(lanes["rust-checks"], "Swatinem/rust-cache@"))

    def test_workspace_install_is_not_repeated(self):
        ci = CI.read_text()
        self.assertIn("run: bun install --frozen-lockfile", ci)
        code = "\n".join(line for line in ci.splitlines() if not line.lstrip().startswith("#"))
        for name, job in jobs(code).items():
            installs = re.findall(r"[^\n]*\bbun install\b[^\n]*", job)
            expected = ["      - run: bun install --frozen-lockfile"] if name in ("rust-test", "rust-checks") else []
            self.assertEqual(installs, expected, "each runtime job installs the root workspace exactly once")

    def test_repository_invariants_run_in_ci(self):
        ci = jobs(CI.read_text())["rust-checks"]
        invariants = next(step for step in steps(ci) if "name: Repository invariants" in step)
        commands = [line.strip() for line in invariants.split("run: |\n", 1)[1].splitlines()]
        self.assertEqual(commands, [
            "python3 scripts/python-tests.py unit",
            "python3 scripts/unreachable-modules.py",
            "RUST_TEST_GATE_TEST_MODE=cortexkit-layout bash scripts/rust-test-gate.sh",
            "python3 scripts/orientation-docs.py",
            "python3 scripts/test-scratch.py",
            "python3 scripts/test-binary-fold.py",
            "python3 scripts/subc-daemon-env.py",
            "python3 scripts/rust-include-boundary.py",
            "python3 scripts/census-drift.py",
            "python3 scripts/shell-exit-guard.py",
            "bash scripts/shell-exit-guard.test.sh",
            "python3 scripts/test-package-features.py",
        ])
        boundary = next(step for step in steps(ci) if "name: Test self-exec boundary" in step)
        self.assertIn("run: python3 scripts/test-self-exec.py", boundary)
        self.assertLess(ci.index("      - run: bun install --frozen-lockfile"), ci.index("      - run: bun run typecheck"))
        self.assertIn("      - run: bun test\n", ci)
        self.assertNotRegex(CI.read_text(), r"bun run build|cd packages/|surface-parity|module-op-kinds")

    def test_boundary_lane_documentation_matches_provisioned_jobs(self):
        spec = importlib.util.spec_from_file_location("harness_boundary", ROOT / "scripts/harness-boundary.py")
        assert spec is not None and spec.loader is not None
        boundary = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(boundary)
        self.assertEqual(boundary.parse_lane(["harness-boundary.py"]), "rust")
        self.assertEqual(boundary.parse_lane(["harness-boundary.py", "--lane", "rust"]), "rust")
        with self.assertRaises(SystemExit) as failure:
            boundary.parse_lane(["harness-boundary.py", "--lane", "typescript"])
        self.assertEqual(failure.exception.code, 2)
        self.assertEqual(boundary.CHECKS, {"role-material-compile-boundary"})
        self.assertIn("python3 scripts/harness-boundary.py --lane rust", jobs(CI.read_text())["rust-checks"])


class MacWorkflow(unittest.TestCase):
    def test_lower_crates_are_tested_with_the_public_filter(self):
        job = jobs(CI.with_name("macos.yml").read_text())["rust-macos"]
        self.assertIn("runs-on: macos-15\n", job)
        run = next(step for step in steps(job) if "cargo nextest run" in step)
        self.assertCountEqual(re.findall(r"-p (\S+)", job), [
            "prefrontal-ground", "prefrontal-core", "prefrontal-core-store", "prefrontal-process",
            "cortexkit-cow", "prefrontal-build-slot",
        ])
        self.assertIn("cargo nextest run --locked --no-fail-fast ", run)
        self.assertIn('-E "$(python3 scripts/ci/public-tests.py filter)"', run)

    def test_the_cache_holds_no_workspace_crates_and_comes_from_main(self):
        cache = step_using(jobs(CI.with_name("macos.yml").read_text())["rust-macos"], "Swatinem/rust-cache@")
        self.assertNotIn("cache-workspace-crates: true", cache)
        self.assertIn("save-if: ${{ github.ref == 'refs/heads/main' }}", cache)


class WindowsWorkflow(unittest.TestCase):
    def test_every_pushed_version_is_tested_on_both_processors(self):
        workflow = CI.with_name("windows.yml").read_text()
        self.assertIn("branches: [main, 'next/**', ", workflow)
        job = jobs(workflow)["rust-windows"]
        lower = ("-p prefrontal-ground -p prefrontal-core -p prefrontal-core-store "
                 "-p prefrontal-process -p cortexkit-cow -p prefrontal-build-slot")
        lanes = re.findall(r"runner: (\S+)\n\s+packages: (.+)", job)
        self.assertCountEqual(lanes, [
            ("windows-2025", lower), ("windows-11-arm", lower),
            ("windows-2025", "-p prefrontal-base -p prefrontal-runners -p prefrontal-campaign"),
        ])
        run = next(step for step in steps(job) if "cargo nextest run" in step)
        self.assertIn("public-tests.py filter", run)
        self.assertIn('--no-fail-fast ${{ matrix.packages }} -E "$filter"', run)


class ServiceWorkflow(unittest.TestCase):
    def test_every_pushed_version_runs_with_the_pinned_real_programs(self):
        workflow = CI.with_name("service.yml").read_text()
        self.assertIn("branches: [main, 'next/**']", workflow)
        job = jobs(workflow)["rust-service"]
        self.assertLess(job.index("run: bash scripts/ci/checkout-siblings.sh"), job.index("cargo nextest run"))
        prebuild = next(step for step in steps(job) if "gate_prebuild_siblings" in step)
        self.assertIn("subconscious:ck-subc,subconscious:ck-subc-under-test,striatum:ck-striatum", prebuild)
        run = steps(job)[-1]
        self.assertLess(job.index(prebuild), job.index(run))
        command = shlex.split(run.split("run: |", 1)[1].replace("\\\n", ""))
        self.assertEqual(command, [
            "cargo", "nextest", "run", "--profile", "e2e-linux", "--test-threads", "4",
            "--locked", "--no-fail-fast", "-p", "prefrontal-core-module",
            "--features", "prefrontal-core-module/fault-seams,prefrontal-core-module/test-support",
            "--test", "e2e", "--run-ignored", "all",
            "-E", "not (test(=manager_llm_runner_acceptance_e2e::gate_prebuild_pinned_broca) | "
            "test(=manager_llm_runner_acceptance_e2e::real_llm_runner_ask_answer_completion_contract))",
        ], "only the tests that build the pinned Model Runner may be excluded")
        self.assertIn("save-if: false", step_using(job, "Swatinem/rust-cache@"))
        versions = (ROOT / "tests/docker/versions.env").read_text()
        for name in ("SUBCONSCIOUS", "STRIATUM"):
            self.assertRegex(versions, rf"(?m)^{name}_COMMIT=[0-9a-f]{{40}}$")


class ReleaseWorkflow(unittest.TestCase):
    def test_release_matrix_and_runner_guard(self):
        build = jobs(CI.with_name("release.yml").read_text())["build"]
        self.assertCountEqual(re.findall(r"(?m)^          - target: (\S+)$", build),
                              ["darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64"])
        self.assertIn("- target: darwin-arm64\n            runner: macos-latest\n          - target:", build)
        self.assertIn("targets: ${{ matrix.target == 'darwin-x64' && matrix.rust_target || '' }}", build)
        self.assertIn("CARGO_BUILD_JOBS: ${{ startsWith(matrix.target, 'darwin-') && '2' || '4' }}", build)
        native = next(step for step in steps(build) if "name: Require the native runner and Rust toolchain" in step)
        guard = dedent(native.split("run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as temporary:
            rustc = Path(temporary) / "rustc"
            output = Path(temporary) / "output"
            rustc.write_text(r'''#!/bin/sh
test "$*" = '--print host-tuple' || exit 2
printf '%s\r\n' "$MOCK_HOST"
''', encoding="utf-8")
            rustc.chmod(0o755)
            for target, runner, arch, host_triple, triple, other_arch, other_triple in (
                ("darwin-x64", "macos-latest", "ARM64", "aarch64-apple-darwin", "x86_64-apple-darwin",
                 "X64", "x86_64-apple-darwin"),
                ("windows-x64", "windows-2025", "X64", "x86_64-pc-windows-msvc", "x86_64-pc-windows-msvc",
                 "ARM64", "aarch64-pc-windows-msvc"),
                ("windows-arm64", "windows-11-arm", "ARM64", "aarch64-pc-windows-msvc", "aarch64-pc-windows-msvc",
                 "X64", "x86_64-pc-windows-msvc"),
            ):
                self.assertIn(f"- target: {target}\n            runner: {runner}\n            rust_target: {triple}", build)
                wrong_toolchain = "aarch64-unknown-linux-gnu" if target == "darwin-x64" else triple.replace("msvc", "gnu")
                for runner_arch, host, expected_exit in (
                    (arch, host_triple, 0), (other_arch, host_triple, 1), (arch, other_triple, 1),
                    (other_arch, other_triple, 1), (arch, wrong_toolchain, 1),
                ):
                    with self.subTest(target=target, runner_arch=runner_arch, host=host):
                        env = dict(os.environ, PATH=os.pathsep.join((temporary, os.defpath)),
                                   RELEASE_TARGET=target, RELEASE_RUST_TARGET=triple, RUNNER_ARCH=runner_arch, MOCK_HOST=host,
                                   GITHUB_OUTPUT=str(output))
                        output.write_text("")
                        result = subprocess.run(["bash", "-eo", "pipefail", "-c", guard], env=env,
                                                capture_output=True, text=True)
                        self.assertEqual(result.returncode, expected_exit, result.stdout + result.stderr)
                        if expected_exit:
                            self.assertIn("unsupported runner and Rust toolchain", result.stdout)
                            self.assertEqual(output.read_text(), "")
                        else:
                            self.assertEqual(output.read_text(), f"target={triple}\n")

    def test_release_secrets_need_the_protected_environment(self):
        for path in CI.parent.glob("*.yml"):
            for name, job in jobs(path.read_text()).items():
                if re.search(r"\bsecrets\s*[.\[]", job):
                    self.assertRegex(job, r"(?m)^    environment: release$", f"{path.name}: {name}")

    def test_release_needs_a_published_core_and_an_unmoved_tag(self):
        release = jobs(CI.with_name("release.yml").read_text())
        self.assertIn("| python3 scripts/release/assets.py check-floor; then\n", release["verify"])
        # checkout replaces an annotated tag by its commit, so only commits compare.
        self.assertNotIn("tag_object", release["verify"] + release["publish"])
        self.assertIn('commits/$GITHUB_REF_NAME" --jq .sha', release["publish"])
        self.assertIn('"$tag_revision" != "$RELEASE_REVISION"', release["publish"])

    def test_a_tag_publishes_the_one_candidate_of_its_commit(self):
        release = jobs(CI.with_name("release.yml").read_text())
        self.assertIn("    if: github.event_name == 'workflow_dispatch' && !inputs.rehearse_tag\n", release["build"])
        self.assertIn("    if: github.event_name == 'push' || inputs.rehearse_tag\n", release["candidate"])
        # A skipped job also skips the ones behind it, unless their condition asks for its result.
        for name in ("assemble", "publish"):
            self.assertRegex(release[name], r"(?m)^    if: >-\n      !cancelled\(\) && ")
        mac_targets = ("darwin-arm64", "darwin-x64")
        checks = [step for step in steps(release["candidate"]) if "/macos-module-app@" in step]
        self.assertEqual(len(checks), len(mac_targets))
        for check, target in zip(checks, mac_targets):
            self.assertIn(f"archive: target/release-assets/ck-prefrontal-{target}.zip", check)
            self.assertIn("          team-id: 5R5846NBPW\n          notarized: 'true'\n", check)
        start = next(step for step in steps(release["candidate"]) if "name: Start the macOS program" in step)
        self.assertIn("for target in darwin-arm64 darwin-x64; do", start)
        self.assertIn('assets.py verify-target target/release-assets "$target"', start)
        download = next(step for step in steps(release["candidate"]) if "name: Download the one candidate" in step)
        script = dedent(download.split("run: |\n", 1)[1])
        gh = r'''#!/bin/sh
case "$1 $2" in
  'run list') printf '%s\n' $RUNS ;;
  api\ */runs/90/*) echo 0 ;;
  api\ */runs/91/*) echo 5 ;;
  api\ */runs/*)
    test "$3" = --jq && test "$4" = '[.artifacts[] | select(.expired | not) | select(.name | startswith("build-"))] | length' || exit 2
    echo 6 ;;
  'run download')
    test "$3 $4 $6" = '11 --name --dir' && mkdir -p "$7" && cd "$7" || exit 2
    file="ck-prefrontal-${5#build-}.zip"; echo "$5" > "$file"; shasum -a 256 "$file" > "$file.sha256" ;;
  *) exit 2 ;;
esac
'''
        # A tag rehearsal built nothing, and a candidate made before Intel support lacks its ZIP.
        for runs, expected_exit in (("90 91 11", 0), ("90 91", 1), ("11 12", 1), ("", 1)):
            with self.subTest(runs=runs), tempfile.TemporaryDirectory() as temporary:
                program = Path(temporary) / "gh"
                program.write_text(gh, encoding="utf-8")
                program.chmod(0o755)
                env = {"PATH": os.pathsep.join((temporary, os.environ["PATH"])), "RUNS": runs,
                       "GH_REPO": "cortexkit/prefrontal", "RELEASE_REVISION": "commit"}
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", script], env=env, cwd=temporary,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, expected_exit, result.stdout + result.stderr)
                files = {path.name for path in Path(temporary).glob("target/release-assets/*")}
                targets = (*mac_targets, "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
                expected = {f"ck-prefrontal-{target}.zip{suffix}" for target in targets for suffix in ("", ".sha256")}
                self.assertEqual(files, set() if expected_exit else expected)

    def test_a_new_candidate_cannot_be_assembled_until_the_intel_program_starts(self):
        release = jobs(CI.with_name("release.yml").read_text())
        intel = release["intel-start"]
        self.assertIn("    if: github.event_name == 'workflow_dispatch' && !inputs.rehearse_tag\n", intel)
        self.assertIn("    needs: [verify, build]\n", intel)
        self.assertIn("    runs-on: macos-15-intel\n", intel)
        self.assertIn("name: build-darwin-x64\n", step_using(intel, "actions/download-artifact"))
        self.assertIn('assets.py verify-target target/release-assets darwin-x64 "$RELEASE_VERSION" "$RELEASE_REVISION"', intel)
        assemble = release["assemble"]
        self.assertIn("    needs: [verify, build, intel-start, candidate]\n", assemble)
        self.assertIn("needs.build.result == 'success' && needs.intel-start.result == 'success'", assemble)
        self.assertIn("needs.build.result == 'skipped' && needs.intel-start.result == 'skipped' && needs.candidate.result == 'success'",
                      assemble)

    def test_a_rehearsal_deletes_its_draft_and_publishes_nothing(self):
        publish = jobs(CI.with_name("release.yml").read_text())["publish"]
        script = dedent(steps(publish)[-1].split("run: |\n", 1)[1])
        gh = r'''#!/bin/sh
echo "$1 $2 $3" >> calls
case "$1 $2" in
  'release download') test "$DIFFERENT" && echo other > file || cp release-assets/file file
                      mkdir "$7" && mv file "$7" ;;
  api\ */commits/*) echo "$TAGGED" ;;
esac
'''
        made = ["release create {0}", "release download {0}"]
        for event, tagged, different, expected in (
            ("workflow_dispatch", "", "", (0, [*made, "release delete {0}"])),
            ("workflow_dispatch", "", "1", (1, [*made, "release delete {0}"])),
            ("push", "commit", "", (0, [*made, "api repos/cortexkit/prefrontal/commits/{0} --jq", "release edit {0}"])),
            ("push", "moved", "", (1, [*made, "api repos/cortexkit/prefrontal/commits/{0} --jq"])),
            ("push", "commit", "1", (1, made)),
        ):
            with self.subTest(event=event, tagged=tagged, different=different), \
                    tempfile.TemporaryDirectory() as temporary:
                folder = Path(temporary)
                for name, text in (("gh", gh), ("release-assets/file", "tested\n"), ("release-text/title.txt", "Title")):
                    (folder / name).parent.mkdir(exist_ok=True)
                    (folder / name).write_text(text, encoding="utf-8")
                (folder / "gh").chmod(0o755)
                env = {"PATH": os.pathsep.join((temporary, os.defpath)), "GITHUB_EVENT_NAME": event,
                       "GITHUB_REF_NAME": "v0.1.0", "GITHUB_RUN_ID": "7", "GITHUB_REPOSITORY": "cortexkit/prefrontal",
                       "RELEASE_REVISION": "commit", "TAGGED": tagged, "DIFFERENT": different}
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", script], env=env, cwd=folder,
                                        capture_output=True, text=True)
                name = "v0.1.0" if event == "push" else "rehearsal-7"
                calls = (folder / "calls").read_text().splitlines()
                self.assertEqual((result.returncode, calls),
                                 (expected[0], [call.format(name) for call in expected[1]]), result.stderr)

    def test_the_release_uses_the_shared_title_and_text(self):
        release = jobs(CI.with_name("release.yml").read_text())
        self.assertRegex(release["assemble"],
                         r"uses: cortexkit/commons/\.github/actions/release-text@[0-9a-f]{40}\n")
        self.assertIn('--title "$(cat release-text/title.txt)" --notes-file release-text/text.md',
                      release["publish"])
        self.assertNotIn("--generate-notes", release["publish"])

    def test_release_checks_fresh_notices_in_each_archive_before_upload(self):
        build = jobs(CI.with_name("release.yml").read_text())["build"]
        release_steps = steps(build)
        generate, check = [i for i, step in enumerate(release_steps) if
                           "uses: cortexkit/commons/.github/actions/third-party-notices@" in step]
        pins = []
        for i in (generate, check):
            step = release_steps[i]
            self.assertNotRegex(step, r"(?m)^        (?:if|continue-on-error):")
            matches = re.findall(r"third-party-notices@([0-9a-f]{40})\n", step)
            self.assertEqual(len(matches), 1)
            pins.append(matches[0])
            self.assertIn("manifest-paths: crates/prefrontal-core-module/Cargo.toml\n", step)
            # Without the glibc version and the linker, the notices leave out what Zig links in.
            self.assertIn("target: ${{ steps.native.outputs.target }}${{ runner.os == 'Linux' && '.2.28' || '' }}\n",
                          step)
            self.assertIn("linker: ${{ runner.os == 'Linux' && 'zig' || '' }}\n", step)
            self.assertIn("program-name: Prefrontal\n", step)
            self.assertIn("repository: https://github.com/cortexkit/prefrontal\n", step)
            self.assertNotRegex(step, r"(?m)^          (?:no-default-)?features:")
        self.assertEqual(pins[0], pins[1])
        self.assertIn("output: ${{ env.RELEASE_DIR }}/THIRD-PARTY-NOTICES.md", release_steps[generate])
        self.assertIn("mode: check", release_steps[check])
        self.assertIn("archive: target/release-assets/ck-prefrontal-${{ matrix.target }}.zip", release_steps[check])
        for script in ("name: Make the macOS app\n", "assets.py pack"):
            package = next(i for i, step in enumerate(release_steps) if script in step)
            self.assertLess(generate, package)
            self.assertLess(package, check)
        upload = next(i for i, step in enumerate(release_steps) if "uses: actions/upload-artifact@" in step)
        self.assertLess(check, upload)

    def test_only_a_version_tag_starts_a_release(self):
        text = CI.with_name("release.yml").read_text()
        patterns = re.search(r"(?m)^    tags: \[(.+)\]$", text)[1].replace("'", "").split(", ")
        starts = lambda tag: any(fnmatch.fnmatch(tag, pattern) for pattern in patterns)
        self.assertTrue(starts("v0.1.3"))
        self.assertFalse(starts("voice-call-deliver-v1"))

    def test_the_shared_step_makes_and_then_checks_the_macos_zip(self):
        release_steps = steps(jobs(CI.with_name("release.yml").read_text())["build"])
        names = [re.search(r"name: (.+)", step)[1] if "name: " in step else "" for step in release_steps]
        make, remove, place, check, verify = map(names.index, (
            "Make the macOS app", "Remove signing credentials", "Put the macOS ZIP and its checksum with the release files",
            "Check the finished macOS ZIP", "Verify the packaged binary and cause list, then checksum the final ZIP"))
        self.assertEqual([make, remove, place, check, verify], sorted([make, remove, place, check, verify]))
        used = [i for i, step in enumerate(release_steps) if "/macos-module-app@" in step]
        self.assertEqual(used, [make, check])
        self.assertEqual(len({re.search(r"/macos-module-app@([0-9a-f]{40})\n", release_steps[i])[1] for i in used}), 1)
        for i in used:
            for line in ("if: runner.os == 'macOS'", "module-id: prefrontal", "version: ${{ needs.verify.outputs.version }}",
                         "notices: ${{ env.RELEASE_DIR }}/THIRD-PARTY-NOTICES.md"):
                self.assertIn(line + "\n", release_steps[i])
        # The assembly refuses anything in this folder besides the ZIPs and their checksums.
        self.assertIn("output: target/macos-app\n", release_steps[make])
        self.assertIn("mode: check\n", release_steps[check])
        self.assertIn("archive: target/release-assets/ck-prefrontal-${{ matrix.target }}.zip\n", release_steps[check])
        self.assertIn("team-id: ${{ steps.certificate.outputs.identity || '5R5846NBPW' }}\n", release_steps[check])
        self.assertIn("notarized: ${{ steps.app.outputs.notarized }}\n", release_steps[check])
        self.assertIn('flags+=(--build-dir "$RELEASE_DIR")', release_steps[verify])
        self.assertIn('"$RELEASE_REVISION" "${flags[@]}"', release_steps[verify])

    def test_a_build_works_without_apple_credentials_but_not_with_some_of_them(self):
        release_steps = steps(jobs(CI.with_name("release.yml").read_text())["build"])
        for name, secrets, missing, rehearsal in (
            ("Import Developer ID certificate",
             ("DEVELOPER_ID_APPLICATION_CERTIFICATE_BASE64", "DEVELOPER_ID_APPLICATION_CERTIFICATE_PASSWORD"),
             "missing Developer ID certificate", "identity=ad-hoc\n"),
            ("Write the App Store Connect key",
             ("APP_STORE_CONNECT_API_KEY", "APP_STORE_CONNECT_API_KEY_ID", "APP_STORE_CONNECT_API_ISSUER_ID"),
             "missing App Store Connect API key", ""),
        ):
            script = dedent(next(step for step in release_steps if f"name: {name}\n" in step).split("run: |\n", 1)[1])
            # One forgotten secret must not turn into a build without credentials.
            for given, expected_exit in (((), 0), (secrets[1:], 1)):
                with self.subTest(step=name, given=given), tempfile.TemporaryDirectory() as temporary:
                    output = Path(temporary) / "output"
                    output.touch()
                    env = {"PATH": os.defpath, "GITHUB_OUTPUT": str(output),
                           "RUNNER_TEMP": temporary, **dict.fromkeys(secrets, ""),
                           **dict.fromkeys(given, "given")}
                    result = subprocess.run(["bash", "-eo", "pipefail", "-c", script], env=env,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, expected_exit, result.stdout + result.stderr)
                    self.assertEqual(output.read_text(), "" if expected_exit else rehearsal)
                    if expected_exit:
                        self.assertIn(missing, result.stderr)
                    self.assertEqual([path.name for path in Path(temporary).iterdir()], ["output"])


class PublicTestAccounting(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("public_tests", ACCOUNTING)
        assert spec is not None and spec.loader is not None
        cls.account = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.account)

    def listing(self, public):
        def case(matches=True, ignored=False):
            return {"ignored": ignored, "filter-match": {"status": "matches" if matches else "mismatch"}}

        return {"rust-suites": {
            "example-pkg": {"binary-id": "example-pkg", "package-name": "example-pkg",
                            "binary-name": "example_pkg", "testcases": {"test::same": case()}},
            "example-pkg::it": {"binary-id": "example-pkg::it", "package-name": "example-pkg",
                                "binary-name": "it", "testcases": {
                "test::same": case(), "test::daemon": case(matches=not public),
                "test::ignored": case(ignored=True),
            }},
        }}

    def test_inventory_checks_exact_exclusions_and_reviewed_floor(self):
        account = self.account
        eligible, public = self.listing(False), self.listing(True)
        excluded = {"example-pkg::it test::daemon"}
        self.assertEqual(account.test_filter(excluded, only=False), "not ((binary_id(=example-pkg::it) and test(=test::daemon)))")
        self.assertEqual(account.test_filter(excluded, only=True), "(binary_id(=example-pkg::it) and test(=test::daemon))")
        selected = account.selection(eligible, public, excluded, 2)
        self.assertEqual(selected, {"example-pkg test::same", "example-pkg::it test::same"})
        self.assertEqual(account.completion_names(public, selected), {"example-pkg::it$test::same", "example-pkg::example_pkg$test::same"})
        for invalid in (set(), {"example-pkg::it test::ignored"}):
            with self.subTest(exclusions=invalid), self.assertRaisesRegex(ValueError, "differs from reviewed exclusions"):
                account.selection(eligible, public, invalid, 2)
        with self.assertRaisesRegex(ValueError, "below the reviewed baseline"):
            account.selection(eligible, public, excluded, 3)
        with self.assertRaisesRegex(ValueError, "is empty"):
            account.selection(eligible, {"rust-suites": {}}, account.inventory(eligible), 1)

    def test_shards_require_exact_partitions_and_each_success_once(self):
        expected = {"example::it$test::first", "example::bin$test::second"}
        first, second = sorted(expected)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)

            def report(number, *events):
                folder = root / f"public-partition-{number}"
                folder.mkdir(exist_ok=True)
                file = folder / f"partition-{number}.jsonl"
                file.write_text("\n".join(json.dumps({"type": "test", "event": event, "name": name})
                                          for event, name in events))
                return file

            report(1, ("started", first), ("ok", first))
            with self.assertRaisesRegex(ValueError, "missing or unexpected partition"):
                self.account.verify_shards(expected, root, 2)
            report(2, ("ignored", "example::it$ignored"), ("ok", second))
            self.assertEqual(self.account.verify_shards(expected, root, 2), 2)
            for events, reason in (
                ([("ok", second), ("ok", second)], "duplicate nextest completion"),
                ([("ok", first)], "duplicate nextest completion across partitions"),
                ([("ok", "example::it$test::third")], "did not complete the public selection"),
                ([("failed", second)], "nonpassing"),
            ):
                with self.subTest(events=events), self.assertRaisesRegex(ValueError, reason):
                    report(2, *events)
                    self.account.verify_shards(expected, root, 2)
            report(2, ("ok", second))
            report(3, ("ok", second))
            with self.assertRaisesRegex(ValueError, "missing or unexpected partition"):
                self.account.verify_shards(expected, root, 2)


if __name__ == "__main__":
    unittest.main()
