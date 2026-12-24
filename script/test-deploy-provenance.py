#!/usr/bin/env python3
"""Exercise deployment Git inputs without building or touching installed binaries."""
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import tempfile
import unittest


class DeployProvenance(unittest.TestCase):
    def fixture(self):
        directory = tempfile.TemporaryDirectory()
        root = Path(directory.name)
        (root / "script").mkdir()
        shutil.copy2(Path(__file__).resolve().with_name("deploy-module.sh"), root / "script/deploy-module.sh")
        (root / "tracked").write_text("clean\n")
        # Keep the fixtures faithful to the head/worker persona source roots
        # the deployment guard compares.
        for relative in (
            "crates/prefrontal-core-module/personas/alfonso/PERSONA.md",
            "crates/prefrontal-core-module/role_base/sidekick.gather/PERSONA.md",
            "crates/prefrontal-core-module/role_base/mint.planner/PERSONA.md",
            "crates/prefrontal-core-module/role_base/mason/PERSONA.md",
        ):
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("original\n")

        def git(*args):
            return subprocess.check_output(["git", *args], cwd=root, text=True).strip()

        git("init", "-q")
        git("add", ".")
        git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "fixture")
        sha = git("rev-parse", "HEAD")
        quick_gate = root / "scripts/quick-gate.sh"
        quick_gate.parent.mkdir(parents=True)
        quick_gate.write_text("#!/bin/sh\\nexit 0\\n")
        quick_gate.chmod(0o755)
        tools = root / "tools"
        tools.mkdir()
        # Placement still checks folder approvals. This fixture has no daemon,
        # so stub only that command and refuse any unexpected Bun invocation.
        bun = tools / "bun"
        bun.write_text('#!/bin/sh\ncase "$1" in */script/check-folder-approval.ts) exit 0 ;; *) exit 41 ;; esac\n')
        bun.chmod(0o755)
        cargo = tools / "cargo"
        cargo.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            "with open(os.environ['CAPTURE'], 'w') as f:\n"
            "    json.dump([os.environ.get('CK_BUILD_GIT_SHA'), os.environ.get('CK_BUILD_GIT_DIRTY'), sys.argv[1:]], f)\n"
            "sys.exit(91)\n"
        )
        cargo.chmod(0o755)
        home = root / "home"
        installed = home / ".local/share/cortexkit/bin/ck-prefrontal"
        installed.parent.mkdir(parents=True)
        capture = root / "capture.json"
        # A caller's command-line git config (GIT_CONFIG_COUNT and its pairs) can
        # install hooks that run tools such as sleep, which the fixtures fake and
        # count; keep it out of the fixture's git.
        inherited = {
            key: value for key, value in os.environ.items()
            if not (key == "GIT_CONFIG_COUNT" or key.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_")))
        }
        env = {
            **inherited,
            "PATH": f"{tools}:{os.environ['PATH']}",
            "HOME": str(home),
            "CAPTURE": str(capture),
            "DEPLOYED_SHA": sha,
            "DEPLOY_NO_RESTART": "1",
            "CK_BUILD_GIT_SHA": "caller-value",
            "CK_BUILD_GIT_DIRTY": "caller-value",
        }

        def install_reported_commit(sha):
            installed.write_text(
                "#!/bin/sh\n"
                "[ \"$1\" = --print-manifest ] || exit 2\n"
                f"printf '%s\\n' '{{\"manifest\":{{\"provenance\":{{\"build_git_sha\":\"{sha}\"}}}}}}'\n"
            )
            installed.chmod(0o755)

        return directory, root, git, env, capture, installed, install_reported_commit

    def configure_successful_build(self, root, env):
        binary = root / "target/release/ck-prefrontal"
        env["BUILD_BIN"] = str(binary)
        cargo = root / "tools/cargo"
        cargo.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os\n"
            "from pathlib import Path\n"
            "binary = Path(os.environ['BUILD_BIN'])\n"
            "binary.parent.mkdir(parents=True, exist_ok=True)\n"
            "binary.write_text('#!/bin/sh\\nexit 0\\n')\n"
            "binary.chmod(0o755)\n"
            "print(json.dumps({'reason': 'compiler-artifact', 'executable': str(binary)}))\n"
        )
        cargo.chmod(0o755)
        return binary

    def configure_signing_marker(self, root):
        marker = root / "placed.marker"
        signing = root / "script/module-signing.sh"
        signing.write_text("#!/bin/sh\ntouch '" + str(marker) + "'\ncp \"$2\" \"$4\"\n")
        signing.chmod(0o755)
        return marker

    def run_spawn_generation_fixture(self, generations, pgrep_output, process_inode="222", ready_after=0):
        directory, root, git, env, _, _, install_reported_commit = self.fixture()
        with directory:
            sha = git("rev-parse", "HEAD")
            install_reported_commit(sha)
            self.configure_successful_build(root, env)
            env.update({
                "DEPLOYED_SHA": sha,
                "DEPLOY_NO_RESTART": "0",
                "STATUS_GENERATIONS": ",".join(str(value) for value in generations),
                "PGREP_OUTPUT": pgrep_output,
                "PROCESS_INODE": process_inode,
                "READY_AFTER": str(ready_after),
            })

            tools = root / "tools"
            home_bin = root / "home/.local/share/cortexkit/bin"
            home_bin.mkdir(parents=True, exist_ok=True)
            status_count = root / "status-count"
            pgrep_calls = root / "pgrep-calls"
            serving_pids = root / "serving-pids"

            def tool(path, contents):
                path.write_text(contents)
                path.chmod(0o755)

            tool(tools / "sqlite3", "#!/bin/sh\ncase \"$3\" in *manager_task*) echo 0 ;; *) : ;; esac\n")
            tool(tools / "sleep", "#!/bin/sh\nexit 0\n")
            tool(
                tools / "pgrep",
                "#!/bin/sh\n"
                "echo \"$(cat '" + str(status_count) + "')\" >> '" + str(pgrep_calls) + "'\n"
                "printf '%s\\n' \"$PGREP_OUTPUT\"\n",
            )
            tool(
                tools / "lsof",
                "#!/bin/sh\n"
                "echo \"$2\" >> '" + str(serving_pids) + "'\n"
                "echo 'a b c txt e /fake/new/ck-prefrontal'\n",
            )
            # The deploy keeps only pgrep matches whose executable is the module
            # binary, read with `ps -o comm= -p <pid>`.
            tool(tools / "ps", "#!/bin/sh\necho /fake/bin/ck-prefrontal\n")
            tool(
                tools / "stat",
                "#!/bin/sh\n"
                "case \"$*\" in *'/fake/old/'*) echo 111 ;; *'/fake/new/'*) echo \"$PROCESS_INODE\" ;; *) echo 222 ;; esac\n",
            )
            tool(root / "script/module-signing.sh", "#!/bin/sh\ncp \"$2\" \"$4\"\n")
            tool(home_bin / "subc-probe", "#!/bin/sh\nexit 0\n")

            status_script = """#!/usr/bin/env python3
import json, os, sys
if "module status" in " ".join(sys.argv):
    path = os.environ["STATUS_COUNT_FILE"]
    try:
        with open(path) as handle:
            count = int(handle.read()) + 1
    except FileNotFoundError:
        count = 1
    with open(path, "w") as handle:
        handle.write(str(count))
    generations = [int(value) for value in os.environ["STATUS_GENERATIONS"].split(",")]
    generation = generations[min(count - 1, len(generations) - 1)]
    module = {
        "drain_timeout_ms": 30000,
        "enabled": True,
        "health": "ok",
        "last_exit_code": None,
        "last_exit_kind": None,
        "last_exit_ms": None,
        "last_probe_ms": 0,
        "launch_nonce_env": [],
        "lifetime_restarts": count - 1,
        "live": True,
        "max_restarts": 5,
        "module_id": "prefrontal",
        "pending_reload": False,
        "protocol": {},
        "resources": {},
        "restart_backoff_ms": 0,
        "restart_count": count - 1,
        "restart_max_backoff_ms": 60000,
        "restart_window_secs": 60,
        "spawn_generation": generation,
        "state": "running",
    }
    ready = count > int(os.environ["READY_AFTER"])
    print(json.dumps({"catalog": {"ready": ready}, "health": {}, "module": module}))
else:
    print(json.dumps({"modules": [{"module_id": "prefrontal", "health": "ok"}]}))
"""
            env["STATUS_COUNT_FILE"] = str(status_count)
            tool(home_bin / "ck", status_script)

            result = subprocess.run(
                ["sh", str(root / "script/deploy-module.sh"), "core"],
                env=env, capture_output=True, text=True,
            )
            calls = pgrep_calls.read_text().splitlines() if pgrep_calls.exists() else []
            pids = serving_pids.read_text().splitlines() if serving_pids.exists() else []
            return result, calls, pids

    def test_deploy_refuses_when_spawn_generation_does_not_advance(self):
        result, pgrep_calls, _ = self.run_spawn_generation_fixture([7] * 13, "456")
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertIn("supervisor spawn generation did not advance", result.stderr)
        self.assertEqual(pgrep_calls, [], "do not guess a serving PID before a new generation appears")

    def test_deploy_refuses_when_new_spawn_serves_different_inode(self):
        result, pgrep_calls, serving_pids = self.run_spawn_generation_fixture([7, 8], "456", "111")
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertIn("running inode 111 != disk 222", result.stderr)
        self.assertTrue(pgrep_calls)
        self.assertTrue(all(int(count) >= 2 for count in pgrep_calls), "PID lookup must follow a generation increase")
        self.assertTrue(serving_pids)
        self.assertTrue(all(pid == "456" for pid in serving_pids))
        self.assertEqual(len(serving_pids), len(pgrep_calls))

    def test_deploy_refuses_when_multiple_processes_match_new_generation(self):
        result, pgrep_calls, serving_pids = self.run_spawn_generation_fixture([7, 8], "456\n789")
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertIn("multiple processes still match", result.stderr)
        # The old process may still be draining, so the deploy keeps looking
        # until its wait runs out, and never before the generation advanced.
        self.assertEqual(pgrep_calls[0], "2", "PID lookup must happen only after generation advances")
        self.assertGreater(len(pgrep_calls), 1, "two matches must be rechecked, not refused at once")
        self.assertEqual(serving_pids, [], "ambiguous process matches must not be inspected as a serving PID")

    def test_deploy_waits_until_the_new_process_is_ready(self):
        # Health reads ok from the first probe on; only `ready` tells a start
        # that is still running from one that has finished.
        result, _, _ = self.run_spawn_generation_fixture([7, 8], "456", ready_after=6)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("deployed ck-prefrontal:", result.stdout)

    def test_deploy_fails_when_the_new_process_never_becomes_ready(self):
        result, _, _ = self.run_spawn_generation_fixture([7, 8], "456", ready_after=1000)
        self.assertEqual(result.returncode, 5, result.stderr)
        self.assertIn("ready=false after restart", result.stderr)
        self.assertNotIn("deployed ck-prefrontal:", result.stdout)

    def test_deploy_signal_during_worker_wait_exits_and_preserves_installed_binary(self):
        directory, root, git, env, _, installed, install_reported_commit = self.fixture()
        with directory:
            install_reported_commit(git("rev-parse", "HEAD"))
            original_binary = installed.read_text()
            self.configure_successful_build(root, env)
            placed = self.configure_signing_marker(root)
            sleep_pid_file = root / "sleep-pid"
            env["SLEEP_PID_FILE"] = str(sleep_pid_file)
            query_completed = root / "worker-query-completed"
            env["QUERY_COMPLETED"] = str(query_completed)
            env["DEPLOY_NO_RESTART"] = "0"

            tools = root / "tools"
            sqlite = tools / "sqlite3"
            sqlite.write_text("#!/bin/sh\n: > \"$QUERY_COMPLETED\"\necho 1\n")
            sqlite.chmod(0o755)
            sleeper = tools / "sleep"
            sleeper.write_text(
                "#!/usr/bin/env python3\n"
                "import os, signal, sys, time\n"
                "with open(os.environ['SLEEP_PID_FILE'], 'w') as marker:\n"
                "    marker.write(str(os.getpid()))\n"
                "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\n"
                "print('TEST_WAIT_SLEEP_ACTIVE', flush=True)\n"
                "time.sleep(60)\n"
            )
            sleeper.chmod(0o755)

            process = subprocess.Popen(
                ["sh", str(root / "script/deploy-module.sh"), "core"],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, bufsize=1, start_new_session=True,
            )
            output = []
            entered_wait = False
            sleep_started = False
            try:
                for line in process.stdout:
                    output.append(line)
                    if "waiting for 1 fleet worker(s) to finish" in line:
                        entered_wait = True
                    if "TEST_WAIT_SLEEP_ACTIVE" in line:
                        sleep_started = True
                        os.kill(process.pid, signal.SIGTERM)
                        sleeper_pid = int(sleep_pid_file.read_text())
                        try:
                            os.kill(sleeper_pid, signal.SIGTERM)
                        except ProcessLookupError:
                            pass
                        break
                tail, _ = process.communicate(timeout=2)
                output.append(tail)
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.communicate()

            captured = "".join(output)
            self.assertTrue(entered_wait, captured)
            self.assertTrue(sleep_started, captured)
            self.assertTrue(query_completed.exists(), "the worker query must succeed before the wait marker")
            self.assertEqual(process.returncode, 143, captured)
            self.assertFalse(placed.exists(), "a signal during the drain must not place the candidate")
            self.assertEqual(installed.read_text(), original_binary)

    def test_signal_during_worker_query_exits_with_signal_status(self):
        directory, root, git, env, _, installed, install_reported_commit = self.fixture()
        with directory:
            install_reported_commit(git("rev-parse", "HEAD"))
            original_binary = installed.read_text()
            self.configure_successful_build(root, env)
            placed = self.configure_signing_marker(root)
            query_started = root / "worker-query-started"
            env.update({"DEPLOY_NO_RESTART": "0", "QUERY_STARTED": str(query_started)})

            sqlite = root / "tools/sqlite3"
            sqlite.write_text(
                "#!/usr/bin/env python3\n"
                "import os, signal\n"
                "open(os.environ['QUERY_STARTED'], 'w').close()\n"
                "os.killpg(os.getpgrp(), signal.SIGTERM)\n"
            )
            sqlite.chmod(0o755)

            process = subprocess.Popen(
                ["sh", str(root / "script/deploy-module.sh"), "core"],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, start_new_session=True,
            )
            try:
                output, _ = process.communicate(timeout=10)
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.communicate()

            self.assertTrue(query_started.exists(), output)
            self.assertEqual(process.returncode, 143, output)
            self.assertNotIn("could not read running worker count", output)
            self.assertFalse(placed.exists(), "a query-time signal must refuse before placement")
            self.assertEqual(installed.read_text(), original_binary)

    def test_prebuilt_binary_with_head_persona_change_is_placed(self):
        directory, root, git, env, capture, installed, install_reported_commit = self.fixture()
        with directory:
            served = git("rev-parse", "HEAD")
            install_reported_commit(served)
            (root / "crates/prefrontal-core-module/personas/alfonso/PERSONA.md").write_text("revised\n")
            git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qam", "persona")
            candidate = git("rev-parse", "HEAD")
            # The checkout is back at the served commit: only the prebuilt
            # binary's embedded commit carries the persona change.
            git("checkout", "-q", served)
            prebuilt = root / "staging/ck-prefrontal"
            prebuilt.parent.mkdir()
            prebuilt.write_text(
                "#!/bin/sh\n"
                "case \"$1\" in --print-manifest) "
                f"printf '%s\\n' '{{\"manifest\":{{\"provenance\":{{\"build_git_sha\":\"{candidate}\"}}}}}}' ;; "
                "*) exit 0 ;; esac\n"
            )
            prebuilt.chmod(0o755)
            placed = self.configure_signing_marker(root)
            env["DEPLOY_PREBUILT"] = str(prebuilt)

            result = subprocess.run(["sh", str(root / "script/deploy-module.sh"), "core"], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(f"placing prebuilt ck-prefrontal built from {candidate}", result.stderr)
            self.assertTrue(placed.exists())
            self.assertEqual(installed.read_text(), prebuilt.read_text())
            self.assertFalse(capture.exists(), "a prebuilt deploy must not build")

    def test_a_replaced_release_app_is_kept_whole(self):
        directory, root, git, env, _, installed, install_reported_commit = self.fixture()
        with directory:
            install_reported_commit(git("rev-parse", "HEAD"))
            # A release places a link into its app. macOS can kill the program if the
            # rest of the app isn't around it; this one ends by itself then.
            contents = root / "home/apps/CortexKit.app/Contents"
            (contents / "MacOS").mkdir(parents=True)
            (contents / "Info.plist").write_text("<plist/>\n")
            program = contents / "MacOS/ck-prefrontal"
            program.write_text(installed.read_text().replace(
                "#!/bin/sh\n", '#!/bin/sh\n[ -f "${0%/MacOS/*}/Info.plist" ] || [ -L "$0" ] || exit 137\n'))
            program.chmod(0o755)
            released = program.read_bytes()
            installed.unlink()
            installed.symlink_to(program)
            built = self.configure_successful_build(root, env)
            signing = root / "script/module-signing.sh"
            signing.write_text('#!/bin/sh\ncp "$2" "$4.new" && mv -f "$4.new" "$4"\n')

            result = subprocess.run(["sh", str(root / "script/deploy-module.sh"), "core"], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            [kept] = (root / "home/.local/share/cortexkit/staging").iterdir()
            rollback = kept / "CortexKit.app/Contents/MacOS/ck-prefrontal"
            self.assertIn(f"kept the replaced binary for rollback: {rollback}\n", result.stdout)
            subprocess.run([str(rollback), "--print-manifest"], check=True, capture_output=True)
            subprocess.run(["shasum", "-a", "256", "-c", "ck-prefrontal.sha256"], cwd=kept, check=True, capture_output=True)
            self.assertFalse(installed.is_symlink())
            self.assertEqual(installed.read_bytes(), built.read_bytes())
            self.assertEqual(program.read_bytes(), released, "a local build must not change the released app")

    def test_worker_query_failure_refuses_without_waiting_or_placing(self):
        directory, root, git, env, _, installed, install_reported_commit = self.fixture()
        with directory:
            install_reported_commit(git("rev-parse", "HEAD"))
            original_binary = installed.read_text()
            self.configure_successful_build(root, env)
            placed = self.configure_signing_marker(root)
            env["DEPLOY_NO_RESTART"] = "0"
            sleep_called = root / "sleep-called"
            env["SLEEP_CALLED"] = str(sleep_called)

            tools = root / "tools"
            sqlite = tools / "sqlite3"
            sqlite.write_text("#!/bin/sh\necho 'database unavailable' >&2\nexit 1\n")
            sqlite.chmod(0o755)
            sleeper = tools / "sleep"
            sleeper.write_text("#!/bin/sh\n: > \"$SLEEP_CALLED\"\nexit 0\n")
            sleeper.chmod(0o755)

            result = subprocess.run(
                ["sh", str(root / "script/deploy-module.sh"), "core"],
                env=env, capture_output=True, text=True,
            )

            self.assertEqual(result.returncode, 5, result.stderr)
            self.assertIn("REFUSED: could not read running worker count", result.stderr)
            self.assertIn("database unavailable", result.stderr)
            self.assertFalse(sleep_called.exists(), "an unreadable worker count must not enter the wait")
            self.assertFalse(placed.exists(), "an unreadable worker count must refuse before placement")
            self.assertEqual(installed.read_text(), original_binary)

    def test_deploy_exports_checkout_facts(self):
        directory, root, git, env, capture, _, install_reported_commit = self.fixture()
        with directory:
            sha = git("rev-parse", "HEAD")
            install_reported_commit(sha)
            # Untracked files, including the capture tool, must not mark the checkout dirty.
            (root / "untracked").write_text("local note\n")
            for dirty in (False, True):
                if dirty:
                    (root / "tracked").write_text("edited\n")
                with self.subTest(dirty=dirty):
                    result = subprocess.run(["sh", str(root / "script/deploy-module.sh"), "core"], env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 91, result.stderr)
                    actual_sha, actual_dirty, args = json.loads(capture.read_text())
                    self.assertEqual(actual_sha, sha)
                    self.assertEqual(actual_dirty, str(dirty).lower())
                    self.assertEqual(args, ["build", "--release", "-p", "prefrontal-core-module", "--message-format=json-render-diagnostics"])

    def test_role_base_changes_go_live_with_deploy(self):
        directory, root, git, env, _, _, install_reported_commit = self.fixture()
        with directory:
            install_reported_commit(git("rev-parse", "HEAD"))
            for role in ("sidekick.gather", "mint.planner", "mason"):
                (root / f"crates/prefrontal-core-module/role_base/{role}/PERSONA.md").write_text("changed role prompt\n")
            self.configure_successful_build(root, env)
            self.configure_signing_marker(root)
            result = subprocess.run(
                ["sh", str(root / "script/deploy-module.sh"), "core"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("role prompts that go live with this deploy: mason mint.planner sidekick.gather\n", result.stderr)

    def test_head_persona_change_restarts_and_verifies(self):
        directory, root, git, env, _, _, install_reported_commit = self.fixture()
        with directory:
            base_sha = git("rev-parse", "HEAD")
            install_reported_commit(base_sha)
            head_persona = root / "crates/prefrontal-core-module/personas/alfonso/PERSONA.md"
            head_persona.write_text("changed head prompt\n")
            git("add", str(head_persona.relative_to(root)))
            git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "head persona change")

            home = root / "home"
            bin_dir = home / ".local/share/cortexkit/bin"
            bin_dir.mkdir(parents=True, exist_ok=True)
            tools = root / "tools"
            event_log = root / "events.log"
            serving_pids = root / "serving-pids.log"
            status_count = root / "status-count"
            pgrep_called = root / "pgrep-called"
            build_bin = root / "target/release/ck-prefrontal"
            restart_env = {
                **env,
                "PATH": f"{tools}:{env['PATH']}",
                "BUILD_BIN": str(build_bin),
                "DEPLOYED_SHA": base_sha,
                "DEPLOY_NO_RESTART": "0",
                "EVENT_LOG": str(event_log),
            }

            cargo = tools / "cargo"
            cargo.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os\n"
                "from pathlib import Path\n"
                "binary = Path(os.environ['BUILD_BIN'])\n"
                "binary.parent.mkdir(parents=True, exist_ok=True)\n"
                "binary.write_text('#!/bin/sh\\nexit 0\\n')\n"
                "binary.chmod(0o755)\n"
                "print(json.dumps({'reason': 'compiler-artifact', 'executable': str(binary)}))\n"
            )
            cargo.chmod(0o755)

            def tool(name, contents):
                path = tools / name
                path.write_text(contents)
                path.chmod(0o755)

            # Report no running workers so the fake deploy can reach restart verification.
            tool("sqlite3", """#!/bin/sh
case "$3" in
  select\\ count\\(\\*\\)*) echo 0 ;;
  *) : ;;
esac
""")
            tool("sleep", "#!/bin/sh\nexit 0\n")
            tool("pgrep", "#!/bin/sh\necho \"$(cat '" + str(status_count) + "')\" >> '" + str(pgrep_called) + "'\nprintf '456\\n'\n")
            tool(
                "lsof",
                "#!/bin/sh\n"
                "echo \"$2\" >> '" + str(serving_pids) + "'\n"
                "echo 'a b c txt e /fake/new/ck-prefrontal'\n",
            )
            tool("ps", "#!/bin/sh\necho /fake/bin/ck-prefrontal\n")
            tool(
                "stat",
                "#!/bin/sh\n"
                "case \"$*\" in\n"
                "  *'/fake/old/'*) echo 111 ;;\n"
                "  *) echo 222 ;;\n"
                "esac\n",
            )
            (root / "scripts").mkdir(exist_ok=True)
            (root / "scripts/quick-gate.sh").write_text("#!/bin/sh\nexit 0\n")
            (root / "scripts/quick-gate.sh").chmod(0o755)
            signing = root / "script/module-signing.sh"
            signing.write_text('#!/bin/sh\nprintf \'placed\\n\' >> "$EVENT_LOG"\ncp "$2" "$4"\n')
            signing.chmod(0o755)
            subc_probe = bin_dir / "subc-probe"
            subc_probe.write_text('#!/bin/sh\nprintf \'restart\\n\' >> "$EVENT_LOG"\n')
            subc_probe.chmod(0o755)
            ck = bin_dir / "ck"
            ck.write_text("""#!/usr/bin/env python3
import json, os, sys
if "module status" in " ".join(sys.argv):
    path = os.environ["STATUS_COUNT_FILE"]
    try:
        with open(path) as handle:
            count = int(handle.read()) + 1
    except FileNotFoundError:
        count = 1
    with open(path, "w") as handle:
        handle.write(str(count))
    generation = 7 if count <= 2 else 8
    module = {
        "drain_timeout_ms": 30000, "enabled": True, "health": "ok",
        "last_exit_code": None, "last_exit_kind": None, "last_exit_ms": None,
        "last_probe_ms": 0, "launch_nonce_env": [], "lifetime_restarts": count - 1,
        "live": True, "max_restarts": 5, "module_id": "prefrontal",
        "pending_reload": False, "protocol": {}, "resources": {},
        "restart_backoff_ms": 0, "restart_count": count - 1,
        "restart_max_backoff_ms": 60000, "restart_window_secs": 60,
        "spawn_generation": generation, "state": "running",
    }
    print(json.dumps({"catalog": {"ready": True}, "health": {}, "module": module}))
else:
    print(json.dumps({"modules": [{"module_id": "prefrontal", "health": "ok"}]}))
""")
            restart_env["STATUS_COUNT_FILE"] = str(status_count)
            ck.chmod(0o755)

            result = subprocess.run(
                ["sh", str(root / "script/deploy-module.sh"), "core"],
                env=restart_env,
                capture_output=True,
                text=True,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("deployed ck-prefrontal:", result.stdout)
            self.assertEqual(event_log.read_text().splitlines(), ["placed", "restart"])
            self.assertEqual(serving_pids.read_text().splitlines(), ["456"])
            self.assertEqual(pgrep_called.read_text().splitlines(), ["3"], "PID lookup follows the first observed generation increase")
            self.assertGreaterEqual(int(status_count.read_text()), 3)


if __name__ == "__main__":
    unittest.main()
