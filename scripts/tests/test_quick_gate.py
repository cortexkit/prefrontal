"""Behavioral coverage of deployment lane selection and command propagation."""

import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import base64
from contextlib import closing, redirect_stdout
from io import StringIO
import json
import os
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("quick_gate", ROOT / "scripts/quick-gate.py")
assert spec is not None and spec.loader is not None
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def metadata():
    names = ("prefrontal-core-module", "prefrontal-ground", "prefrontal-runners", "prefrontal-base", "prefrontal-campaign", "prefrontal-core-store", "prefrontal-build-slot", "prefrontal-runtime-tests")
    kinds = {"prefrontal-build-slot": "bin", "prefrontal-runtime-tests": "test"}
    return {"workspace_members": list(names), "packages": [
        {"id": name, "name": name, "manifest_path": str(ROOT / "crates" / name / "Cargo.toml"),
         "targets": [{"kind": [kinds.get(name, "lib")]}]}
         for name in names]}


class QuickGate(unittest.TestCase):
    def test_real_deployed_diff_keeps_rename_sources_and_refuses_dirty_or_missing_baseline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            (root / "scripts").mkdir()
            shutil.copyfile(ROOT / "scripts/quick-gate.py", root / "scripts/quick-gate.py")
            source = root / gate.CORE / "src"
            source.mkdir(parents=True)
            (source / "lib.rs").write_text("mod delivery;")
            (source / "delivery.rs").write_text("")
            old = root / gate.CORE / "old name.md"
            old.write_text("old")
            def git(*args):
                return subprocess.check_output(["git", "-c", "user.name=gate-test", "-c", "user.email=gate@example.invalid", *args], cwd=root, text=True).strip()
            git("init", "-q")
            git("add", ".")
            git("commit", "-qm", "baseline")
            baseline = git("rev-parse", "HEAD")
            old.rename(old.with_name("new name.md"))
            git("add", ".")
            git("commit", "-qm", "rename")
            tools = root / ".tools"
            tools.mkdir()
            data = metadata()
            for package in data["packages"]:
                package["manifest_path"] = str(root / "crates" / package["name"] / "Cargo.toml")
            cargo = tools / "cargo"
            cargo.write_text("#!/bin/sh\nprintf '%s\\n' '" + json.dumps(data) + "'\n")
            cargo.chmod(0o755)
            def invoke(ref):
                return subprocess.run(["python3", "scripts/quick-gate.py", "--from", ref], cwd=root,
                    env={**os.environ, "PATH": str(tools) + os.pathsep + os.environ["PATH"]}, capture_output=True, text=True)
            git("config", "core.excludesFile", "/dev/null")
            (root / ".git/info/exclude").write_text(".tools/\n")
            result = invoke(baseline)
            self.assertEqual(result.returncode, 0, result.stderr)
            selection = json.loads(base64.b64decode(result.stdout))
            self.assertEqual(selection["paths"], [gate.CORE + "new name.md", gate.CORE + "old name.md"])
            self.assertNotIn("filter", selection["targets"][0])
            self.assertNotEqual(invoke("not-a-deployed-commit").returncode, 0)
            (source / "delivery.rs").write_text("dirty")
            self.assertNotEqual(invoke(baseline).returncode, 0)

    def test_script_diff_still_compiles_every_target_and_runs_the_rust_guard(self):
        selection = gate.plan(metadata(), ["scripts/quick-gate.py"])
        self.assertEqual(selection["targets"], [])
        with patch.object(gate, "run") as run:
            gate.execute(selection)
        commands = [call.args[1] for call in run.call_args_list]
        self.assertEqual(commands[0], ["cargo", "check", "--locked", "--workspace", "--all-targets"])
        self.assertEqual(gate.GUARDS, (
            "delivery_and_room_post_hot_paths_do_not_call_identity_or_project_routes",
        ))
        self.assertEqual(len(commands), 2)
        for index, name in enumerate(gate.GUARDS, 1):
            self.assertIn("--no-tests=fail", commands[index])
            self.assertEqual(commands[index][-1], f"test(/{name}$/)")
            self.assertIn("fault-seams,test-support", commands[index])
        self.assertTrue(all(command[0] == "cargo" for command in commands))

    def test_touched_core_module_selects_compiled_module_including_path_override(self):
        selection = gate.plan(metadata(), [gate.GROUND + "src/render/ask/mod.rs"])
        self.assertEqual(selection["targets"], [{"package": "prefrontal-ground", "target": "--lib",
                                                 "filter": "test(/^ask_render::/)"}])
        selection = gate.plan(metadata(), [gate.CAMPAIGN + "src/consult/commands.rs"])
        self.assertEqual(selection["targets"], [{"package": "prefrontal-campaign", "target": "--lib",
                                                 "filter": "test(/^consult::/)"}])

    def test_a_library_change_selects_every_program_of_the_runtime_tests(self):
        for path in (gate.CORE + "src/persona.rs", gate.CORE + "src/manager_runtime.rs",
                     gate.CORE + "src/test_runtime/runtime.rs", "crates/prefrontal-core-store/src/lib.rs"):
            self.assertTrue((ROOT / path).is_file(), path)
            selection = gate.plan(metadata(), [path, gate.RUNTIME + "tests/runtime_tests/runner.rs"])
            self.assertIn({"package": gate.RUNTIME_PACKAGE, "target": "--tests",
                           "programs": sorted(gate.RUNTIME_PROGRAMS)}, selection["targets"], path)
        selection = gate.plan(metadata(), [gate.CORE + "tests/it/main.rs"])
        self.assertNotIn(gate.RUNTIME_PACKAGE, [target["package"] for target in selection["targets"]])

    def test_a_runtime_test_selects_its_program_alone(self):
        for path, program in [
            ("runtime_tests/runner/llm_runner_consumer.rs", "runner"),
            ("manager_runtime/tests.rs", "runner"),
            ("runtime_tests/spec_campaign.rs", "spec_campaign"),
            ("runtime_tests/consult_worktree/campaign_consults.rs", "consult_worktree"),
            ("runtime_tests/agent_move/board.rs", "others"),
            ("manager_runtime/tests/tool_permission_tests.rs", "others"),
            ("push_redispatch/tests/user_notice_tests/say.rs", "others"),
            ("it/inbox_gate.rs", "it"),
        ]:
            path = gate.RUNTIME + "tests/" + path
            self.assertTrue((ROOT / path).is_file(), path)
            selection = gate.plan(metadata(), [path])
            self.assertEqual(selection["targets"], [
                {"package": gate.RUNTIME_PACKAGE, "target": "--tests", "programs": [program]}])
            with patch.object(gate, "run") as run:
                gate.execute(selection)
            self.assertIn(["cargo", "nextest", "run", "--locked", "-p", gate.RUNTIME_PACKAGE, "--test", program,
                           "--no-fail-fast", "--no-tests=fail"], [call.args[1] for call in run.call_args_list])
        for shared in ("tests/library/mod.rs", "Cargo.toml"):
            selection = gate.plan(metadata(), [gate.RUNTIME + shared])
            self.assertEqual(selection["targets"], [{"package": gate.RUNTIME_PACKAGE, "target": "--tests"}])

    def test_shared_and_unknown_files_fall_back_to_whole_core_lib(self):
        for path in (*gate.FULL_CORE, gate.CORE + "personas/alfonso/identity.md", gate.CORE + "src/deleted.rs"):
            selection = gate.plan(metadata(), [path, gate.CORE + "src/delivery.rs"])
            self.assertNotIn("filter", next(t for t in selection["targets"] if t["package"] == "prefrontal-core-module"))
        selection = gate.plan(metadata(), ["crates/prefrontal-core-store/src/lib.rs"])
        self.assertIn({"package": "prefrontal-core-module", "target": "--lib"}, selection["targets"])

    def test_direct_test_module_and_owner_are_both_selected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            src = root / gate.CORE / "src"
            src.mkdir(parents=True)
            (src / "lib.rs").write_text('mod delivery; #[path = "delivery_tests.rs"] mod delivery_tests;')
            (src / "delivery.rs").write_text('include!("delivery_tests.rs");')
            (src / "delivery_tests.rs").write_text("")
            with patch.object(gate, "ROOT", root):
                owners = gate.core_modules()
            self.assertEqual(owners[gate.CORE + "src/delivery_tests.rs"], {"delivery", "delivery_tests"})

    def test_global_rust_diff_and_binary_only_crate(self):
        selection = gate.plan(metadata(), ["Cargo.lock"])
        self.assertEqual(len(selection["targets"]), 8)
        self.assertIn({"package": "prefrontal-build-slot", "target": "--bins"}, selection["targets"])
        self.assertTrue(all("filter" not in target for target in selection["targets"]))

    def test_conditional_lanes_and_rename_source_paths(self):
        for paths, migration in [
            (["script/operator.ts"], False),
            (["crates/prefrontal-core-store/migrations/999.sql"], True),
            (["crates/prefrontal-core-store/src/schema.rs"], True),
            (["docs/readme.md"], False),
        ]:
            selection = gate.plan(metadata(), paths)
            self.assertEqual(selection["migrations"], migration)

    def test_failed_command_stops_the_gate(self):
        with patch.object(gate, "run", side_effect=subprocess.CalledProcessError(1, "cargo")) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                gate.execute({"targets": [], "migrations": False})
        self.assertEqual(run.call_count, 1)

    def test_migration_rehearsals_only_write_disposable_copies(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source.db"
            with closing(gate.sqlite3.connect(source)) as db, db:
                db.execute("CREATE TABLE evidence(value TEXT)")
                db.execute("INSERT INTO evidence VALUES ('original')")
            seen = []
            def fake_rehearsal(label, command):
                seen.append(command)
                destination = Path(command[-1])
                with closing(gate.sqlite3.connect(destination)) as db, db:
                    db.execute("UPDATE evidence SET value='migrated'")
            with patch.dict(os.environ, {"QUICK_GATE_MIGRATION_DB": str(source)}), patch.object(gate, "run", side_effect=fake_rehearsal):
                gate.rehearse({"migrations": True, "migration_stores": ["core"]})
            with closing(gate.sqlite3.connect(source)) as db, db:
                self.assertEqual(db.execute("SELECT value FROM evidence").fetchall(), [("original",)])
            self.assertEqual(len(seen), 1)
            for command in seen:
                self.assertFalse(Path(command[-1]).exists())

    def test_migration_rehearsal_refuses_foreign_key_violations(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source.db"
            with closing(gate.sqlite3.connect(source)) as db, db:
                db.executescript("CREATE TABLE parent(id PRIMARY KEY); CREATE TABLE child(id REFERENCES parent(id)); INSERT INTO child VALUES(1);")
            with patch.dict(os.environ, {"QUICK_GATE_MIGRATION_DB": str(source)}), patch.object(gate, "run"):
                with self.assertRaisesRegex(SystemExit, "failed foreign_key_check"):
                    gate.rehearse({"migrations": True, "migration_stores": ["core"]})

    def test_rust_boundary_failure_stops_core_deploy_before_any_remote_lane(self):
        repository_gates = (
            "orientation-docs.py",
            "file-size-gate.py",
            "unreachable-modules.py",
            "test-dev-binaries.py",
            "test-binary-fold.py",
            "test-scratch.py",
            "rust-include-boundary.py",
            "shell-exit-guard.py",
            "test-self-exec.py",
            "subc-daemon-env.py",
            "e2e-store-preparation.py",
            "census-drift.py",
            "private-state-boundary.py",
            "test-support-boundary.py",
            "test-package-features.py",
        )
        self.assertEqual([command for _, command in gate.LOCAL_CHECKS], [
            ["python3", "scripts/harness-boundary.py", "--lane", "rust"],
            *(["python3", f"scripts/{name}"] for name in repository_gates),
        ])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            for relative in ("script/deploy-module.sh", "scripts/quick-gate.sh", "scripts/quick-gate.py"):
                (root / relative).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / relative, root / relative)
            calls = root / "calls"
            calls.mkdir()
            # Record whether the deploy reaches remote work without starting it.
            (root / "scripts/rust-test-gate.sh").write_text(f"touch '{calls}/remote'\nexit 1\n")
            failed = calls / "boundary-failed"
            failed.touch()
            (root / "scripts/harness-boundary.py").write_text(
                "import pathlib, sys\n"
                "assert sys.argv[1:] == ['--lane', 'rust']\n"
                f"failed = pathlib.Path({str(failed)!r}).exists()\n"
                "if failed:\n"
                "    print('FAILED role-material-compile-boundary: fixture :: dynamic-message-pass: did not compile')\n"
                "print(f'RESULT: {int(failed)} failed checks; {int(not failed)} passed')\n"
                "sys.exit(int(failed))\n")
            for name in repository_gates:
                (root / "scripts" / name).write_text(f"open({str(calls / name)!r}, 'w').close()\n")
            deny_list = ".cortexkit/scripts/public-tree-deny.txt"
            (root / deny_list).parent.mkdir(parents=True)
            (root / deny_list).write_text("fixture-private-literal\n")
            (root / "scripts/check-public-tree.py").write_text(
                "import pathlib, sys\n"
                f"assert sys.argv[1:] == ['--deny-list', {deny_list!r}]\n"
                f"pathlib.Path({str(calls / 'public-tree')!r}).touch()\n")
            tools = root / "tools"
            tools.mkdir()
            (tools / "cargo").write_text(f"#!/bin/sh\ntouch '{calls}/cargo'\nexit 1\n")
            (tools / "cargo").chmod(0o755)
            env = {**os.environ, "PATH": str(tools) + os.pathsep + os.environ["PATH"],
                   "HOME": str(root / "home"), "DEPLOYED_SHA": "0" * 40}
            env.pop("QUICK_GATE_PUBLIC_TREE_ONLY", None)
            def deploy():
                return subprocess.run(["sh", str(root / "script/deploy-module.sh"), "core"], cwd=root,
                                      env=env, capture_output=True, text=True)

            result = deploy()
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse((calls / "remote").exists(), "a boundary failure must stop the deploy before any remote lane")
            self.assertFalse((calls / "cargo").exists())
            self.assertIn("FAILED role-material-compile-boundary:", result.stdout)
            self.assertIn("nothing was started on the build server", result.stderr)
            # Every local check still reports, so one deploy attempt names all failures.
            for name in repository_gates:
                self.assertTrue((calls / name).exists(), f"deploy did not run {name}")
            self.assertTrue((calls / "public-tree").exists(), result.stdout + result.stderr)

            failed.unlink()
            result = deploy()
            self.assertTrue((calls / "remote").exists(), result.stdout + result.stderr)

    def test_missing_public_tree_deny_list_fails_local_checks(self):
        stdout = StringIO()
        with tempfile.TemporaryDirectory() as directory, patch.object(gate, "ROOT", Path(directory)), \
                patch.dict(os.environ, {}, clear=True), redirect_stdout(stdout), \
                patch.object(gate.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="")) as run:
            with self.assertRaisesRegex(SystemExit, r"local repository checks failed \(public tree\)"):
                gate.local_checks()
        self.assertIn(".cortexkit/scripts/public-tree-deny.txt", stdout.getvalue())
        self.assertNotIn("scripts/check-public-tree.py", [call.args[0][1] for call in run.call_args_list])

    def test_public_tree_opt_out_still_runs_public_scan_without_deny_list(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(gate, "ROOT", Path(directory)), \
                patch.dict(os.environ, {"QUICK_GATE_PUBLIC_TREE_ONLY": "1"}), redirect_stdout(StringIO()), \
                patch.object(gate.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="")) as run:
            gate.local_checks()
        scans = [call.args[0] for call in run.call_args_list if call.args[0][1] == "scripts/check-public-tree.py"]
        self.assertEqual(scans, [["python3", "scripts/check-public-tree.py"]])

    def test_cheap_repository_checks_left_the_remote_lane(self):
        selection = gate.plan(metadata(), ["script/operator.ts", "crates/prefrontal-core-store/migrations/9.sql"])
        with patch.object(gate, "run") as run:
            gate.execute(selection)
        remote = {" ".join(call.args[1]) for call in run.call_args_list}
        for _, command in gate.LOCAL_CHECKS:
            self.assertNotIn(" ".join(command), remote)

    def test_deploy_requires_quick_gate_before_build_and_place(self):
        text = (ROOT / "script/deploy-module.sh").read_text()
        invocation = 'bash scripts/quick-gate.sh --from "$DEPLOYED_SHA"'
        self.assertIn(invocation, text)
        self.assertLess(text.index(invocation), text.index("cargo build --release"))
        self.assertLess(text.index(invocation), text.index('module-signing.sh" place'))
        self.assertNotIn("rust-test-gate.sh", text)
        wrapper = (ROOT / "scripts/quick-gate.sh").read_text()
        self.assertIn('QUICK_GATE_LOCK_ROOT:-$root/target/quick-gate', wrapper)
        self.assertIn('QUICK_GATE_CHECKOUT_ROOT:-${XDG_CACHE_HOME:-$HOME/.cache}/prefrontal/quick-gate-checkout', wrapper)

    def test_config_check_precedes_placement_and_restart_and_has_no_bypass(self):
        text = (ROOT / "script/deploy-module.sh").read_text()
        check = text.index('if ! "$SRC" --check-config; then')
        self.assertLess(check, text.index('module-signing.sh" place'))
        self.assertLess(check, text.index('--supervisor-restart "$MODULE"'))
        self.assertIn('exit 9', text[check:text.index('# The signing gate', check)])



if __name__ == "__main__":
    unittest.main()
