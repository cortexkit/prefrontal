"""Candidate configuration checks must fail before placement or a restart."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class DeployConfig(unittest.TestCase):
    def test_routing_deploy_refuses_before_any_build_or_placement(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tools = root / "tools"
            tools.mkdir()
            marker = root / "called"
            for command in ("cargo", "git", "bun"):
                tool = tools / command
                tool.write_text(f'#!/bin/sh\ntouch "{marker}"\nexit 70\n')
                tool.chmod(0o755)
            result = subprocess.run(["sh", str(ROOT / "script/deploy-module.sh"), "routing"],
                cwd=ROOT, env={**os.environ, "HOME": str(root), "PATH": str(tools) + os.pathsep + os.environ["PATH"]},
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
            self.assertIn("striatum/script/deploy-module.sh", result.stderr)
            self.assertFalse(marker.exists(), "routing refusal must precede all deployment work")
            self.assertFalse((root / ".local").exists())

    def test_rejected_config_leaves_installed_binary_and_supervisor_untouched(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for directory in ("script", "scripts", "tools", ".local/share/cortexkit/bin"):
                (root / directory).mkdir(parents=True)
            shutil.copyfile(ROOT / "script/deploy-module.sh", root / "script/deploy-module.sh")
            (root / "scripts/quick-gate.sh").write_text("exit 0\n")
            marker = root / "placed"
            (root / "script/module-signing.sh").write_text(f'touch "{marker}"; exit 1\n')
            installed = root / ".local/share/cortexkit/bin/ck-prefrontal"
            installed_bytes = '#!/bin/sh\necho \'{"manifest":{"provenance":{"build_git_sha":"0123456789012345678901234567890123456789"}}}\'\n'
            installed.write_text(installed_bytes)
            installed.chmod(0o755)
            candidate = root / "candidate/ck-prefrontal"
            candidate.parent.mkdir()
            candidate.write_text('#!/bin/sh\n[ "$1" = --check-config ] || exit 70\necho "invalid core config" >&2\nexit 1\n')
            candidate.chmod(0o755)
            cargo = root / "tools/cargo"
            cargo.write_text("#!/bin/sh\nprintf '%s\\n' '" + json.dumps({"reason": "compiler-artifact", "executable": str(candidate)}) + "'\n")
            cargo.chmod(0o755)
            git = root / "tools/git"
            git.write_text('#!/bin/sh\nif [ "$1" = -C ]; then shift 2; fi\ncase "$1" in rev-parse) echo 0123456789012345678901234567890123456789 ;; status|cat-file|diff|ls-files) ;; *) exit 71 ;; esac\n')
            git.chmod(0o755)
            sqlite = root / "tools/sqlite3"
            sqlite.write_text('#!/bin/sh\ncase "$3" in *"count(*)"*) echo 0 ;; esac\n')
            sqlite.chmod(0o755)
            result = subprocess.run(["sh", str(root / "script/deploy-module.sh"), "core"], cwd=root,
                env={**os.environ, "HOME": str(root), "PATH": str(root / "tools") + os.pathsep + os.environ["PATH"],
                     "DEPLOYED_SHA": "0123456789012345678901234567890123456789"}, capture_output=True, text=True)
            self.assertEqual(result.returncode, 9, result.stdout + result.stderr)
            self.assertIn("invalid core config", result.stderr)
            self.assertEqual(installed.read_text(), installed_bytes)
            self.assertFalse(marker.exists(), "config rejection must precede the placement helper")


@unittest.skipUnless(os.environ.get("DEPLOY_CONFIG_CORE_BIN"),
                     "set native candidate paths to exercise the real CLI modes")
class NativeConfigCLI(unittest.TestCase):
    def invoke(self, kind, root):
        return subprocess.run([os.environ[f"DEPLOY_CONFIG_{kind}_BIN"], "--check-config"], cwd=root,
            env={**os.environ, "HOME": str(root), "XDG_CONFIG_HOME": str(root / "config"),
                 "XDG_DATA_HOME": str(root / "data"), "SUBC_LAUNCH_NONCE_FD": "", "SUBC_LAUNCH_NONCE": ""},
            capture_output=True, text=True, timeout=15)

    def test_core_startup_budget_validation_has_no_writes(self):
        for contents, ok in (("{}", True), ('{"workers":{"build_jobs":4}}', True),
                             ('{"workers":{"build_jobs":"bad"}}', False), ("{", False)):
            with self.subTest(contents=contents), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                config = root / "config/cortexkit"
                config.mkdir(parents=True)
                (config / "prefrontal.jsonc").write_text(contents)
                result = self.invoke("CORE", root)
                self.assertEqual(result.returncode == 0, ok, result.stdout + result.stderr)
                self.assertFalse((root / "data").exists())


if __name__ == "__main__":
    unittest.main()
