"""Check the per-process runner's complete ambient-root fence."""
import json
import os
from pathlib import Path
import subprocess
import stat
import tempfile
import unittest

RUNNER = Path(__file__).resolve().parents[1] / "e2e-test-runner.sh"
ROOTS = ["HOME", "XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME",
         "XDG_CACHE_HOME", "XDG_RUNTIME_DIR", "TMPDIR", "PREFRONTAL_WORKTREE_ROOT"]


class TestE2eRunner(unittest.TestCase):
    def test_every_ambient_default_is_private_and_cleaned(self):
        code = "import os,json; print(json.dumps(dict(os.environ)))"
        env = dict(os.environ, SUBC_MODULE_ID="poison", SUBC_LAUNCH_NONCE="poison",
                   SUBC_LAUNCH_NONCE_FD="42")
        children = [subprocess.Popen(["bash", str(RUNNER), "python3", "-c", code],
                                     env=env, stdout=subprocess.PIPE, text=True)
                    for _ in range(2)]
        outputs = []
        for child in children:
            output, _ = child.communicate(timeout=10)
            self.assertEqual(child.returncode, 0)
            outputs.append(json.loads(output))
        for name in ROOTS:
            self.assertNotEqual(outputs[0][name], outputs[1][name], name)
            for output in outputs:
                self.assertNotEqual(output[name], env.get(name), name)
                self.assertFalse(Path(output[name]).exists(), name)
                self.assertEqual(Path(output[name]).parent, Path(output["HOME"]).parent)
        for name in ["SUBC_MODULE_ID", "SUBC_LAUNCH_NONCE", "SUBC_LAUNCH_NONCE_FD"]:
            for output in outputs:
                self.assertNotIn(name, output)
        self.assertEqual(outputs[0]["CARGO_HOME"], env.get("CARGO_HOME", env["HOME"] + "/.cargo"))

    def test_failure_status_survives_cleanup(self):
        result = subprocess.run(["bash", str(RUNNER), "bash", "-c", "exit 19"])
        self.assertEqual(result.returncode, 19)

    def test_readonly_hooks_are_removed_without_touching_external_links(self):
        with tempfile.TemporaryDirectory() as folder:
            outside = Path(folder) / "outside"
            outside.mkdir()
            external = outside / "applypatch-msg"
            external.write_text("external sentinel")
            external.chmod(0o555)
            outside.chmod(0o555)
            temps = Path(folder) / "temps"
            temps.mkdir()
            code = '''import json,os,pathlib,sys
root = pathlib.Path(os.environ["HOME"]).parent
hooks = pathlib.Path(os.environ["TMPDIR"]) / "stable-bin/mason-hooks/digest"
hooks.mkdir(parents=True)
(hooks / "applypatch-msg").write_text("hook")
os.symlink(sys.argv[1], root / "outside-link", target_is_directory=True)
os.link(pathlib.Path(sys.argv[1]) / "applypatch-msg", root / "hardlinked-hook")
for path in [hooks, hooks.parent, hooks.parent.parent]:
    path.chmod(0o555)
print(json.dumps(str(root)))
'''
            try:
                result = subprocess.run(["bash", str(RUNNER), "python3", "-c", code, str(outside)],
                                        env=dict(os.environ, TMPDIR=str(temps)), capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertFalse(Path(json.loads(result.stdout)).exists())
                self.assertEqual(external.read_text(), "external sentinel")
                self.assertEqual(stat.S_IMODE(external.stat().st_mode), 0o555)
                self.assertEqual(stat.S_IMODE(outside.stat().st_mode), 0o555)
            finally:
                outside.chmod(0o755)

    def test_cleanup_failure_warns_without_replacing_test_status(self):
        with tempfile.TemporaryDirectory() as folder:
            fake_python = Path(folder) / "python3"
            fake_python.write_text("#!/bin/sh\necho cleanup-executor-failed >&2\nexit 77\n")
            fake_python.chmod(0o755)
            env = dict(os.environ, PATH=folder + os.pathsep + os.environ["PATH"], TMPDIR=folder)
            for status in (0, 19):
                with self.subTest(status=status):
                    result = subprocess.run(["bash", str(RUNNER), "bash", "-c",
                                             'printf "%s\\n" "$HOME"; exit ' + str(status)],
                                            env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, status)
                    root = Path(result.stdout.strip()).parent
                    self.assertIn("warning: e2e cleanup could not remove " + str(root), result.stderr)


if __name__ == "__main__":
    unittest.main()
