"""Check the generated argument array and exercise Cargo's actual runner parsing."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
GENERATOR = ROOT / "scripts/e2e-runner-config.py"


class TestE2eRunnerConfig(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory(prefix="e2e runner config ")
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.script = self.root / "runner scripts/e2e-test-runner.sh"
        self.script.parent.mkdir()
        shutil.copyfile(ROOT / "scripts/e2e-test-runner.sh", self.script)
        self.config = self.root / "cargo runner.toml"

    def generate(self, target):
        subprocess.run([sys.executable, str(GENERATOR), str(self.script), target, str(self.config)], check=True)

    def test_runner_arguments_have_no_literal_quotes_and_script_exists(self):
        self.generate("x86_64-unknown-linux-gnu")
        lines = self.config.read_text().splitlines()
        self.assertEqual(lines[0], "[target.x86_64-unknown-linux-gnu]")
        self.assertTrue(lines[1].startswith("runner = "))
        runner = json.loads(lines[1].removeprefix("runner = "))
        self.assertEqual(runner, ["bash", str(self.script.resolve())])
        for argument in runner:
            self.assertNotIn('"', argument)
            self.assertNotIn("'", argument)
        self.assertTrue(Path(runner[1]).is_file())
        result = subprocess.run([*runner, "bash", "-c", "exit 23"])
        self.assertEqual(result.returncode, 23)

    def test_path_without_spaces_is_a_string_runner_that_merges_with_a_string(self):
        # The repository's .cargo/config.toml sets a string runner on macOS;
        # Cargo refuses to merge an array into it ("expected string, but found
        # array"), so a whitespace-free path must be written as a string.
        plain = tempfile.TemporaryDirectory(prefix="e2e-runner-config-")
        self.addCleanup(plain.cleanup)
        script = Path(plain.name) / "e2e-test-runner.sh"
        shutil.copyfile(ROOT / "scripts/e2e-test-runner.sh", script)
        config = Path(plain.name) / "runner.toml"
        subprocess.run([sys.executable, str(GENERATOR), str(script), "aarch64-apple-darwin", str(config)], check=True)
        line = config.read_text().splitlines()[1]
        self.assertEqual(json.loads(line.removeprefix("runner = ")), f"bash {script.resolve()}")

    @unittest.skipUnless(sys.platform.startswith("linux"), "real Cargo runner regression builds only on Linux")
    def test_real_cargo_runs_test_through_script_with_spaces(self):
        version = subprocess.check_output(["rustc", "-vV"], text=True)
        target = next(line.removeprefix("host: ") for line in version.splitlines() if line.startswith("host: "))
        self.generate(target)
        crate = self.root / "fixture crate"
        (crate / "src").mkdir(parents=True)
        (crate / "Cargo.toml").write_text('[package]\nname = "runner-quoting-probe"\nversion = "0.1.0"\nedition = "2021"\n')
        (crate / "src/lib.rs").write_text('''#[test]
fn target_runner_applies_private_home() {
    let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
    let tmp = std::path::PathBuf::from(std::env::var_os("TMPDIR").unwrap());
    assert_eq!(home.parent(), tmp.parent());
    assert_eq!(home.file_name().unwrap(), "home");
    assert!(std::env::var_os("SUBC_MODULE_ID").is_none());
}
''')
        env = dict(os.environ, CARGO_TARGET_DIR=str(self.root / "target"), CARGO_TERM_COLOR="never",
                   SUBC_MODULE_ID="poison")
        for name in ["GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0",
                     "CARGO_TARGET_" + target.upper().replace("-", "_") + "_RUNNER"]:
            env.pop(name, None)
        result = subprocess.run(["cargo", "--config", str(self.config), "test", "--offline", "--lib",
                                 "--manifest-path", str(crate / "Cargo.toml")],
                                env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("test target_runner_applies_private_home ... ok", result.stdout)
        self.assertIn("1 passed; 0 failed", result.stdout)
        result = subprocess.run(["cargo", "nextest", "run", "--config", str(self.config), "--offline", "--lib",
                                 "--manifest-path", str(crate / "Cargo.toml"), "-j", "1"],
                                env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("1 test run: 1 passed", result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
