"""Check exact-path Git trust under simulated foreign snapshot ownership."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
CHECK = ROOT / "scripts/e2e-git-snapshots.sh"


class TestE2eGitSnapshots(unittest.TestCase):
    def test_remote_preflight_trusts_only_each_explicit_repository(self):
        with tempfile.TemporaryDirectory(prefix="snapshot git trust ") as folder:
            root = Path(folder)
            repos, heads = [], []
            env = dict(os.environ)
            for name in ("GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"):
                env.pop(name, None)
            for name in ("prefrontal", "subconscious", "fixture-companion", "commons", "broca"):
                repo = root / name
                repo.mkdir()
                subprocess.run(["git", "-C", str(repo), "init", "-q"], env=env, check=True)
                subprocess.run(["git", "-C", str(repo), "-c", "user.name=Test", "-c",
                                "user.email=robin@example.com", "commit", "--allow-empty", "-qm", "fixture"],
                               env=env, check=True)
                heads.append(subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"],
                                                     env=env, text=True).strip())
                repos.append(repo)
            global_config = root / "global.gitconfig"
            global_config.write_text("[user]\nname = unchanged\n")
            before = [(repo / ".git/config").read_bytes() for repo in repos]
            env.update(GIT_TEST_ASSUME_DIFFERENT_OWNER="1", GIT_CONFIG_GLOBAL=str(global_config),
                       GIT_CONFIG_NOSYSTEM="1")
            untrusted = subprocess.run(["git", "-C", str(repos[1]), "rev-parse", "HEAD"],
                                       env=env, capture_output=True, text=True)
            self.assertNotEqual(untrusted.returncode, 0, "ownership control must fail without scoped trust")
            self.assertIn("dubious ownership", untrusted.stderr)
            checked = subprocess.run(["bash", str(CHECK), *map(str, repos)],
                                     env=env, capture_output=True, text=True)
            self.assertEqual(checked.returncode, 0, checked.stderr)
            self.assertEqual(checked.stdout.splitlines(), heads)
            self.assertEqual(global_config.read_text(), "[user]\nname = unchanged\n")
            self.assertEqual([(repo / ".git/config").read_bytes() for repo in repos], before)
            after = subprocess.run(["git", "-C", str(repos[1]), "rev-parse", "HEAD"],
                                   env=env, capture_output=True, text=True)
            self.assertNotEqual(after.returncode, 0, "trust must not persist outside the Git invocation")

    def test_remote_script_and_rust_readers_use_the_scoped_trust_paths(self):
        gate = (ROOT / "scripts/rust-test-gate.sh").read_text()
        lane = gate[gate.index("remote_e2e_lane() {"):gate.index("e2e_side() {")]
        self.assertIn('for sibling in "${gate_sibling_names[@]}"', lane)
        self.assertIn(r'snapshot_args="$snapshot_args \"\$PWD/../$sibling\""', lane)
        self.assertIn(r'bash scripts/e2e-git-snapshots.sh \"\$PWD\"$snapshot_args', lane)
        lib = (ROOT / "crates/prefrontal-test-support/src/lib.rs").read_text()
        helper = lib[lib.index("pub fn snapshot_git_command("):lib.index("#[cfg(all(test, unix))]")]
        self.assertIn(".canonicalize()", helper)
        self.assertIn('.arg("-c")', helper)
        self.assertIn('.arg(format!("safe.directory={}", repo.display()))', helper)
        self.assertRegex(helper, r'\.arg\("-C"\)\s*\.arg\(repo(?:\.as_ref\(\))?\)')
        self.assertNotIn("safe.directory=*", helper)
        cache = (ROOT / "crates/prefrontal-test-support/src/sibling_cache.rs").read_text()
        identity = cache[cache.index("fn git("):cache.index("pub fn sibling_revision(")]
        self.assertIn("crate::snapshot_git_command(repo)", identity)
        acceptance = (ROOT / "crates/prefrontal-core-module/tests/e2e/manager_llm_runner_acceptance_e2e.rs").read_text()
        self.assertEqual(acceptance.count("prefrontal_test_support::snapshot_git_command(repo)"), 2)


if __name__ == "__main__":
    unittest.main()
