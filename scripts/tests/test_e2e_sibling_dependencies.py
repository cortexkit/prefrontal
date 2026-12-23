"""Verify the explicit offline Broca dependency requirement and startup diagnostics."""
from pathlib import Path
import tempfile
import unittest

from scripts.tests.test_rust_test_gate_lanes import run_gate


class TestE2eSiblingDependencies(unittest.TestCase):
    def test_prepare_hook_names_missing_aimock_and_accepts_installed_cli(self):
        with tempfile.TemporaryDirectory(prefix="e2e dependency fixture ") as folder:
            workspace = Path(folder) / "prefrontal"
            workspace.mkdir()
            result = run_gate("e2e-sibling-dependencies", RUST_TEST_GATE_FIXTURE_REPO_ROOT=str(workspace))
            self.assertNotEqual(result.returncode, 0)
            cli = Path(folder) / "broca/node_modules/@copilotkit/aimock/dist/cli.js"
            self.assertIn("aimock requirement missing: broca sibling has no installed dependencies", result.stderr)
            self.assertIn("@copilotkit/aimock/dist/cli.js", result.stderr)
            cli.parent.mkdir(parents=True)
            cli.write_text("fixture")
            result = run_gate("e2e-sibling-dependencies", RUST_TEST_GATE_FIXTURE_REPO_ROOT=str(workspace))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
