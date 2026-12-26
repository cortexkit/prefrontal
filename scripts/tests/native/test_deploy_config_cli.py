"""Requires DEPLOY_CONFIG_CORE_BIN: a built ck-prefrontal to run --check-config."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class NativeConfigCLI(unittest.TestCase):
    def test_core_startup_budget_validation_has_no_writes(self):
        core = os.environ["DEPLOY_CONFIG_CORE_BIN"]
        for contents, ok in (("{}", True), ('{"workers":{"build_jobs":4}}', True),
                             ('{"workers":{"build_jobs":"bad"}}', False), ("{", False)):
            with self.subTest(contents=contents), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                config = root / "config/cortexkit"
                config.mkdir(parents=True)
                (config / "prefrontal.jsonc").write_text(contents)
                result = subprocess.run(
                    [core, "--check-config"], cwd=root,
                    env={**os.environ, "HOME": str(root), "XDG_CONFIG_HOME": str(root / "config"),
                         "XDG_DATA_HOME": str(root / "data"), "SUBC_LAUNCH_NONCE_FD": "", "SUBC_LAUNCH_NONCE": ""},
                    capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(result.returncode == 0, ok, result.stdout + result.stderr)
                self.assertFalse((root / "data").exists())


if __name__ == "__main__":
    unittest.main()
