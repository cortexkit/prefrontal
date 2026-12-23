"""Parent death must stop the daemon even when harness destructors cannot run."""
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest

WATCHER = Path(__file__).resolve().parents[2] / "crates/prefrontal-test-support/src/test-daemon-watch.py"


class TestDaemonWatch(unittest.TestCase):
    def test_sigkill_of_harness_reaps_daemon_and_separate_module_group(self):
        with tempfile.TemporaryDirectory(prefix="prefrontal-parent-watch-") as root:
            root = Path(root)
            daemon = root / "ckdev-daemon"
            daemon.write_text("#!/usr/bin/env python3\nimport os, subprocess, time\n"
                              "from pathlib import Path\n"
                              "p = subprocess.Popen(['sleep', '600'], start_new_session=True)\n"
                              f"Path({str(root / 'pids')!r}).write_text(f'{{os.getpid()}} {{p.pid}}')\n"
                              "time.sleep(600)\n")
            daemon.chmod(0o755)
            harness = subprocess.Popen(["python3", "-c",
                "import subprocess, time; "
                f"watcher = subprocess.Popen(['python3', {str(WATCHER)!r}, {str(daemon)!r}], "
                "stdin=subprocess.PIPE, start_new_session=True); time.sleep(600)"])
            pids = []
            try:
                deadline = time.monotonic() + 5
                while not (root / "pids").exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue((root / "pids").exists(), "daemon did not start")
                pids = list(map(int, (root / "pids").read_text().split()))
                for pid in pids:
                    os.kill(pid, 0)  # Positive control: both processes really run.
                harness.kill()
                harness.wait(timeout=5)
                deadline = time.monotonic() + 5
                while any(self.alive(pid) for pid in pids) and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertFalse(any(self.alive(pid) for pid in pids), f"leaked daemon/module {pids}")
            finally:
                harness.kill()
                harness.wait(timeout=5)
                for pid in pids:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    @staticmethod
    def alive(pid):
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False


if __name__ == "__main__":
    unittest.main(verbosity=2)
