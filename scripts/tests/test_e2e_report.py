"""Exercise the JUnit transport and selected-test accounting on real files."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "e2e-report.py"


class TestE2eReport(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.xml = self.root / "input.xml"
        self.xml.write_text('<testsuites><testsuite><testcase classname="core::e2e" name="slow" time="9.5"/>'
                            '<testcase classname="core::e2e" name="fast" time="0.01"/></testsuite></testsuites>')
        self.manifest = self.root / "list.json"
        self.manifest.write_text(json.dumps({"rust-suites": {"core::e2e": {"testcases": {
            name: {"filter-match": {"status": "matches"}} for name in ["slow", "fast"]}}}}))

    def run_report(self, *args):
        return subprocess.run(["python3", str(SCRIPT), *map(str, args)], capture_output=True, text=True)

    def test_transport_preserves_every_test_duration(self):
        emitted = self.run_report("emit", self.xml, self.manifest)
        self.assertEqual(emitted.returncode, 0, emitted.stderr)
        log = self.root / "remote.log"
        log.write_text(emitted.stdout)
        dest = self.root / "linux.xml"
        collected = self.run_report("collect", log, dest)
        self.assertEqual(collected.returncode, 0, collected.stderr)
        self.assertEqual(self.xml.read_bytes(), dest.read_bytes())
        rows = json.loads(dest.with_suffix(".json").read_text())
        self.assertEqual([(r["test"], r["seconds"]) for r in rows], [("slow", 9.5), ("fast", 0.01)])
        self.assertIn("2 selected, every test accounted for", collected.stdout)

    def test_missing_test_is_not_a_green_subset(self):
        self.xml.write_text('<testsuites><testcase classname="core::e2e" name="fast" time="0.01"/></testsuites>')
        result = self.run_report("account", self.xml, self.manifest)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing={('core::e2e', 'slow')}", result.stderr)

    def test_empty_duplicate_truncated_or_missing_reports_refuse(self):
        for contents in ["no artifact", "PREFRONTAL_E2E_JUNIT=invalid", "PREFRONTAL_E2E_JUNIT=\n" * 2]:
            with self.subTest(contents=contents):
                log = self.root / "remote.log"
                log.write_text(contents)
                self.assertNotEqual(self.run_report("collect", log, self.root / "linux.xml").returncode, 0)
        self.xml.write_text("<testsuites/>")
        self.assertNotEqual(self.run_report("emit", self.xml, self.manifest).returncode, 0)


if __name__ == "__main__":
    unittest.main()
