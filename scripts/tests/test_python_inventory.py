"""A new test goes in a discovered folder or needs a launcher."""

from pathlib import Path
import runpy
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
GATE = runpy.run_path(str(ROOT / "scripts/python-tests.py"))


class PythonInventory(unittest.TestCase):
    def test_new_suite_is_discovered_and_stranded_test_is_reported(self):
        unit = Path("script/tests/new-suite/test_fixture.py")
        native = Path("scripts/tests/native/test_native.py")
        stranded = Path("scripts/support/stranded.py")
        source = "import unittest\nclass Case(unittest.TestCase):\n    def test_example(self):\n        pass\n"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for path in (unit, native, stranded):
                full = root / path
                full.parent.mkdir(parents=True, exist_ok=True)
                full.write_text(source)
            suites, unassigned = GATE["inventory"](root, [unit, native, stranded])
            self.assertEqual(suites, {"unit": [unit], "native": [native]})
            self.assertEqual(unassigned, [stranded])
