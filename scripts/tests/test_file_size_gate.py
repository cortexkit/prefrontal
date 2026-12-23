import importlib.util
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "file-size-gate.py"
SPEC = importlib.util.spec_from_file_location("file_size_gate", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
file_size_gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(file_size_gate)


class FileSizeGateTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.allow = self.root / "scripts/file-size.allow"
        self.allow.parent.mkdir()
        self.allow.write_text("", encoding="utf-8")
        self.source = "crates/sample/src/runtime.rs"

    def write_source(self, path, lines, header=""):
        source = self.root / path
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text(header + "// source\n" * (lines - header.count("\n")), encoding="utf-8")

    def allow_source(self, ceiling):
        self.allow.write_text(
            f"{self.source} {ceiling} runs sample operations\n", encoding="utf-8"
        )

    def assert_source_rejected(self):
        errors = file_size_gate.check(self.root)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn(self.source, errors[0])

    def test_unlisted_file_over_cap_fails(self):
        self.write_source(self.source, 5001)
        self.assert_source_rejected()

    def test_unlisted_file_at_cap_passes(self):
        self.write_source(self.source, 5000)
        self.assertEqual(file_size_gate.check(self.root), [])

    def test_test_files_are_exempt(self):
        for path in (
            "crates/sample/src/tests.rs",
            "crates/sample/src/runtime_tests.rs",
            "crates/sample/src/runtime/tests/helpers.rs",
            "crates/sample/src/runtime_tests/runner/lifecycle.rs",
        ):
            self.write_source(path, 5001)
        self.assertEqual(file_size_gate.check(self.root), [])

    def test_generated_source_with_marker_in_header_is_exempt(self):
        self.write_source(self.source, 5001, "\n" * 4 + "// @generated\n")
        self.assertEqual(file_size_gate.check(self.root), [])

    def test_generated_marker_outside_header_does_not_exempt_source(self):
        for header in ("\n" * 5 + "// @generated\n", 'const MARKER: &str = "@generated";\n'):
            with self.subTest(header=header):
                self.write_source(self.source, 5001, header)
                self.assert_source_rejected()

    def test_listed_file_at_its_ceiling_passes(self):
        self.write_source(self.source, 5001)
        self.allow_source(5001)
        self.assertEqual(file_size_gate.check(self.root), [])

    def test_listed_file_over_its_ceiling_fails(self):
        self.write_source(self.source, 5002)
        self.allow_source(5001)
        self.assert_source_rejected()

    def test_listed_file_that_shrank_needs_its_ceiling_lowered(self):
        self.write_source(self.source, 5001)
        self.allow_source(5002)
        self.assert_source_rejected()

    def test_listed_file_that_no_longer_exists_needs_row_removed(self):
        self.allow_source(5001)
        self.assert_source_rejected()

    def test_listed_file_under_cap_needs_row_removed(self):
        self.write_source(self.source, 4999)
        self.allow_source(5001)
        self.assert_source_rejected()
        self.allow.write_text("", encoding="utf-8")
        self.assertEqual(file_size_gate.check(self.root), [])


if __name__ == "__main__":
    unittest.main()
