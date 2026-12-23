#!/usr/bin/env python3
"""macOS integration tests; all signing and placement happens in temporary directories."""
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
SPEC = importlib.util.spec_from_file_location("gate", ROOT / "script/verify-module-signing.py")
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


@unittest.skipUnless(shutil.which("codesign"), "requires macOS codesign")
class SigningTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)
        source = self.dir / "main.c"
        source.write_text("int main(void) { return 0; }\n")
        self.binary = self.dir / "rust-like"
        subprocess.run(["clang", str(source), "-o", str(self.binary)], check=True)

    def sign(self, *options):
        subprocess.run(["codesign", "-f", "-s", "-", *options, str(self.binary)], check=True)

    def test_non_runtime_copy_refuses(self):
        self.sign()
        with self.assertRaisesRegex(ValueError, "missing hardened runtime"):
            gate.verify(str(self.binary), "core")
        print("non-runtime copy: REFUSED missing hardened runtime flag")

    def test_plain_runtime_passes(self):
        self.sign("-o", "runtime")
        gate.verify(str(self.binary), "routing")
        print("plain runtime copy: PASS")

    def test_get_task_allow_refuses(self):
        import plistlib
        plist = self.dir / "debug.plist"
        plist.write_bytes(plistlib.dumps({"com.apple.security.get-task-allow": True}))
        self.sign("-o", "runtime", "--entitlements", str(plist))
        with self.assertRaisesRegex(ValueError, "get-task-allow"):
            gate.verify(str(self.binary), "core")

    def test_placed_not_staged_and_rollback(self):
        dest = self.dir / "placed"
        dest.write_bytes(b"old binary")
        wrapper_dir = self.dir / "tools"
        wrapper_dir.mkdir()
        wrapper = wrapper_dir / "codesign"
        # Remove the hardened-runtime flag only at the destination; a gate that
        # mistakenly inspects the correctly signed staging copy would accept it.
        wrapper.write_text('#!/bin/bash\nif [[ "$*" == *"-f -s"* && "${!#}" == "$TEST_DEST" ]]; then\n'
                           '  exec /usr/bin/codesign -f -s - "$TEST_DEST"\nfi\n'
                           'exec /usr/bin/codesign "$@"\n')
        wrapper.chmod(0o755)
        result = subprocess.run(["sh", str(ROOT / "script/module-signing.sh"), "place",
                                 str(self.binary), "core", str(dest)], capture_output=True, text=True,
                                env={**os.environ, "PATH": f"{wrapper_dir}:{os.environ['PATH']}", "TEST_DEST": str(dest)})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing hardened runtime", result.stderr)
        self.assertEqual(dest.read_bytes(), b"old binary")
        print(result.stderr.strip())
        subprocess.run(["sh", str(ROOT / "script/module-signing.sh"), "place",
                        str(self.binary), "core", str(dest)], check=True)
        gate.verify(str(dest), "core")



if __name__ == "__main__":
    unittest.main(verbosity=2)
