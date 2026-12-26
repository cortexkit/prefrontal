#!/usr/bin/env python3
"""Check the core module's build script in a tiny, isolated Cargo workspace."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class BuildProvenance(unittest.TestCase):
    def test_build_script_inputs(self):
        repo = Path(__file__).resolve().parent.parent
        sha = "0123456789abcdef0123456789abcdef01234567"
        cases = [({}, "unknown", "true"),
                 ({"CK_BUILD_GIT_SHA": sha, "CK_BUILD_GIT_DIRTY": "false"}, sha, "false"),
                 ({"CK_BUILD_GIT_SHA": sha, "CK_BUILD_GIT_DIRTY": "true"}, sha, "true"),
                 ({"CK_BUILD_GIT_SHA": sha}, sha, "true"),
                 ({"CK_BUILD_GIT_SHA": "invalid", "CK_BUILD_GIT_DIRTY": "false"}, "unknown", "false")]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "crates/probe"
            (package / "src").mkdir(parents=True)
            (package / "Cargo.toml").write_text(
                '[package]\nname = "build-provenance-probe"\nversion = "0.1.0"\nedition = "2021"\n'
                '[build-dependencies]\nsha2 = "0.10"\n')
            (package / "src/main.rs").write_text(
                'fn main() { println!("{} {} {} {}", env!("PREFRONTAL_BUILD_GIT_SHA"), '
                'env!("PREFRONTAL_BUILD_GIT_DIRTY"), env!("PREFRONTAL_BUILD_LOCK_DIGEST"), '
                'option_env!("PREFRONTAL_BUILD_SLOT_BINARY").is_some()); }\n')
            lock = root / "Cargo.lock"
            lock.write_bytes(b"workspace lock fixture\n")
            expected_digest = hashlib.sha256(lock.read_bytes()).hexdigest()
            env = {k: v for k, v in os.environ.items() if k not in
                   ("CK_BUILD_GIT_SHA", "CK_BUILD_GIT_DIRTY", "CARGO_TARGET_DIR", "PREFRONTAL_BUILD_SLOT_BINARY")}
            shutil.copy2(repo / "crates/prefrontal-core-module/build.rs", package / "build.rs")
            # Keep the helper source available so the probe can detect a redundant
            # build by checking whether PREFRONTAL_BUILD_SLOT_BINARY was set.
            shutil.copytree(repo / "crates/prefrontal-build-slot", root / "crates/prefrontal-build-slot")
            for inputs, expected_sha, expected_dirty in cases:
                with self.subTest(inputs=inputs):
                    result = subprocess.run(["cargo", "run", "--quiet", "--offline"], cwd=package,
                                            env={**env, **inputs}, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.strip(), f"{expected_sha} {expected_dirty} {expected_digest} false")


if __name__ == "__main__":
    unittest.main()
