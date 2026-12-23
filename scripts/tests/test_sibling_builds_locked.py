"""The test gate's sibling pre-build must build with --locked.

The trusted gate pre-builds the real daemons from adjacent checkouts before
the e2e lane. Without --locked, cargo rewrites a
sibling's tracked Cargo.lock whenever it lags that repo's path dependencies,
so a prefrontal test run leaves an edit in another repository's working tree.

The gate used to run its own shell `cargo build --locked` into a directory the
e2e rigs never read. It now pre-builds through the rigs' own helper
(prefrontal_test_support::build_sibling_binary, via the ignored
`sibling_cache::tests::gate_prebuild_siblings` entry point), whose cargo
command is prefrontal_test_support::sibling_cargo_build; that function has its
own behavioural test for --locked. This checks the wiring: the gate goes
through the helper, the helper builds with sibling_cargo_build, and any shell
`cargo build` the gate still runs is locked too.
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GATE = ROOT / "scripts/rust-test-gate.sh"
SUPPORT = ROOT / "crates/prefrontal-test-support/src"


def code_lines(text):
    """Every non-comment line of the script."""
    return [
        (number, line)
        for number, line in enumerate(text.splitlines(), start=1)
        if not line.lstrip().startswith("#")
    ]


def rust_fn(text, name):
    """The source of one top-level or nested Rust function, by name."""
    start = re.search(rf"\bfn {name}\b", text)
    assert start, f"no fn {name}"
    depth, index, opened = 0, start.start(), False
    while index < len(text):
        char = text[index]
        if char == "{":
            depth, opened = depth + 1, True
        elif char == "}":
            depth -= 1
            if opened and depth == 0:
                return text[start.start() : index + 1]
        index += 1
    raise AssertionError(f"unterminated fn {name}")


class SiblingBuildsLocked(unittest.TestCase):
    def test_every_gate_cargo_build_is_locked(self):
        lines = code_lines(GATE.read_text())
        # The gate pre-builds siblings through the rig helper; without that
        # call the helper check below would look at code the gate never runs.
        self.assertTrue(
            any("sibling_cache::tests::gate_prebuild_siblings" in line for _, line in lines),
            "rust-test-gate.sh does not pre-build siblings through the test helper",
        )
        for number, line in lines:
            if re.search(r"\bcargo build\b", line):
                with self.subTest(line=number):
                    self.assertIn("--locked", line, f"rust-test-gate.sh:{number}: {line.strip()}")

    def test_the_helper_the_gate_calls_builds_locked(self):
        cache = (SUPPORT / "sibling_cache.rs").read_text()
        entry = rust_fn(cache, "gate_prebuild_siblings")
        self.assertIn("build_sibling_binary(", entry)
        self.assertIn("sibling_cargo_build(", rust_fn(cache, "build_sibling_binary"))
        build = rust_fn((SUPPORT / "lib.rs").read_text(), "sibling_cargo_build")
        self.assertRegex(build, r'\.args\(\["build", "--locked"')


if __name__ == "__main__":
    unittest.main()
