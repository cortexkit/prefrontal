#!/usr/bin/env python3
"""Run repository Python tests by folder and reject unassigned test files."""

import ast
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
NATIVE = Path("scripts/tests/native")
UNIT_ROOTS = (Path("scripts/tests"), Path("script"))
CI = Path(".github/workflows/ci.yml")
RUST_GATE = Path("scripts/rust-test-gate.sh")
BUILD_SLOT = Path("crates/prefrontal-build-slot/tests/it")

# These files are run as part of another check rather than imported by unittest.
DELEGATED = {
    Path("scripts/orientation-docs.py"): (CI, "python3 scripts/orientation-docs.py"),
    Path("scripts/test-dev-binaries.py"): (RUST_GATE, "python3 scripts/test-dev-binaries.py"),
    BUILD_SLOT / "lifecycle.py": (BUILD_SLOT / "wrapper.rs", '"/tests/it/lifecycle.py"'),
    BUILD_SLOT / "build_budget.py": (BUILD_SLOT / "lifecycle.py", "from build_budget import BuildBudgetTests"),
}


def python_files(root):
    output = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py"],
        cwd=root,
    )
    return sorted({Path(name) for name in output.decode().split("\0") if name})


def is_test_file(source):
    if b"unittest" not in source:
        return False
    return any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_")
        for node in ast.walk(ast.parse(source))
    )


def inventory(root, files):
    suites = {"unit": [], "native": []}
    unassigned = []
    for path in files:
        full = root / path
        if not full.is_file() or not is_test_file(full.read_bytes()):
            continue
        if NATIVE in path.parents:
            suites["native"].append(path)
        elif any(folder in path.parents for folder in UNIT_ROOTS):
            suites["unit"].append(path)
        else:
            launcher, command = DELEGATED.get(path, (None, None))
            if launcher is None or not (root / launcher).is_file() or command not in (root / launcher).read_text():
                unassigned.append(path)
    return suites, unassigned


def main(argv):
    if len(argv) != 1 or argv[0] not in {"unit", "native"}:
        print("usage: python-tests.py {unit|native}", file=sys.stderr)
        return 2
    suites, unassigned = inventory(ROOT, python_files(ROOT))
    for path in unassigned:
        print(f"unassigned Python test file: {path}", file=sys.stderr)
    if unassigned:
        return 1
    paths = suites[argv[0]]
    if not paths:
        print(f"no Python tests discovered in the {argv[0]} lane", file=sys.stderr)
        return 1
    return subprocess.call([sys.executable, "-m", "unittest", "-v", *paths], cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
