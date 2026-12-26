#!/usr/bin/env python3
"""Hold prefrontal-runtime-tests to the dependency features of prefrontal-core-module's tests.

Both packages test the same library, and a worker builds one after the other. Where Cargo
resolves a dependency with other features for one of them, it compiles that dependency and
everything above it a second time, and nobody notices except by waiting.
"""
from collections import defaultdict
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
LIBRARY = "prefrontal-core-module"
# Every command that builds the library's tests names these; the other package always has them.
LIBRARY_FEATURES = "fault-seams,test-support"
TESTS = "prefrontal-runtime-tests"


def parse(tree):
    """{package: the feature sets it is built with}. A build script's dependencies are resolved
    apart from the rest, so one package can have two sets."""
    resolved = defaultdict(set)
    for line in tree.splitlines():
        package, separator, features = line.removesuffix(" (*)").partition("|")
        if separator:
            resolved[package].add(features)
    return dict(resolved)


def resolve(package, root=ROOT):
    features = ["--features", LIBRARY_FEATURES] if package == LIBRARY else []
    return parse(subprocess.check_output(
        ["cargo", "tree", "--color=never", "--locked", "--package", package, *features, "--edges", "normal,build,dev",
         "--target", "all", "--prefix", "none", "--format", "{p}|{f}"], cwd=root, text=True))


def differences(library, tests):
    def show(sets):
        return " and ".join(f"[{features}]" for features in sorted(sets))

    return [f"{package}: {LIBRARY} builds it with {show(library[package])}, {TESTS} with {show(tests[package])}"
            for package in sorted(library.keys() & tests.keys()) if library[package] != tests[package]]


def main():
    try:
        library, tests = resolve(LIBRARY), resolve(TESTS)
    except (OSError, subprocess.CalledProcessError) as error:
        print(f"test package features: Cargo could not resolve them: {error}", file=sys.stderr)
        return 1
    shared = library.keys() & tests.keys()
    if not any(package.startswith(LIBRARY + " ") for package in shared):
        print(f"test package features: {TESTS} no longer depends on {LIBRARY}", file=sys.stderr)
        return 1
    errors = differences(library, tests)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        print("test package features: give both packages the same features in their Cargo.toml, or Cargo"
              " compiles the packages above, and what depends on them, twice.", file=sys.stderr)
        return 1
    print(f"test package features: ok ({len(shared)} shared packages compared)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
