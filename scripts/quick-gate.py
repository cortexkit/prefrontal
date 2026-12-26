#!/usr/bin/env python3
"""Plan and execute the small, diff-aware deployment gate (no green stamps)."""

import argparse
import base64
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
GUARDS = (
    "delivery_and_room_post_hot_paths_do_not_call_identity_or_project_routes",
)
CORE = "crates/prefrontal-core-module/"
GROUND = "crates/prefrontal-ground/"
RUNNERS = "crates/prefrontal-runners/"
BASE = "crates/prefrontal-base/"
CAMPAIGN = "crates/prefrontal-campaign/"
# Without these the library's test build stops with a message that names them.
CORE_FEATURES = ("--features", "fault-seams,test-support")
# The core library's tests that need its whole runtime: five programs, no library. A sixth,
# `it`, holds its integration tests, which only a change of their own selects.
RUNTIME_PACKAGE = "prefrontal-runtime-tests"
RUNTIME = f"crates/{RUNTIME_PACKAGE}/"
RUNTIME_AREAS = ("runner", "lifecycle", "spec_campaign", "consult_worktree")
RUNTIME_PROGRAMS = {*RUNTIME_AREAS, "others"}
SOURCE_PACKAGES = {
    "prefrontal-core-module": CORE,
    "prefrontal-ground": GROUND,
    "prefrontal-runners": RUNNERS,
    "prefrontal-base": BASE,
    "prefrontal-campaign": CAMPAIGN,
}
# These files wire most of the runtime, or change the schema shared by tests.
FULL_CORE = {CORE + "src/" + name for name in ("lib.rs", "main.rs", "manager_runtime.rs")}
FULL_CORE.add("crates/prefrontal-core-store/src/lib.rs")
# Fixtures hold no test of their own; tests all over the library use them.
CORE_FIXTURES = (CORE + "src/test_runtime/", CORE + "src/runtime_tests/")
# Repository checks run in the checkout being deployed before any remote lane,
# so a boundary failure stops the deploy before the remote unit suites start.
LOCAL_CHECKS = (
    ("harness boundary", ["python3", "scripts/harness-boundary.py", "--lane", "rust"]),
    ("orientation docs", ["python3", "scripts/orientation-docs.py"]),
    ("file size", ["python3", "scripts/file-size-gate.py"]),
    ("unreachable modules", ["python3", "scripts/unreachable-modules.py"]),
    ("test executable fleet names", ["python3", "scripts/test-dev-binaries.py"]),
    ("test binary fold", ["python3", "scripts/test-binary-fold.py"]),
    ("test scratch storage", ["python3", "scripts/test-scratch.py"]),
    ("Rust include boundary", ["python3", "scripts/rust-include-boundary.py"]),
    ("shell EXIT guards", ["python3", "scripts/shell-exit-guard.py"]),
    ("test self-exec boundary", ["python3", "scripts/test-self-exec.py"]),
    ("subc daemon env fence", ["python3", "scripts/subc-daemon-env.py"]),
    ("e2e store preparation", ["python3", "scripts/e2e-store-preparation.py"]),
    ("census drift", ["python3", "scripts/census-drift.py"]),
    ("private-state boundary", ["python3", "scripts/private-state-boundary.py"]),
    ("test-support boundary", ["python3", "scripts/test-support-boundary.py"]),
    ("test package features", ["python3", "scripts/test-package-features.py"]),
)


def core_modules(crate=CORE):
    """Map source files to their owning crate-root modules, including #[path]."""
    source = ROOT / crate / "src"
    owners = {}
    declaration = re.compile(r'(?:#\[path\s*=\s*"([^"]+)"\]\s*)?'
                             r'(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;')

    def visit(file, owner, seen):
        if file in seen or not file.is_file():
            return
        seen = seen | {file}
        owners.setdefault(file.relative_to(ROOT).as_posix(), set()).add(owner)
        base = file.parent if file.name in ("mod.rs", "lib.rs") else file.with_suffix("")
        for path, name in declaration.findall(file.read_text()):
            candidates = [file.parent / path] if path else [base / (name + ".rs"), base / name / "mod.rs"]
            for child in candidates:
                visit(child.resolve(), owner, seen)
        for path in re.findall(r'include!\(\s*"([^"]+)"\s*\)', file.read_text()):
            visit((file.parent / path).resolve(), owner, seen)

    for path, name in declaration.findall((source / "lib.rs").read_text()):
        candidates = [source / path] if path else [source / (name + ".rs"), source / name / "mod.rs"]
        for file in candidates:
            visit(file.resolve(), name, set())
    # Several modules export macro-generated tests into manager_runtime. Include
    # the expansion owner's namespace as well as the source module's tests.
    edges = []
    for file, names in owners.items():
        for provider in re.findall(r'crate::(\w+)::[\w:]+!\s*\(', (ROOT / file).read_text()):
            edges.append((provider, names))
    changed = True
    while changed:
        changed = False
        for provider, consumers in edges:
            for names in owners.values():
                if provider in names and not consumers.issubset(names):
                    names.update(consumers)
                    changed = True
    return owners


def runtime_programs(paths):
    """The programs of prefrontal-runtime-tests that `paths` belong to; none means all of them."""
    programs = set()
    for path in paths:
        area = re.match(r"tests/runtime_tests/(\w+)", path.removeprefix(RUNTIME))
        if area:
            programs.add(area[1] if area[1] in RUNTIME_AREAS else "others")
        elif path.startswith((RUNTIME + "tests/push_redispatch/", RUNTIME + "tests/manager_runtime/tests/")):
            programs.add("others")
        elif path.startswith(RUNTIME + "tests/manager_runtime/"):
            programs.add("runner")
        elif path.startswith(RUNTIME + "tests/it/"):
            programs.add("it")
        else:
            return []
    return sorted(programs)


def output(*command):
    return subprocess.check_output(command, cwd=ROOT, text=True).strip()


def plan(metadata, paths):
    members = set(metadata["workspace_members"])
    packages = [p for p in metadata["packages"] if p["id"] in members]
    selected = set()
    global_rust = any(p in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml")
                      or p.startswith(".cargo/") for p in paths)
    for package in packages:
        relative = Path(package["manifest_path"]).parent.relative_to(ROOT).as_posix() + "/"
        if global_rust or any(p.startswith(relative) for p in paths):
            selected.add(package["name"])
    whole_core = FULL_CORE.intersection(paths) or any(p.startswith(CORE_FIXTURES) for p in paths)
    if whole_core:
        selected.add("prefrontal-core-module")
    # Those tests can fail on any change of the library, so every program runs then.
    library_changed = whole_core or any(p.startswith(CORE) and not p.startswith(CORE + "tests/") for p in paths)
    if library_changed:
        selected.add(RUNTIME_PACKAGE)
    targets = []
    for package in packages:
        if package["name"] not in selected:
            continue
        kinds = {kind for t in package["targets"] for kind in t["kind"]}
        target = {"package": package["name"],
                  "target": "--lib" if kinds & {"lib", "proc-macro"} else "--bins" if "bin" in kinds else "--tests"}
        if package["name"] == RUNTIME_PACKAGE:
            changed = [p for p in paths if p.startswith(RUNTIME)]
            programs = runtime_programs(changed)
            if programs or not changed:
                target["programs"] = sorted(
                    RUNTIME_PROGRAMS.union(programs) if global_rust or library_changed else programs)
        source_package = SOURCE_PACKAGES.get(package["name"])
        if source_package and not global_rust and not whole_core:
            owners = core_modules(source_package)
            changed = [p for p in paths if p.startswith(source_package)]
            if changed and all(p in owners for p in changed):
                modules = sorted(set().union(*(owners[p] for p in changed)))
                known = set().union(*owners.values())
                modules = sorted(set(modules) | {name + "_tests" for name in modules if name + "_tests" in known})
                target["filter"] = " | ".join(f"test(/^{name}::/)" for name in modules)
        targets.append(target)
    migrations = any("/migrations/" in p or Path(p).name in ("migrations.rs", "schema.rs")
                     or p == "crates/prefrontal-core-store/src/lib.rs"
                     for p in paths)
    migration_stores = [kind for kind in ("core",) if any(
        p.startswith(f"crates/prefrontal-{kind}-store/") for p in paths)] if migrations else []
    return {"targets": sorted(targets, key=lambda t: t["package"]),
            "migrations": migrations,
            "migration_stores": migration_stores or (["core"] if migrations else []),
            "paths": sorted(paths)}


def run(label, command, *, env=None):
    print(f"==> quick: {label}: {' '.join(command)}", flush=True)
    started = time.monotonic()
    subprocess.run(command, cwd=ROOT, check=True, env=env)
    print(f"quick timing: {label} {time.monotonic() - started:.3f}s", flush=True)


def execute(selection):
    # Check every target even for a script-only diff: tests/examples can fail to
    # typecheck without changing the deployable binary's dependency graph.
    run("compile all targets", ["cargo", "check", "--locked", "--workspace", "--all-targets"])
    for target in selection["targets"]:
        # A binary-only crate may have no unit tests; "compile all targets" above
        # already proves it builds. Library targets must still contain tests.
        no_tests = "--no-tests=warn" if target["target"] == "--bins" else "--no-tests=fail"
        selected = [flag for name in target.get("programs", ()) for flag in ("--test", name)] or [target["target"]]
        features = CORE_FEATURES if target["package"] == "prefrontal-core-module" else ()
        command = ["cargo", "nextest", "run", "--locked", "-p", target["package"], *features, *selected,
                   "--no-fail-fast", no_tests]
        if target.get("filter"):
            command += ["-E", target["filter"]]
        run("unit " + target["package"], command)
    for name in GUARDS:
        run("guard " + name, ["cargo", "nextest", "run", "--locked", "-p",
            "prefrontal-core-module", *CORE_FEATURES, "--lib", "--no-tests=fail", "-E", f"test(/{name}$/)"])
    if selection["migrations"]:
        # Run the portable schema/preservation tests before touching a copy of
        # the installed store. The native rehearsal is run by the caller on Mac.
        for package in ("prefrontal-core-store",):
            run("migration tests " + package, ["cargo", "nextest", "run", "--locked", "-p", package,
                "--no-tests=fail", "-E", "test(/migration/)"])


def local_checks():
    """Run the repository checks and report all failures together."""
    failed = []
    checks = LOCAL_CHECKS
    deny_list = ".cortexkit/scripts/public-tree-deny.txt"
    public_only = os.environ.get("QUICK_GATE_PUBLIC_TREE_ONLY") == "1"
    if public_only or (ROOT / deny_list).is_file():
        command = ["python3", "scripts/check-public-tree.py"]
        if not public_only:
            command += ["--deny-list", deny_list]
        checks = (("public tree", command), *checks)
    else:
        print(f"quick local: public tree FAILED: the private deny list {deny_list} is missing; restore it, or set QUICK_GATE_PUBLIC_TREE_ONLY=1 to run only the public scan in a clone that has no private list", flush=True)
        failed.append("public tree")
    for label, command in checks:
        print(f"==> quick local: {label}: {' '.join(command)}", flush=True)
        started = time.monotonic()
        result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        elapsed = time.monotonic() - started
        if result.returncode == 0:
            print(f"quick local: {label} ok ({elapsed:.3f}s)", flush=True)
            continue
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n", flush=True)
        print(f"quick local: {label} FAILED (exit {result.returncode}, {elapsed:.3f}s)", flush=True)
        failed.append(label)
    if failed:
        raise SystemExit(f"quick-gate: local repository checks failed ({', '.join(failed)}); "
                         "nothing was started on the build server")


def rehearse(selection):
    if not selection["migrations"]:
        return
    # SQLite's backup API takes a consistent snapshot, including WAL pages. Only
    # the disposable copy is opened by the migration example; it never uploads a
    # production database to the Linux runner.
    for kind in selection["migration_stores"]:
        if kind != "core":
            raise SystemExit(f"unsupported migration store: {kind}")
        variable = "QUICK_GATE_MIGRATION_DB"
        # The module's data folder is named after its module id, prefrontal.
        source = Path(os.environ.get(variable, str(Path.home() /
                      ".local/share/cortexkit/prefrontal/store.db"))).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="quick-gate-migrations-") as directory:
            copy = Path(directory) / "store.db"
            with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src:
                with closing(sqlite3.connect(copy)) as dst:
                    src.backup(dst)
            # Finished work records live in archive.db beside the store, and the
            # store refuses to open without it once any row has moved there. It is
            # copied after the store, so every archived row the copy names exists.
            archive = source.with_name("archive.db")
            if archive.exists():
                with closing(sqlite3.connect(archive.as_uri() + "?mode=ro", uri=True)) as src:
                    with closing(sqlite3.connect(copy.with_name("archive.db"))) as dst:
                        src.backup(dst)
            # The live store is warm in the page cache when prefrontal restarts,
            # and the example times the first open against the boot budget. Read
            # both copies once first, so the time measures the migrations rather
            # than the disk fetching a freshly written 18 GB copy.
            for path in (copy, copy.with_name("archive.db")):
                if path.exists():
                    with open(path, "rb") as handle:
                        while handle.read(16 << 20):
                            pass
            example, arguments = "migration_rehearsal", [str(copy)]
            # The 5 s budget is production's boot, which runs the release build.
            # A debug build runs the same migrations several times
            # slower, so time the release build.
            run(kind + " live-copy migration rehearsal", ["cargo", "run", "--release", "--locked", "-p",
                f"prefrontal-{kind}-store", "--example", example, "--", *arguments])
            with closing(sqlite3.connect(copy)) as db:
                if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise SystemExit(f"{kind} migration rehearsal failed integrity_check")
                if db.execute("PRAGMA foreign_key_check").fetchall():
                    raise SystemExit(f"{kind} migration rehearsal failed foreign_key_check")
            print(f"quick {kind} migration rehearsal: open, integrity_check and foreign_key_check passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--from", dest="baseline")
    mode.add_argument("--execute", metavar="BASE64_PLAN")
    mode.add_argument("--rehearse", metavar="BASE64_PLAN")
    mode.add_argument("--local-checks", action="store_true")
    args = parser.parse_args()
    if args.local_checks:
        local_checks()
    elif args.baseline:
        baseline = output("git", "rev-parse", "--verify", args.baseline + "^{commit}")
        if output("git", "status", "--porcelain"):
            raise SystemExit("quick gate refuses a dirty checkout; commit the candidate first")
        paths = subprocess.check_output(["git", "diff", "--name-only", "-z", "--no-renames",
                                         baseline + "..HEAD"], cwd=ROOT).decode().split("\0")
        metadata = json.loads(output("cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"))
        selection = plan(metadata, [p for p in paths if p])
        print(base64.b64encode(json.dumps(selection).encode()).decode())
    else:
        selection = json.loads(base64.b64decode(args.execute or args.rehearse))
        (execute if args.execute else rehearse)(selection)


if __name__ == "__main__":
    main()
