#!/usr/bin/env python3
"""Require fresh core daemon fixtures to prepare their store before spawning.

Catalog registration is earlier than core's migration completion. Constructors
must prepare the delivered database before clients can spend a frame deadline
waiting for the first bind. Restart methods reuse that constructor's database.
"""
from pathlib import Path
import re
import runpy
import sys

ROOT = Path(__file__).resolve().parent.parent
scratch_gate = runpy.run_path(str(ROOT / "scripts/test-scratch.py"))
structural_source = scratch_gate["structural_source"]
functions = scratch_gate["functions"]
COMMAND = re.compile(r"\.\s*command\s*\(")
CORE = re.compile(r"\bcore_module_binary\s*\(")
CORE_ENV = re.compile(r'\benv!\s*\(\s*"CARGO_BIN_EXE_ck-prefrontal"\s*\)')
PREPARE = re.compile(r"\bprepare_core_store\s*\(")
SPAWN = re.compile(r"\.\s*spawn\s*\(")
# Five E2E helpers start a core daemon: the shared host rig, the restart rig,
# persona lifecycle, the real-daemon wire tests, and real Broca acceptance.
# A smaller count could mean the scan missed one.
MINIMUM_CONSTRUCTORS = 5


def constructors(source):
    code = structural_source(source)
    # Inspect the whole file: restart helpers receive the executable as an
    # argument, and acceptance fixtures obtain the daemon through a wrapper.
    core_macro = any(
        code[match.start():match.start() + 3] == "env"
        for match in CORE_ENV.finditer(source)
    )
    if not CORE.search(code) and not core_macro:
        return code, []
    found = []
    for start, end, name in functions(code):
        body = code[start:end]
        if COMMAND.search(body) and SPAWN.search(body):
            found.append((start, end, name))
    return code, found


def file_violations(source, relative):
    code, found = constructors(source)
    errors = []
    for start, end, name in found:
        body = code[start:end]
        spawn = SPAWN.search(body)
        # A spelling hidden in a callback or a conditional is not an
        # unconditional preparation step on the daemon startup path.
        prepare = next((match for match in PREPARE.finditer(body)
                        if body[:match.start()].count("{") - body[:match.start()].count("}") == 1), None)
        if spawn is None or prepare is None or prepare.start() > spawn.start():
            line = code.count("\n", 0, start) + 1
            errors.append(
                f"{relative}:{line}: {name}: call prepare_core_store on the "
                "daemon's data home before spawning the core daemon"
            )
    return errors


def violations(root=ROOT, minimum_constructors=MINIMUM_CONSTRUCTORS):
    errors = []
    count = 0
    for path in sorted((root / "crates").rglob("*.rs")):
        if path.is_symlink():
            continue
        source = path.read_text()
        _, found = constructors(source)
        count += len(found)
        errors.extend(file_violations(source, path.relative_to(root).as_posix()))
    if count < minimum_constructors:
        errors.append(f"scanned {count} core daemon constructors; expected at least {minimum_constructors}")
    return errors, count


def main():
    errors, count = violations()
    if errors:
        print("E2E store preparation gate failed:", file=sys.stderr)
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"e2e-store-preparation: ok ({count} core daemon constructors checked)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
