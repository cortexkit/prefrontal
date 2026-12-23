#!/usr/bin/env python3
"""Refuse production code that writes the `agent` or `agent_name_claim` views.

In the store schema both are read-only views over the identity replica
(`agent_identity_replica_agent`, `agent_residence`, `agent_runtime` and
`agent_identity_replica_claim`). Test and `test-support` builds install
INSTEAD OF triggers on them (crates/prefrontal-core-store/src/test_agent_view.rs)
so tests can seed agents with plain SQL. A production write to either view
would fail on a real store but pass in tests, so this check finds such writes
in non-test code statically.

Non-test code is every `.rs` file under `crates/*/src`, except test files
(`tests.rs`, `*_tests.rs`, files under a `tests` or `*_tests` directory),
modules declared behind a cfg on `test` or the `test-support` feature, and
items gated that way.

Usage: agent-view-writes.py [--self-test]
"""

from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
TRIGGER_MODULE = Path("crates/prefrontal-core-store/src/test_agent_view.rs")
WRITE = re.compile(
    r"\b(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)"
    r"\s+(?:main\.)?\"?(agent|agent_name_claim)\"?(?![\w])",
)
# A cfg that holds only in test or test-support builds: `test`, the
# `test-support` feature, or any() of conditions that include one of them.
TEST_GATE = re.compile(
    r'#\[cfg\((?:test|feature\s*=\s*"test-support"'
    r'|any\((?:[^()\]]|\([^()]*\))*\b(?:test\b|feature\s*=\s*"test-support")(?:[^()\]]|\([^()]*\))*\))\)\]'
)


def is_test_file(path: Path) -> bool:
    return (
        path.name == "tests.rs"
        or path.name.endswith("_tests.rs")
        or any(part == "tests" or part.endswith("_tests") for part in path.parts[:-1])
    )


GATED_MOD = re.compile(
    TEST_GATE.pattern + r'\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;'
)
PATH_ATTR = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')


def gated_module_roots(root: Path) -> set[Path]:
    """Files and directories of modules declared behind a test-only cfg."""
    gated = set()
    for source in root.glob("crates/*/src/**/*.rs"):
        text = strip_comments(source.read_text(encoding="utf-8"))
        # A file's child modules live beside it (lib.rs, main.rs, mod.rs) or
        # in a directory named after it.
        if source.name in ("lib.rs", "main.rs", "mod.rs"):
            base = source.parent
        else:
            base = source.parent / source.stem
        for m in GATED_MOD.finditer(text):
            attr = PATH_ATTR.search(m.group(0))
            if attr:
                gated.add((source.parent / attr.group(1)).resolve())
                continue
            name = m.group(1)
            gated.add((base / f"{name}.rs").resolve())
            gated.add((base / name).resolve())
    return gated


def in_gated_module(source: Path, gated: set[Path]) -> bool:
    resolved = source.resolve()
    return any(resolved == g or g in resolved.parents for g in gated)


def strip_comments(text: str) -> str:
    """Blank `//` and `/* */` comments but keep string literals."""
    out = []
    i = 0
    n = len(text)
    while i < n:
        if text.startswith("//", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append(re.sub(r"[^\n]", " ", text[i:j]))
            i = j
        elif text[i] == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(text[i : j + 1])
            i = j + 1
        elif text.startswith("r#", i) or text.startswith('r"', i):
            m = re.match(r'r(#*)"', text[i:])
            if not m:
                out.append(text[i])
                i += 1
                continue
            end = text.find('"' + m.group(1), i + m.end())
            j = n if end < 0 else end + 1 + len(m.group(1))
            out.append(text[i:j])
            i = j
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def blank_test_items(text: str) -> str:
    """Blank every item that follows a test-only cfg attribute."""
    chars = list(text)
    for m in TEST_GATE.finditer(text):
        # The item ends at the matching brace of its first block, or at a ';'
        # before any block (a `mod name;` or `use` line).
        i = m.end()
        depth = 0
        quote = False
        while i < len(text):
            ch = text[i]
            if quote:
                if ch == "\\":
                    i += 2
                    continue
                if ch == '"':
                    quote = False
            elif ch == '"':
                quote = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    i += 1
                    break
            elif ch == ";" and depth == 0:
                i += 1
                break
            i += 1
        for k in range(m.start(), min(i, len(chars))):
            if chars[k] != "\n":
                chars[k] = " "
    return "".join(chars)


def violations(root: Path) -> list[str]:
    found = []
    gated = gated_module_roots(root)
    for source in sorted(root.glob("crates/*/src/**/*.rs")):
        path = source.relative_to(root)
        if path == TRIGGER_MODULE or is_test_file(path) or in_gated_module(source, gated):
            continue
        text = blank_test_items(strip_comments(source.read_text(encoding="utf-8")))
        for m in WRITE.finditer(text):
            line = text.count("\n", 0, m.start()) + 1
            found.append(f"{path.as_posix()}:{line}: writes the {m.group(1)} view")
    return found


def self_test() -> None:
    planted = 'fn f(c: &Connection) { c.execute("UPDATE agent SET tag=?1", []); }\n'
    gated = '#[cfg(test)]\nfn g(c: &Connection) { c.execute("DELETE FROM agent", []); }\n'
    real = 'fn h(c: &Connection) { c.execute("UPDATE agent_residence SET x=1", []); }\n'
    assert WRITE.search(blank_test_items(strip_comments(planted))), "a planted write is caught"
    assert not WRITE.search(blank_test_items(strip_comments(gated))), "a test-only write is allowed"
    assert not WRITE.search(blank_test_items(strip_comments(real))), "a real table is allowed"
    print("agent-view-writes: self-test ok")


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        return 0
    found = violations(ROOT)
    for line in found:
        print(line)
    print(f"agent-view-writes: {len(found)} production write(s) to the agent views")
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main())
