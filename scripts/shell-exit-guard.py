#!/usr/bin/env python3
"""Require fail-closed EXIT handlers in nounset shell scripts.

Bash 3.2 can enter an EXIT trap with status 0 after an unbound expansion.
The shell convention is finished=0 before installing the trap, finished=1
only at successful completion, and a handler that changes status 0 to 1
when finished is still 0. This lexical check enforces that convention; the
shell fixtures exercise the handlers themselves.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Every folder that holds runnable shell. A script added anywhere else would be
# missed, so new shell belongs in one of these. Build output never does.
FOLDERS = ("script", "scripts", "tests", "crates", ".cargo", ".github")
SKIPPED_PARTS = {"target", "node_modules", "fixtures"}


def shell_source(source):
    """Exclude heredoc payloads so fixture scripts and Python are not shell."""
    delimiters = []
    result = []
    for line in source.splitlines(keepends=True):
        if delimiters:
            delimiter, strip_tabs = delimiters[0]
            if (line.lstrip("\t") if strip_tabs else line).rstrip("\r\n") == delimiter:
                delimiters.pop(0)
            result.append("\n")
            continue
        if line.lstrip().startswith("#"):
            result.append("\n")
            continue
        result.append(line)
        for match in re.finditer(r"<<(-?)[ \t]*(['\"]?)([A-Za-z_][A-Za-z_0-9]*)\2", line):
            delimiters.append((match[3], bool(match[1])))
    return "".join(result).replace("\\\n", "")


def exit_traps(source):
    """Return EXIT actions, ignoring trap removal (-) and inspection (-p/-l)."""
    trap = re.compile(
        r"(?:^|[; \t])trap\s+(?:--\s+)?"
        r"('(?:[^']*)'|\"(?:[^\"\\]|\\.)*\"|[^\s;]+)"
        r"((?:[ \t]+(?:[A-Z][A-Z0-9]*|[0-9]+))+)\s*(?=[;#\n]|$)",
        re.M,
    )
    return [
        match[1]
        for match in trap.finditer(source)
        if match[1] not in ("-", "-p", "-l") and {"EXIT", "0"}.intersection(match[2].split())
    ]


def needs_guard(source):
    nounset = False
    for match in re.finditer(r"(?:^|[; \t])set\s+([^\n;]+)", source, re.M):
        options = match[1].split()
        nounset |= any(re.fullmatch(r"-[a-zA-Z]*u[a-zA-Z]*", option) for option in options)
        nounset |= any(options[index:index + 2] == ["-o", "nounset"] for index in range(len(options)))
    return nounset and bool(exit_traps(source))


def guarded(source):
    # Both [ ... ] && [ ... ] and [[ ... && ... ]] use the same verdict rule.
    guard = re.compile(
        r'if\s+\[\[?\s+"\$(\w+)"\s+-eq\s+0\s+(?:\]\s+&&\s+\[|&&)\s+'
        r'"\$finished"\s+-ne\s+1\s+\]\]?\s*;\s*then\s+\1=1\b'
    )
    return (
        re.search(r"(?:^|[; \t])finished=0(?:[;\s]|$)", source, re.M)
        and re.search(r"(?:^|[; \t])finished=1(?:[;\s]|$)", source, re.M)
        and len(guard.findall(source)) >= len(set(exit_traps(source)))
    )


def scripts(root):
    # Fixture scripts are inputs to scanners and comment tests, never run.
    return sorted(
        path
        for folder in FOLDERS
        for path in (root / folder).rglob("*.sh")
        if not SKIPPED_PARTS.intersection(path.relative_to(root).parts)
    )


def main():
    root = Path(sys.argv[1]).resolve() if len(sys.argv) == 2 else ROOT
    checked = 0
    failures = []
    for path in scripts(root):
        source = shell_source(path.read_text())
        if needs_guard(source):
            checked += 1
            if not guarded(source):
                failures.append(path.relative_to(root).as_posix())
    for path in failures:
        print(f"shell-exit-guard: {path}: nounset + EXIT trap needs a finished guard", file=sys.stderr)
    if failures:
        return 1
    print(f"shell-exit-guard: ok ({checked} nounset/EXIT scripts checked)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
