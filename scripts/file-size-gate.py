#!/usr/bin/env python3
"""Hold hand-written Rust source files to 5,000 lines.

A file already over the cap is listed in scripts/file-size.allow with its current line
count as a ceiling. The ceiling only goes down: a listed file may not grow, its ceiling
must follow it when it shrinks, and its row goes once the file is back under the cap.
Test sources and generated files are exempt.
"""

from itertools import islice
from pathlib import Path
import sys
from typing import Optional

ROOT = Path(__file__).resolve().parents[1]
CAP = 5000
ALLOW = Path("scripts/file-size.allow")


def load_allowlist(root: Path) -> dict[str, int]:
    ceilings = {}
    for number, line in enumerate((root / ALLOW).read_text(encoding="utf-8").splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            path, ceiling, _reason = line.split(maxsplit=2)
            max_lines = int(ceiling)
        except ValueError:
            raise ValueError(
                f"{ALLOW}:{number}: each row needs a path, a line ceiling and a reason, separated by spaces."
            ) from None
        if path in ceilings:
            raise ValueError(f"{ALLOW}:{number}: {path} is listed twice. Keep one row.")
        ceilings[path] = max_lines
    return ceilings


def is_test_source(path: Path) -> bool:
    return (
        path.name == "tests.rs"
        or path.name.endswith("_tests.rs")
        or "tests" in path.parts[:-1]
        or path.parts[3:4] == ("runtime_tests",)
    )


def rust_line_count(source: Path) -> Optional[int]:
    with source.open("rb") as contents:
        # Use changed_text::detect's five-line window for the @generated header marker.
        header = list(islice(contents, 5))
        if any(line.lstrip().startswith(b"//") and b"@generated" in line for line in header):
            return None
        return len(header) + sum(1 for _ in contents)


def check(root: Path) -> list[str]:
    try:
        ceilings = load_allowlist(root)
    except (OSError, UnicodeError) as exc:
        return [f"{ALLOW} could not be read: {exc}"]
    except ValueError as exc:
        return [str(exc)]

    errors = []
    seen = set()
    for source in sorted(root.glob("crates/*/src/**/*.rs")):
        path = source.relative_to(root)
        if is_test_source(path) or not source.is_file():
            continue
        count = rust_line_count(source)
        if count is None:
            continue
        name = path.as_posix()
        seen.add(name)
        ceiling = ceilings.get(name)
        if ceiling is None:
            if count > CAP:
                errors.append(
                    f"{name} has {count} lines, over the {CAP}-line cap. Split it by area into"
                    " smaller files; don't add it to the allow list."
                )
        elif count > ceiling:
            errors.append(
                f"{name} has {count} lines, over its listed ceiling of {ceiling}. This file may"
                " not grow: put the new code in a new file by area, or move code out of this one."
            )
        elif count <= CAP:
            errors.append(
                f"{name} has {count} lines, back under the {CAP}-line cap. Delete its row from {ALLOW}."
            )
        elif count < ceiling:
            errors.append(
                f"{name} shrank to {count} lines. Lower its ceiling in {ALLOW} from {ceiling} to {count},"
                " so it can't grow back."
            )
    for name in sorted(set(ceilings) - seen):
        errors.append(
            f"{name} is listed in {ALLOW} but doesn't exist. Delete its row, and list a file it was"
            " split or renamed into only if that file is still over the cap."
        )
    return errors


def main() -> int:
    errors = check(ROOT)
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    print("file-size: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
