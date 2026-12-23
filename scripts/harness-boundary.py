#!/usr/bin/env python3
"""Verify Rust payload builders accept RoleMaterial, not hand-built prompt strings."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHECKS = {"role-material-compile-boundary"}
ROLE_MATERIAL_PASS = (
    ROOT
    / "crates/prefrontal-core-module/tests/it/role_inventory/role_material_dynamic_message"
)
ROLE_MATERIAL_FAIL = (
    ROOT
    / "crates/prefrontal-core-module/tests/compile_fail/role_material_prefix"
)

def boundary_failure(check: str, file: str, symbol: str, message: str) -> dict[str, str]:
    return {"check": check, "file": file, "symbol": symbol, "message": message}


def role_material_compile_failures() -> list[dict[str, str]]:
    check = "role-material-compile-boundary"
    environment = os.environ.copy()
    environment["CARGO_TARGET_DIR"] = str(ROOT / "target/role-material-boundary")
    environment["CARGO_TERM_COLOR"] = "never"

    def cargo_check(fixture: Path) -> subprocess.CompletedProcess[str]:
        crate = ROOT / "target/role-material-fixtures" / fixture.name
        source = crate / "src"
        source.mkdir(parents=True, exist_ok=True)
        (source / "main.rs").write_text((fixture / "src/main.rs").read_text())
        dependency = ROOT / "crates/prefrontal-core-module"
        package_name = fixture.name.replace("_", "-")
        (crate / "Cargo.toml").write_text(
            "\n".join(
                [
                    "[package]",
                    f'name = "{package_name}"',
                    'version = "0.0.0"',
                    'edition = "2021"',
                    "publish = false",
                    "",
                    "[workspace]",
                    "",
                    "[dependencies]",
                    f'prefrontal-core-module = {{ path = {json.dumps(str(dependency))} }}',
                    "",
                ]
            )
        )
        # The fixture is its own workspace, so without the workspace lock cargo resolves every
        # dependency afresh to the newest release. That can mix incompatible
        # protocol versions and fail on dependency drift rather than on the
        # boundary this check tests. Start from the workspace lock so the fixture
        # builds exactly what the workspace builds.
        shutil.copyfile(ROOT / "Cargo.lock", crate / "Cargo.lock")
        return subprocess.run(
            [
                "cargo",
                "check",
                "--manifest-path",
                str(crate / "Cargo.toml"),
                "--message-format=short",
            ],
            cwd=ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )

    passed = cargo_check(ROLE_MATERIAL_PASS)
    if passed.returncode:
        detail = (passed.stderr or passed.stdout).strip().splitlines()
        return [boundary_failure(check, str(ROLE_MATERIAL_PASS.relative_to(ROOT)), "dynamic-message-pass", detail[-1] if detail else "fixture did not compile")]

    rejected = cargo_check(ROLE_MATERIAL_FAIL)
    output = f"{rejected.stdout}\n{rejected.stderr}"
    diagnostics = [line for line in output.splitlines() if "error[" in line]
    if rejected.returncode == 0:
        return [boundary_failure(check, str(ROLE_MATERIAL_FAIL.relative_to(ROOT)), "hand-prefix-rejection", "hand-built String prefix compiled")]
    if len(diagnostics) != 1 or not all(
        token in diagnostics[0]
        for token in ("src/main.rs", "error[E0308]", "expected `&RoleMaterial`, found `&String`")
    ):
        detail = diagnostics[0] if diagnostics else output.strip().splitlines()[-1]
        return [boundary_failure(check, str(ROLE_MATERIAL_FAIL.relative_to(ROOT)), "hand-prefix-rejection", f"fixture failed for an unrelated reason: {detail}")]
    return []


def parse_lane(argv: list[str]) -> str:
    if len(argv) == 1:
        return "rust"
    if len(argv) == 3 and argv[1:] == ["--lane", "rust"]:
        return argv[2]
    print("usage: harness-boundary.py [--lane rust]", file=sys.stderr)
    raise SystemExit(2)


def main() -> int:
    lane = parse_lane(sys.argv)
    checks = set(CHECKS)
    try:
        failures = role_material_compile_failures()
    except (OSError, ValueError, KeyError) as error:
        print(f"FAILED boundary-analyzer: {error}")
        print("RESULT: 1 failed check; analyzer did not complete")
        return 1
    failed = {failure["check"] for failure in failures}
    for failure in failures:
        print(f"FAILED {failure['check']}: {failure['file']} :: {failure['symbol']}: {failure['message']}")
    if failed:
        print(f"RESULT: {len(failed)} failed checks; {len(checks - failed)} passed")
        return 1
    print(f"harness-boundary: ok ({len(checks)} checks, lane {lane})")
    print(f"RESULT: 0 failed checks; {len(checks)} passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
