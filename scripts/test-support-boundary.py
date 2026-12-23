#!/usr/bin/env python3
"""Compile consumers to prove test-only APIs require the test-support feature."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
MODULE = "prefrontal_core_module"
RESIDENCE = f"{MODULE}::residence"
ROLE = f"{MODULE}::persona::role"
MANAGER = f"{MODULE}::manager_runtime::ManagerRuntime"
STORE = "prefrontal_core_store::AlfonsoCoreStore"

PROBES = [
    ("FakeRemoteResidenceTransport",
     f"let _ = std::mem::size_of::<{RESIDENCE}::FakeRemoteResidenceTransport>();", "E0425"),
    ("refuse_replay", f"let _ = {RESIDENCE}::FileQuarantineSidecar::refuse_replay;", "E0599"),
    ("insert_activation_marker_for_test", f"let _ = {STORE}::insert_activation_marker_for_test;", "E0599"),
    ("assert_no_null_in_leg_identity",
     f"let _ = {ROLE}::attempted_resolution::assert_no_null_in_leg_identity;", "E0425"),
    ("assert_valid_attempted_resolution",
     f"let _ = {ROLE}::attempted_resolution::assert_valid_attempted_resolution;", "E0425"),
    ("assert_eviction_never_touches_live_pin",
     f"let _ = {ROLE}::retention::assert_eviction_never_touches_live_pin;", "E0425"),
]


def main():
    print(subprocess.check_output(["cargo", "--version"], text=True).strip(), flush=True)
    crate = ROOT / "target/test-support-boundary-fixture"
    (crate / "src").mkdir(parents=True, exist_ok=True)
    dependencies = "\n".join(
        f'{name} = {{ path = {json.dumps(str(ROOT / "crates" / name))}, default-features = true }}'
        for name in ("prefrontal-core-module", "prefrontal-core-store")
    )
    (crate / "Cargo.toml").write_text(
        '[package]\nname = "test-support-boundary-fixture"\nversion = "0.0.0"\n'
        'edition = "2021"\npublish = false\n\n[workspace]\n\n'
        '[features]\ntest-support = ["prefrontal-core-module/test-support"]\n'
        'fault-seams = ["prefrontal-core-module/fault-seams"]\n\n[dependencies]\n'
        + dependencies + '\n\n[profile.dev]\ndebug = "line-tables-only"\n'
    )
    # Copy the workspace lock so the isolated consumer checks the pinned graph,
    # rather than re-resolving dependencies to newer releases.
    shutil.copyfile(ROOT / "Cargo.lock", crate / "Cargo.lock")
    environment = os.environ.copy()
    environment.setdefault("CARGO_TARGET_DIR", str(ROOT / "target"))
    environment["CARGO_TERM_COLOR"] = "never"
    for key in ("GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"):
        environment.pop(key, None)

    def check(source, features=""):
        (crate / "src/main.rs").write_text(f"fn main() {{\n{source}\n}}\n")
        command = ["cargo", "check", "--offline", "--manifest-path", str(crate / "Cargo.toml"),
                   "--message-format=json"]
        if features:
            command += ["--features", features]
        result = subprocess.run(command, cwd=ROOT, env=environment, capture_output=True, text=True)
        errors = []
        for line in result.stdout.splitlines():
            message = json.loads(line)
            if message.get("reason") == "compiler-message" and message["message"]["level"] == "error":
                errors.append(message["message"])
        return result, errors

    def failure_detail(result, errors):
        return "\n".join(error["rendered"] for error in errors) or result.stderr.strip()

    # A positive consumer reaches every seam with support enabled. A second
    # positive consumer proves default-feature dependencies compile too.
    # The activation marker also requires the writable identity fault seam.
    for name, source, features in (
        ("test-support-enabled", "\n".join(probe[1] for probe in PROBES), "test-support,fault-seams"),
        ("default-feature-consumer", f"let _ = std::mem::size_of::<{MANAGER}>();", ""),
    ):
        result, errors = check(source, features)
        if result.returncode:
            print(f"FAIL {name}: {failure_detail(result, errors)}", file=sys.stderr)
            print("test-support-boundary: 1 failed check (positive control)")
            return 1
        print(f"PASS {name}", flush=True)

    failures = 0
    negatives = [(f"default-feature-{symbol}", symbol, source, code, "")
                 for symbol, source, code in PROBES]
    marker = next(probe for probe in PROBES if probe[0] == "insert_activation_marker_for_test")
    negatives.append(("fault-only-insert_activation_marker_for_test", *marker, "fault-seams"))
    for name, symbol, source, expected_code, features in negatives:
        result, errors = check(source, features)
        expected = (
            result.returncode != 0 and len(errors) == 1
            and (errors[0].get("code") or {}).get("code") == expected_code
            and symbol in errors[0]["message"]
            and any(span["is_primary"] and span["file_name"] == "src/main.rs"
                    for span in errors[0]["spans"])
        )
        if expected:
            print(f"PASS {name}", flush=True)
        else:
            failures += 1
            detail = "seam is reachable without test-support" if result.returncode == 0 else (
                f"unexpected compilation failure: {failure_detail(result, errors)}"
            )
            print(f"FAIL {name}: {detail}", flush=True)
    print(f"test-support-boundary: {len(negatives) + 2} checks, {failures} failed checks")
    return bool(failures)


if __name__ == "__main__":
    sys.exit(main())
