#!/usr/bin/env python3
"""Compile the real library to verify sibling modules cannot read owned state."""

import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = {
    "prefrontal-ground": {
        "attachments": "upload_locks",
        "wake_external_events": "next_recovery_at",
    },
    "prefrontal-campaign": {
        "consult": "consult_kicks",
        "gather_evidence": "active_evidence_gathers",
        "spec": "spec_dispatch_reprobes",
    },
}
PROBES = {domain: field for domains in PACKAGES.values() for domain, field in domains.items()}


def probe_path(domain):
    package = next(package for package, domains in PACKAGES.items() if domain in domains)
    return f"crates/{package}/src/{domain}/boundary_probe.rs"


def compiler_errors(output):
    errors = []
    for line in output.splitlines():
        message = json.loads(line)
        if message.get("reason") == "compiler-message" and message["message"]["level"] == "error":
            errors.append(message["message"])
    return errors


def matches_probe(error, domain, field):
    return (
        (error.get("code") or {}).get("code") == "E0616"
        and f"field `{field}`" in error["message"]
        and any(
            span["is_primary"]
            and Path(span["file_name"]).resolve() == ROOT / probe_path(domain)
            for span in error["spans"]
        )
    )


def verify_probes(result, probes=PROBES):
    errors = compiler_errors(result.stdout)
    failures = 0
    for domain, field in probes.items():
        matches = [error for error in errors if matches_probe(error, domain, field)]
        if result.returncode != 0 and len(matches) == 1:
            print(f"PASS {domain}_state_cannot_escape_its_owner", flush=True)
        else:
            failures += 1
            print(
                f"FAIL {domain}_state_cannot_escape_its_owner: expected exactly one E0616 "
                f"for `{field}` in {probe_path(domain)}, found {len(matches)} "
                f"(cargo exit {result.returncode})",
                flush=True,
            )
    unexpected = [
        error for error in errors
        if not any(matches_probe(error, domain, field) for domain, field in probes.items())
    ]
    if unexpected:
        failures += 1
        print("FAIL unrelated compiler errors:", flush=True)
        for error in unexpected:
            print(error.get("rendered") or error["message"], flush=True)
    if failures:
        print(result.stderr, file=sys.stderr, flush=True)
    print(f"private-state-boundary: {len(probes)} probes, {failures} failed checks", flush=True)
    return bool(failures)


def main():
    print(subprocess.check_output(["cargo", "--version"], text=True).strip(), flush=True)
    environment = os.environ.copy()
    environment["CARGO_TERM_COLOR"] = "never"
    # Nested Cargo must not reload the host's sandbox-incompatible compiler cache.
    environment["RUSTC_WRAPPER"] = ""
    environment["CARGO_BUILD_RUSTC_WRAPPER"] = ""
    for key in ("GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"):
        environment.pop(key, None)
    failed = False
    for package, probes in PACKAGES.items():
        command = ["cargo", "rustc", "--locked", "-p", package, "--lib", "--message-format=json"]

        # A successful no-probe build distinguishes a broken library from the
        # deliberately rejected sibling accesses in the negative build.
        result = subprocess.run(command, cwd=ROOT, env=environment, capture_output=True, text=True)
        if result.returncode != 0:
            print(f"FAIL private-state positive control: {package}", flush=True)
            print(result.stdout + result.stderr, file=sys.stderr, flush=True)
            return 1
        print(f"PASS private-state positive control: {package}", flush=True)
        # Cargo passes these flags only to this library, preserving dependency
        # artifacts and leaving ordinary builds and tests free of the probes.
        flags = [flag for domain in probes for flag in ("--cfg", f"compile_fail_probe_{domain}")]
        result = subprocess.run(command + ["--", *flags], cwd=ROOT, env=environment,
                                capture_output=True, text=True)
        failed |= verify_probes(result, probes)
    return failed


if __name__ == "__main__":
    sys.exit(main())
