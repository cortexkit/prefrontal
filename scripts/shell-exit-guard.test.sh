#!/usr/bin/env bash
set -euo pipefail

# Use /bin/bash on macOS to exercise the system's Bash 3.2 EXIT semantics.
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$repo_root/target/scratch"
scratch="$(mktemp -d "$repo_root/target/scratch/shell-exit-guard.XXXXXX")"
finished=0
cleanup() {
    local status=$?
    if [[ "$status" -eq 0 && "$finished" -ne 1 ]]; then
        status=1
    fi
    rm -rf "$scratch"
    exit "$status"
}
trap cleanup EXIT

python3 -B "$repo_root/scripts/shell-exit-guard-fixtures.py" "$repo_root" "$scratch" "$@"
finished=1
