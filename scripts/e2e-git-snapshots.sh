#!/usr/bin/env bash
set -euo pipefail

# A remote job can receive snapshots owned by another user. Each read trusts only its
# own canonical repository path, without changing global or repository config.
for repo in "$@"; do
  repo="$(cd "$repo" && pwd -P)"
  case "$repo" in
    /*) ;;
    *) echo "snapshot repository must be absolute: $repo" >&2; exit 1 ;;
  esac
  case "$repo" in
    *\**) echo "snapshot repository must not contain a wildcard: $repo" >&2; exit 1 ;;
  esac
  git -c "safe.directory=$repo" -C "$repo" rev-parse --verify HEAD
done
