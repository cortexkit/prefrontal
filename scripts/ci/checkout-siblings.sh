#!/usr/bin/env bash
# Checks out the CortexKit service and AI Model Routing beside this repository, at the
# commits that tests/docker/versions.env names. The tests that start the real programs
# build them from there.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
for name in subconscious striatum; do
  key=$(tr '[:lower:]' '[:upper:]' <<< "$name")_COMMIT
  commit=$(sed -nE "s/^$key=([0-9a-f]{40})\$/\1/p" "$root/tests/docker/versions.env")
  [[ -n "$commit" ]] || { echo "Expected one commit for $key in tests/docker/versions.env" >&2; exit 1; }
  target=$(dirname "$root")/$name
  [[ ! -e "$target" ]] || { echo "$target exists already" >&2; exit 1; }
  git init -q "$target"
  git -C "$target" fetch -q --depth 1 "https://github.com/cortexkit/$name" "$commit"
  git -C "$target" checkout -q --detach FETCH_HEAD
  echo "$name: $commit"
done
