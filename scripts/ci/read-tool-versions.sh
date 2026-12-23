#!/usr/bin/env bash
set -euo pipefail

rust_toolchain=$(sed -nE 's/^channel = "([0-9]+\.[0-9]+\.[0-9]+)"$/\1/p' rust-toolchain.toml)
bun_version=$(sed -nE 's/^BUN_VERSION=([0-9]+\.[0-9]+\.[0-9]+)$/\1/p' tests/docker/versions.env)
[[ "$rust_toolchain" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo 'Expected one Rust channel in rust-toolchain.toml' >&2; exit 1; }
[[ "$bun_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo 'Expected one Bun version in tests/docker/versions.env' >&2; exit 1; }
printf 'rust-toolchain=%s\nbun-version=%s\n' "$rust_toolchain" "$bun_version" >> "${GITHUB_OUTPUT:?}"
