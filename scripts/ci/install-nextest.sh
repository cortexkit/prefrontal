#!/usr/bin/env bash
set -euo pipefail

# The archive producer and every partition must use the same event format.
version=0.9.138
# Change the two checksums together with the version.
case "$(uname -s)" in
  Linux)
    platform=linux # x86-64
    sha256=3793bf0c27607b196f502c39b2108f571de89fcda7586ae6beefa11ee177b216
    ;;
  Darwin)
    platform=mac
    sha256=124baa34d160355fa8a8bed053856270cfcf132659e76a0bc8bbcdfc093266b7
    ;;
  *) echo "Unsupported nextest CI platform: $(uname -s)" >&2; exit 1 ;;
esac
matches() {
  cargo nextest --version | grep -Fx "release: $version"
}
if ! matches 2>/dev/null; then
  archive=$(mktemp)
  curl -LsSf --retry 3 -o "$archive" "https://get.nexte.st/$version/$platform"
  if command -v sha256sum >/dev/null; then
    echo "$sha256  $archive" | sha256sum --check --quiet
  else
    echo "$sha256  $archive" | shasum -a 256 --check --quiet
  fi
  # Cargo finds its subcommands in this folder even when it isn't in PATH. A
  # runner whose Rust came with the image may not have it yet.
  bin=${CARGO_HOME:-$HOME/.cargo}/bin
  mkdir -p "$bin"
  tar zxf "$archive" -C "$bin"
  rm -f "$archive"
  matches
fi
