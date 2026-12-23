#!/usr/bin/env bash
set -euo pipefail

# The archive producer and every partition must use the same event format.
version=0.9.138
# The archive for x86-64 Linux. Change it together with the version.
sha256=3793bf0c27607b196f502c39b2108f571de89fcda7586ae6beefa11ee177b216
matches() {
  cargo nextest --version | grep -Fx "release: $version"
}
if ! matches 2>/dev/null; then
  archive=$(mktemp)
  curl -LsSf --retry 3 -o "$archive" "https://get.nexte.st/$version/linux"
  echo "$sha256  $archive" | sha256sum --check --quiet
  tar zxf "$archive" -C "${CARGO_HOME:-$HOME/.cargo}/bin"
  rm -f "$archive"
  matches
fi
