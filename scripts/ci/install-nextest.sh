#!/usr/bin/env bash
set -euo pipefail

# The archive producer and every partition must use the same event format.
version=0.9.138
# macOS has no sha256sum that takes --check, and Git Bash may not have shasum.
check=(sha256sum)
# Change the checksums together with the version.
case "$(uname -s)" in
  Linux)
    platform=linux # x86-64
    sha256=3793bf0c27607b196f502c39b2108f571de89fcda7586ae6beefa11ee177b216
    ;;
  Darwin)
    platform=mac
    check=(shasum -a 256)
    sha256=124baa34d160355fa8a8bed053856270cfcf132659e76a0bc8bbcdfc093266b7
    ;;
  MINGW*|MSYS*)
    case "$(rustc --print host-tuple)" in
      x86_64-*)
        platform=windows-tar
        sha256=e4606198dd067299f16863dcf5b9be007b9cae041e468c417884fc224760c0f4
        ;;
      aarch64-*)
        platform=windows-arm-tar
        sha256=e4d5595674916267278a0ac821b221c977faa4416f122f004fae41ae1ac2f2ac
        ;;
      *) echo "Unsupported Windows processor for nextest" >&2; exit 1 ;;
    esac
    ;;
  *) echo "Unsupported nextest CI platform: $(uname -s)" >&2; exit 1 ;;
esac
matches() {
  cargo nextest --version | tr -d '\r' | grep -Fx "release: $version"
}
if ! matches 2>/dev/null; then
  archive=$(mktemp)
  curl -LsSf --retry 3 -o "$archive" "https://get.nexte.st/$version/$platform"
  echo "$sha256  $archive" | "${check[@]}" --check --quiet
  # Cargo finds its subcommands in this folder even when it isn't in PATH. A
  # runner whose Rust came with the image may not have it yet.
  bin=${CARGO_HOME:-$HOME/.cargo}/bin
  # The tar of Git Bash doesn't take a path with a drive letter.
  case "$(uname -s)" in MINGW*|MSYS*) bin=$(cygpath -u "$bin") ;; esac
  mkdir -p "$bin"
  tar zxf "$archive" -C "$bin"
  rm -f "$archive"
  matches
fi
