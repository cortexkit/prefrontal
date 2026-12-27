#!/usr/bin/env bash
set -euo pipefail

: "${RUNNER_TEMP:?RUNNER_TEMP must name the CI scratch directory}"
: "${GITHUB_ENV:?GITHUB_ENV must name the CI environment file}"

# Use the same version and archive digests in CI and in a fresh local checkout.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
pin() {
  local value
  value="$(sed -n "s/^$1=//p" "$ROOT/tests/docker/versions.env")"
  [[ -n "$value" ]] || { echo "tests/docker/versions.env has no $1" >&2; exit 1; }
  printf '%s' "$value"
}
version="$(pin NATS_SERVER_VERSION)"
check=(sha256sum)
suffix=tar.gz
program=nats-server
system="$(uname -sm)"
if [[ "$system" == MINGW* || "$system" == MSYS* ]]; then
  # Git Bash can run under emulation on ARM, so ask the compiler for the processor.
  system="Windows $(rustc --print host-tuple | cut -d- -f1)"
  RUNNER_TEMP="$(cygpath -m "$RUNNER_TEMP")"
  suffix=zip
  program=nats-server.exe
fi
case "$system" in
  "Linux x86_64")
    platform=linux-amd64
    sha256="$(pin NATS_SERVER_SHA256_LINUX_AMD64)"
    ;;
  "Linux aarch64")
    platform=linux-arm64
    sha256="$(pin NATS_SERVER_SHA256_LINUX_ARM64)"
    ;;
  "Darwin arm64")
    platform=darwin-arm64
    # The sha256sum of macOS doesn't take --check.
    check=(shasum -a 256)
    sha256="$(pin NATS_SERVER_SHA256_DARWIN_ARM64)"
    ;;
  "Windows x86_64")
    platform=windows-amd64
    sha256="$(pin NATS_SERVER_SHA256_WINDOWS_AMD64)"
    ;;
  "Windows aarch64")
    platform=windows-arm64
    sha256="$(pin NATS_SERVER_SHA256_WINDOWS_ARM64)"
    ;;
  *) echo "Unsupported NATS CI platform: $system" >&2; exit 1 ;;
esac

download_dir=$(mktemp -d "$RUNNER_TEMP/nats-server-download.XXXXXX")
finished=0
cleanup() {
    local status=$?
    if [[ "$status" -eq 0 && "$finished" -ne 1 ]]; then
        status=1
    fi
    rm -rf "$download_dir"
    exit "$status"
}
trap cleanup EXIT
archive="nats-server-v${version}-${platform}.${suffix}"
# GitHub's release download fails now and then with a transient HTTP error.
curl --fail --silent --show-error --location --retry 5 --retry-all-errors --retry-delay 5 \
  "https://github.com/nats-io/nats-server/releases/download/v${version}/${archive}" \
  --output "$download_dir/$archive"
printf '%s  %s\n' "$sha256" "$download_dir/$archive" | "${check[@]}" --check --strict
if [[ "$suffix" == zip ]]; then
  # Git Bash has no unzip, and its tar can't read a ZIP. The tar of Windows can.
  "$(cygpath -u "$SYSTEMROOT")/System32/tar.exe" -xf "$download_dir/$archive" -C "$download_dir"
else
  tar -xzf "$download_dir/$archive" -C "$download_dir"
fi
binary="$RUNNER_TEMP/nats-server-v${version}/$program"
mkdir -p "$(dirname "$binary")"
install -m 755 "$download_dir/nats-server-v${version}-${platform}/$program" "$binary"
observed_version=$("$binary" --version | tr -d '\r')
test "$observed_version" = "nats-server: v${version}"
echo "$observed_version"
printf 'CK_NATS_SERVER_BIN=%s\n' "$binary" >> "$GITHUB_ENV"
finished=1
