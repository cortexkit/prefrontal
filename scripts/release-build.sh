#!/usr/bin/env bash
# Build ck-prefrontal with the clean checkout's revision stamped into it.
set -euo pipefail

cd "$(dirname "$0")/.."

die() { printf 'release-build.sh: %s\n' "$*" >&2; exit 1; }
# shellcheck source=scripts/check-release-binaries.sh
. ./scripts/check-release-binaries.sh
# shellcheck source=scripts/release/windows-build.sh
. ./scripts/release/windows-build.sh

revision=$(git rev-parse HEAD)
revision=${revision%$'\r'}
[[ "$revision" == "${RELEASE_REVISION:-$revision}" ]] || die "expected $RELEASE_REVISION, checked out $revision"

dirty=$(git status --porcelain --untracked-files=all)
if [[ -n "$dirty" ]]; then
  die "refusing to stamp a dirty tree: commit or stash first, or use a plain cargo build"
fi

host=$(rustc --print host-tuple)
host=${host%$'\r'}
binary=ck-prefrontal
python=python3
windows_target=
case "${1:-}:$host" in
  :aarch64-apple-darwin)
    build=(cargo build --release --locked -p prefrontal-core-module --bin ck-prefrontal)
    release_dir=target/release
    ;;
  x86_64-apple-darwin:aarch64-apple-darwin)
    build=(cargo build --release --locked --target "$1" -p prefrontal-core-module --bin ck-prefrontal)
    release_dir="target/$1/release"
    ;;
  x86_64-unknown-linux-gnu:x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu:aarch64-unknown-linux-gnu)
    # Cap the glibc requirement so the release runs on older Linux distributions.
    build=(cargo zigbuild --release --locked --target "$1.2.28" -p prefrontal-core-module --bin ck-prefrontal)
    release_dir="target/$1/release"
    ;;
  x86_64-pc-windows-msvc:x86_64-pc-windows-msvc|aarch64-pc-windows-msvc:aarch64-pc-windows-msvc)
    build=(build_windows_release "$1")
    release_dir="target/$1/release"
    case "$1" in
      x86_64-*) windows_target=windows-x64 ;;
      aarch64-*) windows_target=windows-arm64 ;;
    esac
    binary=ck-prefrontal.exe
    python=python
    ;;
  *) die "unsupported release target '${1:-}' on '$host'" ;;
esac

version=${RELEASE_VERSION:-}
if [[ -z "$version" ]]; then
  version=$(cargo metadata --locked --no-deps --format-version 1 \
    | "$python" -c 'import json,sys; print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"] == "prefrontal-core-module"))')
  version=${version%$'\r'}
fi

# Panic messages carry source paths. Rename the build computer's folders in them,
# so that no user name or private folder ships in the program.
release_paths() { "$python" scripts/release/release_paths.py "$@"; }
if [[ ${CARGO_ENCODED_RUSTFLAGS+x} || ${RUSTFLAGS+x} ]]; then
  # Cargo ignores flags from its configuration when the environment has some.
  CARGO_ENCODED_RUSTFLAGS=$(release_paths rustflags)
  export CARGO_ENCODED_RUSTFLAGS
else
  mkdir -p target
  release_paths config "${1:-$host}" > target/release-paths.toml
  build+=(--config target/release-paths.toml)
fi
if [[ -n $windows_target ]]; then
  # The C code of aws-lc-sys names Cargo's home as well, but only on Windows.
  AWS_LC_SYS_CFLAGS=$(release_paths cflags "$host")
  export AWS_LC_SYS_CFLAGS
  # Git Bash would rewrite the paths in these values.
  export MSYS2_ENV_CONV_EXCL="${MSYS2_ENV_CONV_EXCL:+$MSYS2_ENV_CONV_EXCL;}AWS_LC_SYS_CFLAGS;CARGO_ENCODED_RUSTFLAGS"
fi

echo "building at $revision"
# The release checks look for the embedded helper under the target folder, so
# intermediate files must not go to a build folder that this computer has set.
CK_BUILD_GIT_SHA="$revision" CK_BUILD_GIT_DIRTY=false CARGO_TARGET_DIR=target CARGO_BUILD_BUILD_DIR=target \
  "${build[@]}"

after_rev=$(git rev-parse HEAD)
after_rev=${after_rev%$'\r'}
dirty=$(git status --porcelain --untracked-files=all)
if [[ "$after_rev" != "$revision" || -n "$dirty" ]]; then
  die "refusing to report provenance: checkout changed during the build (expected clean $revision; HEAD is $after_rev)"
fi

if [[ -n $windows_target ]]; then
  "$python" scripts/release/assets.py check-windows "$windows_target" "$release_dir"
fi
release_paths check "$release_dir/$binary" || die "refusing a program that names folders of this computer"
check_release_binaries "$release_dir/$binary" "$version" "$revision" "$python"
