#!/usr/bin/env bash
set -euo pipefail

# Cargo/nextest invokes the target runner once per test process. Keep build
# toolchains available after HOME changes; only test state belongs in HOME.
export CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}"
export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
root="$(mktemp -d "${TMPDIR:-/tmp}/prefrontal-e2e.XXXXXX")"
finished=0
cleanup() {
  local test_status=$?
  if [ "$test_status" -eq 0 ] && [ "$finished" -ne 1 ]; then
    test_status=1
  fi
  trap - EXIT
  # Hook directories are deliberately read-only. Only directories need write
  # permission for deletion; never chmod hardlinked files or traverse symlinks.
  python3 - "$root" <<'PY' || printf 'warning: e2e cleanup could not remove %s\n' "$root" >&2
import os
import shutil
import stat
import sys

root = sys.argv[1]
flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

def writable_directories(fd):
    os.fchmod(fd, stat.S_IMODE(os.fstat(fd).st_mode) | stat.S_IWUSR)
    with os.scandir(fd) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                child = os.open(entry.name, flags, dir_fd=fd)
                try:
                    writable_directories(child)
                finally:
                    os.close(child)

try:
    fd = os.open(root, flags)
    try:
        writable_directories(fd)
    finally:
        os.close(fd)
except OSError as error:
    print(f"warning: e2e cleanup could not make directories writable under {root}: {error}", file=sys.stderr)
try:
    shutil.rmtree(root)
except OSError as error:
    print(f"warning: e2e cleanup could not remove {root}: {error}", file=sys.stderr)
PY
  exit "$test_status"
}
trap cleanup EXIT
export HOME="$root/home"
export XDG_DATA_HOME="$root/data"
export XDG_CONFIG_HOME="$root/config"
export XDG_STATE_HOME="$root/state"
export XDG_CACHE_HOME="$root/cache"
export XDG_RUNTIME_DIR="$root/runtime"
export TMPDIR="$root/tmp"
export PREFRONTAL_WORKTREE_ROOT="$root/worktrees"
mkdir -p "$HOME" "$XDG_DATA_HOME" "$XDG_CONFIG_HOME" "$XDG_STATE_HOME" \
  "$XDG_CACHE_HOME" "$XDG_RUNTIME_DIR" "$TMPDIR" "$PREFRONTAL_WORKTREE_ROOT"
unset SUBC_MODULE_ID SUBC_LAUNCH_NONCE SUBC_LAUNCH_NONCE_FD
unset GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0
"$@"
finished=1
