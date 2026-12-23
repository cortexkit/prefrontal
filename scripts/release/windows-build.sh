#!/usr/bin/env bash
# Sourced by the native release script and by private cross-builds.
# build_windows_release TARGET [CARGO_ARGUMENT...]
build_windows_release() (
  local target=$1 flag=-Ctarget-feature=+crt-static
  shift
  local config=()
  case "$target" in
    x86_64-pc-windows-msvc|aarch64-pc-windows-msvc) ;;
    *) printf 'unsupported Windows release target: %s\n' "$target" >&2; exit 1 ;;
  esac

  # Cargo does not combine these sources. Append to the active flags instead
  # of replacing them; with no environment override, merge into target config.
  if [[ ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
    export CARGO_ENCODED_RUSTFLAGS="${CARGO_ENCODED_RUSTFLAGS:+$CARGO_ENCODED_RUSTFLAGS$'\x1f'}$flag"
  elif [[ ${RUSTFLAGS+x} ]]; then
    export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }$flag"
  else
    config=(--config "target.$target.rustflags=['$flag']")
  fi
  cargo build --release --locked --target "$target" "${config[@]}" -p prefrontal-core-module --bin ck-prefrontal "$@"
)
