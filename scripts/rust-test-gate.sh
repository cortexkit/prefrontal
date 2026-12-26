#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
gate_tools_root="$repo_root"
cd "$repo_root"

gate_trusted=0
if [ -z "${RUST_TEST_GATE_TEST_MODE:-}" ] && [ -f .cortexkit/scripts/gate-overlay.sh ]; then
  # Operator-owned configuration is intentionally not part of the public gate.
  . .cortexkit/scripts/gate-overlay.sh
  gate_trusted=1
fi

# Disk-crisis runbook: never `rm -rf target/`. Use `cargo sweep --time 7` to
# reclaim stale artifacts while retaining the warm build state, and run
# `cargo sweep --installed` after toolchain bumps. A full purge forces an
# approximately 25-minute rebuild and discards the warm CDHash signing cache.

# Cargo can block on its package-cache lock before producing a build artifact.
# Set RUST_TEST_GATE_CARGO_TIMEOUT_S to bound the preflight and every local
# Cargo phase; the metadata probe defaults to 120 seconds.

# Only one test gate may hold this lock at a time. mkdir atomically creates the
# owner directory; a short flock serializes inspection and stale-owner reclaim
# so another gate cannot claim the path while it is temporarily renamed.
gate_lock_base="${RUST_TEST_GATE_LOCK_ROOT:-$repo_root/target/rust-test-gate}"
gate_lock="$gate_lock_base/gate.lock"
phase_event_file="$gate_lock/phase-events"
last_green_stamp="${RUST_TEST_GATE_STAMP_FILE:-$repo_root/target/rust-test-gate/last-green-head}"
gate_lock_owned=0
finished=0
gate_scope="full"
scope_packages=()
gate_lock_init_grace_s=5
# Timing rows and phase stamps are gate artifacts, so they live beside the
# build they describe (under the Cargo target dir, honouring CARGO_TARGET_DIR),
# never in the live application data directory. RUST_TEST_GATE_TIMINGS_FILE
# and RUST_TEST_GATE_PHASE_STAMPS_FILE still choose other paths explicitly.
gate_timing_file="${RUST_TEST_GATE_TIMINGS_FILE:-${CARGO_TARGET_DIR:-$repo_root/target}/rust-test-gate/gate-logs/timings.jsonl}"
phase_stamps_file="${RUST_TEST_GATE_PHASE_STAMPS_FILE:-${CARGO_TARGET_DIR:-$repo_root/target}/rust-test-gate/gate-logs/phase-stamps.jsonl}"
memo_sibling_repo="$repo_root/../subconscious"
gate_run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
gate_started_ms=""
gate_header_written=0
memoization_enabled=0
memoization_disabled_reason="not initialized"
tree_key=""
memo_ours_tree=""
memo_sibling_tree=""
memo_rustc_version=""
phases_run=0
phases_memoized=0
phases_failed=0
last_failed_phase=""

# In the trusted gate, macOS defaults to offloading the Linux lanes. An
# operator can run every lane locally with GATE_LOCAL=1 (the Linux default).
gate_remote=0
gate_remote_reason=""
remote_host="${GATE_REMOTE_HOST:-Linux runner}"
remote_checkout_root=""
remote_lib_checkout=""
remote_e2e_checkout=""
remote_head=""
gate_companion_sibling="${GATE_COMPANION_SIBLING:-insula}"
gate_companion_bin="${GATE_COMPANION_BIN:-ck-insula}"
gate_sibling_names=(subconscious)
if [ -n "$gate_companion_sibling" ]; then
  case "$gate_companion_sibling" in
    .*|*[!a-zA-Z0-9_-]*|subconscious|commons|broca|striatum)
      echo "GATE_COMPANION_SIBLING must be a distinct sibling checkout basename" >&2; exit 2 ;;
  esac
  gate_sibling_names+=("$gate_companion_sibling")
fi
case "$gate_companion_bin" in
  .*|*[!a-zA-Z0-9_-]*) echo "GATE_COMPANION_BIN must be a Cargo binary name" >&2; exit 2 ;;
esac
gate_sibling_names+=(commons broca striatum)
gate_sibling_sources=()
gate_sibling_heads=()
e2e_filter='binary(=e2e)'
darwin_e2e_filter='package(=prefrontal-core-module) and binary(=e2e) and test(=common::host_rig::lifetime_tests::dropping_host_rig_mid_run_reaps_real_daemon)'
# Darwin-only library tests ("package<TAB>test function" rows) and the nextest
# filter selecting exactly them; computed once when the gate runs in remote mode.
darwin_only_tests=""
# The cargo executable the lane builds invoke. The lane-plan fixture replaces it
# with an echo so a test can read the exact invocations without compiling.
gate_cargo_command=(cargo)
# On macOS the gate adds two phases: the warm-up that signs and first-executes
# the local test binaries (Gatekeeper charges each new binary a first-exec
# cost), and the release-profile spawn canary. The orchestration fixture can
# set this to 1 elsewhere to exercise the macOS phase order.
gate_is_darwin=0
if [ "$(uname)" = "Darwin" ]; then
  gate_is_darwin=1
fi

# The gate runs as up to four sides at once. "local" is the main flow: this
# machine's builds and test lanes, ending with Darwin-only e2e tests.
# "runner" runs the Linux-safe library lane on the shared Linux runner, and
# "e2e" runs parallel real daemons in a separate Linux workspace. "checks"
# runs the repository checks over committed source.
# Each background side runs in its own subshell; gate_side names the side the
# current shell belongs to, so a failed phase is attributed to its side.
gate_side="local"
gate_interrupted=0
runner_side_pid=""
runner_side_status=""
e2e_side_pid=""
e2e_side_status=""
checks_side_pid=""
checks_side_status=""
# "running" until the local side's last phase finishes, then "complete". A
# gate that stops early reports which side stopped it.
local_flow_state="running"
local_stop_reason=""

epoch_ms() {
  perl -MTime::HiRes=time -e 'printf "%.0f\n", time * 1000'
}

json_string() {
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  value="${value//$'\n'/\\n}"
  value="${value//$'\r'/\\r}"
  value="${value//$'\t'/\\t}"
  printf '"%s"' "$value"
}

timing_scope() {
  local packages
  case "$gate_scope" in
    scoped)
      packages="$(IFS=,; echo "${scope_packages[*]}")"
      printf 'packages:%s\n' "$packages"
      ;;
    *) printf '%s\n' "$gate_scope" ;;
  esac
}

duration_seconds() {
  local duration_ms="$1"
  printf '%d.%03d' "$((duration_ms / 1000))" "$((duration_ms % 1000))"
}

append_timing_row() {
  local phase="$1"
  local started_ms="$2"
  local ended_ms="$3"
  local result="$4"
  local skipped="${5:-false}"
  local failed_tests="${6:-}"
  local duration_ms scope skipped_field failed_field
  duration_ms=$((ended_ms - started_ms))
  scope="$(timing_scope)"
  skipped_field=""
  if [ "$skipped" = "true" ]; then
    skipped_field=',"skipped":true'
  fi
  failed_field=""
  if [ -n "$failed_tests" ]; then
    failed_field=",\"failed_tests\":$(json_string "$failed_tests")"
  fi
  printf '{"run_id":%s,"phase":%s,"started_ms":%s,"ended_ms":%s,"dur_s":%s,"exit":%s,"scope":%s%s%s}\n' \
    "$(json_string "$gate_run_id")" "$(json_string "$phase")" \
    "$started_ms" "$ended_ms" "$(duration_seconds "$duration_ms")" "$result" \
    "$(json_string "$scope")" "$skipped_field" "$failed_field" >> "$gate_timing_file"
}

# A failing phase used to leave only an exit code behind, so a red run told the
# next reader THAT the gate failed and never WHICH test did. Name the failures
# in the durable row itself so the next reader can act without replaying the phase.
extract_failed_tests() {
  local log="$1"
  [ -f "$log" ] || return 0
  {
    # nextest: "        FAIL [   0.123s] (12/345) crate::binary test_name"; the
    # (done/total) counter is absent from older nextest output.
    grep -aoE '(FAIL|TIMEOUT|SIGSEGV|ABORT) \[[^]]*\] +(\([0-9]+/[0-9]+\) +)?[^ (][^ ]* +[^ ]+' "$log" |
      awk '{ print $(NF-1) "::" $NF }'
    # cargo test: "test some::path ... FAILED"
    grep -aoE '^test [^ ]+ \.\.\. FAILED' "$log" | awk '{ print $2 }'
  } 2>/dev/null | sort -u | head -25 | paste -sd',' - | tr -d '\n' || true
  # A log with no match in either format makes grep exit 1, which pipefail
  # carries out of the pipeline; under errexit that killed the gate before it
  # recorded the failed phase. No names found is not an error.
}

write_run_header() {
  local ended_ms duration_ms scope rustc_version git_head cargo_lock_differs
  local syspolicyd_pid syspolicyd_cpu
  [ "$gate_header_written" -eq 0 ] || return 0

  mkdir -p "$(dirname "$gate_timing_file")"
  rustc_version="$(rustc --version 2>&1 || true)"
  git_head="$(git rev-parse HEAD 2>/dev/null || true)"
  cargo_lock_differs=null
  if git rev-parse --verify --quiet HEAD~ >/dev/null; then
    if git diff --quiet HEAD~ -- Cargo.lock; then
      cargo_lock_differs=false
    else
      case "$?" in
        1) cargo_lock_differs=true ;;
        *) cargo_lock_differs=null ;;
      esac
    fi
  fi
  syspolicyd_pid="$(pgrep -x syspolicyd 2>/dev/null | head -n 1 || true)"
  syspolicyd_cpu=""
  if [ -n "$syspolicyd_pid" ]; then
    syspolicyd_cpu="$(ps -o %cpu= -p "$syspolicyd_pid" 2>/dev/null | tr -d '[:space:]' || true)"
  fi

  ended_ms="$(epoch_ms)"
  duration_ms=$((ended_ms - gate_started_ms))
  scope="$(timing_scope)"
  printf '{"run_id":%s,"phase":"run-header","started_ms":%s,"ended_ms":%s,"dur_s":%s,"exit":0,"scope":%s,"rustc_version":%s,"git_head":%s,"cargo_lock_differs_from_head_parent":%s,"syspolicyd_cpu_pct":%s}\n' \
    "$(json_string "$gate_run_id")" "$gate_started_ms" "$ended_ms" \
    "$(duration_seconds "$duration_ms")" "$(json_string "$scope")" \
    "$(json_string "$rustc_version")" "$(json_string "$git_head")" \
    "$cargo_lock_differs" "$(json_string "$syspolicyd_cpu")" >> "$gate_timing_file"
  gate_header_written=1
}

disable_phase_memoization() {
  local reason="$1"
  memoization_enabled=0
  memoization_disabled_reason="$reason"
  tree_key=""
  echo "phase memoization: disabled ($reason)"
}

initialize_phase_memoization() {
  local ours_status sibling_status identity

  if ! ours_status="$(git status --porcelain 2>/dev/null)"; then
    disable_phase_memoization "could not inspect the prefrontal working tree"
    return 0
  fi
  if ! sibling_status="$(git -C "$memo_sibling_repo" status --porcelain 2>/dev/null)"; then
    disable_phase_memoization "could not inspect sibling path dependency: $memo_sibling_repo"
    return 0
  fi
  if [ -n "$ours_status" ] || [ -n "$sibling_status" ]; then
    if [ -n "$ours_status" ] && [ -n "$sibling_status" ]; then
      disable_phase_memoization "dirty working trees: prefrontal and subconscious"
    elif [ -n "$ours_status" ]; then
      disable_phase_memoization "dirty working tree: prefrontal"
    else
      disable_phase_memoization "dirty working tree: subconscious"
    fi
    return 0
  fi

  if ! memo_ours_tree="$(git rev-parse 'HEAD^{tree}' 2>/dev/null)"; then
    disable_phase_memoization "could not resolve the prefrontal tree"
    return 0
  fi
  if ! memo_sibling_tree="$(git -C "$memo_sibling_repo" rev-parse 'HEAD^{tree}' 2>/dev/null)"; then
    disable_phase_memoization "could not resolve the subconscious tree"
    return 0
  fi
  if ! memo_rustc_version="$(rustc -V 2>/dev/null)"; then
    disable_phase_memoization "could not resolve the Rust compiler identity"
    return 0
  fi

  identity="prefrontal_tree=$memo_ours_tree
subconscious_tree=$memo_sibling_tree
rustc=$memo_rustc_version"
  if ! tree_key="$(printf '%s\n' "$identity" | perl -MDigest::SHA=sha256_hex -0777 -ne 'print sha256_hex($_)')"; then
    disable_phase_memoization "could not hash the gate identity tuple"
    return 0
  fi

  memoization_enabled=1
  memoization_disabled_reason=""
  echo "phase memoization: enabled (tree_key=$tree_key)"
}

memoization_identity_is_still_valid() {
  local ours_status sibling_status ours_tree sibling_tree rustc_version
  [ "$memoization_enabled" -eq 1 ] || return 1

  if ! ours_status="$(git status --porcelain 2>/dev/null)" ||
    ! sibling_status="$(git -C "$memo_sibling_repo" status --porcelain 2>/dev/null)"; then
    disable_phase_memoization "could not re-check working-tree cleanliness"
    return 1
  fi
  if [ -n "$ours_status" ] || [ -n "$sibling_status" ]; then
    disable_phase_memoization "a working tree became dirty during the gate"
    return 1
  fi
  if ! ours_tree="$(git rev-parse 'HEAD^{tree}' 2>/dev/null)" ||
    ! sibling_tree="$(git -C "$memo_sibling_repo" rev-parse 'HEAD^{tree}' 2>/dev/null)" ||
    ! rustc_version="$(rustc -V 2>/dev/null)"; then
    disable_phase_memoization "could not re-check the gate identity tuple"
    return 1
  fi
  if [ "$ours_tree" != "$memo_ours_tree" ] ||
    [ "$sibling_tree" != "$memo_sibling_tree" ] ||
    [ "$rustc_version" != "$memo_rustc_version" ]; then
    disable_phase_memoization "the gate identity tuple changed during the run"
    return 1
  fi
  return 0
}

# The checkout of sibling repository <name> that the e2e rigs read, found the
# way prefrontal_test_support::sibling_checkout finds it: <repo>/../<name>,
# else, from a linked git worktree, the sibling of the primary checkout.
gate_sibling_checkout() {
  local name="$1" common
  if [ -e "$repo_root/../$name" ]; then
    (cd "$repo_root/../$name" && pwd -P)
    return
  fi
  common="$(git rev-parse --git-common-dir 2>/dev/null)" || return 1
  common="$(cd "$common" && pwd -P)" || return 1
  [ -e "$(dirname "$common")/../$name" ] || return 1
  (cd "$(dirname "$common")/../$name" && pwd -P)
}

# Resolve every HEAD before preparing either lane. The runner accepts only direct
# neighbours of its workspace, so each lane owns a complete sibling layout.
snapshot_gate_siblings() {
  [ "${#gate_sibling_heads[@]}" -eq 0 ] || return 0
  local sibling path sha manifest
  for sibling in "${gate_sibling_names[@]}"; do
    path="$(gate_sibling_checkout "$sibling")" || return 1
    sha="$(git -C "$path" rev-parse HEAD)" || return 1
    gate_sibling_sources+=("$path"); gate_sibling_heads+=("$sha")
  done
  manifest="$(dirname "$gate_timing_file")/$gate_run_id-sibling-snapshots.tsv"
  mkdir -p "$(dirname "$manifest")"
  : > "$manifest"
  local index=0
  for sibling in "${gate_sibling_names[@]}"; do
    sha="${gate_sibling_heads[$index]}"; index=$((index + 1))
    printf '%s\t%s\n' "$sibling" "$sha" | tee -a "$manifest"
  done
  echo "    sibling snapshots: $manifest"
}

prepare_snapshot_siblings() {
  local checkout="$1" sibling path source sha status common expected_common source_common index=0
  for sibling in "${gate_sibling_names[@]}"; do
    path="$(dirname "$checkout")/$sibling"
    source="${gate_sibling_sources[$index]}"; sha="${gate_sibling_heads[$index]}"
    index=$((index + 1))
    expected_common="$(git -C "$source" rev-parse --git-common-dir)" || return 1
    expected_common="$(cd "$source" && cd "$expected_common" && pwd -P)" || return 1
    if [ -e "$path" ]; then
      [ -e "$path/.git" ] || { echo "sibling snapshot refused: not a checkout: $path" >&2; return 1; }
      status="$(git -C "$path" status --porcelain)" || return 1
      if [ -n "$status" ]; then
        echo "sibling snapshot refused: dirty checkout: $path" >&2
        return 1
      fi
      if [ -f "$path/.git" ] && [ ! -L "$path/.git" ]; then
        common="$(git -C "$path" rev-parse --git-common-dir)" || return 1
        common="$(cd "$path" && cd "$common" && pwd -P)" || return 1
        [ "$common" = "$expected_common" ] || { echo "sibling snapshot refused: foreign checkout: $path" >&2; return 1; }
        # A copied worktree's .git file points outside the runner snapshot.
        # Migrate only a clean worktree belonging to this captured source.
        git -C "$source" worktree remove "$path" || return 1
      elif [ -d "$path/.git" ] && [ ! -L "$path/.git" ]; then
        source_common="$(git -C "$path" config --get rustTestGate.sourceCommon)" || return 1
        [ "$source_common" = "$expected_common" ] || { echo "sibling snapshot refused: foreign checkout: $path" >&2; return 1; }
      else
        echo "sibling snapshot refused: unsupported Git metadata: $path" >&2
        return 1
      fi
    fi
    if [ ! -e "$path" ]; then
      git clone --local --no-checkout "$source" "$path" || return 1
      git -C "$path" config rustTestGate.sourceCommon "$expected_common" || return 1
      git -C "$path" checkout --detach "$sha" || return 1
    fi
    git -C "$path" fetch --no-tags "$source" "$sha" || return 1
    git -C "$path" checkout --detach "$sha" || return 1
  done
}

# One line of the e2e identity for a sibling checkout: its HEAD tree, or
# "absent" when there is no git checkout there. A dirty checkout has no
# committed identity, so it makes the e2e lane unmemoizable for this run, just
# as uncommitted changes in the subconscious checkout ($memo_sibling_repo)
# disable memoization for every phase.
sibling_checkout_identity() {
  local name="$1" path="$2" status tree
  if [ -z "$path" ] || [ ! -e "$path/.git" ]; then
    printf '%s=absent\n' "$name"
    return 0
  fi
  if ! status="$(git -C "$path" status --porcelain 2>/dev/null)"; then
    echo "could not inspect the $name checkout at $path" >&2
    return 1
  fi
  if [ -n "$status" ]; then
    echo "dirty working tree: $name ($path)" >&2
    return 1
  fi
  if ! tree="$(git -C "$path" rev-parse 'HEAD^{tree}' 2>/dev/null)"; then
    echo "could not resolve the $name tree at $path" >&2
    return 1
  fi
  printf '%s=%s\n' "$name" "$tree"
}

# The e2e cache key covers the configured companion checkout, the commons
# checkouts beside both daemon sources, and the Broca acceptance pins.
e2e_sibling_identity_key() {
  local companion subconscious_parent companion_parent identity line rev_file
  companion="${AI_PROVIDER_QUOTA_REPO:-}"
  identity="$(sibling_checkout_identity "$gate_companion_sibling" "$companion")" || return 1
  identity="$identity
companion_binary=$gate_companion_bin"
  subconscious_parent="$(dirname "$memo_sibling_repo")"
  line="$(sibling_checkout_identity commons "$subconscious_parent/commons")" || return 1
  identity="$identity
$line"
  if [ -n "$companion" ]; then
    companion_parent="$(cd "$companion/.." 2>/dev/null && pwd -P || true)"
    if [ -n "$companion_parent" ] &&
      [ "$companion_parent" != "$(cd "$subconscious_parent" 2>/dev/null && pwd -P || true)" ]; then
      line="$(sibling_checkout_identity companion-commons "$companion_parent/commons")" || return 1
      identity="$identity
$line"
    fi
  fi
  for rev_file in llm-runner.rev llm-runner-commons.rev llm-runner-subconscious.rev; do
    line="$(grep -v '^[[:space:]]*#' "$repo_root/crates/prefrontal-core-module/tests/$rev_file" 2>/dev/null |
      tr -d '[:space:]' || true)"
    if [ -z "$line" ]; then
      echo "could not read the Broca pin $rev_file" >&2
      return 1
    fi
    identity="$identity
broca_pin:$rev_file=$line"
  done
  printf '%s\n' "$identity" | perl -MDigest::SHA=sha256_hex -0777 -ne 'print sha256_hex($_)'
}

newest_phase_stamp_run() {
  local phase="$1"
  [ -r "$phase_stamps_file" ] || return 1

  python3 - "$phase_stamps_file" "$phase" "$tree_key" <<'PY'
import json
from pathlib import Path
import sys

stamp_file = Path(sys.argv[1])
phase = sys.argv[2]
tree_key = sys.argv[3]
newest = None
for line in stamp_file.read_text().splitlines():
    try:
        row = json.loads(line)
    except (TypeError, ValueError):
        continue
    if row.get("phase") == phase:
        newest = row

if newest is None or newest.get("tree_key") != tree_key:
    raise SystemExit(1)
run_id = newest.get("gate_run_id")
if not isinstance(run_id, str) or not run_id:
    raise SystemExit(1)
print(run_id)
PY
}

write_phase_stamp() {
  local phase="$1"
  local ended_ms="$2"
  local stamp_dir
  stamp_dir="$(dirname "$phase_stamps_file")"

  if ! mkdir -p "$stamp_dir" ||
    ! printf '{"phase":%s,"tree_key":%s,"ended_ms":%s,"gate_run_id":%s}\n' \
      "$(json_string "$phase")" "$(json_string "$tree_key")" "$ended_ms" \
      "$(json_string "$gate_run_id")" >> "$phase_stamps_file"; then
    disable_phase_memoization "could not append $phase_stamps_file"
  fi
}

record_phase_event() {
  local event="$1"
  local phase="$2"
  printf '%s\t%s\n' "$event" "$phase" >> "$phase_event_file"
}

refresh_phase_summary() {
  local event phase
  [ "$gate_lock_owned" -eq 1 ] && [ -r "$phase_event_file" ] || return 0

  phases_run=0
  phases_memoized=0
  phases_failed=0
  last_failed_phase=""
  while IFS=$'\t' read -r event phase; do
    case "$event" in
      run) phases_run=$((phases_run + 1)) ;;
      memoized) phases_memoized=$((phases_memoized + 1)) ;;
      failed)
        phases_failed=$((phases_failed + 1))
        last_failed_phase="$phase"
        ;;
    esac
  done < "$phase_event_file"
}

print_gate_summary() {
  local result="$1"
  local resume_state
  refresh_phase_summary

  if [ "$memoization_enabled" -ne 1 ]; then
    resume_state="identity will be recomputed; memoization is disabled (${memoization_disabled_reason:-unknown reason})"
  elif [ -n "$last_failed_phase" ]; then
    resume_state="tree_key=$tree_key; phase '$last_failed_phase' runs next if the tree is unchanged"
  elif [ "$result" -eq 0 ]; then
    resume_state="tree_key=$tree_key; memoized greens skip and always-run phases execute"
  else
    resume_state="tree_key=$tree_key; no failed phase was recorded, so probes are recomputed"
  fi

  echo "gate summary: phases run=$phases_run memoized=$phases_memoized failed=$phases_failed; next invocation: $resume_state"
}

finish_gate() {
  local result="$1"
  # Bash 3.2 can report nounset failures as status 0 inside an EXIT trap.
  if [ "$result" -eq 0 ] && [ "$finished" -ne 1 ]; then
    result=1
  fi
  trap - EXIT
  # A second interrupt while the gate waits for a background side stops that
  # side instead of abandoning the summary and the lock.
  trap 'gate_interrupted=1; stop_background_sides' HUP INT TERM
  set +e
  if [ "$gate_interrupted" -eq 1 ]; then
    stop_background_sides
  else
    join_background_sides_at_exit "$result"
  fi
  # A side's failure fails the gate even when this machine's lanes all passed.
  if [ "$result" -eq 0 ] && background_side_failed; then
    result=1
  fi
  print_side_summary "$result"
  print_gate_summary "$result"
  release_gate_lock
  exit "$result"
}

side_description() {
  case "$1" in
    runner) printf 'runner side (library lanes on %s)\n' "$remote_host" ;;
    e2e) printf 'e2e side (parallel real daemons on %s)\n' "$remote_host" ;;
    checks) printf 'repository checks\n' ;;
    *) printf 'this machine\n' ;;
  esac
}

side_log() {
  printf '%s/%s-side-%s.log\n' "$(dirname "$gate_timing_file")" "$gate_run_id" "$1"
}

side_pid() {
  case "$1" in
    runner) printf '%s\n' "$runner_side_pid" ;;
    e2e) printf '%s\n' "$e2e_side_pid" ;;
    checks) printf '%s\n' "$checks_side_pid" ;;
  esac
}

set_side_result() {
  local side="$1" pid="$2" status="$3"
  case "$side" in
    runner) runner_side_pid="$pid"; runner_side_status="$status" ;;
    e2e) e2e_side_pid="$pid"; e2e_side_status="$status" ;;
    checks) checks_side_pid="$pid"; checks_side_status="$status" ;;
  esac
}

# The phase a side last failed, from the marker its phases write on failure.
side_failed_phase() {
  local marker="$gate_lock/failed-phases-$1"
  [ -r "$marker" ] || return 1
  tail -n 1 "$marker"
}

# Run <function> as background side <side> while the caller continues. Its
# phases run in order and stop at the first failure, exactly as they would in
# the foreground. Its output goes to its own log, printed when the gate joins
# the side, so two sides never interleave on the terminal; a single line
# announces when the side finishes, so a failure is visible at once.
start_background_side() {
  local side="$1" function="$2" log description
  log="$(side_log "$side")"
  description="$(side_description "$side")"
  mkdir -p "$(dirname "$log")"
  : > "$log"
  rm -f "$gate_lock/failed-phases-$side"
  : > "$gate_lock/side-started-$side"
  echo "==> started in the background: $description (log: $log)"
  (
    trap - EXIT
    set +e
    gate_side="$side"
    # The inner subshell restores errexit: a plain call, never inside if, ||
    # or &&, so bash does not suspend errexit for the phases it runs.
    ( set -e; "$function" ) > "$log" 2>&1
    status=$?
    if [ "$status" -eq 0 ]; then
      echo "==> background side finished: $description: ok" >&3
    else
      echo "==> background side FAILED: $description (exit=$status); the gate will fail; this machine's lanes continue. Log: $log" >&3
    fi
    exit "$status"
  ) 3>&1 &
  set_side_result "$side" "$!" ""
}

# Wait for a background side, print its output, and return its status. A side
# that was never started, or was already joined, returns its recorded status.
join_background_side() {
  local side="$1" pid status log description
  pid="$(side_pid "$side")"
  if [ -z "$pid" ]; then
    case "$side" in
      runner) status="${runner_side_status:-0}" ;;
      e2e) status="${e2e_side_status:-0}" ;;
      checks) status="${checks_side_status:-0}" ;;
    esac
    return "$status"
  fi
  description="$(side_description "$side")"
  log="$(side_log "$side")"
  if kill -0 "$pid" 2>/dev/null; then
    echo "==> waiting for the $description to finish"
  fi
  if wait "$pid"; then
    status=0
  else
    status=$?
  fi
  set_side_result "$side" "" "$status"
  echo "---- begin output: $description (log: $log) ----"
  cat "$log" 2>/dev/null
  if [ "$status" -eq 0 ]; then
    echo "---- end output: $description: ok ----"
  else
    echo "---- end output: $description: FAILED (exit=$status) ----" >&2
  fi
  return "$status"
}

# The gate is stopping, red or green: wait for every side still running so its
# verdict is printed and its greens are stamped for the next run. A runner lane
# that finishes green is then memoized even though this machine failed.
join_background_sides_at_exit() {
  local result="$1" side
  for side in checks runner e2e; do
    [ -n "$(side_pid "$side")" ] || continue
    if [ "$result" -ne 0 ]; then
      echo "==> the gate is stopping (exit=$result); waiting for the $(side_description "$side") so its result is recorded. Interrupt to stop it." >&2
    fi
    join_background_side "$side" || true
  done
}

# Kill every process a background side started, children first: the lane
# watchdog puts its command in a process group of its own, which a kill of
# the side's subshell alone would leave running.
kill_process_tree() {
  local pid="$1" child
  for child in $(pgrep -P "$pid" 2>/dev/null || true); do
    kill_process_tree "$child"
  done
  kill -TERM "$pid" 2>/dev/null || true
}

stop_background_sides() {
  local side pid status
  for side in checks runner e2e; do
    pid="$(side_pid "$side")"
    [ -n "$pid" ] || continue
    if kill -0 "$pid" 2>/dev/null; then
      echo "==> stopping the $(side_description "$side")" >&2
      kill_process_tree "$pid"
      wait "$pid" 2>/dev/null
      set_side_result "$side" "" stopped
    else
      # It finished before the stop: keep its real verdict, unless the same
      # interrupt killed it (a status above 128 is death by a signal).
      if wait "$pid" 2>/dev/null; then status=0; else status=$?; fi
      [ "$status" -le 128 ] || status=stopped
      set_side_result "$side" "" "$status"
    fi
  done
}

background_side_failed() {
  case "${runner_side_status:-0}" in 0) ;; *) return 0 ;; esac
  case "${e2e_side_status:-0}" in 0) ;; *) return 0 ;; esac
  case "${checks_side_status:-0}" in 0) ;; *) return 0 ;; esac
  return 1
}

print_one_side_state() {
  local side="$1" status="$2" started="$3" phase
  if [ "$started" -eq 0 ]; then
    echo "    $(side_description "$side"): not run"
  elif [ "$status" = "0" ]; then
    echo "    $(side_description "$side"): ok"
  elif [ "$status" = "stopped" ] || [ -z "$status" ]; then
    echo "    $(side_description "$side"): stopped before it finished"
  elif phase="$(side_failed_phase "$side")"; then
    echo "    $(side_description "$side"): FAILED at '$phase' (exit=$status; log: $(side_log "$side"))"
  else
    echo "    $(side_description "$side"): FAILED (exit=$status; log: $(side_log "$side"))"
  fi
}

# One verdict line per side, so a red gate says which side failed.
print_side_summary() {
  local result="$1" phase runner_started=0 checks_started=0 e2e_started=0
  [ "$gate_lock_owned" -eq 1 ] || return 0
  [ -f "$gate_lock/side-started-runner" ] && runner_started=1
  [ -f "$gate_lock/side-started-checks" ] && checks_started=1
  [ -f "$gate_lock/side-started-e2e" ] && e2e_started=1
  [ "$runner_started" -eq 1 ] || [ "$checks_started" -eq 1 ] ||
    [ -f "$gate_lock/failed-phases-local" ] || return 0
  echo "side summary:"
  if phase="$(side_failed_phase local)"; then
    echo "    this machine: FAILED at '$phase'"
  elif [ "$local_flow_state" = "complete" ]; then
    echo "    this machine: ok"
  elif [ "$gate_interrupted" -eq 1 ]; then
    echo "    this machine: interrupted"
  elif [ -n "$local_stop_reason" ]; then
    echo "    this machine: stopped ($local_stop_reason)"
  else
    echo "    this machine: stopped (exit=$result)"
  fi
  print_one_side_state checks "$checks_side_status" "$checks_started"
  print_one_side_state runner "$runner_side_status" "$runner_started"
  print_one_side_state e2e "$e2e_side_status" "$e2e_started"
}

gate_started_ms="$(epoch_ms)"

release_gate_lock() {
  local owner_pid=""
  if [ "${gate_lock_owned:-0}" -ne 1 ]; then
    return 0
  fi
  if [ ! -e "$gate_lock/pid" ]; then
    rm -rf "$gate_lock"
    return 0
  fi
  IFS= read -r owner_pid < "$gate_lock/pid" || owner_pid=""
  if [ "$owner_pid" = "$$" ]; then
    rm -rf "$gate_lock"
  fi
}

pid_is_alive() {
  local pid="$1"
  case "$pid" in
    ''|*[!0-9]*) return 1 ;;
  esac
  [ "$pid" -gt 0 ] || return 1
  kill -0 "$pid" 2>/dev/null
}

lock_mtime_epoch() {
  local lock_name="$1"
  local mtime
  if mtime="$(stat -f %m "$lock_name" 2>/dev/null)"; then
    printf '%s\n' "$mtime"
  else
    stat -c %Y "$lock_name" 2>/dev/null
  fi
}

acquire_gate_lock() {
  local status
  mkdir -p "$gate_lock_base"
  if perl - "$gate_lock" "$gate_lock_base" "$$" "$gate_lock_init_grace_s" <<'PERL'
use strict;
use warnings;
use Fcntl qw(LOCK_EX);
use File::Path qw(remove_tree);

my ($gate_lock, $lock_base, $owner_pid, $init_grace_s) = @ARGV;

# Fixture FIFOs make the claim boundary observable without polling the lock.
sub announce_test_event {
    my ($variable, $message) = @_;
    my $path = $ENV{$variable};
    return unless defined $path && length $path;
    open my $event, '>', $path or die "could not open gate fixture event FIFO: $!\n";
    print {$event} "$message\n" or die "could not write gate fixture event FIFO: $!\n";
    close $event or die "could not close gate fixture event FIFO: $!\n";
}
open my $claim, '>>', "$lock_base/.gate-lock-acquire"
  or die "could not open gate lock claim file: $!\n";
announce_test_event('RUST_TEST_GATE_TEST_CLAIM_ATTEMPTED_FIFO', 'attempting');
if (defined $ENV{RUST_TEST_GATE_TEST_CLAIM_CONTINUE_FIFO}
    && length $ENV{RUST_TEST_GATE_TEST_CLAIM_CONTINUE_FIFO}) {
    open my $continue, '<', $ENV{RUST_TEST_GATE_TEST_CLAIM_CONTINUE_FIFO}
      or die "could not open gate fixture continue FIFO: $!\n";
    <$continue>;
    close $continue or die "could not close gate fixture continue FIFO: $!\n";
}
flock($claim, LOCK_EX)
  or die "could not lock gate lock claim file: $!\n";
announce_test_event('RUST_TEST_GATE_TEST_CLAIM_ACQUIRED_FIFO', 'entered');

sub read_value {
    my ($path) = @_;
    return '' unless -f $path;
    open my $file, '<', $path or return '';
    my $value = <$file> // '';
    chomp $value;
    return $value;
}

sub write_metadata {
    my ($path, $pid) = @_;
    open my $pid_file, '>', "$path/pid"
      or die "could not write gate lock PID: $!\n";
    print {$pid_file} "$pid\n"
      or die "could not write gate lock PID: $!\n";
    close $pid_file or die "could not close gate lock PID: $!\n";

    open my $started_file, '>', "$path/started"
      or die "could not write gate lock start time: $!\n";
    print {$started_file} time() . "\n"
      or die "could not write gate lock start time: $!\n";
    close $started_file or die "could not close gate lock start time: $!\n";

    open my $events_file, '>', "$path/phase-events"
      or die "could not create gate phase event file: $!\n";
    close $events_file or die "could not close gate phase event file: $!\n";
}

my $race_injected = 0;
while (1) {
    if (mkdir($gate_lock, 0777)) {
        eval { write_metadata($gate_lock, $owner_pid); 1 } or do {
            my $error = $@ || "could not initialize gate lock\n";
            remove_tree($gate_lock);
            die $error;
        };
        exit 0;
    }

    my $holder_pid = read_value("$gate_lock/pid");
    my $holder_started = read_value("$gate_lock/started");
    my $now = time();

    if ($holder_pid eq '') {
        my @lock_stat = stat($gate_lock);
        if (@lock_stat) {
            my $holder_age = int($now - $lock_stat[9]);
            $holder_age = 0 if $holder_age < 0;
            if ($holder_age < $init_grace_s) {
                print STDERR "gate_already_running: pid=unknown age=${holder_age}s\n";
                exit 73;
            }
        }
    } elsif ($holder_pid =~ /^\d+$/ && $holder_pid > 0 && kill(0, $holder_pid)) {
        my $age_text = 'unknown';
        if ($holder_started =~ /^\d+$/) {
            my $holder_age = int($now - $holder_started);
            $holder_age = 0 if $holder_age < 0;
            $age_text = "${holder_age}s";
        }
        print STDERR "gate_already_running: pid=$holder_pid age=$age_text\n";
        exit 73;
    }

    # This fixture replaces the observed stale directory before its rename so
    # the regression test can prove a new owner is restored instead of removed.
    if (!$race_injected && ($ENV{RUST_TEST_GATE_TEST_MODE} // '') eq 'lock-reclaim-race') {
        my $backup = $ENV{RUST_TEST_GATE_TEST_RACE_BACKUP}
          or die "lock-reclaim-race needs a backup path\n";
        my $replacement_pid = $ENV{RUST_TEST_GATE_TEST_RACE_PID}
          or die "lock-reclaim-race needs a replacement PID\n";
        rename($gate_lock, $backup)
          or die "could not preserve stale lock for race fixture: $!\n";
        mkdir($gate_lock, 0777)
          or die "could not create replacement lock for race fixture: $!\n";
        eval { write_metadata($gate_lock, $replacement_pid); 1 } or do {
            my $error = $@ || "could not initialize replacement lock\n";
            remove_tree($gate_lock);
            die $error;
        };
        $race_injected = 1;
    }

    my $stale_lock = "$gate_lock.stale.$$." . int($now);
    my $suffix = 0;
    while (-e $stale_lock) {
        $stale_lock = "$gate_lock.stale.$$." . int($now) . ".$suffix";
        $suffix++;
    }
    next unless rename($gate_lock, $stale_lock);

    my $reclaimed_pid = read_value("$stale_lock/pid");
    my $reclaimed_started = read_value("$stale_lock/started");
    if ($reclaimed_pid ne $holder_pid || $reclaimed_started ne $holder_started) {
        if (rename($stale_lock, $gate_lock)) {
            print STDERR "gate lock changed during stale reclaim; restored pid="
              . ($reclaimed_pid ne '' ? $reclaimed_pid : 'unknown') . "\n";
            next;
        }
        print STDERR "gate lock changed during stale reclaim; preserving moved pid="
          . ($reclaimed_pid ne '' ? $reclaimed_pid : 'unknown') . "\n";
        exit 73;
    }

    print STDERR "reclaimed stale rust test gate lock: pid="
      . ($holder_pid ne '' ? $holder_pid : 'unknown') . "\n";
    remove_tree($stale_lock);
}
PERL
  then
    gate_lock_owned=1
  else
    status=$?
    return "$status"
  fi
}

trap 'finish_gate $?' EXIT
trap 'gate_interrupted=1; exit 143' HUP INT TERM
acquire_gate_lock

# Mason/gather runs can invoke this gate from a supervised subc module environment
# (observed: SUBC_MODULE_ID=aft plus SUBC_LAUNCH_NONCE set). If inherited, test
# clients authenticate as that module and route.open fails with:
# "bad_consumer_identity (consumer_identity for module_id 'aft' did not match a supervised launch nonce)".
# Gate tests must connect as ordinary clients instead.
unset SUBC_MODULE_ID SUBC_LAUNCH_NONCE

# Formatting is part of the gate: main stays fmt-clean so a `cargo fmt` by any
# worker produces an empty diff instead of a workspace-wide one.
run_fmt_check() {
  if ! run_local_cargo "cargo fmt --check" 600 cargo fmt --all -- --check; then
    echo "    FAILED: run 'cargo fmt --all' and include the formatting in your commit" >&2
    return 1
  fi
}

# Run Cargo in its own process group so a blocked executable and any children
# can be stopped without relying on GNU `timeout`, which macOS does not ship.
run_local_cargo() {
  local label="$1"
  local default_timeout="$2"
  local timeout_s="${RUST_TEST_GATE_CARGO_TIMEOUT_S:-$default_timeout}"
  shift 2

  case "$timeout_s" in
    ''|*[!0-9]*)
      echo "invalid RUST_TEST_GATE_CARGO_TIMEOUT_S: $timeout_s" >&2
      return 2
      ;;
  esac
  if [ "$timeout_s" -le 0 ]; then
    echo "RUST_TEST_GATE_CARGO_TIMEOUT_S must be greater than zero: $timeout_s" >&2
    return 2
  fi
  [ "$#" -gt 0 ] || {
    echo "cannot run empty local Cargo phase: $label" >&2
    return 2
  }

  python3 - "$timeout_s" "$label" "$@" <<'PY'
import os
import signal
import subprocess
import sys
import time

timeout = int(sys.argv[1])
label = sys.argv[2]
command = sys.argv[3:]

try:
    child = subprocess.Popen(command, start_new_session=True)
except OSError as error:
    print(f"could not start local Cargo phase '{label}': {error}", file=sys.stderr)
    raise SystemExit(127)

def stop_child():
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        child.wait()
        return
    except PermissionError:
        pass
    time.sleep(2)
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    child.wait()

def forward_signal(signum, _frame):
    stop_child()
    raise SystemExit(128 + signum)

signal.signal(signal.SIGTERM, forward_signal)
signal.signal(signal.SIGINT, forward_signal)
try:
    result = child.wait(timeout=timeout)
except subprocess.TimeoutExpired:
    stop_child()
    print(
        f"local cargo phase timed out: {label} (limit={timeout}s; "
        "override with RUST_TEST_GATE_CARGO_TIMEOUT_S)",
        file=sys.stderr,
    )
    raise SystemExit(124)
raise SystemExit(result)
PY
}

list_cargo_lock_holders() {
  local cargo_home lock_file holders
  cargo_home="${CARGO_HOME:-$HOME/.cargo}"
  lock_file="$cargo_home/.package-cache"
  if command -v lsof >/dev/null 2>&1; then
    holders="$(python3 - "$lock_file" <<'PY'
import subprocess
import sys

try:
    result = subprocess.run(
        ["lsof", "-t", sys.argv[1]],
        capture_output=True,
        text=True,
        timeout=2,
        check=False,
    )
except (OSError, subprocess.TimeoutExpired):
    pass
else:
    print(" ".join(sorted(set(result.stdout.split()))))
PY
)"
    if [ -n "$holders" ]; then
      echo "    cargo lock holder PIDs ($lock_file): $holders"
      return 0
    fi
  fi

  echo "    cargo processes from pgrep -fl cargo:"
  if command -v pgrep >/dev/null 2>&1; then
    pgrep -fl cargo || echo "      none found"
  else
    echo "      pgrep is unavailable"
  fi
}

# A bounded `cargo metadata --no-deps` call checks package-cache access before
# scope discovery or any local build starts. If another Cargo process holds the
# lock, the probe names the blockage instead of letting later Cargo calls wait.
run_cargo_probe() {
  local status
  if run_local_cargo "cargo metadata probe" 120 "${gate_cargo_command[@]}" metadata --format-version 1 --no-deps; then
    return 0
  else
    status=$?
  fi

  if [ "$status" -eq 124 ]; then
    echo "cargo is blocked, probably on its package-cache lock held by another cargo process; check \`pgrep -fl cargo\` and any build folder on an unresponsive disk" >&2
    list_cargo_lock_holders >&2
  else
    echo "cargo metadata probe failed (exit=$status)" >&2
  fi
  return "$status"
}

run_phase_with_policy() {
  local policy="$1"
  local label="$2"
  shift 2
  local phase_identity="$label"
  local started_ms ended_ms result started ended memoized_run
  local memo_allowed=1 e2e_key="" e2e_key_now=""

  case "$policy" in
    memoized) ;;
    scoped|e2e)
      # Scope changes the selected Cargo targets, so it is part of the phase
      # identity rather than the tree key shared by every tree-pure phase.
      phase_identity="$label [$(timing_scope)]"
      # A green Linux run of the library lanes is not evidence for a run of
      # the same lanes on this machine, so the execution site is identity too.
      if [ "$gate_remote" -eq 1 ]; then
        phase_identity="$label [$(timing_scope); library lanes on $remote_host]"
      fi
      # The e2e lane also reads sibling checkouts the shared tree key does not
      # cover, so their identities join its phase identity.
      if [ "$policy" = "e2e" ] && [ "$memoization_enabled" -eq 1 ]; then
        if e2e_key="$(e2e_sibling_identity_key)"; then
          phase_identity="$phase_identity [e2e siblings $e2e_key]"
        else
          echo "    $label: not memoized this run (no committed e2e sibling identity)"
          memo_allowed=0
        fi
      fi
      ;;
    always) memo_allowed=0 ;;
    *)
      echo "unknown phase policy: $policy" >&2
      return 2
      ;;
  esac

  if [ "$memo_allowed" -eq 1 ] && memoization_identity_is_still_valid; then
    if memoized_run="$(newest_phase_stamp_run "$phase_identity")"; then
      started_ms="$(epoch_ms)"
      record_phase_event memoized "$label"
      echo "==> $label"
      echo "    memoized green (from run $memoized_run, tree unchanged)"
      append_timing_row "$label" "$started_ms" "$started_ms" 0 true
      return 0
    fi
  fi

  record_phase_event run "$label"
  started_ms="$(epoch_ms)"
  started=$((started_ms / 1000))
  echo "==> $label (started: $started)"

  local phase_log
  phase_log="$(dirname "$gate_timing_file")/${gate_run_id}-$(printf '%s' "$label" | tr -cs 'A-Za-z0-9' '-').log"

  # Keep errexit active inside phase functions while retaining their status long
  # enough to durably record failures before the gate exits. The tee keeps the
  # live output identical while leaving a readable artifact behind: PIPESTATUS
  # carries the phase's own status, not tee's.
  set +e
  (
    set -e
    "$@"
  ) 2>&1 | tee "$phase_log"
  result=${PIPESTATUS[0]}
  set -e

  ended_ms="$(epoch_ms)"
  ended=$((ended_ms / 1000))
  local failed_tests=""
  if [ "$result" -ne 0 ]; then
    failed_tests="$(extract_failed_tests "$phase_log")"
  fi
  append_timing_row "$label" "$started_ms" "$ended_ms" "$result" false "$failed_tests"
  if [ "$result" -eq 0 ]; then
    if [ "$memo_allowed" -eq 1 ] && [ -n "$e2e_key" ]; then
      # A sibling checkout that moved during the run invalidates this green.
      if ! e2e_key_now="$(e2e_sibling_identity_key)" || [ "$e2e_key_now" != "$e2e_key" ]; then
        echo "    e2e sibling checkouts changed during the run; this green is not stamped"
        memo_allowed=0
      fi
    fi
    if [ "$memo_allowed" -eq 1 ] && memoization_identity_is_still_valid; then
      write_phase_stamp "$phase_identity" "$ended_ms"
    fi
    echo "    ok ($(duration_seconds "$((ended_ms - started_ms))")s; ended: $ended)"
  else
    record_phase_event failed "$label"
    # Which side failed, for the side summary: phases of background sides run
    # in subshells, so a shell variable would not reach the summary.
    printf '%s\n' "$label" >> "$gate_lock/failed-phases-$gate_side" 2>/dev/null || true
    echo "    FAILED (exit=$result; $(duration_seconds "$((ended_ms - started_ms))")s; ended: $ended)" >&2
    if [ -n "$failed_tests" ]; then
      echo "    failing tests: $failed_tests" >&2
    fi
    echo "    phase log: $phase_log" >&2
  fi
  return "$result"
}

# Tree-pure phases use the committed repository trees and compiler identity as
# their done probe. A red return never reaches the stamp writer.
run_phase() {
  run_phase_with_policy memoized "$@"
}

# Cargo phases select different targets under --scope, so scope distinguishes
# their stamps without weakening the shared tree key.
run_scoped_phase() {
  run_phase_with_policy scoped "$@"
}

run_always_phase() {
  run_phase_with_policy always "$@"
}

# Real daemons depend on host services as well as source. Run every selected
# e2e test on every gate, even when an earlier gate had the same tree key.
run_e2e_phase() {
  run_phase_with_policy always "$@"
}

# cargo test does not have nextest's slow-test deadline. Run it in its own
# process group so a blocked cargo process and its test binaries are killed
# together when the lane's wall-clock budget expires.
run_bounded_lane() {
  local label="$1"
  shift
  local timeout_s="${RUST_TEST_GATE_CARGO_TIMEOUT_S:-${GATE_LANE_TIMEOUT_S:-1500}}"
  local started_ms ended_ms result

  case "$timeout_s" in
    ''|*[!0-9]*)
      echo "invalid lane timeout: $timeout_s" >&2
      return 2
      ;;
  esac
  if [ "$timeout_s" -le 0 ]; then
    echo "lane timeout must be greater than zero: $timeout_s" >&2
    return 2
  fi
  [ "$#" -gt 0 ] || {
    echo "cannot run empty gate lane: $label" >&2
    return 2
  }

  started_ms="$(epoch_ms)"
  set +e
  perl - "$timeout_s" "$label" "$@" <<'PERL'
use strict;
use warnings;
use POSIX qw(:sys_wait_h setpgid);

my ($timeout, $label, @command) = @ARGV;
my $child = fork();
die "could not fork gate lane '$label': $!\n" unless defined $child;

if ($child == 0) {
    # Both sides set the group to close the pre-exec race. When the PARENT
    # wins, this call sees an already-own-leader child and Darwin returns
    # EPERM for the no-op - that is success, not refusal. The original code
    # anticipated only the child-wins direction and died here under a loaded
    # scheduler the first time the parent won.
    unless (setpgid(0, 0)) {
        die "could not create process group for gate lane '$label': $!\n"
            unless getpgrp(0) == $$;
    }
    exec @command or die "could not exec gate lane '$label': $!\n";
}

# Set the group from the parent too, closing the small race before the child
# reaches setpgid. A child that already execed may reject this harmlessly.
setpgid($child, $child);
if (defined $ENV{GATE_LANE_TEST_PID_FILE} && length $ENV{GATE_LANE_TEST_PID_FILE}) {
    open my $pid_file, '>', $ENV{GATE_LANE_TEST_PID_FILE}
      or die "could not write gate lane pid file: $!\n";
    print {$pid_file} "$child\n";
    close $pid_file or die "could not close gate lane pid file: $!\n";
}

my $timed_out = 0;
$SIG{ALRM} = sub {
    $timed_out = 1;
    print STDERR "gate lane timed out: $label (limit=${timeout}s; override with RUST_TEST_GATE_CARGO_TIMEOUT_S)\n";
    kill 'TERM', -$child;
    # Keep the process group alive long enough for test binaries to flush state
    # and reap their own workers before forcing termination.
    select(undef, undef, undef, 2);
    kill 'KILL', -$child;
};
alarm $timeout;
waitpid($child, 0);
alarm 0;

exit 124 if $timed_out;
exit 128 + ($? & 127) if $? & 127;
exit $? >> 8;
PERL
  result=$?
  set -e
  ended_ms="$(epoch_ms)"
  append_timing_row "$label" "$started_ms" "$ended_ms" "$result"
  return "$result"
}

run_scaled_bounded_lane() {
  local label="$1"
  local multiplier="$2"
  shift 2
  local base_timeout="${GATE_LANE_TIMEOUT_S:-1500}"
  local scaled_timeout

  case "$base_timeout" in
    ''|*[!0-9]*)
      echo "invalid GATE_LANE_TIMEOUT_S: $base_timeout" >&2
      return 2
      ;;
  esac
  if [ "$base_timeout" -le 0 ]; then
    echo "GATE_LANE_TIMEOUT_S must be greater than zero: $base_timeout" >&2
    return 2
  fi

  if [ -n "${RUST_TEST_GATE_CARGO_TIMEOUT_S:-}" ]; then
    scaled_timeout="$RUST_TEST_GATE_CARGO_TIMEOUT_S"
  else
    scaled_timeout=$((base_timeout * multiplier))
  fi
  case "$scaled_timeout" in
    ''|*[!0-9]*)
      echo "invalid scaled gate lane timeout: $scaled_timeout" >&2
      return 2
      ;;
  esac
  if [ "$scaled_timeout" -le 0 ]; then
    echo "scaled gate lane timeout must be greater than zero" >&2
    return 2
  fi

  GATE_LANE_TIMEOUT_S="$scaled_timeout" run_bounded_lane "$label" "$@"
}

# Nextest gives every test a process-specific scratch root. Store helpers also
# own unique database parents, so the library lane needs no cross-test lease lock.
lib_lane_tool_config() {
  cat <<'TOML'
[profile.default]
TOML
}

run_workspace_lib_tests() {
  local label="$1"
  shift
  local tool_config result
  tool_config="$(mktemp "${TMPDIR:-/tmp}/rust-test-gate-nextest.XXXXXX")" || return 1
  lib_lane_tool_config > "$tool_config"

  if run_scaled_bounded_lane "$label" 7 \
    cargo nextest run --tool-config-file "rust-test-gate:$tool_config" --no-fail-fast "$@"; then
    result=0
  else
    result=$?
  fi
  rm -f "$tool_config"
  return "$result"
}

# One shell-quoted line for a command, so logs and the lane-plan fixture show
# exactly the argv that runs and two printed invocations compare as text.
shell_words() {
  local out="" word
  for word in "$@"; do
    out="$out $(printf '%q' "$word")"
  done
  printf '%s\n' "${out# }"
}

resolve_gate_execution_mode() {
  gate_remote=0
  if [ "${GATE_LOCAL:-0}" = "1" ]; then
    gate_remote_reason="GATE_LOCAL=1"
  elif [ "${GATE_REMOTE:-0}" = "1" ]; then
    gate_remote=1
    gate_remote_reason="GATE_REMOTE=1"
  elif [ "$(uname)" != "Darwin" ]; then
    gate_remote_reason="not macOS; nothing to offload"
  else
    gate_remote=1
    gate_remote_reason="macOS default"
  fi
  if [ "$gate_remote" -eq 1 ]; then
    remote_checkout_root="${GATE_REMOTE_CHECKOUT_ROOT:?set GATE_REMOTE_CHECKOUT_ROOT in the operator overlay for remote lanes}"
    command -v "${GATE_REMOTE_CLIENT:?set GATE_REMOTE_CLIENT in the operator overlay for remote lanes}" >/dev/null || {
      echo "remote runner client is not executable" >&2
      return 1
    }
    remote_lib_checkout="$remote_checkout_root/prefrontal-gate-lib/prefrontal"
    remote_e2e_checkout="$remote_checkout_root/prefrontal-gate-e2e/prefrontal"
    remote_head="$(git rev-parse HEAD)"
    echo "execution: library and parallel e2e lanes on $remote_host via separate snapshots ($gate_remote_reason); Darwin-only and integration lanes local. GATE_LOCAL=1 runs everything here."
  else
    echo "execution: every lane local ($gate_remote_reason)"
  fi
}

# The runner resolves linked worktrees to their primary checkout, so the submitted
# prefrontal workspace needs its own .git directory. Local clones share object
# inodes with the source: never change their ownership or permissions.
# Never reset a dirty checkout: it may contain an operator's unfinished work.
prepare_gate_checkouts() {
  local checkout status source_common expected_common
  status="$(git -C "$repo_root" status --porcelain)" || return 1
  if [ -n "$status" ] || [ "$(git -C "$repo_root" rev-parse HEAD)" != "$remote_head" ]; then
    echo "remote checkout preparation refused: source checkout is dirty or HEAD changed" >&2
    return 1
  fi
  expected_common="$(git -C "$repo_root" rev-parse --git-common-dir)" || return 1
  expected_common="$(cd "$repo_root" && cd "$expected_common" && pwd -P)" || return 1
  mkdir -p "$remote_checkout_root"
  for checkout in "$remote_lib_checkout" "$remote_e2e_checkout"; do
    mkdir -p "$(dirname "$checkout")"
    if [ ! -e "$checkout" ]; then
      git clone --local --no-checkout "$repo_root" "$checkout" || return 1
      git -C "$checkout" config rustTestGate.sourceCommon "$expected_common" || return 1
      git -C "$checkout" checkout --detach "$remote_head" || return 1
    fi
    if [ ! -d "$checkout/.git" ] || [ -L "$checkout/.git" ]; then
      echo "remote checkout preparation refused: workspace must be an independent clone, not a linked worktree: $checkout" >&2
      return 1
    fi
    source_common="$(git -C "$checkout" config --get rustTestGate.sourceCommon)" || return 1
    if [ "$source_common" != "$expected_common" ]; then
      echo "remote checkout preparation refused: checkout belongs to another repository: $checkout" >&2
      return 1
    fi
    status="$(git -C "$checkout" status --porcelain)" || return 1
    if [ -n "$status" ]; then
      echo "remote checkout preparation refused: dirty checkout: $checkout" >&2
      return 1
    fi
    git -C "$checkout" fetch --no-tags "$repo_root" "$remote_head" || return 1
    git -C "$checkout" checkout --detach "$remote_head" || return 1
    prepare_snapshot_siblings "$checkout" || return 1
  done
}

# Bun dependencies are needed by library tests. The runner installs every
# committed lockfile offline (lifecycle scripts skipped) before a job starts,
# and jobs have no network, so `bun install` here would only fail re-resolving
# manifests. This bounded job checks the runner's install instead; the later
# build and library jobs reuse its checkout and warm Cargo artifacts.
remote_prepare_once() {
  local marker="$gate_lock/remote-prepared" script
  [ -f "$marker" ] && return 0
  snapshot_gate_siblings || return 1
  prepare_gate_checkouts || return 1
  script="set -euo pipefail
test -d node_modules || { echo \"runner did not install dependencies: node_modules missing\" >&2; exit 1; }
printf \"    remote toolchain: %s / %s / bun %s\\n\" \"\$(cargo --version)\" \"\$(cargo nextest --version)\" \"\$(bun --version)\""
  run_remote_lane "prepare remote checkout" "$remote_lib_checkout" \
    "${GATE_REMOTE_PREPARE_TIMEOUT_S:-900}" 2 \
    "$(remote_lane_log "prepare remote checkout")" "$script" || return $?
  : > "$marker"
}

# The verdict of a nextest lane read from its own output, not only from the
# exit status carried back by the runner: the last Summary line must report N > 0
# tests run, all N passed, and nothing failed or timed out.
nextest_summary_verdict() {
  local log="$1"
  local status="$2" expected="${3:-}"
  local summary run passed
  summary="$(sed $'s/\x1b\\[[0-9;]*m//g' "$log" | grep -aE '^ *Summary \[' | tail -n 1 || true)"
  if [ -z "$summary" ]; then
    echo "    remote verdict: FAILED (no nextest Summary line; exit=$status)" >&2
    return 1
  fi
  echo "    remote verdict line:$summary"
  run="$(printf '%s\n' "$summary" | sed -nE 's/.*\] +([0-9]+) tests? run: .*/\1/p')"
  passed="$(printf '%s\n' "$summary" | sed -nE 's/.* run: ([0-9]+) passed.*/\1/p')"
  case "$summary" in
    *failed*|*"timed out"*)
      echo "    remote verdict: FAILED (Summary reports failures or timeouts)" >&2
      return 1
      ;;
  esac
  if [ -z "$run" ] || [ -z "$passed" ] || [ "$run" -eq 0 ] || [ "$run" != "$passed" ]; then
    echo "    remote verdict: FAILED (expected N tests run: N passed with N > 0)" >&2
    return 1
  fi
  if [ -n "$expected" ] && [ "$run" -ne "$expected" ]; then
    echo "    remote verdict: FAILED (expected $expected tests, got $run)" >&2
    return 1
  fi
  if [ "$status" -ne 0 ]; then
    echo "    remote verdict: FAILED (Summary is green but the remote lane exited $status)" >&2
    return 1
  fi
  echo "    remote verdict: ok ($passed passed)"
}

# Run one remote job per lane. Call the configured client directly so SIGTERM
# reaches the client that cancels the job. The runner owns the timeout;
# a dropped connection is recovered by attaching to that job, never resubmitting.
run_remote_lane() {
  local label="$1" checkout="$2" timeout_s="$3" vcpus="$4" log="$5" script="$6" network="${7:-offline}"
  local status client="$GATE_REMOTE_CLIENT" sibling path lane_tmpdir secret_file stderr_file job_id
  local -a argv
  case "$timeout_s" in
    ''|*[!0-9]*) echo "invalid remote lane timeout: $timeout_s" >&2; return 2 ;;
  esac
  if [ "$timeout_s" -le 0 ] || [ "$timeout_s" -gt 7200 ]; then
    echo "invalid remote lane timeout: $timeout_s (expected 1..7200 seconds)" >&2
    return 2
  fi
  # The runner's default memory is 2 GiB per vCPU, which a core build exceeds. Ask for 4 GiB per vCPU,
  # but no more than the 32 GiB a Linux runner job may have; a larger request is
  # refused before start (hosted_no_host_fits).
  local memory_gib=$((vcpus * 4))
  [ "$memory_gib" -le 32 ] || memory_gib=32
  argv=("$client" run --cwd "$checkout" --vcpus "$vcpus" --memory "$memory_gib"
    --timeout "$timeout_s"
    --env "CARGO_BUILD_JOBS=$vcpus" --env "NEXTEST_TEST_THREADS=$vcpus")
  case "$network" in
    offline) ;;
    net) argv+=(--net) ;;
    *) echo "invalid remote lane network mode: $network (expected offline or net)" >&2; return 2 ;;
  esac
  for sibling in "${gate_sibling_names[@]}"; do
    path="$(dirname "$checkout")/$sibling"
    if [ ! -e "$path/.git" ]; then
      echo "remote lane refused: missing sibling checkout: $sibling" >&2
      return 1
    fi
    argv+=(--sibling "$path")
  done
  (
    lane_tmpdir=""
    finished=0
    finish_remote_lane() {
      local status=$?
      trap - EXIT
      if [ "$status" -eq 0 ] && [ "$finished" -ne 1 ]; then
        status=1
      fi
      if [ -n "$lane_tmpdir" ]; then rm -rf -- "$lane_tmpdir"; fi
      exit "$status"
    }
    # Keep cleanup in this subshell so its EXIT path removes the lane secret
    # without replacing the gate's own finalization trap.
    trap finish_remote_lane EXIT
    trap 'exit 129' HUP
    trap 'exit 130' INT
    trap 'exit 143' TERM

    lane_tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/rust-test-gate-remote.XXXXXX")" || {
      echo "remote lane FAILED: could not create a private directory for its secret file" >&2
      exit 1
    }
    secret_file="$lane_tmpdir/secret"
    stderr_file="$lane_tmpdir/run.stderr"
    argv+=(--secret-file "$secret_file" -- "$script")
    echo "    remote lane on $remote_host: $label (timeout=${timeout_s}s, vcpus=$vcpus)"
    mkdir -p "$(dirname "$log")"

    # Keep stderr separate until the status is known: the runner prints the job ID
    # there, and an attach replaces this partial run's lane log with its replay.
    set +e
    "${argv[@]}" < /dev/null 2>"$stderr_file" | tee "$log"
    status=${PIPESTATUS[0]}
    set -e
    if [ -s "$stderr_file" ]; then
      tee -a "$log" < "$stderr_file" >&2
    fi

    if [ "$status" -eq 201 ]; then
      job_id="$(sed -nE 's/.*job_id=([^[:space:]]+).*/\1/p' "$stderr_file" | head -n 1)"
      if [ -z "$job_id" ]; then
        echo "    remote lane FAILED: outcome unknown (exit=201; no job id on stderr; details in $log)" >&2
        exit 201
      fi
      echo "    remote lane reconnecting: attaching to job $job_id"
      set +e
      "$client" attach "$job_id" --secret-file "$secret_file" < /dev/null 2>&1 | tee "$log"
      status=${PIPESTATUS[0]}
      set -e
      if [ "$status" -ne 0 ]; then
        echo "    remote lane FAILED: attach failed for job $job_id (exit=$status)" >&2
        exit "$status"
      fi
    fi

    case "$status" in
      0) finished=1; exit 0 ;;
      200) echo "    remote lane FAILED: refused before start (exit=200)" >&2 ;;
      201) echo "    remote lane FAILED: outcome unknown (exit=201; details in $log)" >&2 ;;
      202) echo "    remote lane FAILED: timed out (exit=202)" >&2 ;;
      203) echo "    remote lane FAILED: cancelled (exit=203)" >&2 ;;
      204) echo "    remote lane FAILED: bad arguments (exit=204)" >&2 ;;
      *)
        if [ "$status" -gt 128 ] && [ "$status" -lt 200 ]; then
          echo "    remote lane FAILED: signal $((status - 128)) (exit=$status)" >&2
        else
          echo "    remote lane FAILED: command failure (exit=$status)" >&2
        fi
        ;;
    esac
    exit "$status"
  )
}

remote_lane_log() {
  printf '%s/%s-remote-%s.log\n' "$(dirname "$gate_timing_file")" "$gate_run_id" \
    "$(printf '%s' "$1" | tr -cs 'A-Za-z0-9' '-')"
}

run_remote_lib_tests() {
  local label="nextest workspace library tests"
  local log script status=0
  remote_prepare_once || return $?
  log="$(remote_lane_log "$label")"
  script="set -euo pipefail
$(declare -f lib_lane_tool_config)
lib_lane_tool_config > \"\$TMPDIR/rust-test-gate-nextest.toml\"
exec cargo nextest run --tool-config-file \"rust-test-gate:\$TMPDIR/rust-test-gate-nextest.toml\" --no-fail-fast $(shell_words "$@")"
  run_remote_lane "$label" "$remote_lib_checkout" \
    "${GATE_REMOTE_LIB_TIMEOUT_S:-6300}" 8 "$log" "$script" || status=$?
  nextest_summary_verdict "$log" "$status"
}

remote_library_lane() {
  select_lib_lane || return 0
  run_remote_lib_tests "${lane_args[@]}"
}

# The full gate proves every workspace member's test targets compile,
# including newly added members; the runner does that build. A --no-run build
# prints no nextest Summary, so its exit status is its verdict.
remote_workspace_build() {
  remote_prepare_once || return $?
  run_remote_lane "nextest build integration test binaries" "$remote_lib_checkout" \
    "${GATE_REMOTE_BUILD_TIMEOUT_S:-5400}" 8 \
    "$(remote_lane_log "nextest build integration test binaries")" \
    "set -euo pipefail; exec cargo nextest run --workspace --no-run"
}

private_state_boundary() {
  if [ "$gate_remote" -eq 1 ]; then
    remote_prepare_once || return $?
    run_remote_lane "private-state boundary" "$remote_lib_checkout" 5400 4 \
      "$(remote_lane_log "private-state boundary")" \
      "set -euo pipefail; exec python3 scripts/private-state-boundary.py"
  else
    run_local_cargo "private-state boundary" 5400 python3 scripts/private-state-boundary.py
  fi
}

# The runner side: its phases run in order on the runner while this machine
# runs its own lanes. The workspace build comes first so the library lane
# reuses its compiled dependencies.
runner_side() {
  if [ "$gate_scope" = "full" ]; then
    run_scoped_phase "remote workspace test build" remote_workspace_build
  fi
  run_scoped_phase "remote library tests" remote_library_lane
}

# The runner receives a detached Broca sibling clone at ../broca. Install its Linux
# dependencies from the committed lockfile here, before Cargo/tests need aimock.
# Never copy Mac node_modules: native packages belong to the runner platform.
prepare_e2e_sibling_dependencies() {
  local cli="$PWD/../broca/node_modules/@copilotkit/aimock/dist/cli.js"
  if [ ! -f "$cli" ]; then
    echo "aimock requirement missing: broca sibling has no installed dependencies: $cli" >&2
    return 1
  fi
}

# A separate workspace lets the runner run this job alongside the library job.
# Both the nextest verdict and the transported per-test accounting must pass.
remote_e2e_lane() {
  select_e2e_lane || return 0
  local log script status=0 sibling snapshot_args="" excluded_phase=""
  log="$(remote_lane_log "parallel e2e tests")"
  for sibling in "${gate_sibling_names[@]}"; do
    snapshot_args="$snapshot_args \"\$PWD/../$sibling\""
  done
  if [ "$gate_scope" = "full" ]; then
    excluded_phase="$(declare -f run_excluded_nextest nextest_summary_verdict)
echo '==> trusted exclusion tests'
run_excluded_nextest \"\$TMPDIR/excluded-nextest.log\" cargo --config \"\$TMPDIR/e2e-cargo-config.toml\""
  fi
  script="set -euo pipefail
unset SUBC_MODULE_ID SUBC_LAUNCH_NONCE SUBC_LAUNCH_NONCE_FD
unset GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0
unset LLM_RUNNER_REPO
export AI_PROVIDER_QUOTA_REPO=\"\$PWD/../$gate_companion_sibling\"
python3 scripts/e2e-store-preparation.py
bash scripts/e2e-git-snapshots.sh \"\$PWD\"$snapshot_args
$(declare -f prepare_e2e_sibling_dependencies)
prepare_e2e_sibling_dependencies
export PREFRONTAL_TEST_SIBLING_CACHE_ROOT=\"\$PWD/target/gate-e2e-sibling-cache\"
export CORTEXKIT_CKDEV_ROOT=\"\$PREFRONTAL_TEST_SIBLING_CACHE_ROOT/ckdev\"
mkdir -p -m 700 \"\$CORTEXKIT_CKDEV_ROOT\"
export CARGO_TARGET_DIR=\"\$PWD/target\"
unset CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER
python3 scripts/e2e-runner-config.py \"\$PWD/scripts/e2e-test-runner.sh\" x86_64-unknown-linux-gnu \"\$TMPDIR/e2e-cargo-config.toml\"
export LLMR_REQUIRE_ACCEPTANCE=1
cargo nextest --version
PREFRONTAL_GATE_SIBLING_PREBUILD=\"subconscious:ck-subc:\$PWD/../subconscious,$gate_companion_sibling:$gate_companion_bin:\$AI_PROVIDER_QUOTA_REPO,striatum:ck-striatum:\$PWD/../striatum\" cargo --config \"\$TMPDIR/e2e-cargo-config.toml\" test -p prefrontal-test-support --lib -- --ignored --exact sibling_cache::tests::gate_prebuild_siblings --nocapture
cargo --config \"\$TMPDIR/e2e-cargo-config.toml\" test --locked -p prefrontal-core-module --features fault-seams,test-support --test e2e -- --ignored --exact manager_llm_runner_acceptance_e2e::gate_prebuild_pinned_broca --nocapture
$excluded_phase
cargo nextest run --config \"\$TMPDIR/e2e-cargo-config.toml\" -p prefrontal-test-support --lib --no-fail-fast --status-level all --final-status-level all -E $(shell_words 'test(=sibling_cache::tests::git_failure_reports_stderr_for_missing_worktree_gitdir) | test(=tests::snapshot_git_command_trust_is_exact_and_does_not_persist)')
cargo nextest list --config \"\$TMPDIR/e2e-cargo-config.toml\" $(shell_words "${lane_args[@]}") --run-ignored all -E $(shell_words "($e2e_filter) and not ($darwin_e2e_filter)") --message-format json > \"\$TMPDIR/e2e-list.json\"
rm -f target/nextest/e2e-linux/junit.xml
status=0
cargo nextest run --config \"\$TMPDIR/e2e-cargo-config.toml\" $(shell_words "${lane_args[@]}") --profile e2e-linux --run-ignored all -j 16 --no-fail-fast --status-level all -E $(shell_words "($e2e_filter) and not ($darwin_e2e_filter)") || status=\$?
python3 scripts/e2e-report.py account target/nextest/e2e-linux/junit.xml \"\$TMPDIR/e2e-list.json\" || status=1
python3 scripts/e2e-report.py emit target/nextest/e2e-linux/junit.xml \"\$TMPDIR/e2e-list.json\" || status=1
exit \$status"
  # The real-daemon acceptance test builds the Broca engine pinned in
  # crates/prefrontal-core-module/tests/llm-runner.rev with `cargo build --locked`.
  # An offline job's crate cache holds only what the snapshot's lockfiles name,
  # and the pin's lockfile is not in the snapshot, so this lane runs with network
  # and Cargo fetches exactly what the pinned lockfile names.
  run_remote_lane "parallel e2e tests" "$remote_e2e_checkout" \
    "${GATE_REMOTE_E2E_TIMEOUT_S:-3600}" 16 "$log" "$script" net || status=$?
  python3 "$gate_tools_root/scripts/e2e-report.py" collect "$log" \
    "$(dirname "$gate_timing_file")/$gate_run_id-e2e-linux.xml" || return 1
  nextest_summary_verdict "$log" "$status"
}

e2e_side() {
  run_e2e_phase "parallel e2e tests" remote_e2e_lane
}

# Library tests that only mean something on macOS: tests compiled only for
# Darwin (a macOS cfg on the test or on any module enclosing it, inline or
# declared from another file) and tests whose body branches on macOS (Seatbelt,
# launchd, codesign, Darwin temp folders). Prints "package<TAB>function<TAB>
# reason<TAB>file:line". Linux compiles the first kind out and runs the second
# kind's Linux branch, so these are the tests this machine must still run.
scan_darwin_only_tests() {
  run_local_cargo "Darwin-only test metadata" 600 cargo metadata --no-deps --format-version 1 | python3 -c '
import json, re, sys
from pathlib import Path

packages = set(sys.argv[1:])
MAC = re.compile(r"target_os\s*=\s*\"macos\"")
# Platform facilities a test can exercise without naming the cfg: their
# behaviour (or the host tool they run, such as macOS /bin/sh being bash 3.2)
# differs on Linux, so a Linux pass is no evidence for the Mac.
DARWIN_WORDS = re.compile(r"(?i)(?<![a-z])(macos|darwin|seatbelt|sandbox-exec|codesign|launchd|launchctl|apfs|clonefile|gatekeeper)(?![a-z])")
TEST_ATTR = re.compile(r"^\s*#\[(?:[A-Za-z_][\w:]*::)?test\b")
FN = re.compile(r"\bfn\s+([A-Za-z_]\w*)")
MOD = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*(;|\{)")
CFG = re.compile(r"^\s*#\[cfg\((.*)\)\]\s*$")

def split_top(text):
    parts, depth, start = [], 0, 0
    for index, char in enumerate(text):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == "," and depth == 0:
            parts.append(text[start:index])
            start = index + 1
    parts.append(text[start:])
    return [part.strip() for part in parts if part.strip()]

def requires_macos(expr):
    """True when a cfg expression can hold only on macOS."""
    expr = expr.strip()
    if MAC.fullmatch(expr):
        return True
    match = re.fullmatch(r"all\((.*)\)", expr, re.S)
    return bool(match) and any(requires_macos(part) for part in split_top(match.group(1)))

def gated_by(attrs):
    return any(requires_macos(m.group(1)) for m in map(CFG.match, attrs) if m)

def brace_deltas(text):
    """Per-line brace balance, ignoring comments, strings and char literals."""
    deltas, delta, i, n = [], 0, 0, len(text)
    while i < n:
        c = text[i]
        if c == "\n":
            deltas.append(delta); delta = 0; i += 1; continue
        if text.startswith("//", i):
            j = text.find("\n", i); i = n if j < 0 else j; continue
        if text.startswith("/*", i):
            j = text.find("*/", i + 2); end = n if j < 0 else j + 2
            for _ in range(text.count("\n", i, end)):
                deltas.append(delta); delta = 0
            i = end; continue
        raw = re.match(r"b?r(#*)\"", text[i:i + 40]) if c in "rb" and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")) else None
        if raw or c == "\"":
            if raw:
                close = "\"" + raw.group(1); j = text.find(close, i + raw.end()); end = n if j < 0 else j + len(close)
            else:
                j = i + 1
                while j < n and text[j] != "\"":
                    j += 2 if text[j] == "\\" else 1
                end = min(n, j + 1)
            for _ in range(text.count("\n", i, end)):
                deltas.append(delta); delta = 0
            i = end; continue
        if c == "\x27":
            literal = re.match(r"\x27(?:\\.[^\x27]*|[^\\\x27])\x27", text[i:i + 12])
            i += literal.end() if literal else 1; continue
        if c == "{":
            delta += 1
        elif c == "}":
            delta -= 1
        i += 1
    deltas.append(delta)
    return deltas

def module_base(path):
    return path.parent if path.stem in ("lib", "main", "mod") else path.parent / path.stem

roots = {}
for package in json.load(sys.stdin)["packages"]:
    if package["name"] in packages:
        folder = Path(package["manifest_path"]).parent
        # A package without a library holds its tests in programs of their own.
        roots[package["name"]] = folder / ("src" if (folder / "src").is_dir() else "tests")

INNER_CFG = re.compile(r"^\s*#!\[cfg\((.*)\)\]\s*$")

for package, root in sorted(roots.items()):
    # tests/it runs in the integration lane, all of it on this machine.
    files = sorted(path for path in root.rglob("*.rs") if root / "it" not in path.parents)
    gated_paths = []
    for path in files:
        attrs = []
        for line in path.read_text().splitlines():
            inner = INNER_CFG.match(line)
            if inner and requires_macos(inner.group(1)):
                gated_paths.append(path)
            stripped = line.strip()
            if stripped.startswith("#["):
                attrs.append(line); continue
            if not stripped or stripped.startswith("//"):
                continue
            match = MOD.match(line)
            if match and match.group(2) == ";" and gated_by(attrs):
                base = module_base(path) / match.group(1)
                gated_paths += [base.with_suffix(".rs"), base]
            attrs = []
    for path in files:
        file_gated = any(path == gated or gated in path.parents for gated in gated_paths)
        text = path.read_text()
        lines = text.splitlines()
        deltas = brace_deltas(text)
        depth, attrs, docs, stack, index = 0, [], [], [], 0
        while index < len(lines):
            line, stripped = lines[index], lines[index].strip()
            if stripped.startswith("#[") and not TEST_ATTR.match(line):
                attrs.append(line)
            elif TEST_ATTR.match(line):
                test_attrs = attrs + [line]
                fn_index = index + 1
                while fn_index < len(lines) and not FN.search(lines[fn_index]):
                    test_attrs.append(lines[fn_index]); fn_index += 1
                if fn_index >= len(lines):
                    break
                name = FN.search(lines[fn_index]).group(1)
                end, body_depth, opened = fn_index, 0, False
                while end < len(lines):
                    body_depth += deltas[end]
                    opened = opened or "{" in lines[end]
                    if opened and body_depth <= 0:
                        break
                    end += 1
                body = "\n".join(lines[fn_index:end + 1])
                reasons = []
                if file_gated or any(gated for _, gated in stack):
                    reasons.append("macos-module")
                if gated_by(test_attrs):
                    reasons.append("macos-cfg")
                if MAC.search(body):
                    reasons.append("macos-branch")
                elif DARWIN_WORDS.search("\n".join(test_attrs + docs) + "\n" + body):
                    reasons.append("macos-facility")
                if reasons:
                    joined = ",".join(reasons)
                    try:
                        shown = path.relative_to(Path.cwd())
                    except ValueError:
                        shown = path
                    print(f"{package}\t{name}\t{joined}\t{shown}:{fn_index + 1}")
                for skipped in range(index, end + 1):
                    depth += deltas[skipped]
                index, attrs, docs = end + 1, [], []
                continue
            elif stripped.startswith("//"):
                docs.append(line)
            elif stripped:
                match = MOD.match(line)
                if match and match.group(2) == "{":
                    stack.append((depth, gated_by(attrs)))
                attrs, docs = [], []
            depth += deltas[index]
            # An inline module ends when the depth falls back to where it opened.
            while stack and depth <= stack[-1][0]:
                stack.pop()
            index += 1
' "${lib_lane_packages[@]}"
}

package_test_targets() {
  local package="$1"
  local mode="${2:-all}"

  # Cargo metadata includes directory entry points and explicit isolated targets;
  # filename discovery misses tests/it/main.rs and other nested main.rs suites.
  run_local_cargo "test-target metadata" 600 cargo metadata --no-deps --format-version 1 | python3 -c '
import json, sys
package, mode = sys.argv[1:]
for entry in json.load(sys.stdin)["packages"]:
    if entry["name"] != package:
        continue
    for target in entry["targets"]:
        if "test" not in target["kind"]:
            continue
        name = target["name"]
        e2e = name == "e2e" or name.endswith("_e2e")
        # The other programs of this package hold library tests and run in the library lanes.
        library = package == "prefrontal-runtime-tests" and name != "it"
        kind = "library" if library else "e2e" if e2e else "non-e2e"
        if mode in ("all", kind):
            print(name)
        elif mode not in ("library", "e2e", "non-e2e"):
            raise SystemExit("unknown mode: " + mode)
' "$package" "$mode" | sort -u
}

package_is_in_scope() {
  local package="$1"
  local selected

  [ "$gate_scope" = "full" ] && return 0
  for selected in "${scope_packages[@]}"; do
    [ "$selected" = "$package" ] && return 0
  done
  return 1
}

select_gate_packages() {
  selected_gate_packages=()
  local package
  for package in "$@"; do
    if package_is_in_scope "$package"; then
      selected_gate_packages+=("$package")
    fi
  done
}

collect_nextest_test_args() {
  local mode="$1"
  shift
  nextest_test_args=()
  local name

  while IFS= read -r name; do
    [ -n "$name" ] && nextest_test_args+=(--test "$name")
  done < <(
    local package
    for package in "$@"; do
      package_test_targets "$package" "$mode"
    done | sort -u
  )
}

append_package_args() {
  nextest_package_args=()
  local package core=0
  for package in "$@"; do
    nextest_package_args+=(-p "$package")
    if [ "$package" = prefrontal-core-module ]; then core=1; fi
  done
  # Its tests need both; without them the build stops with a message that says so.
  if [ "$core" -eq 1 ]; then nextest_package_args+=(--features fault-seams,test-support); fi
}

# prefrontal-process is in both lists: its Linux-safe library tests run in the
# library lane, the library tests of its macOS-only module are picked out for
# this machine by scan_darwin_only_tests, and its integration targets (tests/it,
# tests/no_fork; all macOS-only) run in the integration lane, which always runs
# on this machine.
lib_lane_packages=(
  cortexkit-cow
  prefrontal-process
  prefrontal-core
  prefrontal-core-store
  prefrontal-ground
  prefrontal-runners
  prefrontal-base
  prefrontal-campaign
  prefrontal-core-module
  prefrontal-runtime-tests
)
integration_lane_packages=(
  prefrontal-bus-rig
  prefrontal-process
  prefrontal-core-store
  prefrontal-core
  prefrontal-core-module
  prefrontal-runtime-tests
)
e2e_lane_packages=(
  prefrontal-core-module
)

# Append the target selection of the library lanes for the given packages. The
# tests of prefrontal-runtime-tests are prefrontal-core-module's library tests
# that need its whole runtime: five programs in a package without a library.
# Its sixth, `it`, holds the integration tests and runs in the integration lane.
append_lib_target_args() {
  local package lib=0
  for package in "$@"; do
    if [ "$package" = prefrontal-runtime-tests ]; then
      collect_nextest_test_args library "$package"
      if [ "${#nextest_test_args[@]}" -gt 0 ]; then lane_args+=("${nextest_test_args[@]}"); fi
    else
      lib=1
    fi
  done
  if [ "$lib" -eq 1 ]; then lane_args+=(--lib); fi
}

# Each select_*_lane sets lane_args to that lane's Cargo package and target
# selection (the arguments its build and its run share) and fails when the
# scope selects nothing for the lane.
select_lib_lane() {
  lane_args=()
  select_gate_packages "${lib_lane_packages[@]}"
  [ "${#selected_gate_packages[@]}" -gt 0 ] || return 1
  append_package_args "${selected_gate_packages[@]}"
  lane_args=("${nextest_package_args[@]}")
  append_lib_target_args "${selected_gate_packages[@]}"
}

# The library tests this machine still runs when the library lane runs on the
# runner: exactly the in-scope tests scan_darwin_only_tests found, selected by
# a nextest filter over the in-scope packages that have any. Sets
# darwin_lane_filter alongside lane_args.
select_darwin_lib_lane() {
  lane_args=()
  darwin_lane_filter=""
  local package name clause rows
  local -a darwin_packages=()
  rows="$(printf '%s\n' "$darwin_only_tests" | cut -f1,2 | sed '/^[[:space:]]*$/d' | sort -u)"
  while IFS=$'\t' read -r package name; do
    [ -n "$package" ] && package_is_in_scope "$package" || continue
    case " ${darwin_packages[*]-} " in
      *" $package "*) ;;
      *) darwin_packages+=("$package") ;;
    esac
  done <<< "$rows"
  [ "${#darwin_packages[@]}" -gt 0 ] || return 1

  local selected
  for selected in "${darwin_packages[@]}"; do
    clause=""
    while IFS=$'\t' read -r package name; do
      [ "$package" = "$selected" ] || continue
      clause="${clause:+$clause or }test(/(^|::)${name}\$/)"
    done <<< "$rows"
    darwin_lane_filter="${darwin_lane_filter:+$darwin_lane_filter or }(package(=$selected) and ($clause))"
  done
  append_package_args "${darwin_packages[@]}"
  lane_args=("${nextest_package_args[@]}")
  append_lib_target_args "${darwin_packages[@]}"
}

select_integration_lane() {
  lane_args=()
  select_gate_packages "${integration_lane_packages[@]}"
  [ "${#selected_gate_packages[@]}" -gt 0 ] || return 1
  append_package_args "${selected_gate_packages[@]}"
  collect_nextest_test_args non-e2e "${selected_gate_packages[@]}"
  [ "${#nextest_test_args[@]}" -gt 0 ] || return 1
  lane_args=("${nextest_package_args[@]}" "${nextest_test_args[@]}")
}

select_e2e_lane() {
  lane_args=()
  select_gate_packages "${e2e_lane_packages[@]}"
  [ "${#selected_gate_packages[@]}" -gt 0 ] || return 1
  append_package_args "${selected_gate_packages[@]}"
  collect_nextest_test_args e2e "${selected_gate_packages[@]}"
  [ "${#nextest_test_args[@]}" -gt 0 ] || return 1
  lane_args=("${nextest_package_args[@]}" "${nextest_test_args[@]}")
}

select_local_e2e_lane() {
  select_e2e_lane || return 1
  if [ "$gate_remote" -eq 1 ]; then
    package_is_in_scope prefrontal-core-module || return 1
    lane_args=(-p prefrontal-core-module --features fault-seams,test-support --test e2e -E "$darwin_e2e_filter")
  else
    lane_args+=(-E "$e2e_filter")
  fi
}

# Call `<callback> <label> <selection...>` for every lane this machine runs, in
# the order the test phases run them. The macOS warm-up, the build phase and the
# lane-plan fixture all walk this one list, so what gets built and signed here
# is exactly what the test phases execute: each lane is its own Cargo
# invocation because a different package set can resolve different features
# and so compile different artifacts.
for_each_local_lane() {
  local callback="$1"
  if [ "$gate_remote" -eq 1 ]; then
    if select_darwin_lib_lane; then
      "$callback" "Darwin-only library tests" "${lane_args[@]}" || return 1
    fi
  elif select_lib_lane; then
    "$callback" "library tests" "${lane_args[@]}" || return 1
  fi
  if select_integration_lane; then
    "$callback" "default integration tests" "${lane_args[@]}" || return 1
  fi
  if select_local_e2e_lane; then
    "$callback" "ignored e2e tests" "${lane_args[@]}" || return 1
  fi
}

build_one_local_lane() {
  local label="$1"
  shift
  echo "    build [$label]: cargo nextest run $(shell_words "$@") --no-run"
  run_scaled_bounded_lane "nextest build $label" 6 \
    "${gate_cargo_command[@]}" nextest run "$@" --no-run
}

# The local build when every lane runs on this machine (no runner).
build_integration_test_binaries() {
  if [ "$gate_scope" = "full" ]; then
    # The full gate uses --workspace so every workspace member's integration
    # binary is built before tests begin, including newly added members.
    run_scaled_bounded_lane "nextest build integration test binaries" 6 \
      cargo nextest run --workspace --no-run
    return 0
  fi

  select_gate_packages "${integration_lane_packages[@]}"
  [ "${#selected_gate_packages[@]}" -gt 0 ] || return 0
  append_package_args "${selected_gate_packages[@]}"
  collect_nextest_test_args all "${selected_gate_packages[@]}"
  [ "${#nextest_test_args[@]}" -gt 0 ] || return 0

  # A scoped run selects only its mapped test targets in one Cargo invocation.
  run_scaled_bounded_lane "nextest build integration test binaries" 6 \
    cargo nextest run "${nextest_package_args[@]}" "${nextest_test_args[@]}" --no-run
}

# The local build when the library lanes run on the runner: exactly the lanes
# this machine runs, each as its own Cargo invocation. On macOS the warm-up
# already built them, so this is a fast up-to-date check there.
build_local_lanes() {
  for_each_local_lane build_one_local_lane
}

# Every library test, on this machine (no runner).
local_library_lane() {
  select_lib_lane || return 0
  # Keep the same nextest invocation and configuration on local and remote lanes.
  run_workspace_lib_tests "nextest workspace library tests" "${lane_args[@]}"
}

# The library tests that mean something only on macOS. The runner runs every
# library test, including the Linux branch of tests that branch on macOS; this
# machine then runs the Darwin-only set.
darwin_library_lane() {
  select_darwin_lib_lane || return 0
  echo "    Darwin-only library tests selected by filter: $darwin_lane_filter"
  run_workspace_lib_tests "nextest Darwin-only library tests" "${lane_args[@]}" -E "$darwin_lane_filter"
}

integration_lane() {
  select_integration_lane || return 0
  local filter='not binary(=e2e)' public_filter
  if [ "$gate_scope" = "full" ]; then
    public_filter="$(python3 scripts/ci/public-tests.py filter)" || return 1
    filter="$filter and ($public_filter)"
  fi
  run_scaled_bounded_lane "nextest default integration tests" 6 \
    cargo nextest run "${lane_args[@]}" \
      --no-fail-fast --status-level slow --final-status-level slow \
      -E "$filter"
}

# Pre-build the sibling binaries the e2e rigs spawn, through the same
# content-keyed cache the rigs resolve: prefrontal_test_support's
# build_sibling_binary. The rigs' own builds then find the published executable
# and do no work, rather than spending the nextest deadline compiling.
# The helper builds with --locked (sibling_cargo_build), warm-execs through the
# cleared-environment fence, and publishes each revision immutably; the entry
# point then asserts the rigs' lookup is a cache hit.
prebuild_e2e_siblings() {
  local spec="$1" log status
  local -a command=("${gate_cargo_command[@]}")
  if [ "$gate_is_darwin" -eq 1 ]; then
    command=(nice -n 10 "${command[@]}")
  fi
  log="$(mktemp "${TMPDIR:-/tmp}/rust-test-gate-siblings.XXXXXX")" || return 1
  set +e
  run_bounded_lane "sibling pre-build through the shared test cache" \
    env PREFRONTAL_GATE_SIBLING_PREBUILD="$spec" \
    "${command[@]}" test -p prefrontal-test-support --lib -- \
      --ignored --exact sibling_cache::tests::gate_prebuild_siblings --nocapture 2>&1 | tee "$log"
  status=${PIPESTATUS[0]}
  set -e
  # A test filter that matched nothing would pass without building anything.
  if [ "$status" -eq 0 ] && [ "${gate_cargo_command[0]}" = "cargo" ] &&
    ! grep -q 'test result: ok. 1 passed' "$log"; then
    echo "sibling pre-build entry point did not run" >&2
    status=1
  fi
  rm -f "$log"
  return "$status"
}

run_excluded_nextest() {
  local log="$1" cargo="$2" filter count status=0
  shift 2
  filter="$(python3 scripts/ci/public-tests.py filter --only)" || return 1
  count="$(python3 scripts/ci/public-tests.py exclusion-count)" || return 1
  [ "$count" -gt 0 ] || { echo "No tests in the trusted exclusion lane" >&2; return 1; }
  # The supervised bus acceptance test records a skip on missing or outdated
  # NATS. Treat that recorded skip as a failed prerequisite, not as a pass.
  env -u SUBC_MODULE_ID -u SUBC_LAUNCH_NONCE -u SUBC_LAUNCH_NONCE_FD \
    LLMR_REQUIRE_ACCEPTANCE=1 "$cargo" nextest run "$@" --locked --workspace --profile default \
      --color never --no-fail-fast --status-level pass --success-output final -E "$filter" 2>&1 | tee "$log" || status=$?
  if grep -q '^A1 recorded skip:' "$log"; then
    echo "Trusted exclusion lane did not run: NATS prerequisite unavailable" >&2
    return 1
  fi
  nextest_summary_verdict "$log" "$status" "$count"
}

run_local_excluded_tests() {
  run_excluded_nextest "$(dirname "$gate_timing_file")/$gate_run_id-excluded-nextest.log" \
    cargo --config "$1"
}

run_ignored_e2e_tests() {
  select_gate_packages "${e2e_lane_packages[@]}"
  [ "${#selected_gate_packages[@]}" -gt 0 ] || return 0

  select_local_e2e_lane || return 0
  local cwd="$PWD"
  if [ "$gate_remote" -eq 1 ]; then
    cd "$remote_e2e_checkout"
    export CARGO_TARGET_DIR="$PWD/target"
    unset AI_PROVIDER_QUOTA_REPO LLM_RUNNER_REPO
  fi
  python3 scripts/e2e-store-preparation.py
  local profile=e2e-linux
  [ "$gate_is_darwin" -eq 0 ] || profile=e2e-macos
  export PREFRONTAL_TEST_SIBLING_CACHE_ROOT="$PWD/target/gate-e2e-sibling-cache"
  # Test executables can share immutable staging even though every test keeps a private TMPDIR.
  export CORTEXKIT_CKDEV_ROOT="$PREFRONTAL_TEST_SIBLING_CACHE_ROOT/ckdev"
  mkdir -p -m 700 "$CORTEXKIT_CKDEV_ROOT"
  local host runner_variable runner_config
  host="$(rustc -vV | sed -n 's/^host: //p')"
  runner_variable="CARGO_TARGET_$(printf '%s' "$host" | tr 'a-z-' 'A-Z_')_RUNNER"
  unset "$runner_variable"
  runner_config="$(mktemp "${TMPDIR:-/tmp}/e2e-cargo-config.XXXXXX")" || return 1
  python3 scripts/e2e-runner-config.py "$PWD/scripts/e2e-test-runner.sh" "$host" "$runner_config" || return 1
  local -a gate_cargo_command=(cargo --config "$runner_config")
  if [ "$gate_remote" -eq 1 ]; then
    prebuild_e2e_siblings "subconscious:ck-subc:$PWD/../subconscious,striatum:ck-striatum:$PWD/../striatum"
  else
    local subc_source striatum_source
    subc_source="$(gate_sibling_checkout subconscious)" || return 1
    striatum_source="$(gate_sibling_checkout striatum)" || return 1
    prebuild_e2e_siblings "subconscious:ck-subc:$subc_source,$gate_companion_sibling:$gate_companion_bin:$AI_PROVIDER_QUOTA_REPO,striatum:ck-striatum:$striatum_source"
    if package_is_in_scope prefrontal-core-module; then
      run_bounded_lane "prebuild pinned Broca for acceptance" \
        env LLMR_REQUIRE_ACCEPTANCE=1 "${gate_cargo_command[@]}" test --locked -p prefrontal-core-module --features fault-seams,test-support --test e2e -- \
        --ignored --exact manager_llm_runner_acceptance_e2e::gate_prebuild_pinned_broca --nocapture
    fi
    if [ "$gate_scope" = "full" ]; then
      run_always_phase "trusted exclusion tests" run_local_excluded_tests "$runner_config"
    fi
  fi

  # Every nextest run lane uses --no-fail-fast, not a failure cap: a capped run
  # stops at the Nth failure and never reports the rest (a cap of twenty hid four
  # unrelated e2e failures behind twenty others). Run time stays bounded by the
  # lane's wall-clock timeout and nextest's per-test terminate-after.
  # Collect setup-bind latency even for passing tests, whose output nextest hides.
  local bind_latency_log="$(dirname "$gate_timing_file")/${gate_run_id}-setup-bind-latencies.jsonl"
  : > "$bind_latency_log"
  echo "    setup bind latencies: $bind_latency_log"
  # LLMR_REQUIRE_ACCEPTANCE=1 makes the Broca acceptance tests fail, not skip,
  # when the Broca checkout or its pinned build is missing: a skipped test
  # reports green and would let the gate pass without running them.
  local log="$(dirname "$gate_timing_file")/$gate_run_id-e2e-local.log" status=0
  run_local_cargo "ignored e2e test discovery" 600 \
    env -u SUBC_MODULE_ID -u SUBC_LAUNCH_NONCE -u SUBC_LAUNCH_NONCE_FD \
    nice -n 10 cargo nextest list --config "$runner_config" "${lane_args[@]}" --run-ignored all --message-format json > "$log.list.json"
  local junit="${CARGO_TARGET_DIR:-target}/nextest/$profile/junit.xml"
  rm -f "$junit"
  set +e
  run_scaled_bounded_lane "nextest ignored e2e tests" 7 \
    env -u SUBC_MODULE_ID -u SUBC_LAUNCH_NONCE -u SUBC_LAUNCH_NONCE_FD \
    LLMR_REQUIRE_ACCEPTANCE=1 PREFRONTAL_SETUP_BIND_LOG="$bind_latency_log" \
    nice -n 10 cargo nextest run --config "$runner_config" "${lane_args[@]}" --profile "$profile" -j 1 \
      --no-fail-fast --run-ignored all --status-level slow --final-status-level slow 2>&1 | tee "$log"
  status=${PIPESTATUS[0]}
  set -e
  cp "$junit" "$(dirname "$gate_timing_file")/$gate_run_id-$profile.xml" || return 1
  python3 scripts/e2e-report.py account "$(dirname "$gate_timing_file")/$gate_run_id-$profile.xml" "$log.list.json" || return 1
  rm -f "$runner_config"
  cd "$cwd"
  nextest_summary_verdict "$log" "$status"
}

unreachable_modules() {
  python3 -m unittest scripts/tests/test_unreachable_modules.py
  python3 scripts/unreachable-modules.py
}

# Build the directory-to-project inventory in memory and validate its schema,
# file ownership by migration stage, SQL identity policy, references, and
# wire-shape fixtures. Moves and ordinary path tokens need no committed snapshot.
census_drift() {
  python3 -m unittest scripts/tests/test_census_drift.py
  python3 scripts/census-drift.py
}

# Runs before the suites because it answers a question no suite can: whether a
# module can execute at all. A subsystem whose composing slice was never
# dispatched compiles and passes every test it has.
#
# macOS charges a per-inode first-exec cost to freshly-linked binaries. Test
# harnesses are re-linked by source changes, so without a warm-up that cost
# lands inside a timed suite. Ad-hoc signing prevents macOS from killing a
# replacement binary, and executing `--list` completes the first-exec work.
# A CDHash records the exact signed binary identity that Gatekeeper assesses;
# unchanged identities do not need either operation again.
macos_binary_cdhash() {
  local line
  while IFS= read -r line; do
    case "$line" in
      CDHash=*)
        printf '%s\n' "${line#CDHash=}"
        return 0
        ;;
    esac
  done < <(codesign -d --verbose=4 "$1" 2>&1)
  return 1
}

macos_warm_one_binary() {
  local bin="$1"
  local result="$2"
  local sign_started sign_ended exec_started exec_ended cdhash warm_status

  sign_started="$(date +%s)"
  if codesign -f -s - "$bin" >/dev/null 2>&1; then
    cdhash="$(macos_binary_cdhash "$bin" || true)"
  else
    cdhash=""
  fi
  sign_ended="$(date +%s)"

  exec_started="$(date +%s)"
  if "$bin" --list >/dev/null 2>&1; then
    warm_status="warmed"
  else
    warm_status="warm-failed"
  fi
  exec_ended="$(date +%s)"

  printf '%s\t%s\t%s\t%s\t%s\n' \
    "$bin" "$((sign_ended - sign_started))" "$((exec_ended - exec_started))" \
    "$warm_status" "$cdhash" > "$result"
}

# Build one local lane for the warm-up and keep its nextest binary list in a
# file of its own: the list comes from the very Cargo build that produced the
# binaries, and a per-lane file lets the warm-up say which lane listed nothing.
warm_build_lane() {
  local label="$1"
  shift
  warm_lane_count=$((warm_lane_count + 1))
  printf '%s\n' "$label" > "$work_dir/lane-$warm_lane_count.label"
  echo "    warm-up build [$label]: cargo nextest list --list-type binaries-only --message-format json $(shell_words "$@")"
  run_bounded_lane "cargo test lane: warm test binaries ($label)" \
    "${gate_cargo_command[@]}" nextest list --list-type binaries-only --message-format json "$@" \
    > "$work_dir/lane-$warm_lane_count.json" 2> "$work_dir/lane-$warm_lane_count.err"
}

# Print every test binary path in one lane's `nextest list --list-type
# binaries-only --message-format json` output, one per line. The output is read
# as a stream of JSON documents, not line by line, so a pretty-printed or
# wrapped document still parses; relative paths resolve against the build's
# target directory. An empty binary list would leave no binaries to sign and no
# test executables to warm up, so the caller treats it as a failure rather than
# as nothing to do.
list_lane_binaries() {
  python3 - "$1" <<'PY'
import json
import os
import sys

text = open(sys.argv[1], encoding="utf-8", errors="replace").read()
decoder = json.JSONDecoder()
found = set()
index = 0
while True:
    start = text.find("{", index)
    if start < 0:
        break
    try:
        document, index = decoder.raw_decode(text, start)
    except ValueError:
        index = start + 1
        continue
    if not isinstance(document, dict):
        continue
    meta = document.get("rust-build-meta") or {}
    base = meta.get("target-directory") or ""
    for binary in (document.get("rust-binaries") or {}).values():
        path = binary.get("binary-path") if isinstance(binary, dict) else None
        if not path:
            continue
        if not os.path.isabs(path) and base:
            path = os.path.join(base, path)
        found.add(path)
for path in sorted(found):
    print(path)
PY
}

# Collect the test binaries of every warm-up lane into $work_dir/binaries, or
# fail naming the lane whose list is empty or names a missing executable, with
# what nextest printed. A lane that built always has at least one test binary.
collect_warm_binaries() {
  local index label lane_bins lane_count bin missing
  : > "$work_dir/binaries"
  index=1
  while [ "$index" -le "$warm_lane_count" ]; do
    label="$(cat "$work_dir/lane-$index.label")"
    if ! lane_bins="$(list_lane_binaries "$work_dir/lane-$index.json")"; then
      echo "    FAILED: could not parse the binary list of warm-up lane [$label]" >&2
      return 1
    fi
    lane_count=0
    missing=""
    while IFS= read -r bin; do
      [ -n "$bin" ] || continue
      lane_count=$((lane_count + 1))
      if [ ! -x "$bin" ]; then
        missing="$bin"
      fi
      printf '%s\n' "$bin" >> "$work_dir/binaries"
    done <<< "$lane_bins"
    if [ "$lane_count" -eq 0 ] || [ -n "$missing" ]; then
      if [ "$lane_count" -eq 0 ]; then
        echo "    FAILED: warm-up lane [$label] built but its nextest list named no test binaries, so nothing would be signed or warmed" >&2
      else
        echo "    FAILED: warm-up lane [$label] lists a test binary that is not an executable file: $missing" >&2
      fi
      echo "    nextest stdout ($(wc -c < "$work_dir/lane-$index.json" | tr -d ' ') bytes, first 2000):" >&2
      head -c 2000 "$work_dir/lane-$index.json" >&2
      echo >&2
      echo "    nextest stderr (last 20 lines):" >&2
      tail -n 20 "$work_dir/lane-$index.err" >&2
      return 1
    fi
    echo "    warm-up lane [$label]: $lane_count test binaries"
    index=$((index + 1))
  done
  sort -u -o "$work_dir/binaries" "$work_dir/binaries"
}

warm_macos_test_binaries() {
  local target_dir stamp_dir stamp_file work_dir bin result cdhash median_seconds
  local max_jobs active candidate_count skipped_count warmed_count index
  local warm_lane_count=0
  local -a workers=()

  target_dir="${CARGO_TARGET_DIR:-$repo_root/target}"
  stamp_dir="$target_dir/rust-test-gate"
  stamp_file="$stamp_dir/warmed-cdhashes"
  mkdir -p "$stamp_dir"
  touch "$stamp_file"
  work_dir="$(mktemp -d "${TMPDIR:-/tmp}/rust-test-gate.XXXXXX")"
  # Build exactly the lanes this machine will run (never the whole workspace
  # for a scoped gate) and take the executable paths from that same build.
  if ! for_each_local_lane warm_build_lane; then
    index=1
    while [ "$index" -le "$warm_lane_count" ]; do
      cat "$work_dir/lane-$index.err" >&2 2>/dev/null
      index=$((index + 1))
    done
    rm -rf "$work_dir"
    return 1
  fi
  if ! collect_warm_binaries; then
    rm -rf "$work_dir"
    return 1
  fi

  max_jobs="${RUST_TEST_GATE_WARM_JOBS:-4}"
  case "$max_jobs" in
    ''|*[!0-9]*) max_jobs=4 ;;
  esac
  [ "$max_jobs" -gt 0 ] || max_jobs=4

  candidate_count=0
  skipped_count=0
  active=0
  while IFS= read -r bin; do
    [[ -n "$bin" && -x "$bin" ]] || continue
    candidate_count=$((candidate_count + 1))
    cdhash="$(macos_binary_cdhash "$bin" || true)"
    if [[ -n "$cdhash" ]] && grep -Fqx -- "$cdhash" "$stamp_file"; then
      skipped_count=$((skipped_count + 1))
      continue
    fi

    result="$work_dir/$candidate_count"
    macos_warm_one_binary "$bin" "$result" < /dev/null &
    workers+=("$!")
    active=$((active + 1))
    # macOS ships Bash 3.2, which lacks `wait -n`; wait in small batches so
    # signing one binary can still overlap another binary's first execution.
    if [ "$active" -ge "$max_jobs" ]; then
      local worker
      for worker in "${workers[@]}"; do
        wait "$worker"
      done
      workers=()
      active=0
    fi
  done < "$work_dir/binaries"
  if [ "$active" -gt 0 ]; then
    local worker
    for worker in "${workers[@]}"; do
      wait "$worker"
    done
  fi

  warmed_count=0
  : > "$work_dir/new-cdhashes"
  for result in "$work_dir"/[0-9]*; do
    [ -f "$result" ] || continue
    IFS=$'\t' read -r bin sign_seconds exec_seconds warm_status cdhash < "$result"
    if [ "$warm_status" = "warmed" ] && [ -n "$cdhash" ]; then
      printf '%s\n' "$cdhash" >> "$work_dir/new-cdhashes"
      warmed_count=$((warmed_count + 1))
    fi
  done
  cat "$stamp_file" "$work_dir/new-cdhashes" | sort -u > "$work_dir/updated-cdhashes"
  mv "$work_dir/updated-cdhashes" "$stamp_file"

  echo "    macOS warm candidates=$candidate_count warmed=$warmed_count skipped=$skipped_count jobs=$max_jobs"
  if [ "$warmed_count" -gt 0 ]; then
    echo "    slowest warm operations (sign + exec):"
    awk -F '\t' '{ print $2 + $3 "\t" $2 "\t" $3 "\t" $1 }' "$work_dir"/[0-9]* |
      sort -rn | sed -n '1,10p' |
      while IFS=$'\t' read -r total sign_seconds exec_seconds bin; do
        printf '      %ss: sign=%ss exec=%ss %s\n' "$total" "$sign_seconds" "$exec_seconds" "$bin"
      done
    median_seconds="$(awk -F '\t' '{ print $2 + $3 }' "$work_dir"/[0-9]* | sort -n | awk '{ values[NR] = $1 } END { if (NR) print values[int((NR + 1) / 2)] }')"
    echo "    median warm operation: ${median_seconds}s"
  fi
  rm -rf "$work_dir"
}

path_is_ts_only() {
  local path="$1"
  local script_path

  case "$path" in
    src/*) return 0 ;;
    script/*.ts)
      script_path="${path#script/}"
      case "$script_path" in
        */*) return 1 ;;
        *.ts) return 0 ;;
      esac
      ;;
  esac
  return 1
}

workspace_reverse_dependency_closure() {
  local metadata_file closure
  metadata_file="$(mktemp "${TMPDIR:-/tmp}/rust-test-gate-metadata.XXXXXX")" || return 1

  if ! run_local_cargo "scope package metadata" 600 cargo metadata --format-version 1 --no-deps > "$metadata_file"; then
    rm -f "$metadata_file"
    return 1
  fi

  if ! closure="$(python3 - "$metadata_file" "$@" <<'PY'
import json
from pathlib import Path
import sys

metadata_file = Path(sys.argv[1])
requested = sys.argv[2:]
metadata = json.loads(metadata_file.read_text())
packages = metadata["packages"]
known = {package["name"] for package in packages}
if not requested or any(package not in known for package in requested):
    raise SystemExit(2)

package_by_location = {
    str(Path(package["manifest" + "_path"]).resolve().parent): package["name"]
    for package in packages
}
dependents = {package["name"]: set() for package in packages}
for package in packages:
    for dependency in package["dependencies"]:
        dependency_location = dependency.get("path")
        if dependency_location is None:
            continue
        dependency_name = package_by_location.get(str(Path(dependency_location).resolve()))
        if dependency_name is not None:
            dependents[dependency_name].add(package["name"])

closure = set(requested)
pending = list(requested)
while pending:
    package = pending.pop()
    for dependent in dependents[package]:
        if dependent not in closure:
            closure.add(dependent)
            pending.append(dependent)

for package in sorted(closure):
    print(package)
PY
)"; then
    rm -f "$metadata_file"
    return 1
  fi

  rm -f "$metadata_file"
  printf '%s\n' "$closure"
}

set_scoped_packages() {
  local closure

  if ! closure="$(workspace_reverse_dependency_closure "$@")"; then
    return 1
  fi

  scope_packages=()
  local package
  while IFS= read -r package; do
    [ -n "$package" ] && scope_packages+=("$package")
  done <<< "$closure"
  [ "${#scope_packages[@]}" -gt 0 ]
}

resolve_scope_from_diff() {
  local changed_paths="$1"
  local path package
  local initial_packages=()
  local has_ts_only_change=0

  while IFS= read -r path; do
    [ -n "$path" ] || continue
    case "$path" in
      Cargo.toml|Cargo.lock|*/Cargo.toml|*/Cargo.lock)
        gate_scope="full"
        scope_packages=()
        return 0
        ;;
      crates/*/*)
        package="${path#crates/}"
        package="${package%%/*}"
        initial_packages+=("$package")
        ;;
      *)
        if path_is_ts_only "$path"; then
          has_ts_only_change=1
        else
          gate_scope="full"
          scope_packages=()
          return 0
        fi
        ;;
    esac
  done <<< "$changed_paths"

  if [ "${#initial_packages[@]}" -gt 0 ]; then
    if ! set_scoped_packages "${initial_packages[@]}"; then
      gate_scope="full"
      scope_packages=()
      return 0
    fi
    gate_scope="scoped"
  elif [ "$has_ts_only_change" -eq 1 ]; then
    gate_scope="ts-only"
    scope_packages=()
  else
    gate_scope="unchanged"
    scope_packages=()
  fi
}

resolve_auto_scope() {
  local green_head changed_paths

  if [ ! -r "$last_green_stamp" ]; then
    gate_scope="full"
    scope_packages=()
    return 0
  fi
  IFS= read -r green_head < "$last_green_stamp" || {
    gate_scope="full"
    scope_packages=()
    return 0
  }
  if [ -z "$green_head" ] || ! git rev-parse --verify --quiet "${green_head}^{commit}" >/dev/null; then
    gate_scope="full"
    scope_packages=()
    return 0
  fi

  if [ -n "${RUST_TEST_GATE_TEST_DIFF_FILE:-}" ]; then
    if ! changed_paths="$(cat "$RUST_TEST_GATE_TEST_DIFF_FILE")"; then
      gate_scope="full"
      scope_packages=()
      return 0
    fi
  elif ! changed_paths="$(git diff --name-only "$green_head")"; then
    gate_scope="full"
    scope_packages=()
    return 0
  fi

  resolve_scope_from_diff "$changed_paths"
}

print_scope() {
  local packages
  case "$gate_scope" in
    full) echo "scope: full" ;;
    scoped)
      packages="$(IFS=,; echo "${scope_packages[*]}")"
      echo "scope: packages: $packages"
      ;;
    ts-only) echo "scope: ts-only, cargo phases skipped" ;;
    unchanged) echo "scope: unchanged, cargo phases skipped" ;;
  esac
}

parse_gate_arguments() {
  local requested_scope=""
  local explicit_packages=()
  local package

  if [ "$#" -gt 0 ]; then
    case "$1" in
      --scope)
        [ "$#" -ge 2 ] || {
          echo "--scope requires auto or a comma-separated package list" >&2
          exit 2
        }
        requested_scope="$2"
        shift 2
        ;;
      --scope=*)
        requested_scope="${1#--scope=}"
        shift
        ;;
      *)
        echo "unknown gate argument: $1" >&2
        exit 2
        ;;
    esac
  fi
  [ "$#" -eq 0 ] || {
    echo "unexpected gate argument: $1" >&2
    exit 2
  }

  case "$requested_scope" in
    '')
      gate_scope="full"
      scope_packages=()
      ;;
    full)
      echo "--scope full is not supported; omit --scope for a full gate" >&2
      exit 2
      ;;
    auto)
      resolve_auto_scope
      ;;
    *)
      IFS=, read -r -a explicit_packages <<< "$requested_scope"
      [ "${#explicit_packages[@]}" -gt 0 ] || {
        echo "--scope requires auto or a comma-separated package list" >&2
        exit 2
      }
      for package in "${explicit_packages[@]}"; do
        [ -n "$package" ] || {
          echo "--scope package list contains an empty package" >&2
          exit 2
        }
      done
      if ! set_scoped_packages "${explicit_packages[@]}"; then
        echo "could not resolve --scope packages: $requested_scope" >&2
        exit 2
      fi
      gate_scope="scoped"
      ;;
  esac
}

write_last_green_stamp() {
  [ "$gate_scope" = "full" ] || return 0

  local stamp_folder stamp_temp head
  stamp_folder="$(dirname "$last_green_stamp")"
  mkdir -p "$stamp_folder"
  head="$(git rev-parse HEAD)"
  stamp_temp="$stamp_folder/.last-green-head.$$"
  printf '%s\n' "$head" > "$stamp_temp"
  mv "$stamp_temp" "$last_green_stamp"
  echo "last green Rust gate stamped: $head"
}

memoization_fixture_phase() {
  echo "    fixture phase executed: $1"
}

memoization_fixture_red_phase() {
  echo "    fixture phase forced red" >&2
  return 42
}

# Decide where the library lanes run and, for a remote run, which library
# tests stay on this machine. Needed before any cargo phase, the warm-up first.
prepare_lane_selection() {
  resolve_gate_execution_mode
  darwin_only_tests=""
  [ "$gate_remote" -eq 1 ] || return 0
  if ! darwin_only_tests="$(scan_darwin_only_tests)"; then
    echo "could not scan for Darwin-only library tests; set GATE_LOCAL=1 to run every lane here" >&2
    return 1
  fi
  echo "Darwin-only library tests kept local: $(printf '%s\n' "$darwin_only_tests" | sed '/^$/d' | wc -l | tr -d ' ')"
}

print_local_lane() {
  local label="$1"
  shift
  echo "local lane [$label]: cargo nextest run $(shell_words "$@")"
}

print_lane_plan() {
  if [ "$gate_remote" -eq 1 ] && select_lib_lane; then
    echo "remote lane [library tests]: cargo nextest run $(shell_words "${lane_args[@]}")"
  fi
  if [ "$gate_remote" -eq 1 ] && select_e2e_lane; then
    echo "remote lane [parallel e2e tests]: cargo nextest run $(shell_words "${lane_args[@]}") --profile e2e-linux -j 8 --run-ignored all --no-fail-fast"
  fi
  if [ "$gate_remote" -eq 1 ] && select_darwin_lib_lane; then
    echo "darwin filter: $darwin_lane_filter"
  fi
  for_each_local_lane print_local_lane
  printf '%s\n' "$darwin_only_tests" | sed '/^$/d; s/^/darwin-only test: /'
}

check_cortexkit_layout() {
  local paths tracked allowed_path
  # Keep top-level module settings separate so removing or narrowing this
  # convention remains a one-line change.
  local module_settings_pattern='^\.cortexkit/[^/]+\.jsonc$'

  # Ignore rules keep private files out of the index, but cannot police files
  # already tracked. Check both sides: private material stays ignored, every
  # public category stays addable, and the complete index obeys the allowlist.
  if ! git check-ignore -q --no-index .cortexkit/internal-docs/designs/control.md; then
    echo "    FAILED: .cortexkit/internal-docs/ is not ignored; the .cortexkit block is missing from .gitignore" >&2
    return 1
  fi
  for allowed_path in \
    .cortexkit/release-notes/control.md \
    .agents/skills/control/SKILL.md \
    .cortexkit/rules/control.md \
    .cortexkit/WORKER.md \
    .cortexkit/prefrontal.jsonc; do
    if git check-ignore -q --no-index "$allowed_path"; then
      echo "    FAILED: $allowed_path is ignored; its .cortexkit allow line is missing from .gitignore" >&2
      return 1
    fi
  done

  if ! paths="$(git ls-files -- .cortexkit)"; then
    echo "    FAILED: could not list tracked files under .cortexkit" >&2
    return 1
  fi
  tracked="$(printf '%s\n' "$paths" |
    grep -vE '^\.cortexkit/(release-notes/|rules/|WORKER\.md$)' |
    grep -vE "$module_settings_pattern" | grep -v '^$' || true)"
  if [ -n "$tracked" ]; then
    echo "    FAILED: tracked files under .cortexkit outside release-notes/, rules/, WORKER.md, or top-level module .jsonc:" >&2
    printf '%s\n' "$tracked" | sed 's/^/      /' >&2
    return 1
  fi

  # Reports and plans retain their original ignored-tracked check.
  if ! paths="$(git ls-files -ci --exclude-standard -- reports plans)"; then
    echo "    FAILED: could not inspect ignored tracked private files under reports or plans" >&2
    return 1
  fi
  if [ -n "$paths" ]; then
    echo "    FAILED: ignored tracked files under reports or plans:" >&2
    printf '%s\n' "$paths" >&2
    return 1
  fi
}

# Repository checks run on this machine and finish before local e2e tests.
run_repository_checks() {
  run_phase "harness boundary" python3 scripts/harness-boundary.py --lane rust
  # This inspects the index and ignore rules, so it must not reuse a tree-keyed stamp.
  run_always_phase "cortexkit layout and ignored private files" check_cortexkit_layout
  # Include paths are checked from the working tree, including untracked Rust sources.
  run_phase "Rust include boundary unit tests" python3 -m unittest scripts/tests/test_rust_include_boundary.py
  run_always_phase "Rust include boundary" python3 scripts/rust-include-boundary.py
  run_phase "private-state boundary unit tests" python3 -m unittest scripts/tests/test_private_state_boundary.py
  # The gate's hermetic guard script covers lock, timeout, scope, memoization, and e2e inventory.
  run_always_phase "Rust gate guard fixtures" bash "$repo_root/scripts/rust-test-gate-guard.test.sh"
  run_always_phase "shell EXIT guards" python3 scripts/shell-exit-guard.py
  run_always_phase "shell EXIT guard fixtures" /bin/bash "$repo_root/scripts/shell-exit-guard.test.sh"
  run_phase "orientation docs" python3 scripts/orientation-docs.py
  # This reachability census reads only committed source and module declarations,
  # so a matching tree_key is a complete done probe.
  run_phase "test scratch storage unit tests" python3 -m unittest scripts/tests/test_test_scratch.py
  run_always_phase "test scratch storage" python3 scripts/test-scratch.py
  # Include untracked entry points when checking integration-suite consolidation.
  # A cached check of tracked source alone would miss a newly added executable.
  run_phase "test binary fold unit tests" python3 -m unittest scripts/tests/test_test_binary_fold.py
  run_always_phase "test binary fold" python3 scripts/test-binary-fold.py
  run_phase "test self-exec unit tests" python3 -m unittest scripts/tests/test_test_self_exec.py
  run_always_phase "test self-exec boundary" python3 scripts/test-self-exec.py
  run_always_phase "test executable fleet names" python3 scripts/test-dev-binaries.py
  run_phase "test daemon parent death" python3 scripts/tests/test_daemon_watch.py
  # The sibling fence to the scratch root: a test that spawns ck-subc without
  # fenced_subc_daemon_env lets the daemon resolve run/logs under the operator's
  # production data home. Reads the working tree (untracked suites included), so
  # only the unit tests memoize.
  run_phase "subc daemon env fence unit tests" python3 -m unittest scripts/tests/test_subc_daemon_env.py
  run_always_phase "subc daemon env fence" python3 scripts/subc-daemon-env.py
  run_phase "e2e store preparation unit tests" python3 -m unittest scripts/tests/test_e2e_store_preparation.py
  run_always_phase "e2e store preparation" python3 scripts/e2e-store-preparation.py
  # The e2e pre-build runs cargo inside the sibling checkouts; without --locked it
  # rewrites their tracked Cargo.lock.
  run_phase "sibling builds locked unit tests" python3 -m unittest scripts/tests/test_sibling_builds_locked.py
  # Which lanes run on the runner, which stay here, that the macOS warm-up
  # builds and warms exactly the local lanes, and the order the gate's sides
  # run in. Reads committed source and Cargo metadata.
  run_phase "gate lane selection unit tests" python3 -m unittest scripts/tests/test_rust_test_gate_lanes.py scripts/tests/test_quick_gate.py scripts/tests/test_deploy_config.py scripts/tests/test_e2e_test_runner.py scripts/tests/test_e2e_report.py scripts/tests/test_e2e_runner_config.py scripts/tests/test_e2e_git_snapshots.py scripts/tests/test_e2e_sibling_dependencies.py
  run_phase "unreachable modules" unreachable_modules
  # The census is built from tracked source roots and committed classification
  # rules, schema, and fixtures, so it memoizes under the tree key.
  run_phase "census-drift" census_drift
  # Test-only fakes and assertion hooks compile only with the test-support
  # feature, so a shipped binary cannot reach them. The check compiles small
  # probe crates against committed source, so it memoizes under the tree key.
  run_phase "test-support boundary" python3 scripts/test-support-boundary.py
}

# prefrontal-process makes every child responsible for its own macOS TCC
# permission requests through a posix_spawnp override that std's spawn call
# must bind to at link time. The test lanes only prove that binding in
# test-profile binaries. Build the canary example with the release profile and
# require it to report that binding (native_route_verified=true), a child macOS
# reports responsible for itself, and no fork() of the spawning process.
run_disclaim_canary_release() {
  local output
  output="$(run_local_cargo "disclaimed spawn canary (release profile)" 7200 cargo run --release --locked --quiet -p prefrontal-process --example disclaim_canary)"
  echo "    $output"
  case "$output" in
    *native_route_verified=true*forks=0*) ;;
    *)
      echo "    FAILED: the release build does not use the disclaimed posix_spawn route" >&2
      return 1
      ;;
  esac
}

prepare_trusted_siblings() {
  local sibling path
  for sibling in "${gate_sibling_names[@]}"; do
    path="$(gate_sibling_checkout "$sibling")" && [ -e "$path/.git" ] || {
      echo "Trusted daemon lane prerequisite missing: expected a sibling checkout beside this repository" >&2
      return 1
    }
    if [ "$sibling" = "$gate_companion_sibling" ]; then
      export AI_PROVIDER_QUOTA_REPO="$path"
    fi
  done
}

run_public_gate() {
  echo "Public selection only (no operator overlay). Skipped: sibling prebuild, sibling-dependent acceptance, ignored real-daemon tests, remote execution and trusted repository phases."
  disable_phase_memoization "public runs cannot reuse trusted phase stamps"
  run_phase "cargo fmt --check" run_fmt_check
  if [ "$gate_scope" = "full" ] || [ "$gate_scope" = "scoped" ]; then
    local filter
    local -a targets=(--workspace)
    if [ "$gate_scope" = "scoped" ]; then
      targets=()
      append_package_args "${scope_packages[@]}"
      targets=("${nextest_package_args[@]}")
    fi
    filter="$(python3 scripts/ci/public-tests.py filter)" || return 1
    run_phase "public nextest tests" run_scaled_bounded_lane "public nextest tests" 7 \
      cargo nextest run --locked "${targets[@]}" --profile default --no-fail-fast --no-tests fail -E "$filter"
    run_phase "public doctests" run_local_cargo "public doctests" 3600 \
      cargo test --locked "${targets[@]}" --doc
  fi
  run_always_phase "cortexkit layout and ignored private files" check_cortexkit_layout
}

# The cargo gate, in the order its work overlaps:
#
#   1. fmt, on this machine, as the fail-fast check.
#   2. Snapshot sibling commits once, then start the library and e2e sides in
#      separate runner workspaces. The library side builds its workspace first.
#   3. The repository-checks side runs its checks while the Rust runner is busy.
#   4. This machine's lanes run meanwhile: the macOS warm-up (which builds the
#      local lanes), the release-profile spawn canary, the local build, the
#      Darwin-only library lane (or every library test without a runner), and
#      the integration lane.
#   5. The repository checks are joined before the e2e lane, so they never add
#      load under it.
#   6. Only Darwin-only e2e tests run serially on this machine in remote mode.
#   7. Both runner sides are joined; either failure fails the gate.
#
# Any failure fails the gate. A failed phase on this machine stops this
# machine's lanes; a failed background side does not, but its failure is
# announced when it happens and fails the gate when it is joined. A gate that
# stops early still waits for the sides it started, so each side's verdict is
# printed and each green phase is stamped for the next run.
run_cargo_gate_flow() {
  run_phase "cargo fmt --check" run_fmt_check
  if [ "$gate_remote" -eq 1 ]; then
    # Capture sibling commits in the main gate process before the library and
    # e2e background jobs can submit their separate runner workspaces.
    run_always_phase "prepare remote lanes" remote_prepare_once
    start_background_side runner runner_side
    if package_is_in_scope prefrontal-core-module; then
      start_background_side e2e e2e_side
    fi
  fi
  start_background_side checks run_repository_checks
  if [ "$gate_is_darwin" -eq 1 ]; then
    # Always run: this phase executes test binaries and depends on existing
    # target/ artifacts plus macOS Gatekeeper's current executable-security
    # assessment, neither of which is captured by tree_key.
    run_always_phase "warm macOS first-exec cost: sign + exec the local lanes' test binaries" warm_macos_test_binaries
    if package_is_in_scope prefrontal-process; then
      run_scoped_phase "disclaimed spawn canary (release profile)" run_disclaim_canary_release
    fi
  fi
  if [ "$gate_remote" -eq 1 ]; then
    if [ "$gate_is_darwin" -ne 1 ]; then
      run_scoped_phase "build local lanes" build_local_lanes
    fi
    run_scoped_phase "Darwin-only library tests" darwin_library_lane
  else
    run_scoped_phase "build integration test binaries" build_integration_test_binaries
    run_scoped_phase "library tests" local_library_lane
  fi
  run_scoped_phase "default integration tests" integration_lane
  local_stop_reason="the repository checks failed"
  join_background_side checks
  local_stop_reason=""
  if package_is_in_scope prefrontal-core-module; then
    run_e2e_phase "ignored e2e tests" run_ignored_e2e_tests
  fi
  local_flow_state="complete"
  join_background_side runner
  join_background_side e2e
  # Wait for the test builds before compiling the same library with deliberately
  # invalid sibling accesses, so Cargo invocations do not compete for its lock.
  if package_is_in_scope prefrontal-core-module; then
    run_scoped_phase "private-state boundary" private_state_boundary
  fi
}

# A phase body for the orchestration fixture: records when it starts and ends
# in $RUST_TEST_GATE_FIXTURE_EVENTS, sleeps for its entry in
# $RUST_TEST_GATE_FIXTURE_SLEEP ("name=seconds ..."), and fails when its name
# is listed in $RUST_TEST_GATE_FIXTURE_FAIL.
orchestration_stub() {
  local name="$1" pause=0 entry
  printf '%s start %s\n' "$name" "$(epoch_ms)" >> "$RUST_TEST_GATE_FIXTURE_EVENTS"
  for entry in ${RUST_TEST_GATE_FIXTURE_SLEEP:-}; do
    case "$entry" in
      "$name="*) pause="${entry#*=}" ;;
    esac
  done
  sleep "$pause"
  printf '%s end %s\n' "$name" "$(epoch_ms)" >> "$RUST_TEST_GATE_FIXTURE_EVENTS"
  case " ${RUST_TEST_GATE_FIXTURE_FAIL:-} " in
    *" $name "*)
      echo "    fixture body forced red: $name" >&2
      return 1
      ;;
  esac
}

case "$gate_trusted:${RUST_TEST_GATE_TEST_MODE:-}" in
  1:*|*:phase-memoization|*:phase-red) initialize_phase_memoization ;;
esac

# These fixture modes exercise the lock, lane watchdog, and scope selection
# without requiring a full Rust test run. They are opt-in and never affect a
# normal gate invocation.
case "${RUST_TEST_GATE_TEST_MODE:-}" in
  cortexkit-layout)
    check_cortexkit_layout
    finished=1
    exit 0
    ;;
  hold-lock)
    write_run_header
    if [ -n "${RUST_TEST_GATE_TEST_READY_FIFO:-}" ]; then
      printf '%s\n' ready > "$RUST_TEST_GATE_TEST_READY_FIFO"
    fi
    sleep "${RUST_TEST_GATE_TEST_SLEEP_S:-30}"
    finished=1
    exit 0
    ;;
  lock-reclaim-race)
    echo "fixture reached after stale-lock race"
    finished=1
    exit 0
    ;;
  lock-claim-serialization)
    echo "fixture gate entered after claim"
    finished=1
    exit 0
    ;;
  short-gate)
    write_run_header
    run_bounded_lane "fixture short gate lane" sh -c 'sleep 0.1'
    echo "fixture short gate passed"
    finished=1
    exit 0
    ;;
  lane-timeout)
    write_run_header
    run_phase "fixture timed-out phase" run_bounded_lane "fixture lane" "$@"
    finished=1
    exit 0
    ;;
  local-cargo-probe)
    gate_cargo_command=("${RUST_TEST_GATE_FAKE_CARGO:?local-cargo-probe needs a fake Cargo executable}")
    run_cargo_probe
    finished=1
    exit 0
    ;;
  local-cargo-phase)
    run_local_cargo "fixture local Cargo phase" 600 "${RUST_TEST_GATE_FAKE_CARGO:?local-cargo-phase needs a fake Cargo executable}"
    finished=1
    exit 0
    ;;
  scope-resolution)
    parse_gate_arguments "$@"
    write_run_header
    print_scope
    finished=1
    exit 0
    ;;
  scope-green)
    parse_gate_arguments "$@"
    write_run_header
    write_last_green_stamp
    print_scope
    finished=1
    exit 0
    ;;
  full-green)
    [ "$#" -eq 0 ] || {
      echo "full-green fixture does not accept arguments" >&2
      exit 2
    }
    write_run_header
    write_last_green_stamp
    echo "fixture full gate green"
    finished=1
    exit 0
    ;;
  phase-memoization)
    [ "$#" -eq 0 ] || {
      echo "phase-memoization fixture does not accept arguments" >&2
      exit 2
    }
    write_run_header
    run_phase "fixture memoized phase one" memoization_fixture_phase one
    run_phase "fixture memoized phase two" memoization_fixture_phase two
    finished=1
    exit 0
    ;;
  phase-red)
    [ "$#" -eq 0 ] || {
      echo "phase-red fixture does not accept arguments" >&2
      exit 2
    }
    write_run_header
    run_phase "fixture forced-red phase" memoization_fixture_red_phase
    finished=1
    exit 0
    ;;
  lane-plan)
    # Print where each lane runs and the exact cargo invocations, then run the
    # real warm-up with cargo replaced by $RUST_TEST_GATE_FAKE_CARGO, so its
    # printed build invocations can be compared with the lanes without
    # compiling anything. The fake prints the binary list a build would; with
    # none, `true` lists nothing and the warm-up refuses the empty list.
    parse_gate_arguments "$@"
    write_run_header
    print_scope
    prepare_lane_selection
    gate_cargo_command=("${RUST_TEST_GATE_FAKE_CARGO:-true}")
    print_lane_plan
    warm_macos_test_binaries
    finished=1
    exit 0
    ;;
  orchestration)
    # The real cargo gate flow (background sides, joins, verdicts and the side
    # summary) with every phase body replaced by orchestration_stub, so a test
    # can read the order the gate runs its work in and how failures on each
    # side decide the verdict, without building or testing anything.
    [ -n "${RUST_TEST_GATE_FIXTURE_EVENTS:-}" ] || {
      echo "orchestration fixture needs RUST_TEST_GATE_FIXTURE_EVENTS" >&2
      exit 2
    }
    parse_gate_arguments "$@"
    write_run_header
    print_scope
    resolve_gate_execution_mode
    disable_phase_memoization "orchestration fixture"
    gate_is_darwin="${RUST_TEST_GATE_FIXTURE_DARWIN:-1}"
    for body in run_fmt_check remote_prepare_once remote_workspace_build remote_library_lane remote_e2e_lane \
      warm_macos_test_binaries run_disclaim_canary_release build_local_lanes \
      darwin_library_lane build_integration_test_binaries local_library_lane \
      integration_lane run_ignored_e2e_tests private_state_boundary; do
      eval "$body() { orchestration_stub $body; }"
    done
    run_repository_checks() {
      run_phase "repository checks (fixture)" orchestration_stub run_repository_checks
    }
    run_cargo_gate_flow
    finished=1
    exit 0
    ;;
  remote-library-lane)
    # Prepare the remote checkout and run the selected packages' library tests.
    # Record the phase result and require a green nextest Summary, but skip
    # this machine's builds, warm-up and test lanes.
    parse_gate_arguments "$@"
    print_scope
    write_run_header
    prepare_lane_selection
    [ "$gate_remote" -eq 1 ] || {
      echo "remote-library-lane fixture needs remote mode (macOS or GATE_REMOTE=1)" >&2
      exit 2
    }
    run_scoped_phase "remote library tests" remote_library_lane
    finished=1
    exit 0
    ;;
  remote-e2e-lane)
    parse_gate_arguments "$@"
    print_scope
    write_run_header
    prepare_lane_selection
    [ "$gate_remote" -eq 1 ] || { echo "remote-e2e-lane needs remote mode" >&2; exit 2; }
    run_always_phase "prepare remote lanes" remote_prepare_once
    run_e2e_phase "parallel e2e tests" remote_e2e_lane
    finished=1
    exit 0
    ;;
  e2e-sibling-dependencies)
    cd "${RUST_TEST_GATE_FIXTURE_REPO_ROOT:?dependency fixture needs a workspace}"
    prepare_e2e_sibling_dependencies
    finished=1
    exit 0
    ;;
  remote-transport)
    # Exercise checkout preparation and job submission against fixture
    # repositories and a stub client, without compiling Rust.
    repo_root="${RUST_TEST_GATE_FIXTURE_REPO_ROOT:?remote-transport needs a fixture repository}"
    cd "$repo_root"
    action="${1:?remote-transport needs prepare, build, library, e2e or runner}"
    shift
    parse_gate_arguments "$@"
    resolve_gate_execution_mode
    disable_phase_memoization "remote transport fixture"
    case "$action" in
      prepare) run_scoped_phase "remote preparation" remote_prepare_once ;;
      build) run_scoped_phase "remote workspace test build" remote_workspace_build ;;
      library) run_scoped_phase "remote library tests" remote_library_lane ;;
      e2e) remote_prepare_once; run_e2e_phase "parallel e2e tests" remote_e2e_lane ;;
      runner) runner_side ;;
      *) echo "unknown remote-transport action: $action" >&2; exit 2 ;;
    esac
    finished=1
    exit 0
    ;;
  e2e-identity)
    # Print the e2e lane's sibling identity key, or why there is none.
    if e2e_key="$(e2e_sibling_identity_key)"; then
      echo "e2e identity key: $e2e_key"
      finished=1
      exit 0
    fi
    exit 1
    ;;
  excluded-nextest)
    run_excluded_nextest "$gate_lock/excluded-nextest.log" "${1:?excluded-nextest needs a fixture Cargo command}"
    finished=1
    exit 0
    ;;
  summary-verdict)
    # Apply the remote lane's verdict rules to a captured log and exit status.
    [ "$#" -eq 2 ] || {
      echo "summary-verdict fixture takes a log path and an exit status" >&2
      exit 2
    }
    if nextest_summary_verdict "$1" "$2"; then
      finished=1
      exit 0
    fi
    exit 1
    ;;
esac

if [ -n "${QUICK_GATE_FROM:-}" ]; then
  # Use the same immutable sibling snapshots, transport and warm Linux checkout
  # as the full gate, but never consume or publish a full-gate green stamp.
  quick_plan="$(python3 scripts/quick-gate.py --from "$QUICK_GATE_FROM")"
  write_run_header
  if [ "$gate_trusted" -eq 1 ]; then
    resolve_gate_execution_mode
  fi
  disable_phase_memoization "quick deploy gate does not reuse phase stamps"
  if [ "$gate_remote" -eq 1 ]; then
    run_always_phase "prepare quick remote lane" remote_prepare_once
    # One hour: on a loaded build server the quick lane can take longer than 30
    # minutes, and a shorter limit would stop a deploy whose checks still pass.
    run_always_phase "quick Linux checks" run_remote_lane "quick deploy gate" "$remote_lib_checkout" \
      "${QUICK_GATE_TIMEOUT_S:-3600}" 8 "$(remote_lane_log 'quick deploy gate')" \
      "set -euo pipefail; export RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER=; python3 scripts/quick-gate.py --execute $(shell_words "$quick_plan")"
  else
    run_always_phase "quick checks" python3 scripts/quick-gate.py --execute "$quick_plan"
  fi
  # The database stays on its native host: remote checks never receive live data.
  run_always_phase "quick migration rehearsal" python3 scripts/quick-gate.py --rehearse "$quick_plan"
  echo "quick-gate: ok (full gate remains a separate post-deploy check)"
  finished=1
  exit 0
fi

run_cargo_probe || exit $?
parse_gate_arguments "$@"
print_scope
write_run_header

if run_local_cargo "cargo-nextest availability check" 600 cargo nextest --version >/dev/null; then
  :
else
  local_cargo_status=$?
  if [ "$local_cargo_status" -eq 124 ]; then
    exit "$local_cargo_status"
  fi
  echo "cargo-nextest is required; install it with: cargo install cargo-nextest --locked" >&2
  exit 127
fi

if [ "$gate_trusted" -eq 0 ]; then
  run_public_gate
  finished=1
  exit 0
fi

if [ "$gate_scope" = "full" ] || [ "$gate_scope" = "scoped" ]; then
  if package_is_in_scope prefrontal-core-module || [ "${GATE_REMOTE:-0}" = "1" ] ||
    { [ "$gate_is_darwin" -eq 1 ] && [ "${GATE_LOCAL:-0}" != "1" ]; }; then
    prepare_trusted_siblings
  fi
  prepare_lane_selection
  run_cargo_gate_flow
else
  # No cargo phase runs, so there is nothing to overlap the checks with.
  run_repository_checks
fi

write_last_green_stamp
finished=1
