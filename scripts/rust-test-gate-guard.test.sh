#!/usr/bin/env bash
set -euo pipefail

# Run manually from the repository root with:
#   bash scripts/rust-test-gate-guard.test.sh

repo_base="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
gate="$repo_base/scripts/rust-test-gate.sh"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/rust-test-gate-guard.XXXXXX")"
lock_base="$scratch/rust-test-gate"
timings_file="$scratch/timings.jsonl"
phase_stamps_file="$scratch/phase-stamps.jsonl"
holder_pid=""
claim_gate_pid=""
claim_reader_pid=""
finished=0
export RUST_TEST_GATE_TIMINGS_FILE="$timings_file"
export RUST_TEST_GATE_PHASE_STAMPS_FILE="$phase_stamps_file"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

stop_holder() {
  local child_pids child
  if [ -z "$holder_pid" ]; then
    return 0
  fi
  child_pids="$(pgrep -P "$holder_pid" 2>/dev/null || true)"
  kill -KILL "$holder_pid" 2>/dev/null || true
  for child in $child_pids; do
    kill -KILL "$child" 2>/dev/null || true
  done
  wait "$holder_pid" 2>/dev/null || true
  holder_pid=""
}

stop_claim_gate() {
  local child_pids child
  if [ -z "$claim_gate_pid" ]; then
    return 0
  fi
  child_pids="$(pgrep -P "$claim_gate_pid" 2>/dev/null || true)"
  kill -KILL "$claim_gate_pid" 2>/dev/null || true
  for child in $child_pids; do
    kill -KILL "$child" 2>/dev/null || true
  done
  wait "$claim_gate_pid" 2>/dev/null || true
  claim_gate_pid=""
}

cleanup() {
  local status=$?
  if [ "$status" -eq 0 ] && [ "$finished" -ne 1 ]; then
    status=1
  fi
  stop_claim_gate
  if [ -n "$claim_reader_pid" ]; then
    kill -KILL "$claim_reader_pid" 2>/dev/null || true
    wait "$claim_reader_pid" 2>/dev/null || true
    claim_reader_pid=""
  fi
  stop_holder
  rm -rf "$scratch"
  exit "$status"
}
trap cleanup EXIT

assert_contains() {
  local haystack="$1"
  local needle="$2"
  case "$haystack" in
    *"$needle"*) ;;
    *) fail "expected output to contain '$needle', got: $haystack" ;;
  esac
}

assert_file_equals() {
  local path="$1"
  local expected="$2"
  local actual
  [ -f "$path" ] || fail "expected file to exist: $path"
  actual="$(cat "$path")"
  [ "$actual" = "$expected" ] || fail "expected $path to contain '$expected', got '$actual'"
}

assert_not_contains() {
  local haystack="$1"
  local needle="$2"
  case "$haystack" in
    *"$needle"*) fail "expected output not to contain '$needle', got: $haystack" ;;
    *) ;;
  esac
}

phase_stamp_count() {
  local phase="$1"
  python3 - "$phase_stamps_file" "$phase" <<'PY'
import json
from pathlib import Path
import sys

path = Path(sys.argv[1])
phase = sys.argv[2]
if not path.exists():
    print(0)
    raise SystemExit
rows = [json.loads(line) for line in path.read_text().splitlines()]
print(sum(row.get("phase") == phase for row in rows))
PY
}

# Start a real gate process so the second invocation observes its PID and age.
holder_ready_fifo="$scratch/holder-ready.fifo"
mkfifo "$holder_ready_fifo"
RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
RUST_TEST_GATE_TEST_MODE=hold-lock \
RUST_TEST_GATE_TEST_READY_FIFO="$holder_ready_fifo" \
RUST_TEST_GATE_TEST_SLEEP_S=30 \
  "$gate" > "$scratch/holder.out" 2>&1 &
holder_pid=$!
IFS= read -r holder_ready < "$holder_ready_fifo" || fail "lock holder did not signal readiness"
[ "$holder_ready" = "ready" ] || fail "lock holder sent an invalid readiness event"
[ -f "$lock_base/gate.lock/pid" ] || fail "lock holder did not create its PID file"
actual_holder_pid="$(cat "$lock_base/gate.lock/pid")"
[ "$actual_holder_pid" = "$holder_pid" ] ||
  fail "lock recorded pid $actual_holder_pid instead of holder $holder_pid"

set +e
second_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_TEST_MODE=short-gate \
  GATE_LANE_TIMEOUT_S=5 \
    "$gate" 2>&1
)"
second_status=$?
set -e
[ "$second_status" -ne 0 ] || fail "second gate invocation unexpectedly succeeded"
assert_contains "$second_output" "gate_already_running"
assert_contains "$second_output" "pid=$holder_pid"
assert_contains "$second_output" "age="

echo "ok: concurrent invocation fails fast with holder details"
stale_pid="$holder_pid"
stop_holder

# The killed holder leaves a dead PID behind, which the next gate reclaims
# instead of treating as a permanent block.
stale_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_TEST_MODE=short-gate \
  GATE_LANE_TIMEOUT_S=5 \
    "$gate" 2>&1
)"
assert_contains "$stale_output" "reclaimed stale rust test gate lock"
assert_contains "$stale_output" "pid=$stale_pid"
echo "ok: stale lock is reclaimed"

# Simulate a live owner appearing after the gate reads the stale PID/start time but before it renames the lock aside.
race_backup="$lock_base/gate.lock.observed-stale"
mkdir -p "$lock_base/gate.lock"
printf '%s\n' 0 > "$lock_base/gate.lock/pid"
printf '%s\n' 1 > "$lock_base/gate.lock/started"
set +e
race_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_TEST_MODE=lock-reclaim-race \
  RUST_TEST_GATE_TEST_RACE_BACKUP="$race_backup" \
  RUST_TEST_GATE_TEST_RACE_PID="$$" \
    "$gate" 2>&1
)"
race_status=$?
set -e
[ "$race_status" -eq 73 ] || fail "reclaim race returned $race_status instead of refusing the live owner"
assert_contains "$race_output" "gate_already_running: pid=$$"
assert_not_contains "$race_output" "reclaimed stale rust test gate lock"
assert_file_equals "$lock_base/gate.lock/pid" "$$"
assert_file_equals "$race_backup/pid" "0"
rm -rf "$lock_base/gate.lock"
echo "ok: stale lock replacement during reclaim is restored"

# Open the acquired-event FIFO before continuing the gate so an early claim is observed.
claim_ready_fifo="$scratch/claim-ready.fifo"
claim_release_fifo="$scratch/claim-release.fifo"
claim_attempt_fifo="$scratch/claim-attempt.fifo"
claim_continue_fifo="$scratch/claim-continue.fifo"
claim_acquired_fifo="$scratch/claim-acquired.fifo"
mkfifo "$claim_ready_fifo" "$claim_release_fifo" "$claim_attempt_fifo" "$claim_continue_fifo" "$claim_acquired_fifo"
cat > "$scratch/claim-lock-holder.pl" <<'PERL'
use strict;
use warnings;
use Fcntl qw(LOCK_EX);
my ($claim_path, $ready_fifo, $release_fifo) = @ARGV;
open my $claim, '>>', $claim_path or die "open claim file: $!\n";
flock($claim, LOCK_EX) or die "hold claim file: $!\n";
open my $ready, '>', $ready_fifo or die "open ready FIFO: $!\n";
print {$ready} "held\n";
close $ready or die "close ready FIFO: $!\n";
open my $release, '<', $release_fifo or die "open release FIFO: $!\n";
<$release>;
PERL

perl "$scratch/claim-lock-holder.pl" "$lock_base/.gate-lock-acquire" "$claim_ready_fifo" "$claim_release_fifo" > "$scratch/claim-holder.out" 2>&1 &
holder_pid=$!
IFS= read -r claim_ready < "$claim_ready_fifo" || fail "claim-lock helper did not acquire the flock"
[ "$claim_ready" = "held" ] || fail "claim-lock helper sent an invalid readiness event"
mkdir -p "$lock_base/gate.lock"
printf '%s\n' 0 > "$lock_base/gate.lock/pid"
printf '%s\n' 1 > "$lock_base/gate.lock/started"
RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
RUST_TEST_GATE_TEST_MODE=lock-claim-serialization \
RUST_TEST_GATE_TEST_CLAIM_ATTEMPTED_FIFO="$claim_attempt_fifo" \
RUST_TEST_GATE_TEST_CLAIM_CONTINUE_FIFO="$claim_continue_fifo" \
RUST_TEST_GATE_TEST_CLAIM_ACQUIRED_FIFO="$claim_acquired_fifo" \
  "$gate" > "$scratch/claim-gate.out" 2>&1 &
claim_gate_pid=$!
IFS= read -r claim_attempt < "$claim_attempt_fifo" || fail "gate did not reach its claim attempt"
[ "$claim_attempt" = "attempting" ] || fail "gate sent an invalid claim-attempt event"
set +e
claim_acquired_early="$(python3 - "$claim_acquired_fifo" "$claim_continue_fifo" <<'PY'
import os
import select
import sys

claim_event = os.open(sys.argv[1], os.O_RDWR | os.O_NONBLOCK)
with open(sys.argv[2], "w") as continue_event:
    continue_event.write("continue")
readable, _, _ = select.select([claim_event], [], [], 2.0)
if readable:
    print(os.read(claim_event, 128).decode("utf-8", errors="replace"), end="")
    raise SystemExit(1)
print("claim remains blocked")
PY
)"
claim_probe_status=$?
set -e
[ "$claim_probe_status" -eq 0 ] || fail "gate entered the claim while helper held it: $claim_acquired_early"
assert_contains "$claim_acquired_early" "claim remains blocked"
assert_file_equals "$lock_base/gate.lock/pid" "0"
kill -0 "$claim_gate_pid" 2>/dev/null || fail "gate exited while the claim flock was held"

cat "$claim_acquired_fifo" > "$scratch/claim-acquired-after-release" &
claim_reader_pid=$!
printf '%s\n' release > "$claim_release_fifo"
wait "$holder_pid" || fail "claim-lock helper failed to release its flock"
holder_pid=""
wait "$claim_reader_pid" || fail "gate did not signal after acquiring the claim flock"
claim_reader_pid=""
assert_file_equals "$scratch/claim-acquired-after-release" "entered"
set +e
wait "$claim_gate_pid"
claim_gate_status=$?
set -e
claim_gate_pid=""
[ "$claim_gate_status" -eq 0 ] || fail "gate failed after the claim flock was released"
claim_gate_output="$(cat "$scratch/claim-gate.out")"
assert_contains "$claim_gate_output" "reclaimed stale rust test gate lock: pid=0"
assert_contains "$claim_gate_output" "fixture gate entered after claim"
[ ! -e "$lock_base/gate.lock" ] || fail "claim fixture gate left its lock behind"
echo "ok: stale lock reclaim waits for the claim flock"

# The fixture lane must time out quickly and leave its process group empty.
lane_pid_file="$scratch/lane.pid"
started_at="$(date +%s)"
set +e
lane_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_TEST_MODE=lane-timeout \
  GATE_LANE_TIMEOUT_S=2 \
  GATE_LANE_TEST_PID_FILE="$lane_pid_file" \
    "$gate" sleep 3600 2>&1
)"
lane_status=$?
set -e
ended_at="$(date +%s)"
elapsed=$((ended_at - started_at))
[ "$lane_status" -ne 0 ] || fail "timed lane unexpectedly succeeded"
[ "$elapsed" -le 5 ] || fail "timed lane took ${elapsed}s instead of at most 5s"
assert_contains "$lane_output" "gate lane timed out: fixture lane"
[ -f "$lane_pid_file" ] || fail "timed lane did not record its process group"
lane_pgid="$(cat "$lane_pid_file")"
if kill -0 "$lane_pgid" 2>/dev/null; then
  fail "timed lane child $lane_pgid is still alive"
fi
if pgrep -g "$lane_pgid" >/dev/null 2>&1; then
  fail "timed lane process group $lane_pgid still has a member"
fi
lane_timing_exit="$(python3 - "$timings_file" <<'PY'
import json
from pathlib import Path
import sys

rows = [json.loads(line) for line in Path(sys.argv[1]).read_text().splitlines()]
matches = [row for row in rows if row["phase"] == "fixture timed-out phase"]
if not matches:
    raise SystemExit("timed-out phase timing row is missing")
required = {"run_id", "phase", "started_ms", "ended_ms", "dur_s", "exit", "scope"}
if not required.issubset(matches[-1]):
    raise SystemExit("timed-out phase timing row lacks required fields")
print(matches[-1]["exit"])
PY
)" || fail "could not read the timed-out lane's timing row"
[ "$lane_timing_exit" -ne 0 ] || fail "timed-out lane timing row recorded a zero exit"
echo "ok: cargo-test lane timeout kills its process group and records failure timing"

set +e
grace_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_TEST_MODE=lane-timeout \
  GATE_LANE_TIMEOUT_S=1 \
    "$gate" sleep 3600 2>&1
)"
grace_status=$?
set -e
grace_elapsed_ms="$(python3 - "$timings_file" <<'PY'
import json
from pathlib import Path
import sys

rows = [json.loads(line) for line in Path(sys.argv[1]).read_text().splitlines()]
matches = [row for row in rows if row["phase"] == "fixture timed-out phase"]
if not matches:
    raise SystemExit("timed lane grace timing row is missing")
print(int(float(matches[-1]["dur_s"]) * 1000))
PY
)" || fail "could not read timed lane grace duration"
[ "$grace_status" -ne 0 ] || fail "timed lane with TERM grace unexpectedly succeeded"
assert_contains "$grace_output" "gate lane timed out: fixture lane"
[ "$grace_elapsed_ms" -ge 2500 ] ||
  fail "lane timeout finished in ${grace_elapsed_ms}ms without the TERM grace window"
echo "ok: lane timeout allows a TERM grace before KILL"

# A short fixture gate still acquires/releases the lock and completes inside the
# same bounded-lane wrapper used for cargo test.
short_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_TEST_MODE=short-gate \
  GATE_LANE_TIMEOUT_S=5 \
    "$gate" 2>&1
)"
assert_contains "$short_output" "fixture short gate passed"
[ ! -e "$lock_base/gate.lock" ] || fail "short gate left its lock behind"
echo "ok: short gate passes through lock and watchdog"

# Scope resolution uses a stamped green commit and fake diffs so these cases do
# not depend on whatever files happen to be modified in the test worktree.
scope_stamp="$scratch/last-green-head"
scope_diff="$scratch/scope.diff"
printf '%s\n' "$(git -C "$repo_base" rev-parse HEAD)" > "$scope_stamp"

printf '%s\n' "crates/prefrontal-core/src/lib.rs" > "$scope_diff"
crate_scope_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_STAMP_FILE="$scope_stamp" \
  RUST_TEST_GATE_TEST_DIFF_FILE="$scope_diff" \
  RUST_TEST_GATE_TEST_MODE=scope-resolution \
    "$gate" --scope auto 2>&1
)"
# Cargo metadata selects every workspace package in the reverse path-dependency
# closure, including consumers that reach core through test-support crates.
assert_contains "$crate_scope_output" "scope: packages: cortexkit-cow,prefrontal-base,prefrontal-bus-rig,prefrontal-campaign,prefrontal-core,prefrontal-core-module,prefrontal-core-store,prefrontal-ground,prefrontal-process,prefrontal-runners,prefrontal-runtime-tests,prefrontal-test-support"
echo "ok: crate scope includes reverse dependents"

printf '%s\n' "Cargo.toml" > "$scope_diff"
manifest_scope_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_STAMP_FILE="$scope_stamp" \
  RUST_TEST_GATE_TEST_DIFF_FILE="$scope_diff" \
  RUST_TEST_GATE_TEST_MODE=scope-resolution \
    "$gate" --scope auto 2>&1
)"
assert_contains "$manifest_scope_output" "scope: full"
echo "ok: manifest changes widen scope to full"

printf '%s\n' "src/tools/example.ts" "script/example.ts" > "$scope_diff"
ts_scope_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
  RUST_TEST_GATE_STAMP_FILE="$scope_stamp" \
  RUST_TEST_GATE_TEST_DIFF_FILE="$scope_diff" \
  RUST_TEST_GATE_TEST_MODE=scope-resolution \
    "$gate" --scope auto 2>&1
)"
assert_contains "$ts_scope_output" "scope: ts-only, cargo phases skipped"
echo "ok: TypeScript-only diffs skip cargo phases"

# A scoped run must not modify the last-green commit stamp, because --scope auto
# uses it to select the previously passing revision.
rm -f "$scope_stamp"
RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
RUST_TEST_GATE_STAMP_FILE="$scope_stamp" \
RUST_TEST_GATE_TEST_MODE=scope-green \
  "$gate" --scope prefrontal-core >/dev/null
[ ! -e "$scope_stamp" ] || fail "scoped run wrote last-green-head"

printf '%s\n' "unchanged-stamp" > "$scope_stamp"
RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
RUST_TEST_GATE_STAMP_FILE="$scope_stamp" \
RUST_TEST_GATE_TEST_MODE=scope-green \
  "$gate" --scope prefrontal-core >/dev/null
assert_file_equals "$scope_stamp" "unchanged-stamp" || fail "scoped run wrote last-green-head"
echo "ok: scoped runs do not write last-green-head"

RUST_TEST_GATE_LOCK_ROOT="$lock_base" \
RUST_TEST_GATE_STAMP_FILE="$scope_stamp" \
RUST_TEST_GATE_TEST_MODE=full-green \
  "$gate" >/dev/null
assert_file_equals "$scope_stamp" "$(git -C "$repo_base" rev-parse HEAD)"
echo "ok: full green gate writes last-green-head"

# Exercise memoization in disposable clean repositories so the mutation proofs
# never change the checkout running this guard.
memo_base="$scratch/memo-fixture"
memo_repo="$memo_base/prefrontal"
memo_sibling="$memo_base/subconscious"
memo_gate="$memo_repo/scripts/rust-test-gate.sh"
memo_lock="$scratch/memo-lock"
mkdir -p "$memo_repo/scripts" "$memo_sibling"
cp "$gate" "$memo_gate"
chmod +x "$memo_gate"
printf '%s\n' "initial phase input" > "$memo_repo/phase-input"
printf '%s\n' "initial sibling input" > "$memo_sibling/sibling-input"
for repository in "$memo_repo" "$memo_sibling"; do
  git -C "$repository" init -q
  git -C "$repository" config user.name "Rust Gate Guard"
  git -C "$repository" config user.email "rust-gate-guard@example.invalid"
  git -C "$repository" add .
  git -C "$repository" commit -q -m "fixture baseline"
done

first_memo_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$memo_lock" \
  RUST_TEST_GATE_TEST_MODE=phase-memoization \
    "$memo_gate" 2>&1
)"
assert_contains "$first_memo_output" "fixture phase executed: one"
assert_contains "$first_memo_output" "fixture phase executed: two"
assert_contains "$first_memo_output" "phases run=2 memoized=0 failed=0"
[ "$(phase_stamp_count "fixture memoized phase one")" -eq 1 ] ||
  fail "first green fixture did not stamp phase one exactly once"
[ "$(phase_stamp_count "fixture memoized phase two")" -eq 1 ] ||
  fail "first green fixture did not stamp phase two exactly once"

unchanged_memo_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$memo_lock" \
  RUST_TEST_GATE_TEST_MODE=phase-memoization \
    "$memo_gate" 2>&1
)"
assert_contains "$unchanged_memo_output" "memoized green (from run"
assert_not_contains "$unchanged_memo_output" "fixture phase executed:"
assert_contains "$unchanged_memo_output" "phases run=0 memoized=2 failed=0"
python3 - "$timings_file" <<'PY' || fail "memoized phases lack skipped timing rows"
import json
from pathlib import Path
import sys

rows = [json.loads(line) for line in Path(sys.argv[1]).read_text().splitlines()]
skipped = {
    row["phase"]
    for row in rows
    if row.get("skipped") is True
    and row["phase"].startswith("fixture memoized phase ")
}
if skipped != {"fixture memoized phase one", "fixture memoized phase two"}:
    raise SystemExit(f"unexpected memoized timing rows: {sorted(skipped)}")
PY
echo "ok: unchanged tree memoizes green phases with visible timing evidence"

# A committed tree mutation changes tree_key. The old stamps must not suppress
# either phase, and each phase must append fresh evidence for the new tree.
printf '%s\n' "committed phase input" >> "$memo_repo/phase-input"
git -C "$memo_repo" add phase-input
git -C "$memo_repo" commit -q -m "change fixture tree"
stale_key_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$memo_lock" \
  RUST_TEST_GATE_TEST_MODE=phase-memoization \
    "$memo_gate" 2>&1
)"
assert_contains "$stale_key_output" "fixture phase executed: one"
assert_contains "$stale_key_output" "fixture phase executed: two"
assert_not_contains "$stale_key_output" "memoized green (from run"
assert_contains "$stale_key_output" "phases run=2 memoized=0 failed=0"
[ "$(phase_stamp_count "fixture memoized phase one")" -eq 2 ] ||
  fail "stale tree_key skipped phase one instead of writing fresh evidence"
[ "$(phase_stamp_count "fixture memoized phase two")" -eq 2 ] ||
  fail "stale tree_key skipped phase two instead of writing fresh evidence"
echo "ok: stale tree_key does not skip after a committed mutation"

# A red phase has no previous row and must not append one, even though the
# repository identity is clean and memoization is otherwise enabled.
set +e
red_phase_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$memo_lock" \
  RUST_TEST_GATE_TEST_MODE=phase-red \
    "$memo_gate" 2>&1
)"
red_phase_status=$?
set -e
[ "$red_phase_status" -ne 0 ] || fail "forced-red memoization fixture unexpectedly passed"
assert_contains "$red_phase_output" "fixture phase forced red"
assert_contains "$red_phase_output" "phases run=1 memoized=0 failed=1"
assert_contains "$red_phase_output" "phase 'fixture forced-red phase' runs next if the tree is unchanged"
[ "$(phase_stamp_count "fixture forced-red phase")" -eq 0 ] ||
  fail "red phase wrote a green phase stamp"
echo "ok: red phase writes no stamp"

# An untracked file makes the primary working tree dirty. Existing matching
# stamps must be ignored, every fixture phase must run, and no new rows may be
# appended until the tree is clean again.
cp "$phase_stamps_file" "$scratch/phase-stamps.before-dirty"
touch "$memo_repo/dirty-marker"
dirty_tree_output="$(
  RUST_TEST_GATE_LOCK_ROOT="$memo_lock" \
  RUST_TEST_GATE_TEST_MODE=phase-memoization \
    "$memo_gate" 2>&1
)"
assert_contains "$dirty_tree_output" "phase memoization: disabled (dirty working tree: prefrontal)"
assert_contains "$dirty_tree_output" "fixture phase executed: one"
assert_contains "$dirty_tree_output" "fixture phase executed: two"
assert_not_contains "$dirty_tree_output" "memoized green (from run"
assert_contains "$dirty_tree_output" "phases run=2 memoized=0 failed=0"
assert_contains "$dirty_tree_output" "next invocation: identity will be recomputed"
cmp -s "$scratch/phase-stamps.before-dirty" "$phase_stamps_file" ||
  fail "dirty-tree gate invocation changed the phase stamp journal"
rm -f "$memo_repo/dirty-marker"
echo "ok: dirty tree disables skips and runs the full fixture gate"

# A red lane must report every failure. A failure cap (--max-fail=N) or
# --fail-fast stops at the Nth failure and hides the rest; the lane's wall-clock
# timeout, not a failure count, is what bounds a red run.
if grep -Eq -- '--max-fail|(^|[[:space:]])--fail-fast' "$gate"; then
  fail "nextest gate caps failures; a red lane must report every failure"
fi
no_fail_fast_count="$(grep -c -- '--no-fail-fast' "$gate")"
[ "$no_fail_fast_count" -ge 3 ] ||
  fail "expected every nextest run path to use --no-fail-fast, found $no_fail_fast_count"
echo "ok: nextest lanes report every failure"

if grep -q -- 'run_package_nextest\|--test-threads' "$gate"; then
  fail "e2e gate still uses per-package phases or CLI-only serialization"
fi
grep -Fq 'run_scaled_bounded_lane "nextest ignored e2e tests" 7' "$gate" ||
  fail "e2e gate does not use the shared bounded lane"
grep -Fq -- '--no-fail-fast --run-ignored all --status-level slow' "$gate" ||
  fail "e2e gate lost its ignored-test semantics"
echo "ok: e2e gate uses one bounded nextest invocation and configured serialization"

python3 - "$repo_base" <<'PY' || fail "consolidated e2e harness inventory is incomplete"
import re
from pathlib import Path
import sys

root = Path(sys.argv[1])
harness = root / "crates/prefrontal-core-module/tests/e2e.rs"
source_dir = root / "crates/prefrontal-core-module/tests/e2e"
declared = sorted(re.findall(r"^mod ([a-z0-9_]+_e2e);$", harness.read_text(), re.MULTILINE))
source_files = sorted(source_dir.glob("*_e2e.rs"))
# Nested e2e files compile through their parent, not as root harness modules.
nested_sources = set()
for source in source_files:
    nested_sources.update(
        Path(path).name
        for path in re.findall(
            r'^\s*#\[path = "([^"]*_e2e\.rs)"\]\s*mod [a-z0-9_]+_e2e;',
            source.read_text(),
            re.MULTILINE,
        )
    )
sources = sorted(path.stem for path in source_files if path.name not in nested_sources)
if len(declared) != 25:
    raise SystemExit(f"expected 25 declared e2e modules, found {len(declared)}")
if declared != sources:
    missing = sorted(set(sources) - set(declared))
    extra = sorted(set(declared) - set(sources))
    raise SystemExit(f"harness/source mismatch: missing={missing}, extra={extra}")
source_text = "\n".join(path.read_text() for path in source_dir.glob("*_e2e.rs"))
test_count = len(re.findall(r"#\[(?:tokio::)?test(?:\([^]]*\))?\]", source_text))
if test_count != 143:
    raise SystemExit(f"expected 143 tests across the e2e sources, found {test_count}")
PY
echo "ok: consolidated e2e harness declares all 25 modules and 143 tests"

python3 - "$timings_file" <<'PY' || fail "timing ledger contains invalid rows"
import json
from pathlib import Path
import sys

rows = [json.loads(line) for line in Path(sys.argv[1]).read_text().splitlines()]
headers = [row for row in rows if row["phase"] == "run-header"]
required_header = {
    "rustc_version",
    "git_head",
    "cargo_lock_differs_from_head_parent",
    "syspolicyd_cpu_pct",
}
if not headers or not required_header.issubset(headers[-1]):
    raise SystemExit("timing ledger lacks a complete run header")
PY
echo "ok: timing ledger is valid JSONL with run identity facts"

echo "rust-test-gate guard fixtures passed"
finished=1
