#!/bin/sh
# Gated deploy for the supervised module binary `ck-prefrontal`:
# build, sign, check startup at the installed path,
# and restart the replacement, then verify its boot ledger and health.
#
# The personas of long-lived agents come from the installed catalog, not from this repository. Worker
# and helper prompts under `role_base/` go live with the binary.
#
# Usage: script/deploy-module.sh core
#
# DEPLOY_PREBUILT=<binary> places a core binary built earlier, for a
# maintenance window where nothing may compile: the quick gate and the build are
# skipped, and the persona check compares the installed build with the commit
# the prebuilt binary embeds. Everything after the build runs as usual.
# DEPLOY_SKIP_QUICK_GATE=1 builds the checkout without running the quick gate.
# DEPLOY_ACCEPT_UNAPPROVED_FOLDERS=1 accepts refusal on the next start of every
# head and worker printed by the approval check. An unreadable store or registry
# cannot be overridden.
set -eu

BIN_DIR="$HOME/.local/share/cortexkit/bin"
CONN="${SUBC_CONNECTION_FILE:-$HOME/.local/share/cortexkit/run/subc-connection.json}"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

case "${1:-}" in
  core)    NAME="ck-prefrontal";    MODULE="prefrontal" ;;
  routing) echo "REFUSED: routing is deployed from striatum/script/deploy-module.sh" >&2; exit 2 ;;
  *) echo "usage: $0 core" >&2; exit 2 ;;
esac

DATA_DIR="$HOME/.local/share/cortexkit/$MODULE"
DEST="$BIN_DIR/$NAME"

# Prefer the binary's embedded provenance. An explicit baseline is needed for a
# first install; never guess HEAD~1 and miss older changes.
DEPLOYED_SHA="${DEPLOYED_SHA:-}"
DEPLOYED_SHA_EXPLICIT="$DEPLOYED_SHA"
if [ -z "$DEPLOYED_SHA" ] && [ -x "$DEST" ]; then
  DEPLOYED_SHA="$("$DEST" --print-manifest 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin)["manifest"]["provenance"]["build_git_sha"])
except (ValueError, KeyError, TypeError):
    pass
' || true)"
fi
PREBUILT="${DEPLOY_PREBUILT:-}"
# The commit the candidate binary embeds when it was built elsewhere; empty
# when this script builds the checkout.
CANDIDATE_SHA=""
if [ -n "$PREBUILT" ]; then
  [ -f "$PREBUILT" ] && [ -x "$PREBUILT" ] || { echo "REFUSED: DEPLOY_PREBUILT $PREBUILT is not an executable file" >&2; exit 2; }
  CANDIDATE_SHA="$("$PREBUILT" --print-manifest 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin)["manifest"]["provenance"]["build_git_sha"])
except (ValueError, KeyError, TypeError):
    pass
' || true)"
  git -C "$REPO_ROOT" cat-file -e "$CANDIDATE_SHA^{commit}" 2>/dev/null \
    || { echo "REFUSED: $PREBUILT embeds no build commit this checkout knows (got '$CANDIDATE_SHA')" >&2; exit 2; }
  echo "placing prebuilt $NAME built from $CANDIDATE_SHA; quick gate and build skipped" >&2
elif [ "${DEPLOY_SKIP_QUICK_GATE:-0}" = "1" ]; then
  # For internal modules whose targeted tests already passed on this tree.
  echo "quick gate skipped: DEPLOY_SKIP_QUICK_GATE=1" >&2
else
  [ -n "$DEPLOYED_SHA" ] || { echo "Set DEPLOYED_SHA to the installed build commit for the quick gate" >&2; exit 2; }
  (cd "$REPO_ROOT" && bash scripts/quick-gate.sh --from "$DEPLOYED_SHA")
fi

if [ "$MODULE" = "prefrontal" ]; then
  [ -x "$DEST" ] || {
    echo "REFUSED: cannot inspect the installed core binary at $DEST" >&2
    exit 8
  }
  SERVED_MANIFEST="$("$DEST" --print-manifest 2>/dev/null)" \
    || { echo "REFUSED: the installed core binary could not report its build provenance" >&2; exit 8; }
  SERVED_SHA="$(printf '%s' "$SERVED_MANIFEST" | python3 -c '
import json, sys
try:
    value = json.load(sys.stdin)["manifest"]["provenance"]["build_git_sha"]
except (KeyError, TypeError, ValueError):
    value = None
if isinstance(value, str) and len(value) == 40 and all(c in "0123456789abcdefABCDEF" for c in value):
    print(value)
')"
  # A binary built outside this script (a hand-built hotfix) embeds no commit.
  # An operator who names the installed commit explicitly vouches for it.
  if [ -z "$SERVED_SHA" ] && [ -n "${DEPLOYED_SHA_EXPLICIT:-}" ]; then
    SERVED_SHA="$(git -C "$REPO_ROOT" rev-parse --verify "$DEPLOYED_SHA^{commit}" 2>/dev/null || true)"
    [ -n "$SERVED_SHA" ] && echo "installed core binary embeds no build commit; using the operator-named DEPLOYED_SHA $SERVED_SHA" >&2
  fi
  [ -n "$SERVED_SHA" ] || { echo "REFUSED: the installed core binary has no usable embedded build commit (set DEPLOYED_SHA to the installed commit to vouch for it)" >&2; exit 8; }
  git -C "$REPO_ROOT" cat-file -e "$SERVED_SHA^{commit}" 2>/dev/null \
    || { echo "REFUSED: the installed core build commit $SERVED_SHA is unavailable in this checkout" >&2; exit 8; }

  # Compare the installed binary's embedded commit with the candidate files
  # in the checkout. Include local tracked edits and untracked templates too:
  # cargo builds the checkout, not only the commit named by HEAD.
  # A prebuilt binary is compared by the commit it embeds instead.
  changed_persona_paths() {
    if [ -n "$CANDIDATE_SHA" ]; then
      git -C "$REPO_ROOT" diff --name-only "$SERVED_SHA" "$CANDIDATE_SHA" -- "$@"
    else
      git -C "$REPO_ROOT" diff --name-only "$SERVED_SHA" -- "$@"
      git -C "$REPO_ROOT" ls-files --others --exclude-standard -- "$@"
    fi | LC_ALL=C sort -u
  }
  CHANGED_ROLE_BASES="$(changed_persona_paths crates/prefrontal-core-module/role_base/ | cut -d/ -f4 | LC_ALL=C sort -u)"
  if [ -n "$CHANGED_ROLE_BASES" ]; then
    printf 'role prompts that go live with this deploy: %s\n' "$(printf '%s' "$CHANGED_ROLE_BASES" | tr '\n' ' ')" >&2
  fi
fi

# Build here, always. Copying whatever target/release holds can ship a stale
# binary: the inode check verifies deploy MECHANICS (running
# image == disk file) and is honest about a stale file, so freshness must be
# produced, not checked. cargo is incremental; an up-to-date build costs
# seconds and a missing rebuild costs a dark feature wearing a verified inode.
#
# The build itself reports where it wrote the binary, and that report is the
# only source we install from. A hardcoded target/release is a guess about the
# layout that CARGO_TARGET_DIR, a `[build] target-dir` in any cargo config, or a
# --target triple all invalidate; with an old binary sitting in the default
# directory, the guess installs THOSE bytes and every gate below (inode, boot,
# health) passes on them, printing verified for a deploy that shipped nothing.
BUILD_LOG="$(mktemp "${TMPDIR:-/tmp}/deploy-module-build.XXXXXX")"
finished=0
cleanup() {
  status=$?
  if [ "$status" -eq 0 ] && [ "$finished" -ne 1 ]; then
    status=1
  fi
  rm -f "$BUILD_LOG"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [ -n "$PREBUILT" ]; then
  SRC="$PREBUILT"
else
PKG="prefrontal-core-module"
(
  cd "$REPO_ROOT"
  # Deployment attests this checkout, not any caller-supplied build environment.
  CK_BUILD_GIT_SHA="$(git rev-parse HEAD)"
  TRACKED_STATUS="$(git status --porcelain --untracked-files=no)"
  if [ -n "$TRACKED_STATUS" ]; then
    CK_BUILD_GIT_DIRTY=true
  else
    CK_BUILD_GIT_DIRTY=false
  fi
  export CK_BUILD_GIT_SHA CK_BUILD_GIT_DIRTY
  cargo build --release -p "$PKG" --message-format=json-render-diagnostics
) > "$BUILD_LOG"
SRC="$(DEPLOY_BIN_NAME="$NAME" python3 - "$BUILD_LOG" <<'PY'
import json, os, sys

wanted = os.environ["DEPLOY_BIN_NAME"]
found = ""
with open(sys.argv[1]) as handle:
    for line in handle:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if record.get("reason") != "compiler-artifact":
            continue
        executable = record.get("executable") or ""
        if executable and os.path.basename(executable) == wanted:
            found = executable
print(found)
PY
)"
[ -n "$SRC" ] || { echo "cargo reported no executable named $NAME in its build output (build failed?)" >&2; exit 1; }
fi
[ -f "$SRC" ] || { echo "cargo named $SRC but nothing is there (build failed?)" >&2; exit 1; }

# No broca in-flight gate: a prefrontal restart does not cut a broca run.
# A client can stop mid-generation while the run completes and is billed;
# serve.rs route_closed cancels only the subscriber stream. On this side the
# sent attempt re-attaches by its deterministic session id on the next drive
# pass. The legs the old gate guarded against were cut by BROCA's own restarts
# and by our deadlines, neither of which a prefrontal deploy touches.
#
# What a core restart DOES cut is a tool call in flight on a core route from
# an OpenCode or Pi worker: the supervisor forces teardown when the drain does
# not quiesce, the call fails `module endpoint ... is reloading`, and that
# worker terminalizes as session_error before any revival arm reads it. Broca
# workers are not counted because their runs survive the core restart; only
# tool calls on core routes have this failure mode.
# Every seat shares this one store, so the count is fleet-wide. Wait for it to
# reach zero; DEPLOY_FORCE=1 deploys anyway and prints the count it cuts into.
if [ "$MODULE" = "prefrontal" ] && [ "${DEPLOY_NO_RESTART:-0}" != "1" ]; then
  STORE="$DATA_DIR/store.db"
  WORKER_QUERY="select count(*) from manager_task where task_state in ('running','starting') and coalesce(substrate,'') != 'broca'"
  waited=0
  while :; do
    WORKER_QUERY_SIGNAL=0
    trap 'WORKER_QUERY_SIGNAL=130' INT
    trap 'WORKER_QUERY_SIGNAL=143' TERM
    if LIVE_WORKERS="$(sqlite3 -readonly "$STORE" "$WORKER_QUERY" 2>&1)"; then
      WORKER_QUERY_FAILED=0
    else
      WORKER_QUERY_FAILED=1
    fi
    trap 'exit 130' INT
    trap 'exit 143' TERM
    if [ "$WORKER_QUERY_SIGNAL" -ne 0 ]; then
      exit "$WORKER_QUERY_SIGNAL"
    fi
    if [ "$WORKER_QUERY_FAILED" -ne 0 ]; then
      echo "REFUSED: could not read running worker count from $STORE: $LIVE_WORKERS" >&2
      exit 5
    fi
    if [ "$LIVE_WORKERS" = "0" ]; then break; fi
    if [ "${DEPLOY_FORCE:-0}" = "1" ]; then
      echo "DEPLOY_FORCE=1: restarting core with $LIVE_WORKERS fleet worker(s) running; their in-flight core calls will fail as reloading" >&2
      break
    fi
    if [ "$waited" -ge 1800 ]; then
      echo "REFUSED: $LIVE_WORKERS fleet worker(s) still running after 30 min; a core restart cuts their in-flight tool calls. Set DEPLOY_FORCE=1 to deploy anyway." >&2
      exit 5
    fi
    if [ "$waited" -eq 0 ]; then
      echo "waiting for $LIVE_WORKERS fleet worker(s) to finish before restarting core (DEPLOY_FORCE=1 overrides)" >&2
    fi
    sleep 30
    waited=$((waited + 30))
  done
fi
# Validate after draining, immediately before replacing the serving binary.
# A rename refusal or schema error must not consume supervisor retries.
if ! "$SRC" --check-config; then
  echo "REFUSED: $NAME rejected the live configuration; installed binary and supervisor left unchanged" >&2
  exit 9
fi

CK="$HOME/.local/share/cortexkit/bin/ck"
if [ "${DEPLOY_NO_RESTART:-0}" != "1" ]; then
  # The supervisor status reports a spawn generation, not a process PID. Capture
  # that value before placement so the later PID lookup is only trusted after a
  # genuinely newer process generation has been observed.
  supervisor_generation() {
    "$CK" --subc "$CONN" module status "$MODULE" --json 2>/dev/null | python3 -c '
import json, sys
try:
    module = json.load(sys.stdin)["module"]
    generation = module["spawn_generation"]
except (AttributeError, KeyError, TypeError, ValueError):
    sys.exit(1)
if isinstance(generation, int) and not isinstance(generation, bool) and generation >= 0:
    print(generation)
else:
    sys.exit(1)
'
  }
  OLD_GENERATION="$(supervisor_generation)" || {
    echo "REFUSED: supervisor did not report the current $MODULE spawn generation" >&2
    exit 10
  }
fi

# Check the live fleet before placement, including placement without a restart.
if bun "$REPO_ROOT/script/check-folder-approval.ts" "$DATA_DIR/store.db" "$CONN"; then
  :
else
  approval_status=$?
  if [ "$approval_status" -ne 10 ] || [ "${DEPLOY_ACCEPT_UNAPPROVED_FOLDERS:-0}" != "1" ]; then
    exit "$approval_status"
  fi
  echo "DEPLOY_ACCEPT_UNAPPROVED_FOLDERS=1: placing anyway. Each agent listed above is refused on its next start until its folder is approved." >&2
fi

# Keep the binary being replaced, so a rollback never needs a rebuild. Its
# folder names the commit it embeds, when known.
if [ -f "$DEST" ]; then
  ROLLBACK_DIR="$HOME/.local/share/cortexkit/staging/prefrontal-rollback-${DEPLOYED_SHA:-unknown}-$(date -u +%Y%m%dT%H%M%SZ)"
  mkdir -p "$ROLLBACK_DIR"
  # A release places a link that leads into CortexKit.app. The signature covers the
  # whole app and is broken on a copy of the program alone, which macOS can then kill.
  # So the whole app is kept.
  REPLACED="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$DEST")"
  case "$REPLACED" in
    *.app/Contents/MacOS/"$NAME")
      REPLACED_APP="${REPLACED%/Contents/MacOS/"$NAME"}"
      cp -Rp "$REPLACED_APP" "$ROLLBACK_DIR/"
      KEPT="$(basename "$REPLACED_APP")/Contents/MacOS/$NAME"
      ;;
    *)
      cp -p "$DEST" "$ROLLBACK_DIR/$NAME"
      KEPT="$NAME"
      ;;
  esac
  (cd "$ROLLBACK_DIR" && shasum -a 256 "$KEPT" > "$NAME.sha256")
  echo "kept the replaced binary for rollback: $ROLLBACK_DIR/$KEPT"
fi

# The signing gate restores the previous file on refusal before any restart.
sh "$REPO_ROOT/script/module-signing.sh" place "$SRC" "${1}" "$DEST"
# This exec is the final production placement, not a staged smoke copy: DEST
# is already in ~/.local/share/cortexkit/bin, so its ck-* name is intentional.
"$DEST" --version >/dev/null 2>&1 || true   # Gatekeeper warm-exec
# DEPLOY_NO_RESTART=1 places the signed, warm-exec'd binary for the next daemon
# start (a planned machine reboot) and leaves the running process alone. Nothing
# below applies: there is no new process yet to verify, and the running-worker
# wait above is skipped because nothing is cut. Verify the boot after the restart
# by hand: running inode == disk inode, module ready, boot-strikes ledger clean,
# health ok.
if [ "${DEPLOY_NO_RESTART:-0}" = "1" ]; then
  echo "placed $NAME without restart: disk inode $(stat -f '%i' "$DEST"); verify inode, boot ledger and health after the next start"
  finished=1
  exit 0
fi
# Absolute path: the operator PATH carries this bin dir, but cron/mason/bash
# tool shells do not, and a missing probe here leaves the module running the
# OLD inode with the NEW file on disk - the exact state the inode check exists
# to catch.
SUBC_PROBE="$HOME/.local/share/cortexkit/bin/subc-probe"
"$SUBC_PROBE" --subc "$CONN" --supervisor-restart "$MODULE" >/dev/null

DISK_INODE="$(stat -f '%i' "$DEST")"
PID=""
RUNNING_INODE=none
GENERATION_ADVANCED=0
MULTIPLE_PROCESSES=0
for _ in $(seq 1 12); do
  CURRENT_GENERATION="$(supervisor_generation || true)"
  if [ -n "$CURRENT_GENERATION" ] && [ "$CURRENT_GENERATION" -gt "$OLD_GENERATION" ]; then
    GENERATION_ADVANCED=1
    # Count only processes whose executable is the module binary. pgrep -f alone
    # also matches any shell whose command line merely mentions the path, so
    # restrict the match to the executable name before accepting a process.
    PIDS="$(pgrep -f "bin/$NAME" | while read -r candidate; do
      case "$(ps -o comm= -p "$candidate" 2>/dev/null)" in (*/bin/"$NAME") echo "$candidate" ;; esac
    done || true)"
    PID_COUNT="$(printf '%s\n' "$PIDS" | awk 'NF { count++ } END { print count+0 }')"
    # The old process can still be draining for a few seconds after the new one
    # spawns, so two matches are expected briefly. Keep polling; only fail if
    # more than one process still matches when the wait runs out.
    MULTIPLE_PROCESSES=0
    if [ "$PID_COUNT" -gt 1 ]; then
      MULTIPLE_PROCESSES=1
    elif [ "$PID_COUNT" -eq 1 ]; then
      PID="$PIDS"
      RUNNING_INODE="$(lsof -p "$PID" 2>/dev/null | awk -v n="$NAME" '$4=="txt" && index($0,n){print $NF; exit}' | xargs stat -f '%i' 2>/dev/null || echo none)"
      [ "$RUNNING_INODE" = "$DISK_INODE" ] && break
    fi
  fi
  sleep 5
done
[ "$GENERATION_ADVANCED" = "1" ] || { echo "VERIFY FAILED: supervisor spawn generation did not advance after restarting $NAME" >&2; exit 4; }
[ "$MULTIPLE_PROCESSES" = "0" ] || { echo "VERIFY FAILED: multiple processes still match the restarted $NAME binary path after 60 s" >&2; exit 4; }
[ -n "$PID" ] || { echo "VERIFY FAILED: supervisor reported a new $NAME spawn, but no unique process matched its binary path" >&2; exit 4; }
if [ "$RUNNING_INODE" != "$DISK_INODE" ]; then
  echo "VERIFY FAILED: running inode $RUNNING_INODE != disk $DISK_INODE" >&2
  exit 4
fi

# The module registers before it runs its store steps, and its health reads ok
# meanwhile, so health alone can pass a start that is still running. Wait up to
# two minutes until the module has told the daemon that it can serve; the ledger
# and the health read below then describe a finished start. A start with a
# tripped breaker becomes ready too.
READY=unknown
for _ in $(seq 1 24); do
  READY="$("$CK" --subc "$CONN" module status "$MODULE" --json 2>/dev/null \
    | python3 -c 'import json,sys; print(str(json.load(sys.stdin)["catalog"]["ready"]).lower())' 2>/dev/null || echo unknown)"
  [ "$READY" = "true" ] && break
  sleep 5
done

# The inode proves the new file is the one executing; it says nothing about
# whether it BOOTED. A module can trip its boot breaker and serve reads only
# while this script has printed "verified". Two boot facts close that gap: the
# breaker ledger the module writes beside its store, and the health the
# supervisor reports.
LEDGER="$DATA_DIR/boot-strikes.json"
if [ -f "$LEDGER" ]; then
  TRIPPED="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d.get("breaker_tripped_at_ms") is not None)' "$LEDGER" 2>/dev/null || echo unknown)"
  if [ "$TRIPPED" != "False" ]; then
    echo "VERIFY FAILED: $MODULE boot breaker ledger is tripped (or unreadable: $TRIPPED); the module is serving reads only. Ledger:" >&2
    cat "$LEDGER" >&2; echo >&2
    exit 5
  fi
fi
if [ "$READY" != "true" ]; then
  echo "VERIFY FAILED: supervisor reports $MODULE ready=$READY after restart (detail in ~/.local/share/cortexkit/run/subc.log)" >&2
  exit 5
fi
# The supervisor probes health on its own cadence; right after a restart the row
# reads "unknown" until the first probe lands. Wait for a real reading (up to a
# minute) before judging it.
HEALTH=unknown
for _ in $(seq 1 12); do
  HEALTH="$("$CK" --subc "$CONN" module list --json 2>/dev/null \
    | python3 -c 'import json,sys; m=[x for x in json.load(sys.stdin).get("modules",[]) if x.get("module_id")==sys.argv[1]]; print(m[0].get("health","absent") if m else "absent")' "$MODULE" 2>/dev/null || echo unknown)"
  [ "$HEALTH" != "unknown" ] && break
  sleep 5
done
if [ "$HEALTH" != "ok" ]; then
  echo "VERIFY FAILED: supervisor reports $MODULE health=$HEALTH after restart (detail in ~/.local/share/cortexkit/run/subc.log)" >&2
  exit 5
fi
echo "deployed $NAME: inode $DISK_INODE verified, boot clean, health ok"

# Every source change re-hashes the workspace's test binaries and cargo never
# collects the old ones, so target/debug/deps can fill a disk. A deploy is the one
# moment we know the tree just built, so the stale workspace artifacts (older
# than six hours, never third-party rlibs) are pruned here. Cargo rebuilds any
# of them it still needs on the next test run. Workers build in their own
# target dirs, so their cargo processes are no reason to skip; a binary this
# tree is still executing stays open after unlink.
# The target dir is the one the build above reported, never an assumed layout.
DEPS_DIR="$(dirname "$(dirname "$SRC")")/debug/deps"
if [ -d "$DEPS_DIR" ]; then
  PRUNED=$(find "$DEPS_DIR" -maxdepth 1 \( -name 'prefrontal*' -o -name 'ck_*' -o -name 'cortexkit*' \) -mmin +360 -print -exec rm -rf {} + 2>/dev/null | wc -l | tr -d ' ')
  echo "pruned $PRUNED stale workspace artifacts under target/debug/deps"
fi
finished=1
