#!/usr/bin/env bash
# The deploy gate deliberately excludes the exhaustive post-deploy suites.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ "${1:-}" != --from ] || [ "$#" -ne 2 ]; then
  echo "usage: bash scripts/quick-gate.sh --from DEPLOYED_COMMIT" >&2
  exit 2
fi
export QUICK_GATE_FROM="$2"
# Cheap repository checks run here, in the checkout being deployed, before the
# gate below starts anything on the build servers, so a failure stops the deploy
# before any time goes into the remote unit suites.
(cd "$root" && python3 scripts/quick-gate.py --local-checks)
# A post-deploy full gate must not hold up the next deployment or move a
# checkout that the quick gate is using. Each gate keeps its own warm workspace.
export RUST_TEST_GATE_LOCK_ROOT="${QUICK_GATE_LOCK_ROOT:-$root/target/quick-gate}"
export GATE_REMOTE_CHECKOUT_ROOT="${QUICK_GATE_CHECKOUT_ROOT:-${XDG_CACHE_HOME:-$HOME/.cache}/prefrontal/quick-gate-checkout}"
exec bash "$root/scripts/rust-test-gate.sh"
