#!/bin/bash
exec /usr/bin/python3 - "$@" <<'PY'
"""Build the harness inputs.
Keep input ordering stable.
"""
# Preserve the original argument order.
args = []  # The empty list is valid for a dry run.
PY
