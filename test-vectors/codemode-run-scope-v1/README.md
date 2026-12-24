# Codemode run-scope v1

Producer: **prefrontal-core**. Consumer: **Basal**, the codemode run executor.

These are successful `codemode.run_scope.open` reply bodies captured from
core's handler. The first two use an invoking runner head and a synthetic
fleet. Their run-level `preset` names the `"head"` catalog preset for `aft`.

- `open-reply.json`: `remote_tools.enabled` is off. The reply is byte-for-byte the
  one recorded before `tool_routes` existed, with no `tool_routes` member.
- `open-reply-remote-tools.json`: the setting is on and the fleet contains one
  other computer, `Fixture Desktop`. `tool_routes` maps each provider in the
  run catalog that the fleet shares to the same route values a head plan
  would use. As in `cortexkit-role-llm-runner` 0.10.4 §9.25, the optional
  `machine` argument selects a computer by name; omitting it keeps the call
  local. For `aft`, `Fixture Desktop` selects
  `fed:00000000000000000000000000000001:aft`. Basal applies this argument only
  to tools whose provider catalog marks them `remote: true`; the presence of a
  provider route does not mark its tools.
- `open-reply-broca-unavailable.json`: the head still gets `board` after Broca's
  catalog preflight exhausts its route admission retry budget.
- `open-reply-worker-basal-restarting.json`: the worker still gets `read` while
  the daemon catalog reports Basal is restarting. Core skips opening a catalog
  route to Basal in that state.

`omitted_providers` is optional and appears only on a first open that admits
some tools but leaves out unavailable providers. Each entry has `module`,
`code`, and `message`. It adds diagnostics, not routes. Reopening the same run
ID returns its frozen catalog without the diagnostics; a new run ID discovers
providers again.

These samples leave out three optional members: `tool_catalogs`, described and
sampled in [`codemode-run-scope-catalogs-v1`](../codemode-run-scope-catalogs-v1/README.md),
and `step_hooks` and `omitted_tools`, in
[`codemode-run-scope-step-hooks-v1`](../codemode-run-scope-step-hooks-v1/README.md).
Everything else in a reply that has them is as shown here.

Run `shasum -a 256 -c SHA256SUMS` from this directory to check the exact UTF-8
bytes, including the final newlines. `open-reply.sha256` holds the digest of
`open-reply.json`, kept from before `tool_routes` existed.

To capture replies from the handler into a staging directory, run from the
repository root:

```sh
CODEMODE_RUN_SCOPE_CAPTURE_DIR="$PWD/codemode-run-scope-capture" \
  cargo nextest run --locked -p prefrontal-base --lib \
  -E 'test(/runner_head_open_matches_plan_routes_and_pinned_vectors|run_scope_open_keeps_board_when_broca_preflight_exhausts_admission_retries|worker_run_scope_open_leaves_out_a_restarting_provider_unless_none_remain/)'
(cd codemode-run-scope-capture && shasum -a 256 open-reply.json open-reply-remote-tools.json \
  open-reply-broca-unavailable.json open-reply-worker-basal-restarting.json > SHA256SUMS)
```
