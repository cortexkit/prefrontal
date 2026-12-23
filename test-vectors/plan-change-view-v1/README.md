# Desktop plan change samples, v1.2

Each JSON file contains a `request` and ordered `replies` from Prefrontal's real
handlers. Unary success replies are result payloads; a refusal is an error
body. The watch starts with a `resync`, followed by a `changes` patch with
`plan: null`. A full row omits `plan` after application.

- `fleet-status.json` and `fleet-status-watch.json` record a pending tool addition
  (`plan.internal_only: false`).
  `fleet-status-internal-only.json` and `fleet-status-watch-internal-only.json`
  record a pending cache policy change (`plan.internal_only: true`).
  `fleet-status-notice-templates.json` and `fleet-status-watch-notice-templates.json`
  record a pending notice-template change (`plan.internal_only: false`, because
  the model reads the notices). Each watch removes the plan on apply.
  `fleet-status-model-change.json` and
  `fleet-status-watch-model-change.json` record a head whose waiting plan changes
  the model: its row has no `plan`, because a model change applies at the head's
  next message.
  `fleet-status-watch-inherited-explicit.json` and
  `fleet-status-watch-inherited-automatic.json` start with an immediate plan
  at generation 189 and clear it after it applies.
  Fleet reads and watches report `pending_generation` and `apply_mode`
  on the `plan` object, matching `runner_head.pending_changes`.
- `pending-*.json` records a hidden model change, changed schema, templates-only,
  facts-only, and empty cases. `model_before` / `model_after` are runner model selections.
  A pending reply reports `notice_templates_changed` when notice templates differ
  and `other_plan_details_changed` when no known category explains the change. It
  names the module on each changed tool and system-text item. `tool_modules`
  attributes the names in `tools_added` and `tools_removed`. Every pending
  reply, including the `pending: false` cases, reports `applied_generation`,
  the plan generation last observed as applied. The `pending-inherited-*.json`
  replies show generation 176 applied and generation 189 waiting, with either
  an Apply now request or an automatic immediate request carried forward.
- `flush-*.json` records an idle runner, an active run, a head whose last refresh
  was refused because the runner could not fetch under its scope, no pending
  change, and an unknown agent. `generation` identifies the accepted
  flush. `applied_generation` is the plan last observed as applied; the runner
  may still be waiting for the next run to apply the accepted flush.
- `flush-pending-changed.json` records a single-agent conditional apply whose
  shown generation was replaced. Its error has code `pending_changed` and the
  current waiting generation in `detail.pending_generation`.
  `flush-batch-pending-changed.json` records the same refusal as one batch row,
  with `pending_generation` directly on that row, while the other agent's matching
  plan applies. If no plan waits now, the current generation is null.

`pending_generation` conditionally applies only the plan generation returned as
`generation` by `runner_head.pending_changes`. The single-agent form takes an
integer; the batch form takes an object mapping agent ids in that batch to
integers. Omitting it, or omitting one agent from the batch map, preserves the
unconditional behavior. When the waiting plan's generation differs, nothing is
applied: the single-agent form refuses `pending_changed` with
`detail.pending_generation` (the current one, or `null` when nothing waits),
and a batch row carries the same code and `pending_generation` while the other
agents proceed.

A visible pending plan reports `applies: "next_run"` when the runner's waiting
policy is `immediately`, and `applies: "rebuild"` otherwise.

The additive `apply_mode` reports `free_points` (wait for a step that
already discards cached history), `next_view`,
`next_run` (automatic immediate application, including fallback from `next_view`),
or `now` (Apply now, including a successor that inherits that urgency).
`next_view_at_ms` reports the
configured wait deadline and is absent with `plans.apply_at_next_view: false`. `flush-next-view.json`
shows a single-agent `when: "next_view"` request guarded by `pending_generation`,
and `pending-next-view.json` shows its effect on the pending reply.
`flush-explicit-now.json` is equivalent to leaving `when` out, as in
`flush-running.json`.
`pending-after-idle-apply-now.json` reads back an accepted but
not yet applied idle plan with `apply_mode: "now"` and both generations.

`next_view_supported` reports whether the runner declares `on_next_view`
for every surface the waiting plan touches. `flush-next-view-unsupported.json`
records an explicit `when: "next_view"` refusal after a live session baseline
shows the runner does not support `on_next_view`. `flush-batch-next-view-unsupported.json`
records the same refusal in one batch row while another head has nothing waiting.
An explicit request never falls back to the next run when `on_next_view` is unsupported;
the plan stays waiting, and a refusal after the runner rejects the request has
`detail.runner_asked: true`. Automatic application at the wait deadline can still
fall back to the next run. If a plan is already immediate or needs to be immediate
for another reason, the explicit next-view reply reports `applies_from_next_run`
and `urgency_cause` instead.

The recorder uses fixed test ids and times, normalizes fleet cursors and the
snapshot token, and substitutes a runner port for the external runner. It does
not normalize plan or flush fields.

Regenerate from the worktree root:

```sh
RECORD_PLAN_CHANGE_VIEW_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/plan_change_(view|fleet_watch|inherited_(explicit|automatic))_vectors_match_real_handlers$/)'
(cd test-vectors/plan-change-view-v1 && shasum -a 256 *.json README.md > SHA256SUMS)
```

The fleet recorder also updates the `response.pending-plan-*.json` files in
`../fleet-status-v1/`. Update their SHA-256 entries in that set's manifest. On a
remote build host, set `PLAN_CHANGE_VIEW_VECTOR_OUTPUT` to an untracked output
directory for the plan-change view recorder and `PLAN_CHANGE_FLEET_VECTOR_OUTPUT`
for the fleet recorder, instead of setting `RECORD_PLAN_CHANGE_VIEW_SAMPLES`.
Copy the generated files to the corresponding `test-vectors/` directories
before updating the manifests. The fleet recorder writes a subdirectory for
each set; the plan-change view recorder writes its files directly to its output
directory.

Omit the environment variable to verify fresh captures against the pinned
files. Verify the manifest with `shasum -a 256 -c SHA256SUMS` from this directory.
