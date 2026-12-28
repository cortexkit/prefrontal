# runner_head.set_model v1

Samples come from `runner_head_set_model_using` with the selection tests' stand-in runner and from the `agent.details` serving builder.
Each JSON file records `request`, the handler's `operator` context, and `reply`.
`operator` is test context, not a request parameter or an app-supplied attestation.
Success replies are handler results; the transport's `{result: ...}` envelope is not included.
Refusals retain the handler's `code`, `message`, and optional `detail`.
A message says that the Fonso keeps its current model only when the change definitely wasn't accepted.
After a lost or unreadable reply it says that this isn't known yet; no sample covers that case.
The runner accepts `anthropic / claude-opus-5-5` with `standard` or `fast` tier.
The initial binding selects `anthropic / claude-sonnet-4-6` with the default `standard` tier.

## Cases

- `changed.json`: changes the model and tier to Opus, variant medium, tier fast; the runner accepts one immediate refresh. `refresh` carries only `generation`, `outcome`, `policy` and `applies_from_next_run`.
- `unchanged.json`: repeats the accepted selection; `changed` is false and `refresh` is null.
- `next-step.json`: the choice counts from the next request to the model, inside the running turn.
- `next-run.json`: the person chose "after this turn", so the request carries no `model_basis`.
- `next-run-because-old-basis.json`: the runner accepts the model for the next run because the costs shown are out of date.
- `unsupported.json`: the session does not support a change during a run, so the model counts from the next run.
- `costs.json`: the runner gives the costs and a `basis` to send back with `next_step`.
- `costs-unsupported.json`: the runner does not support the choice. `ask` is false, both lists are empty, and `current` is the model that the chat uses.
- `refused-operator-required.json`: a non-operator receives `operator_required`.
- `refused-invalid-shape.json`: an extra model field receives `invalid_params`.
- `refused-blank-field.json`: a blank provider receives `invalid_params`.
- `refused-bad-tier.json`: tier turbo receives `invalid_params`.
- `refused-not-runner-head.json`: a legacy OpenCode head without a runner binding receives `runner_head_not_runner_head`.
- `refused-scope-mismatch.json`: the binding's stale native session receives `runner_head_scope_mismatch`.
- `refused-head-selection-unadvertised.json`: a runner without `head_selection` receives `runner_head_head_selection_unadvertised`.
- `refused-session-change-unadvertised.json`: a runner without `session_change` receives `runner_head_session_change_unadvertised`.
- `refused-unsupported-model.json`: the runner refuses with detail `plan.model / unsupported_model`. The message: "The program that this Fonso runs in can't use this model, so the Fonso keeps its current one."
- `refused-unsupported-tier.json`: the runner refuses with detail `plan.model.service_tier / unsupported_tier`. The message: "The program that this Fonso runs in can't use this model at this service tier, so the Fonso keeps its current model and tier."
- `details-runner-head.json`: read-back includes `runnerHeadModel` at tier fast, `runnerModule: thalamus-harness`, and `runnerHarness` (the harness on that runner, which the model picker passes to `route.head_choices`). The model change isn't reported as pending.
- `details-pending-non-model.json`: a system-text change waits for a rebuild; `appliedRunnerHeadModel` equals `runnerHeadModel`, including the variant and fast tier.
- `details-pending-model.json`: a model pick has been accepted but not applied, and the previous plan contains a model selection. Read-back names the new selection in `runnerHeadModel` and reports no pending plan.
- `details-plugin-head.json`: the legacy OpenCode head has none of `runnerHeadModel`, `runnerModule` or `runnerHarness`.

`appliedRunnerHeadModel` is omitted when nothing is pending, when the next plan
changes the model, when the applied plan has no model, and for heads without a runner binding.
It is never null.

## Capture and comparison

Fixture IDs and stored records are fixed before the handlers run. After model
selection, the pending request's stored timestamp is set to 3 ms before the
details handler runs, so its pending clock is deterministic.
No reply field is normalized; unexpected field or byte changes fail verification.
`SHA256SUMS` covers the JSON files in filename order.

## Reproduce

Run from the repository root:

```sh
UPDATE_RUNNER_HEAD_SET_MODEL_VECTORS=1 cargo nextest run --locked \
  -p prefrontal-runtime-tests --test others \
  -E 'test(/runner_head_set_model_vectors_match_real_handlers/)'
```

Omit `UPDATE_RUNNER_HEAD_SET_MODEL_VECTORS` to regenerate in memory and compare the files and `SHA256SUMS` byte-for-byte.

The generator does not rewrite unchanged files.
