# runner_head.flush v1

Samples come from `runner_head_flush_using` with the selection tests' stand-in
runner and from the real `agent.details` builder. Each JSON file records the
request, the handler's operator admission context, and its reply. `operator` is
test context, not an app-supplied parameter or attestation. Success replies omit
the transport's `{result: ...}` envelope; refusals preserve their error body.

Send either `{agent_id}` for a single reply or `{agent_ids}` for a batch. A
batch accepts 1–50 distinct, nonblank IDs and returns `{results: [...]}` in
request order. Each entry matches the single-request success reply for that
agent or has `agent_id`, `outcome: "refused"`, `code` and `message`. A refusal
for one agent does not stop the others. A `pending_changed` row also carries the
current `pending_generation`. A non-operator or an invalid request is refused
before any runner call.

Either request may include `when: "now" | "next_view"`. Omitting it
keeps Apply now. `pending_generation` makes the apply conditional on the
generation returned by `runner_head.pending_changes`: the single form takes an
integer, while the batch form maps agent ids to integers. See the
`flush-next-view.json`, `flush-pending-changed.json`,
`flush-batch-pending-changed.json`, and `flush-explicit-now.json` captures in
`../plan-change-view-v1/`.

## Cases

- `changed.json`: flushes an accepted pending plan by sending the current plan
  with `immediately`. The reply records the accepted `generation`, the last
  observed `applied_generation`, and the runner's timing flags.
- `configured-persona.json`: a deferred persona switch has not reached the
  runner yet. Flush composes and sends a new plan with `immediately`.
- `already_pending.json`: repeating Apply now with the same plan and
  policy returns the waiting generation and sends no new plan.
- `already_pending_next_view.json`: repeating Apply on next context reduction
  with the same plan and policy returns the waiting generation and still waits
  for the next view, so it does not apply with the next message.
- `unchanged.json`: a head with no pending changes sends nothing and answers
  `unchanged`.
- `refused-plugin-head.json`: the legacy head fixture has no adopted runner binding and is refused.
- `refused-non-operator.json`: a non-operator is refused before any runner call.
- `batch-mixed.json`: an unbound head is refused, one runner head accepts an
  immediate refresh, and the other has no waiting change.
- `batch-refused-empty.json`: an empty list is refused.
- `batch-refused-over-cap.json`: 51 distinct IDs are refused.
- `batch-refused-duplicate.json`: repeating an ID is refused.
- `batch-refused-both.json`: supplying both `agent_id` and `agent_ids` is refused.
- `details-pending.json`: the real details builder reports one pending change
  since 3 ms. Heads without a runner binding omit both pending-plan fields.
- `pending-tools-and-text.json`: `runner_head.pending_changes` names the added
  and removed model-visible tools and includes a unified line diff of the
  changed system-text item.
- `pending-tools-only.json`: the query names changed tools with no text diff.
- `pending-none.json`: nothing is pending, and all change lists are empty. The reply still reports `applied_generation`, the plan generation last observed as applied.
- `pending-hash-only.json`: the changed item was larger than the 64 KiB text
  retention cap, so it reports `changed` without a diff.

The fixture uses fixed agent IDs and an accepted generation requested at 3 ms.
The runner stub reports the pending plan and accepts the explicit immediate
refresh. The fixture does not run the periodic wait-expiry pass.
The pending query reads only retained plans and text; it makes no provider call.
Each text diff is capped at 16 KiB and carries `truncated: true` when cut.
`SHA256SUMS` covers all JSON files in filename order.

## Regenerate and verify

Run regeneration locally from the worktree root so the test can write samples:

```sh
UPDATE_RUNNER_HEAD_FLUSH_VECTORS=1 cargo nextest run --locked \
  -p prefrontal-core-module --lib \
  -E 'test(/runner_head_flush_vectors_match_real_handlers/)'
```

On a build server, set the variable to an absolute output directory instead of
`1` to write the samples without changing tracked files. Omit the variable to
compare generated samples with the checked-in JSON and verify the checksums.
