# work.status v1

`work.status` reads the open work one agent owns, for its own flow and head.
A flow wakes its owner only when a worker needs it; this op lets a flow read
its owner's standalone items and campaign slices without reading any other
agent's work. A head calls it directly for its own agent through the same code.

## Request

`{limit?}` (all fields optional; `limit` is an integer from 1 to 50). Owner,
agent id or session fields in params are accepted and ignored: identity comes
only from the daemon-stamped scope, so a forged owner param can never move the
read. A flow scope resolves its owner from core's own `flow_scope` row for the
stamped `flow_id` and `flow_version`. A head route resolves its own agent from
its live head scope. Everyone else is refused.

- A workspace or global flow (no agent in its `flow_scope` row) is refused
  with `flow_owner_not_an_agent`. Basal treats that code as final, the same
  way it treats `flow_scope_not_supported`: it hands the refusal to the script
  unchanged and never retries it.
- The op is a `query` in core's catalog, the same as `diagnostics.findings`,
  so Basal retries it as a read after a lost reply.

## Reply

`{generated_at_ms, items, truncated}` with at most 50 items, newest activity
first. `generated_at_ms` is core's clock, so flows may measure ages against it.
Each item carries only execution facts, never transcript, prompt, brief, file
content, diff or tool output:

- `work_id`, `title`, `kind` (`standalone` or `slice`, with `campaign_id` for
  slices);
- `state`, one of `running`, `waiting_on_ask`, `idle`, `paused`, `queued`,
  `delivered_unsettled`, `ended`, derived from the item's latest execution
  with the same predicates `work show` and the idle-mason watchdog use. A live
  execution reads `running`, `waiting_on_ask`, `idle`, `paused` or `queued`;
  `running` is reported only while that execution is still running. An
  execution that ended with a result from its run, whatever its outcome,
  reads `delivered_unsettled`. One that ended without producing a result
  (cancelled, errored, interrupted, or completed without a declaration)
  reads `ended`;
- `started_at_ms` (first start across revivals), `last_commit_at_ms`,
  `last_activity_ms` (last tool call or message), `idle_since_ms`;
- `pending_ask_id` and `pending_ask_age_ms` when the worker has its own open
  ask;
- `delivered_at_ms` for an unsettled delivery;
- `ended_reason` (the execution's recorded terminal cause, such as
  `cancelled`, `session_error` or `launch_unbound_timeout`, else its terminal
  state) and `ended_at_ms` for an `ended` item.

The query is indexed per owner: `manager_task_work_status_owner_idx` for the
owned-task arm and `work_items_work_status_owner_idx` for the created-by arm
(see `migrations/367_work_status_owner_index.sql`); the plan for
`work_status_candidates` uses both, so the read is proportional to the owner's
rows, not to the ledger.

## Files

- `reply.json`: a sample reply with one standalone running item, one slice
  with an unsettled delivery and one standalone item whose only execution was
  cancelled, as `work_status::reply` returns it for the
  `work_status_test_seed_vector` fixture.
- `SHA256SUMS`: hashes of every JSON file above (UTF-8, trailing newline).

The `work_status` vector test seeds that fixture, checks the live reply equals
the sample member for member (key order in the file is for reading), and
checks the file's bytes against `SHA256SUMS`. After changing the sample,
recompute its hash with `shasum -a 256 reply.json > SHA256SUMS`.
