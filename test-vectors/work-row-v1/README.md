# `work.row` v1

`work.row` takes `{ "id": "…" }`: a work item (`wi_…`), a background execution
(`bg_…`), a sidekick request (`sk_…`), or an Athena consult id (`ct_…`). An
execution id resolves to its owning work row, even for a previous attempt. The
lookup does not depend on the `agent.details` page the app has loaded.

`reply.result` is one [`agent.details` work row](../agent-details-v1/README.md),
not a list or page. Its `id` is the row's id, which can differ from the requested
id. `ownerAgentId` names the agent that delegated the work, for links opened
outside a chat: a worker task or head-launched item names the launching head
(the task launcher record); a campaign slice names the campaign's owner; a
sidekick request names the agent that launched it; an Athena consult names the
agent that started it. A module or operator launch with no agent omits the
field. Listed `agent.details` rows omit `ownerAgentId`.
`executions[].executionId` is the stored background task id, or `null` for
sessions such as sidekick lanes and Athena attempts without a background task.
`rawSession` is the runner's session id; it is not an execution id. Use the
returned `runner`, `harness`, `session`, and `runIds` to find the window or run.

A worker's executions are listed oldest first, so the last one is its newest attempt. Each
execution has a chat of its own: a `session` stands in at most one entry. `session` is the
name that `work.session` and the chat list use; `rawSession` is only the runner's own.

Sidekick executions include `task` when known: the 1-based position in the
original task list. A retry of that task carries the same position. Other
executions and older sidekick sessions without a position omit `task`. Sidekick
labels collapse whitespace and are at most 300 characters; longer labels retain
the first 299 characters followed by `…`.
When a sidekick task's route is known, `executions[].route` carries its
`provider`, `model`, and optional `variant`, including when the chat is not
available. A retry can carry a different route from the original attempt.

An execution includes `released: true` once prefrontal has recorded that the
runner accepted release or reported the session absent. Acceptance can precede
deletion when a run still holds the session. A kept session or a release request
still waiting to be processed omits `released`. These execution fields are also
present in the `agent.details` work list.

| Sample | Coverage |
| --- | --- |
| `worker-by-item.json`, `worker-by-execution.json` | The same completed worker row, past the first `agent.details` page, from the direct desktop route. |
| `worker-failed.json`, `worker-failed-no-detail.json`, `worker-delivered.json` | A failed worker with `failure` and the known cause after its sentence, one with the sentence alone, and one that delivered and so has no `failure`. |
| `worker-failed-effort-unavailable.json` | A failed worker with the runner's `effort_unavailable` cause after Prefrontal's own `task_run_failed` cause. |
| `worker-failed-project-provider-not-allowed.json`, `worker-failed-project-provider-rule-unusable.json` | A worker that never started, because the project's own list of model providers (`delegated_providers`) left no model, or can't be used as it is written. The first cause is ours; the second is Routing's own, passed on with `module`. |
| `spend-limit-with-card.json`, `spend-limit-no-card.json` | A live worker run paused by the runner at a spending limit, with `runState.state: "paused"`, `waitingOn: "spend_limit"`, and `spendLimit` from `budget/v1`, with and without a pending approval card. |
| `campaign-slice-by-item.json` | A campaign slice whose launcher differs from its campaign owner; the row names the campaign's owner. |
| `module-sidekick-no-agent.json` | A module's sidekick request, which has no delegating agent, so the field is omitted. |
| `sidekick-by-request.json` | A sidekick request and its runner session. |
| `sidekick-task-retries.json` | Three sidekick tasks from the paired phone route, including a retry with the same `task` and a different `route`, one released session, sessions still kept, and a label truncated to 300 characters. |
| `athena-consult.json` | An Athena consult and its attempt sessions and run IDs, from the paired phone route. |
| `not-found.json` | `not_found` when the id does not resolve to a delegated work row. |
| `refused-non-operator.json` | `operator_carrier_required` on an unverified route, even for an existing item. |

Admission is shared with `agent.details`: paired phones and paired desktop
apps on Callosum's attested carrier, and the attested local desktop app.
Scoped agent sessions cannot use this read, and a `fed-phone:` harness on a
local or other un-attested carrier receives `operator_carrier_required`.
A missing, empty, or non-string `id` is `invalid_request`.

The captures exercise the real management handler. From the repository root,
record them and the [updated agent-details sample](../agent-details-v2/README.md)
with:

```sh
UPDATE_WORK_ROW_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(=agent_details_vectors::agent_details_vectors_match_real_serving_builder) | test(=agent_details_vectors::work_row_vectors_match_real_handler)'
```

Omit `UPDATE_WORK_ROW_VECTORS=1` to verify the captured bytes and `SHA256SUMS`.
When the checked-in files are read-only, set `WORK_ROW_VECTORS_OUTPUT` to an
absolute path to record `work-row-v1` and `agent-details-v2` there instead.
