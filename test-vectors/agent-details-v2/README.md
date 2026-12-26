# `agent.details` v2 sample

`broca-work.json` re-records the [v1 Broca work sample](../agent-details-v1/broca-work.json)
through the real management handler. Every listed `executions[]` entry now
includes `executionId`: the stored `bg_…` task id, or `null` if the session is
not backed by a background task. It is distinct from `rawSession`: the sample
includes `bg_broca_first` and `session-bg_broca` as raw sessions, but exposes
`bg_broca_first` and `bg_broca` as their execution IDs. Both can be sent to
[`work.row`](../work-row-v1/README.md) to look up the owning work row.

The live work list shares the optional `task` and `released` execution fields
with `work.row`, as well as its 300-character sidekick label limit. This sample
shows a longer label on a legacy sidekick execution with no stored task position.

A worker row has the optional string `failure` when the worker failed: a plain
sentence that says why, and after it what is known about the cause, such as the
provider and its code, when there is something. Show the first sentence and let a
person copy the whole. It has at most 600 Unicode scalars and never names a run,
a session, an account or a task. It is absent for a worker that
delivered, still runs, is paused, or was cancelled, and for consults and sidekick
requests. `work.row` and later work pages carry it too. `failed-work.json` has a
failed worker with a known cause, one without, and one that delivered.

The [v1 captures](../agent-details-v1/) remain pinned. From the repository root,
record these samples and `SHA256SUMS` with:

```sh
UPDATE_WORK_ROW_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(=agent_details_vectors::agent_details_vectors_match_real_serving_builder)'
```

Omit `UPDATE_WORK_ROW_VECTORS=1` to verify the captured bytes and checksums.
