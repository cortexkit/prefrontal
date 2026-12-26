# Attribution facts with job executions

These are `attribution.read` replies from the Prefrontal management handler on
the unscoped Astrocyte route. The test scripts worker and seat receipts and
sidekick bindings in scratch stores using synthetic names. It normalizes the
random prefix in each fact ID and the few clocks assigned by the writer. Sequence
numbers come from the clock, too, so the samples number the facts 1, 2, 3 in their
order; cursors and links follow that numbering.

| Sample | What it shows |
| --- | --- |
| `mason-follow-up.json` | The initial run and a `work(prompt)` follow-up share one worker job, one start and one end. |
| `athena-seat.json` | A seat job keyed by its attempt, with its run and terminal result. |
| `sidekick-lanes.json` | One request job, shared by the lead and both lane sessions and their runs. |
| `worker-retry.json` | Two executions of the same work item have distinct worker job IDs. |
| `mason-follow-up-legacy.json` | Without `job_facts: true`, session and run facts still carry `job`, but job subjects are skipped and the cursor advances. |

Job facts have `subject: {kind: "job", job_kind, id}`. Their latest fact
supersedes the previous one; an open job has no `ended_at_ms` or `status`.
The legacy and opt-in readers use the same cursor space. An opt-in reader that
previously used the legacy view can replay from `after: "0"` to see skipped job
facts. The fact table retains job, session and run facts even after the source
records are pruned.

To regenerate locally from the worktree root:

```sh
ATTRIBUTION_FACT_VECTOR_OUTPUT=test-vectors/attribution-facts-v2 \
  cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(/attribution_job_read_vectors/)'
(cd test-vectors/attribution-facts-v2 && shasum -a 256 *.json > SHA256SUMS)
```
