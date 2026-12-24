# Broca session retention: Prefrontal reader checks

These nine sample bodies come from Broca's serve loop. The fixtures use
same-width synthetic run IDs. `README.upstream.md` describes the producer cases;
`SHA256SUMS` pins the public bytes. Run `shasum -a 256 -c SHA256SUMS` here.

| Sample | What each reader does |
| --- | --- |
| `retention.assigned.head.json` | C preserves `keep: "forever"` and `source: "runner"`; E sees a finished run; H sees idle; D seeds at ordinal 3; W checks history identity. |
| `retention.starter.head.json` | C preserves seven-day `keep`, `source: "starter"` and `request_dumps_unsupported`; E sees a finished run; H sees idle; D seeds at ordinal 3; W checks history identity. |
| `retention.released.head.json` | C preserves `keep: "none"` and both release timestamps; E reads the release record but sees the held run as not finished; H sees busy with the captured run ID; D seeds at ordinal 2; W checks history identity. |
| `retention.deleted.head.json` | E sees exact `unknown_session` as finished for Entorhinal cleanup. C and `session.read` propagate `unknown_session`, not `expired`; H does not record an idle observation; D reports `unknown_session`; W's head fetch treats a refusal as no head. |
| `retention.conflict.send.json` | S preserves the refusal and `detail.frozen`; worker sends treat it as final; the runner-head inbox holds the item under its final-refusal policy. |
| `retention.released.send.json` | S preserves the refusal and the `delete_after_ms` from the released head. The contract lets the same send retry later; the worker keeps its frozen request, and the runner-head inbox retries without a final-refusal notice. |
| `retention.release.deleted.json` | R returns `Deleted`. |
| `retention.release.pending.json` | R returns `Pending`. |
| `retention.release.absent.json` | R returns `Absent`. |

## Reader locations

- **C — Run consumer:** [`LlmRunnerConsumer::session_head`](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs)
  checks [`HeadMeta`](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs)
  and returns the original result. [`read_page`](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs)
  is the separate `session.read` consumer.
- **E — Worker liveness for Entorhinal:** [`SubcSessionService::worker_session_finished`](../../crates/prefrontal-runners/src/entorhinal_sessions.rs),
  its [head/error decision](../../crates/prefrontal-runners/src/entorhinal_sessions.rs),
  and the [optional release record](../../crates/prefrontal-runners/src/entorhinal_sessions.rs).
- **H — Runner-head observation:** [Scoped reply reader](../../crates/prefrontal-core-module/src/runner_head_runtime/observation_port.rs)
  and [activity reconciliation](../../crates/prefrontal-core-module/src/runner_head_runtime/activity_reconcile.rs).
- **D — Diagnostics cursor:** [`RunnerSource::scan`](../../crates/prefrontal-base/src/tool_result_diagnostics.rs)
  reads through the [runner-head port's reply decoder](../../crates/prefrontal-core-module/src/runner_head_runtime/send.rs).
- **W — Sidekick history-window cache:** [Head fetch and cache](../../crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs)
  and [completeness check](../../crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs).
  Worker plan composition and runner-head send-cache projection do not read
  `session.head`; see the [worker composer](../../crates/prefrontal-runners/src/llm_runner_consumer/worker_plan_refresh.rs)
  and [send-cache projection](../../crates/prefrontal-core-module/src/runner_head_cache.rs).
- **S — Send refusals:** [Frozen send](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs),
  [receipt follow](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs),
  [defect logging](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs),
  [worker retry queue](../../crates/prefrontal-runners/src/llm_runner_consumer/refused_send.rs),
  and [runner-head inbox refusal tests](../../crates/prefrontal-core-module/src/runtime_tests/others/inbox_runner_head_queue/runner_head_final_refusal_tests.rs).
- **R — Release client:** [`LlmRunnerConsumer::release_session`](../../crates/prefrontal-runners/src/llm_runner_consumer/mod.rs).
  The [release pass](../../crates/prefrontal-runners/src/runner_session_release.rs)
  treats all three answers as settled.

Entorhinal's [end path](../../crates/prefrontal-runners/src/entorhinal_session_sync.rs)
only checks sessions already eligible for cleanup, not active worker runs. A
missing session does not keep that binding open. An `unknown_session`
refusal does not identify why the data is gone, and it does not change how
[active-worker recovery or unreadable deadlines](../../crates/prefrontal-base/src/task_lifecycle/service_status_poll.rs)
handle it. Prefrontal's own release pass does not release `bg_` worker sessions,
whose retention policy [keeps them for 30 days](../../crates/prefrontal-runners/src/llm_runner_consumer/session_retention.rs).
