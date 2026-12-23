# Agent Runner routing capacity pause

`run.status.paused.json` is an unchanged `llm-runner/v1` response body from
Agent Runner (THALAMUS), captured by
`real_opencode2_routing_capacity_wait_resumes_the_same_run_on_its_account` on
OpenCode 2.3.2 with a stand-in auth plugin and loopback providers. Routing
refused the second model request until the account freed up; the same run's
second request then went out on the held account. Usage in the capture is from
the first, completed model step.

The source bundle was `shared-routing-capacity-v1`, with manifest SHA-256
`730b2a806ef90d1c03c7ca1a64bb9a73a4dc75fe5255bbcea06a4cb3392ab6d6`.
The local `SHA256SUMS` copies the entry for the only run body. The other four
bodies were for routing and the sign-in plugin. The bundle contains no
`run.result`, `session.head`, subscribe, terminal-error, cancelled, or
interrupted sample.

| File | Reader | Result |
| --- | --- | --- |
| `run.status.paused.json` | Worker `run.status` snapshot and owned-execution stall scan | `Paused`, `concurrency_full`; the runner owns the wait. The due scan records the wait and emits no stall. |
| Same status, wrapped in a test `session.head` reply with a run ID | Runner-head reconciliation | Busy with the same current run, not a completed turn or an account-wait continuation. |

`awaits` is a single object. `since_ms` is when the relay received the refusal;
`next_ms` is routing's reset time and serves as a future recheck hint where a
runner wait is scheduled. A derived case removes `next_ms`: the run still
waits on the runner and the head still reports busy. Other parties do not
turn a pause into a runner wait.

Separate tests construct a terminal `concurrency_full` error. That run has
ended, but the worker's task stays in the routing wait rather than spending a
provider retry. The reset comes from `error.resets_at_ms` or, when absent,
`awaits.next_ms` with party `caller`. The stored reset stays intact even when
the next admission check is capped at 15 minutes.
