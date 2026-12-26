# Concurrency and time limits

This page lists how much Prefrontal does at once, how long it waits and what it repeats. The constants in the code are the source.

Accepting work isn't finishing it. A queued worker, an Athena consult or a spec campaign gets a quick reply and then runs as durable work with its own limits, outside the call that started it.

## 1. What runs at the same time

| Work | Limit | Code |
|---|---|---|
| Coding workers in one project | `workers.max_running`, no limit when unset. Older launches start first. | `crates/prefrontal-ground/src/project_worker_slots.rs` |
| First messages to new workers | 4 per model in 15 seconds. Running workers don't count. | `crates/prefrontal-base/src/task_lifecycle/delivery_items.rs`, `FIRST_SENDS_PER_WINDOW` |
| Requests per provider account | Decided by routing. A refusal for capacity becomes a stored wait, and Prefrontal selects again when it ends. | `crates/prefrontal-base/src/task_lifecycle/service_launch.rs` |
| Questions to Routing about launches that wait for a model | 4 at a time. They take no worker place, and the queue goes on meanwhile. | `crates/prefrontal-base/src/task_lifecycle/held_launch.rs`, `MAX_LAUNCH_QUESTIONS` |
| Rust compilers in worker checkouts | `workers.build_jobs`, off by default | `crates/prefrontal-ground/src/build_budget.rs` |
| Removing a worker checkout | 1 | `crates/prefrontal-base/src/worktree_runtime/runtime.rs`, `WORKTREE_REMOVAL_CONCURRENCY` |
| Checks of prepared checkouts | 4 | same file, `POOL_AUDIT_CONCURRENCY` |
| Reading workers' status | 8, at most 4 for one runner | `crates/prefrontal-base/src/task_lifecycle/launch_items.rs`, `MAX_CONCURRENT_STATUS_POLLS`, `MAX_POLLS_PER_RUNNER` |
| Gate evaluations, and cleaning up deleted sessions | 4 each | same file, `MAX_CONCURRENT_GATE_EVALS`, `MAX_CONCURRENT_DELETE_CASCADES` |
| Driving one consult | One pass at a time per consult; there is no limit on the number of consults. A pass makes at most 32 steps, and after 3 such full passes the consult pauses for 30 seconds. | `crates/prefrontal-campaign/src/consult/state.rs`, `CONSULT_DRIVE_CAP_COOLDOWN_MS` |
| Asks looked at in one delivery, reminder or silence pass | 128. The next reminder or silence pass goes on after them and starts again at the end. | `crates/prefrontal-base/src/task_lifecycle/launch_items.rs`, `ASK_DELIVERY_PASS_LIMIT` |

The limits on checkout removal and compilers count for the whole computer, so one busy project can take all places.

## 2. How long a call waits

| Call | Limit | Code |
|---|---|---|
| An agent's `work` wait, `room_wait` or `meeting_wait` | 100 seconds; the agent calls again to keep waiting | `crates/prefrontal-runners/src/runner_head_tools.rs`, `WORK_WAIT_MAX_MS`, `ROOM_WAIT_MAX_MS` |
| A worker's `ask` | 110 seconds; the ask stays open afterwards | `crates/prefrontal-base/src/broca_ask.rs`, `TOOL_WAIT_LIMIT` |
| An ordinary call to a runner | 10 seconds | `crates/prefrontal-runners/src/llm_runner_consumer/mod.rs`, `CALL_TIMEOUT` |
| A tool call passed on to its provider | The provider's `reply.max_ms` plus 30 seconds; 31 minutes when it names none, because the call may wait for the person's consent | `crates/prefrontal-base/src/head_tools/mod.rs`, `reply_wait` |
| Blocking work at shutdown | 1 second | `crates/prefrontal-ground/src/shutdown.rs`, `BLOCKING_WORK_GRACE` |
| Health | Answered from memory; the snapshot counts as stale after 10 minutes | `crates/prefrontal-core-module/src/manager_runtime.rs`, `HEALTH_SNAPSHOT_STALE_MS` |

A long tool call can last longer than the daemon gives a module to stop. The phone app should therefore not wait for slow calls inside its polling loop.

## 3. What is tried again

| Case | Pace and end | Code |
|---|---|---|
| A run that paused because the provider refused the credential | After 1, 2, 5 and 10 minutes, then every 15 minutes until it works or the task ends | `crates/prefrontal-base/src/task_lifecycle/session_items.rs`, `substrate_auth_resend_delay_ms` |
| A worker that stopped without a result | 2 reminders, 5 minutes apart | `crates/prefrontal-base/src/worker_liveness/service_items.rs`, `MAX_STALL_NUDGE_ATTEMPTS` |
| A worker whose connection broke | 2 times, after 10 to 30 seconds | same file, `TRANSPORT_AUTO_RESUME_MAX` |
| A worker refused for lack of capacity | 2 times, after 2 and 5 minutes | `crates/prefrontal-base/src/task_lifecycle/recovery_items.rs`, `CAPACITY_AUTO_RESUME_BACKOFF_MS` |
| Finished deliveries that weren't announced | 32 per pass | `crates/prefrontal-base/src/task_lifecycle/launch_items.rs`, `COMPLETED_DELIVERY_BACKFILL_LIMIT` |
| A task that is stuck while completing | Settled after 15 minutes | same file, `COMPLETING_RECOVERY_DEADLINE_MS` |

These run after the call that started the work has returned.
