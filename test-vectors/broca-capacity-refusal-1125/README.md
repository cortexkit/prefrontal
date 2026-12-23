# Broca reader samples: routing concurrency full

These are exact terminal subc frame bodies from `ck-broca`, captured through the real `ck-subc` daemon. The test stands in for routing, the vault and the Anthropic HTTP endpoint; it does not construct or reserialize Broca replies. Routing was scripted to send an Error frame with `code: "no_route"` and `detail: {"reason":"concurrency_full","reset_at_ms":…}`. `SHA256SUMS` covers the six unmodified JSON bodies. IDs, reset timestamps, and retry offsets are samples, not constants in the reader contract.

Capture: `account_selection_real_daemon::capture_concurrency_full_reader_replies` in `crates/broca-module-serve/tests/it/account_selection_real_daemon.rs`. Run the filtered nextest with `SUBC_CORE_BIN` pointing at the rig's `ck-subc`, `BROCA_REQUIRE_SUBC=1`, and `BROCA_CAPACITY_REFUSAL_SAMPLES` set to an output folder. The daemon runs the `ck-broca` built from the checkout; there is no live account or upstream.

## Before a run starts: direct admission

| File | Request | Code path and reader key |
| --- | --- | --- |
| `admission-direct.session.send.json` | `session.send` on fresh `capacity-direct` with `send_id: "capacity-send"`, `prompt: "hello"`, `tools: []`, and `model: {"provider":"anthropic","model":"claude-opus-4-8"}` | `crates/broca-module-serve/src/account_routing.rs:763-770,848-880` classifies the refusal; `crates/broca-module/src/serve/admission_refusal.rs:68-77` maps it for serve. The Error body has top-level `code: account_selection_refused`; the reader can key on `detail.class: transient` and identify this reason with `detail.routing_code: no_route` plus `detail.routing_detail.reason: concurrency_full`. The reset is `detail.resets_at_ms` and is preserved as `detail.routing_detail.reset_at_ms`; `detail.retry_after_s` and `detail.retry_after_secs` are relative seconds. |

The caller may retry; Broca did not hold the send, start a run, or leave a send receipt in this case. There is no `session.send_status` / `run.status` for the refused direct send to capture.

## Before a run starts: ordered delivery on an idle session

| File | Request | Code path and reader key |
| --- | --- | --- |
| `admission-ordered.session.send.json` | Same send parameters as above on idle `capacity-ordered`, plus `delivery: ["steer","idle_start"]` | `crates/broca-module/src/store_actor.rs:3677-3687` returns `result.state: pending` and `result.submission_id` if the ordered send did not start its run. This is a send receipt, not evidence of a run waiting for capacity. |
| `admission-ordered.session.send_status.json` | `session.send_status` on `capacity-ordered`, `send_id: "capacity-send"` | `store_actor.rs:3634-3665` records the failed admission on the queued send's retraction. Key on `result.state: finished`, `result.reason: error`, and use `result.run_id` to read the error. |
| `admission-ordered.run.status.json` | `run.status` on `capacity-ordered` with that `run_id` | `crates/broca-module/src/store_status.rs:966-973` projects the admission failure as `result.state: error`; `crates/broca-module/src/serve/admission_refusal.rs:190-252` maps it to `result.error`, with `class: transient`, `provider_code: account_selection_refused`, `retry_after_secs`, and `resets_at_ms`. The original routing detail is not carried through this shape. |

The ordered send was recorded first, then finished with an admission error, without a durable run start. It does not stay pending until the reset, and the run-shaped status is for the failed submission, not a paused model run.

## Mid-run: provider quota wall, routing continuation refused

The rig admits `session.send` on `capacity-continuation` with `send_id: "capacity-wall"`, `conversation_key: "capacity:continuation"`, and the same prompt and model. It serves one quota 429 on account `example` with a provider reset of `4102444800000` ms and `Retry-After: 604800`. Broca asks `route.account_for` in `mode: "continue"` with the frozen admission; the stand-in sends the concurrency refusal with its own, much earlier reset.

| File | Request | Code path and reader key |
| --- | --- | --- |
| `continuation.run.status.json` | `run.status` on `capacity-continuation` with the admitted `run_id`, after the quota attempt and continuation answer | `crates/broca-module-serve/src/account_routing.rs:3241-3262` decodes the Error frame as `ContinueAnswer::Refuse`; `crates/broca-module-serve/src/executor.rs:1489-1502` keeps only its `routing_code` with no `until_ms`. The run ends with the provider's transient 429 `result.error.provider_code: account_limit_exhausted` and `result.error.account_continue.routing_code: no_route`. `result.error.resets_at_ms` and `retry_after_secs` are the **provider's** values, not the router's; the router's `reason` and reset are absent. |
| `continuation.run.result.json` | `run.result` on `capacity-continuation` with that same `run_id` | `crates/broca-module/src/store_status.rs:1612-1675` projects the terminal error and wait from the same run facts. The body has the same whole `result.error` and `result.awaits` as status, with `result.state: error` and no final message. |

For both terminal reads, `result.awaits.party: caller` and `result.awaits.next_ms` are a caller retry hint derived from the final provider error (`crates/broca-module/src/store_awaits.rs:165-187`). That is not a live wait or a runner wake. A reader must check `result.state` rather than treating any `awaits` as a pause.

### No run pause or post-reset continuation sample

The `run` loop tries a same-account quota pause **before** asking routing for a continuation (`crates/broca-session-loop/src/run.rs:3075-3119`). That independent pause uses the provider account's timing. On the concurrency refusal path, `AtWall::Stayed` annotates the provider error and the run writes `RunEnd(Error)` (`run.rs:3139-3195`; `crates/broca-session-loop/src/account_move.rs:606-625`). Thus this routing refusal never creates a paused run to observe or a post-reset resume to capture. No clock advance was needed.
