# Worker control, v1

Recorded on the serving desktop management route, using an isolated worker store and fixture runner replies. `worker.control` changes the worker; `worker.control_state` reads its current state and available state-changing actions. Repeating an already-applied action is harmless. `resuming` means that the continuation was stored but does not yet have confirmed runner admission.

A paused worker names in `paused_by` who holds it: `person` (paused in an app), `fonso`, or `account` (Agent Coordination waits for a free model account and then goes on by itself). It is absent where nobody paused the worker. When a live worker takes no action, `refusal` says why, with the same `code` and `message` that `worker.control` would answer; `campaign-slice.json` shows it for one step of a plan.

After a pause, a resume or a cancel from an app, the worker's Fonso gets a message that starts its turn, also in do-not-disturb; a sleeping Fonso reads it when it wakes. After a cancel it says not to start the worker again unless the person asks for it.

The error samples use the management route's error frame. The retry delay in `worker-busy.json` is `reply.detail.retry_after_ms`. A `worker_busy` without `detail` means that trying again doesn't help: core left the worker parked, and only its Fonso can start it again. The read can omit `cancel_loses` when cancellation is unavailable or Git cannot determine the loss. `cancel_loses` counts work that no other branch has. A cancel takes it off the worker's branch but doesn't destroy it: before the checkout goes, core commits what wasn't committed and keeps the last state under `refs/alfonso/reclaimed/<worker>` until the main branch contains it. `running-with-loss.json` shows one commit unique to the worker branch and an untracked change; `running-clean.json` shows a clean checkout with no such commits.

The command below replays the samples. Set `WORKER_CONTROL_VECTOR_OUT` to an absolute, writable directory to write the recorded files instead of comparing them.

```sh
cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support --bin ck-prefrontal -E 'test(/worker_control_vectors_match_serving_handler/)'
```
