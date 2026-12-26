# Worker control, v1

Recorded on the serving desktop management route, using an isolated worker store and fixture runner replies. `worker.control` changes the worker; `worker.control_state` reads its current state and available state-changing actions. Repeating an already-applied action is harmless. `resuming` means that the continuation was stored but does not yet have confirmed runner admission.

The error samples use the management route's error frame. The retry delay in `worker-busy.json` is `reply.detail.retry_after_ms`. A `worker_busy` without `detail` means that trying again doesn't help: core left the worker parked, and only its Fonso can start it again. The read can omit `cancel_loses` when cancellation is unavailable or Git cannot determine the loss. `running-with-loss.json` shows one commit unique to the worker branch and an untracked change; `running-clean.json` shows a clean checkout with no such commits.

The command below replays the samples. Set `WORKER_CONTROL_VECTOR_OUT` to an absolute, writable directory to write the recorded files instead of comparing them.

```sh
cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support --bin ck-prefrontal -E 'test(/worker_control_vectors_match_serving_handler/)'
```
