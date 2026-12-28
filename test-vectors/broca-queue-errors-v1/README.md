# broca-queue-errors-v1

Four recorded answers of Model Runner 0.4.293 about a message that waited in its queue
and then ended with the same error code, `open_failed`. Copied byte for byte.

- `refused.session.send_status.result.json` and `refused.run.status.result.json`: the run was
  refused before it started. `session.send_status` names no `delivered`.
- `started.session.send_status.result.json` and `started.run.status.result.json`: the run started,
  and the provider refused its first request. `session.send_status` names `delivered`.

`run.status` counts no step in either case, so neither the code nor the step count proves
that nothing started. Only the missing `delivered` of `session.send_status` does.

Replayed by `a_queued_open_failure_is_sent_again_only_without_a_delivery` in
`crates/prefrontal-runtime-tests`.
