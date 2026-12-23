# An ordered send refused at its own start (broca 0.4.123)

Recorded on broca's real serve path (test `an_ordered_send_refused_at_its_own_start_is_pending_then_ends_with_the_refusal`
in `crates/broca-module-serve/tests/it/resolution_refusal_class.rs`). A plain run finishes; then
an ordered send `{"delivery": ["steer", "idle_start"]}` arrives on the idle session, and routing
gives its run no account decision within the 1,500 ms admission budget.

- `1.session_send.json`: the `session.send` reply. The send was already queued durably, so it is
  `pending` with its `submission_id`, not an error frame.
- `2.session_send_status.json`: `session.send_status` for its `send_id` after it ended:
  `finished`, `reason: "error"`, with the run id.
- `3a.send_state_pending.json`, `3b.send_state_finished.json`: the `send_state.v1` notices such a
  send gets, `pending` then `finished` (a retraction carrying a refusal projects as `finished`,
  never `retracted`). These two are the published `send-state-1116` samples 05 and 08 from broca's
  real serializer; the rig has no bus, and a refused send's notices differ from them only in
  `send_id`, `seq` and `session_ref`. A `finished` notice cannot tell delivered from refused;
  only the re-read can.
- `4.run_status.json`: `run.status` for its run: `state: "error"`, no steps, and the whole error,
  `class: "transient"`, `provider_code: "routing_unavailable"`. Its message says nothing was
  written.

The message reached no transcript. A sender that heard `pending` learns the outcome only from the
send's status, its notices or its run's status.
