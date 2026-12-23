# llm-runner 0.8.53 terminal send-state vectors

`send.json` is the unchanged `llm-runner` 0.8.53 send contract vector.
`SHA256SUMS` pins the complete upstream file, including its unrelated existing
send cases. These are published contract vectors, not captured live Agent Runner
traffic; core has not normalized or regenerated their fields.

The reader tests decode the replies with the role's `send::SendReply` and core's
actual readers. The relevant upstream cases are:

- `idle-session send is durable before host hand-over`: `pending` with both an
  allocated `run_id` and `submission_id`, but no delivery receipt.
- `own run ended before hand-over with durable proof the prompt was never handed
  to a host`: `not_delivered`, `handover_failed`, and the allocated run ID.
- `routing refused the account before any provider attempt`: `not_delivered`
  with `routing_refused`, without a run ID.
- `future not-delivered reason survives`: the open reason `future_refusal`.

The upstream types and their validation are in
`crates/cortexkit-role-llm-runner/src/send.rs`. The kit's finality and no-model-work
checks are in `crates/cortexkit-role-llm-runner-conformance/src/not_delivered.rs`:
`send_not_delivered_handover_failed_final`,
`send_not_delivered_routing_refused_final`, and
`send_queued_without_own_run_stays_pending` (case names listed in `src/report.rs`).
The kit checks provide context for these vectors; core does not run producer
conformance against a live runner in these tests.
