# llm-runner 0.8.54 reader samples

Sources are the crates.io packages `cortexkit-role-llm-runner` 0.8.54 and
`cortexkit-role-llm-runner-conformance` 0.17.65, published from commit
`e61a15a68580025378af7f78deb53800a4676b1d` of the
[`cortexkit/commons` repository](https://github.com/cortexkit/commons).
No sibling checkout is needed to reproduce the samples.

- `withdrawn_send` is the exact JSON value in the contract crate's
  `src/send.rs::withdrawn_reason_round_trips_with_no_delivery_receipt`.
- `handover_errors` are the four concrete causes in
  `src/run.rs::handover_failed_error_class_and_causes_round_trip`. Tests embed
  these error objects in derived `run.status`, `run.result` and `run_finished`
  envelopes, since neither published package contains matching full captures.
- `pending_send` is the reply named “idle-session send is durable before host
  hand-over” in `test-vectors/llm-runner-v1/send.json`.
- `unknown_tag` is derived from `CONTRACT.md` §9's `session.tag_read` rule
  (lines 4594–4599): `unknown_tag` may add `detail.cause: "numbers_unknown"`.
  The published packages contain no sample of that refusal.
- `stopped_runs` are derived from `CONTRACT.md` lines 3456–3464 and the
  `run.status` shape: interrupt/cancel ends only the running turn; queued sends
  stay `pending` and the runner hands them over again with the same send ID.
  There is no published capture pairing those run ends with pending receipts.

Derived messages and run IDs are fixture labels, not captured runner output.
