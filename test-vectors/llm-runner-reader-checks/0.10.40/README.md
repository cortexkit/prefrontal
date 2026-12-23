# llm-runner 0.10.40 reader checks

Byte-for-byte copies of two llm-runner 0.10.40 / conformance kit 0.19.42
samples. They come from `cortexkit-role-llm-runner/test-vectors/llm-runner-v1/`
at commons commit `0ab964bb` ("llm-runner 0.10.40 / kit 0.19.42: conditional
session.release and immediate-start turn receipts").

## Files

- `send-receipts.json`: `session.send` replies paired with the
  `session.send_status` answer to the same `send_id` (llm-runner
  `CONTRACT.md` section 9).
  `immediate_starts` holds a plain send, an `interrupt` send and a
  `["steer","idle_start"]` list on an idle session, each with
  `delivered {as: "turn", ref: R}` and `run_id` R. `steer_before_step` holds
  a list steer waiting for its step, on a guaranteed runner (no `delivered`)
  and on a confirm runner (`delivered.as: "pending"`). `steer_after_step`
  holds that steer once a step carried it (`delivered.as: "step"`), with
  and without `run_ops`.
- `session-retention.json`: retention policies, plus conditional release
  (llm-runner `CONTRACT.md` section 9.14): `release.expect_requests` carry `expect` with and without
  `last_ordinal`; `codes` lists `revision_changed` and `run_active` as not
  retryable; `refusals` samples `revision_changed` with `detail.head` and
  `run_active` with each `detail.state`.
- `SHA256SUMS`: SHA-256 hashes for this README and the two JSON samples.

## Checks

`crates/prefrontal-core-module/src/runtime_tests/runner/llm_runner_reader_checks_0_10_40.rs`
feeds every reply through the send decoders, the Broca send verdicts, the
runner-head inbox verdicts and the ask-wake probe. It feeds every release
refusal through the runner session release pass and the harness-switch
release decoder. Project removal also uses conditional release; its checks
cover the caller's handling of these refusals.
