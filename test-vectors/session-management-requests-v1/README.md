# Core session management requests v1

Producer: **prefrontal-core's host management surface**. Each JSON request is
the complete byte body (`method` plus `params`) received by core's route
handler.

- `harness.capabilities` uses the `session_id` shape pinned by
  `crates/prefrontal-core-module/tests/fixtures/harness_controls/contract_vectors.json`.
- `session.subscribe` uses the `session_id` request shape that opens the
  one-event harness stream.
- `request.op-key.json` is intentionally malformed: it changes the required
  `method` member to `op` while keeping an otherwise valid capabilities call.
  `expect.op-key.json` pins core's `invalid_request` refusal.

The concrete session identifiers are stable test identities in place of the
runtime IDs supplied by these callers. The request members and nesting are the
callers' wire shapes.
