# Agent durable wire fixtures

These result bodies pin the response schema of ck-bus, in
`crates/ck-bus/src/membership/mod.rs` of the
[Subconscious repository](https://github.com/cortexkit/subconscious).
The accounts and agents are invented, and there are no credentials. Core calls through its existing attested
credential route and never adds a flow_id.

Bind, delete and effects-pending take `{ "agent_id": "agent_test" }`; list takes
`{}`. List returns a bare array. Non-agent consumers have a null agent_id and
are logged, never deleted. All effects-pending fields must decode, including
the undelivered and in-flight counts; nonzero, missing or contradictory totals
never authorize deletion. Bind conflict is `ckbus_agent_durable_conflict` and
the caller refusal is `ckbus_caller_not_permitted`; both are errors, not success.
