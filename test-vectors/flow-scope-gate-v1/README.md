# flow-scope-gate-v1

Core advertises `flow-scopes/v1`, so the daemon opens flow-stamped routes to it. The
capability promises flow-correct handling for every scoped op, and core keeps that
promise by serving a flow-carried scope only the operations it has made flow-correct:
`crates/prefrontal-base/src/flow_scope_gate.rs` holds that allowlist, and every
other op refuses a flow-scoped call.

| File | What it pins |
|---|---|
| `flow-scope-refusal.json` | The exact refusal object core returns when a flow scope calls an op outside the allowlist, byte for byte including key order, indentation and the trailing newline. BASAL maps `flow_scope_not_supported` as final and never retries it, so the code, the message and the `detail.allowed_ops` list are a wire contract rather than an implementation detail. `op` in the file is the sample operation the test asks for (`sink.digest`); its `message` names that op first and its `detail.op` repeats it, so the test proves the refusal tells a flow author which call it refused. |

The message names the refused op and then the allowlist (`FLOW_SCOPE_OPS`), for example
`sink.digest does not run under a flow scope; flows may call: diagnostics.findings, work.status`. It is
built from both, so adding an op to the allowlist rewrites the sentence and the test's
byte compare fails until the vector is updated with it. That is intended: a flow author
reads this sentence when their manifest is refused, and it must name the call that was
refused and exactly what they may call instead.

To accept a new op in the allowlist, update
`crates/prefrontal-base/src/flow_scope_gate.rs` and regenerate this file
(`PREFRONTAL_WRITE_VECTORS=1`), then review the diff the same way as any other wire
change.
