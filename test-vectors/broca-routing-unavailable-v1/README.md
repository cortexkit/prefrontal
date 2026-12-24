# BROCA `routing_unavailable` refusal goldens

Byte-for-byte copies of BROCA's three `routing_unavailable` refusal bodies for a
`session.send` whose account routing gave no usable answer, with the capture's
own `SHA256SUMS` copied unchanged. Each file is one whole error object
(`{code, message, detail}`) exactly as core receives it from the subc call.

| File | `detail.reason` | Note |
| --- | --- | --- |
| `routing_unavailable.unreachable.json` | `unreachable` | Routing unreachable for the send's account decision. |
| `routing_unavailable.no_decision_within_budget.json` | `no_decision_within_budget` | No decision within the 1500 ms admission budget (`detail.budget_ms: 1500`). |
| `routing_unavailable.invalid_pick.json` | `invalid_pick` | Routing chose an account BROCA did not offer for this send. |

Core matches these on `code == "routing_unavailable"` and
`detail.class == "transient"`, never on `message`: a future BROCA release may
reword the text without changing the verdict. Both send paths treat them as
retryable — launch admission's retry (`retry_send_routed` in
`crates/prefrontal-runners/src/routing_wait.rs`) and the worker durable
resend check (`retryable_send_refusal` in
`crates/prefrontal-runners/src/llm_runner_consumer/refused_send.rs`).
The `routing_wait.rs` tests pin the bytes against `SHA256SUMS` and prove both
paths agree on the real bytes, including with the message rewritten.
