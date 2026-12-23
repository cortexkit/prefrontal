# Host-unavailable reply bodies, version 1

The fixture drives Runner dispatch, its durable sweep, and session subscription
with an in-memory host and synthetic session, send, message and run identifiers.
No live store, account, project or person's words were used.

The send was accepted, never handed over, then retired after its stored five-minute
deadline while its host was unreachable. Reattaching does not deliver it.
The run ends once, error class `host_unavailable`, provider code `provider_error`,
cause `host_unreachable`. `session.send_status` and a same-id replay are final
`not_delivered` with reason `host_unavailable`, without a delivery receipt.
The subscriber receives the ordinary `run_finished` event for this ending.

Files are unmodified dispatch bodies (no trailing newline). `SHA256SUMS` includes
this README and every JSON body. To record this scenario again, use a scratch
store, accept a send before handover, expire it with its host still unreachable,
and record the result, status, replay and subscription replies.
