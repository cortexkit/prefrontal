# Guarded agent session end samples v1.21

`end-session-if-runnerless.json` is copied byte-for-byte from Entorhinal's
[`agent-sessions-v1.21` tag](https://github.com/cortexkit/entorhinal/tree/agent-sessions-v1.21/test-vectors/agent-sessions-v1).
Verify it with `shasum -a 256 -c SHA256SUMS` from this directory. The SHA-256
of the upstream `SHA256SUMS` is `f652f39c09af908ad56c47c1fff8564fab50836e6b14b1a5b0a08cd772066cf2`.

Prefrontal replays the recorded refusal when a runner holds the binding, the
repeated end returning the original end time, and the unknown-session reply.
