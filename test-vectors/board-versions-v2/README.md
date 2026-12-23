# Board versions v2

These replies are captured by
`dispatch::board::tests::board_versions_captured_vectors_match_live_replies`.
The test registers a head-role agent at `opencode/ses_dispatch` and reads its
empty board before any board writes, work items, asks or messages are added. It
also captures a second board with two terminal-ref waits, one rotten and one not.
It reads a live Claude Code head without a registered room as an empty board,
and an unknown session to capture a per-entry refusal. Versions are opaque; do not parse
or generate them on a client. `servedSeq` remains the board event head.

- `state.json`: a full `board.state` result, including `version`.
- `state-runner.json`: a live runner head's empty `board.state`, before registration.
- `unchanged.json`: `board.state` with that version in `ifVersion`.
- `versions.json`: `board.versions` with an OpenCode head, an unregistered runner head and an unknown-session refusal.
- `state-rotten-wait.json`: a full `board.state` result with a rotten and a non-rotten terminal-ref wait.
- `SHA256SUMS`: hashes of all five JSON replies (UTF-8, trailing newline).

A terminal wait is rotten only when its referenced object is terminal, more than 60 minutes old, and `last_idle_transition_ms` is later than `ref_terminal_at_ms`.
The served wait fields are `ref_state`, `ref_terminal_at_ms`, and `last_idle_transition_ms` (these exact JSON keys are snake_case).

The `bv2-` fingerprint covers stable serialized reply fields, not raw source rows.
Clock-derived ask ages and wait rottenness are excluded.

To recapture, run:

```
UPDATE_BOARD_VERSION_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(board_versions_captured_vectors_match_live_replies)'
```

The ordinary test compares replies and checks all five hashes without writing.
