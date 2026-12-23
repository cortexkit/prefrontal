# Board versions v2.1

This additive revision leaves [v2](../board-versions-v2/) unchanged. The app
reads `board.state`, `board.detail`, and `board.health` accept `agentId`
instead of `session` (and `harness`, when supplied). `board.versions` accepts
`agentIds` instead of `sessions`. Agent IDs select the current live head
residence; the operations still read the room-backed board at that session.

Single-board replies (including unchanged state) and all `boards` entries add
`agentId`. A legacy session with no live registered head, or a session entry
refused before resolution, carries `agentId: null`. An unresolved `agentIds`
entry echoes its `agentId` with `session: null` and a `not_found` error.
Existing fields remain, and the native board versions are still opaque `bv2-`
fingerprints. `board.versions_watch` already accepts `agentIds`; its wire
samples are unchanged.

- `state.json`: a full `board.state` result for a registered OpenCode head.
- `state-agent.request.json` and `state-agent.reply.json`: `board.state` by
  `agentId`, returning the same board as `state.json`.
- `state-runner.json`: an empty `board.state` for a live Claude Code head
  before its board is registered.
- `unchanged.json`: `board.state` by `agentId` with a matching `ifVersion`.
- `versions.json`: two boards selected by session, plus one unknown session.
- `versions-agent.request.json` and `versions-agent.reply.json`: the same two
  boards selected by `agentIds`, plus one unknown agent.
- `state-rotten-wait.json`: state with a rotten and a non-rotten terminal-ref wait.
- `detail.json` and `health.json`: reads by agent ID for the board with waits.
- `SHA256SUMS`: SHA-256 hashes of the JSON requests and replies (UTF-8, trailing newline).

The terminal wait is rotten only if its ref is terminal and more than 60
minutes old, and `last_idle_transition_ms` is later than `ref_terminal_at_ms`.
Clock-derived ages and wait rottenness are excluded from the version.

Recapture from the worktree root. If running on the build server, copy the
generated JSON files and `SHA256SUMS` back to the worktree. Without
`UPDATE_BOARD_VERSION_VECTORS`, the test checks bytes and checksums without writing.

```sh
UPDATE_BOARD_VERSION_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(board_versions_captured_vectors_match_live_replies)'
```
