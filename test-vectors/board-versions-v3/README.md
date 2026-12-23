# Board versions v3

These native samples for the desktop app and the phone app replace the state and batch examples in
[board-versions-v2](../board-versions-v2/README.md). Full state replaces `roomId`
and `sessionId` with `agentId` and drops the compatibility `lanes` list and
chat-cleanup counters under `health.props.cleanup`. `servedSeq` is the agent's
board operation sequence. The unchanged reply adds `agentId`. The native batch
takes `agentIds` instead of `sessions` and uses `agentId` instead of `session` in
each entry. An unknown agent still returns `not_found`, but the message no
longer refers to room registration. Versions remain opaque `bv2-` strings.

- `state.json` and `state-runner.json`: empty boards for OpenCode and
  Claude Code heads that have not written their board.
- `unchanged.json`: an agent-addressed `board.state` reply for a matching
  `ifVersion`.
- `versions.json`: both head versions, followed by an unknown agent's
  `not_found` error.
- `state-rotten-wait.json`: two terminal-ref waits. The one answered before
  the head went idle is rotten; the one answered afterwards is not. The wait
  fields `ref_state`, `ref_terminal_at_ms` and `last_idle_transition_ms` keep
  their existing spellings.
- `state-eta-pushback.json`: the state read after the
  [ETA-pushback notice](../board-versions-watch-v2/eta-pushback.json). The item
  carries `eta_pushback_count: 2` next to `eta_ms`. The count is absent when
  zero. On ETA-only edits, `changed_at_ms` advances but `content_changed_at_ms`
  (state, text or wait) stays put.

The live sample test checks the JSON bytes and `SHA256SUMS`:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(native_board_wire_samples_match_live_replies)'
```

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Then review and copy the changed captures into
`test-vectors/`.
