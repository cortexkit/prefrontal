# Agent board replies

These replies come from the live app handlers. The desktop app and the phone app address a board
with `agentId`; `board.versions` takes `agentIds` and keeps their input order.

- `state.json`: a native board with a status block, a lane and its items.
  It has `agentId` and no `roomId`, `sessionId` or compatibility `lanes`.
  `servedSeq` counts the agent's board operations, not room events.
- `versions.json`: one `{agentId, version}` success and one `{agentId, error}`
  with `not_found` for an unknown agent. Treat `bv2-` versions as opaque.

The live sample test checks the JSON bytes and `SHA256SUMS`:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(native_board_wire_samples_match_live_replies)'
```

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Then review and copy the changed captures into
`test-vectors/`.
