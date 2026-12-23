# Agent board replies

These replies come from the live app handlers. The desktop app and the phone app address a board
with `agentId`; `board.versions` takes `agentIds` and keeps their input order.

- `state.json`: a native board with a status block, a lane and its items.
  It has `agentId` and no `roomId`, `sessionId` or compatibility `lanes`.
  `servedSeq` counts the agent's board operations, not room events.
- `versions.json`: one `{agentId, version}` success and one `{agentId, error}`
  with `not_found` for an unknown agent. Treat `bv2-` versions as opaque.
- `detail.json`: a status block with two `revisionLineage` entries, plus one
  missing block ID. The second revision supersedes the first board operation.
- `ack.json`: `board.ack` returns `{agentId, seenSeq}`. The request's `seq`
  exceeds the head, so the reply is clamped to it.
- `health.json`: the same board after the ack, with `humanSeenSeq` and the
  four board health counters. It uses `agentId` rather than `room_id` and has
  no chat-cleanup counters. This fixture has no open asks.

The live sample test checks the JSON bytes and `SHA256SUMS`:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(native_board_wire_samples_match_live_replies)'
```

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Then review and copy the changed captures into
`test-vectors/`.
