# board.versions_watch native notices

These replace only the board-version notices in
[phone-watch-v1](../phone-watch-v1/README.md) for the desktop app and the phone app. Successful
entries now have `agentId` and opaque `version`, with no `harness` or
`session` field. An explicitly requested unknown board now has the same
`not_found` error entry as `board.versions` instead of `agent_board_unknown`.

- `full.json`: initial notice for a live board and an unknown agent.
- `changes.json`: a later notice after a native status post, without `full`.
- `eta-pushback.json`: a notice after the second ETA push. It still carries
  only the version; fetch [board.state](../board-versions-v3/state-eta-pushback.json)
  for the per-item count.
- `error-entry.json`: initial notice when the only requested agent is unknown.
- `refused-entry.json`: initial notice for a route not authorized to read the
  requested board.

The notice cursor contains an ID that changes on each server start. The
sample replaces only that ID with a fixed value. Treat the cursor and versions
as opaque.

The live sample test checks the JSON bytes and `SHA256SUMS`:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(native_board_wire_samples_match_live_replies)'
```

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Then review and copy the changed captures into
`test-vectors/`.
